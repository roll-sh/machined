//! Pulls OCI images pinned by digest (anonymously, v1) into a content-addressed cache:
//! - `<images>/<digest hex>/{rootfs,config.json,layers.json,used}`: an image unpacked, the
//!   layers it's made of, and (`used`'s mtime) when a machine last asked for it;
//! - `<images>/blobs/<digest hex>`: layers as the registry served them, each kept only once its
//!   bytes match its digest, and shared by every image made of it: a new version of an image
//!   downloads only the layers that changed.
//!
//! A pull downloads the layers it doesn't have at once, at most [`IN_FLIGHT`] at a time in the
//! manifest's order, and unpacks them in that order as their bytes arrive: a layer unpacks
//! while it downloads, so a pull takes about as long as its download. An unpacked tree counts
//! only once every layer's bytes matched its digest; any failure throws it away. Layers unpack
//! through [`super::unpack`], which treats them as hostile.
//!
//! Images no machine here needs are evicted least recently used first ([`Registry::evict`]),
//! never while a pull runs.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{self, BufReader, Read};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime};

use machined_proto::ErrorCode;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::task::JoinSet;
use tracing::{info, warn};

use super::unpack::{self, Limits, Used};
use super::{ImageConfig, Reference};
use crate::runtime::RuntimeError;

const MAX_DOCUMENT: usize = 4 << 20;
const MAX_LAYER: u64 = 8 << 30;
/// More layers than any real image has (Docker's own limit is 127).
const MAX_LAYERS: usize = 256;
const LIMITS: Limits = Limits {
    max_bytes: 20 << 30,
    max_entries: 2_000_000,
};
/// Layers downloading at once per pull.
pub const IN_FLIGHT: usize = 4;
/// A layer reaches its file (and the unpacker) in writes of about this much.
const WRITE_BUF: usize = 1 << 20;
/// An image a machine asked for this recently is never evicted: the machine may be about to be
/// stored with it.
const RECENT: Duration = Duration::from_secs(15 * 60);
const ACCEPT: &str = "application/vnd.oci.image.index.v1+json, \
    application/vnd.oci.image.manifest.v1+json, \
    application/vnd.docker.distribution.manifest.list.v2+json, \
    application/vnd.docker.distribution.manifest.v2+json";

pub struct Pulled {
    pub rootfs: PathBuf,
    pub config: ImageConfig,
}

type Locks = Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>;

pub struct Registry {
    client: reqwest::Client,
    dir: PathBuf,
    scheme: &'static str,
    /// One pull at a time per image.
    locks: Locks,
    /// One download at a time per layer, across pulls.
    blob_locks: Locks,
    /// Pulls hold it shared; eviction holds it alone, and only when no pull runs.
    evicting: tokio::sync::RwLock<()>,
}

#[derive(Deserialize)]
struct Descriptor {
    #[serde(rename = "mediaType", default)]
    media_type: String,
    digest: String,
    size: u64,
    #[serde(default)]
    platform: Option<Platform>,
}

#[derive(Deserialize)]
struct Platform {
    architecture: String,
    os: String,
}

#[derive(Deserialize)]
struct Manifest {
    #[serde(default)]
    manifests: Option<Vec<Descriptor>>,
    #[serde(default)]
    config: Option<Descriptor>,
    #[serde(default)]
    layers: Vec<Descriptor>,
}

#[derive(Deserialize)]
struct ConfigBlob {
    #[serde(default)]
    config: ImageConfig,
}

fn image_error(message: impl Into<String>) -> RuntimeError {
    RuntimeError::new(ErrorCode::Image, message)
}

fn digest_hex(digest: &str) -> Result<&str, RuntimeError> {
    digest
        .strip_prefix("sha256:")
        .filter(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| image_error(format!("unsupported digest {digest}")))
}

fn is_hex64(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn verify(bytes: &[u8], digest: &str) -> Result<(), RuntimeError> {
    if hex::encode(Sha256::digest(bytes)) != digest_hex(digest)? {
        return Err(image_error(format!("content doesn't match {digest}")));
    }
    Ok(())
}

fn oci_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    }
}

fn lock_of(locks: &Locks, key: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut locks = locks.lock().unwrap_or_else(|e| e.into_inner());
    locks.retain(|_, l| Arc::strong_count(l) > 1);
    locks.entry(key.to_string()).or_default().clone()
}

/// What one pull did.
struct Fetched {
    layers: usize,
    /// Bytes downloaded, and bytes of layers already here.
    fetched: u64,
    reused: u64,
    /// When the last layer finished downloading, from the start.
    downloaded_ms: u64,
    layer_digests: Vec<String>,
}

impl Registry {
    pub fn new(dir: PathBuf) -> anyhow::Result<Registry> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::limited(5))
            .user_agent(concat!("machined/", env!("CARGO_PKG_VERSION")))
            .build()?;
        std::fs::create_dir_all(dir.join("blobs"))?;
        // What a pull or an eviction cut short left: nothing runs yet.
        remove_leftovers(&dir);
        Ok(Registry {
            client,
            dir,
            scheme: "https",
            locks: Locks::default(),
            blob_locks: Locks::default(),
            evicting: tokio::sync::RwLock::new(()),
        })
    }

    /// Tests only: talk to registries over plain HTTP (a registry on localhost).
    #[doc(hidden)]
    pub fn plain_http(mut self) -> Registry {
        self.scheme = "http";
        self
    }

    fn blobs(&self) -> PathBuf {
        self.dir.join("blobs")
    }

    /// The image's rootfs and config, pulling it the first time.
    pub async fn pull(&self, image: &str) -> Result<Pulled, RuntimeError> {
        let reference = Reference::parse(image).map_err(image_error)?;
        let hex = digest_hex(&reference.digest)?.to_string();
        let dir = self.dir.join(&hex);
        let _pulling = self.evicting.read().await;
        let lock = lock_of(&self.locks, &hex);
        let _guard = lock.lock().await;
        if let Some(pulled) = cached(&dir) {
            touch(&dir);
            return Ok(pulled);
        }
        let started = Instant::now();
        info!(image, "pulling");
        let staging = self.dir.join(format!("{hex}.{}.tmp", fastrand::u64(..)));
        let mut leftover = Leftover(Some(staging.clone()));
        let fetched = match self.fetch(&reference, &staging, started).await {
            Ok(f) => f,
            Err(e) => {
                warn!(image, error = %e, ms = started.elapsed().as_millis() as u64, "pull failed");
                let _ = tokio::fs::remove_dir_all(&staging).await;
                leftover.0 = None;
                return Err(e);
            }
        };
        let layers = serde_json::to_vec(&fetched.layer_digests)
            .map_err(|e| image_error(format!("storing the image: {e}")))?;
        let stored = async {
            tokio::fs::write(staging.join("layers.json"), layers).await?;
            tokio::fs::rename(&staging, &dir).await
        }
        .await;
        if let Err(e) = stored {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            leftover.0 = None;
            return Err(image_error(format!("storing the image: {e}")));
        }
        leftover.0 = None;
        touch(&dir);
        info!(
            image,
            layers = fetched.layers,
            fetched_mib = fetched.fetched >> 20,
            reused_mib = fetched.reused >> 20,
            downloaded_ms = fetched.downloaded_ms,
            ms = started.elapsed().as_millis() as u64,
            "pulled"
        );
        cached(&dir).ok_or_else(|| image_error("the pulled image is incomplete"))
    }

    /// Whether the image is here, unpacked.
    pub fn has(&self, image: &str) -> bool {
        Reference::parse(image)
            .ok()
            .and_then(|r| digest_hex(&r.digest).ok().map(|h| self.dir.join(h)))
            .is_some_and(|dir| cached(&dir).is_some())
    }

    /// The images here, ready to run (`sha256:<hex>`), most recently used first, at most
    /// [`machined_proto::MAX_WARM`].
    pub fn ready(&self) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return vec![];
        };
        let mut ready: Vec<(SystemTime, String)> = entries
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                (is_hex64(&name) && cached(&e.path()).is_some())
                    .then(|| (last_used(&e.path()), format!("sha256:{name}")))
            })
            .collect();
        ready.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        ready
            .into_iter()
            .take(machined_proto::MAX_WARM)
            .map(|(_, d)| d)
            .collect()
    }

    /// Evicts images no machine here needs, least recently used first: every one when
    /// `pressed` (the disk is filling), else all but the `keep_cold` most recently used. Never
    /// one `keep` names (by digest, `sha256:<hex>`; read once no pull can run), nor one used in
    /// the last [`RECENT`]. Layers no image left here is made of go with them. Does nothing
    /// while a pull runs. Answers how many images it evicted.
    pub async fn evict(
        &self,
        keep: impl FnOnce() -> HashSet<String>,
        keep_cold: usize,
        pressed: bool,
    ) -> usize {
        let trash = {
            let Ok(_alone) = self.evicting.try_write() else {
                return 0;
            };
            // Read under the lock: a machine stored after this pulls only once it's released,
            // so it finds its image here or pulls it again.
            let keep = keep();
            let dir = self.dir.clone();
            match tokio::task::spawn_blocking(move || {
                choose_and_trash(&dir, &keep, keep_cold, pressed)
            })
            .await
            {
                Ok(trash) => trash,
                Err(e) => {
                    warn!(error = %e, "evicting images");
                    return 0;
                }
            }
        };
        let evicted = trash.len();
        // The trees go outside the lock: they're out of every pull's way already.
        let _ = tokio::task::spawn_blocking(move || {
            for path in trash {
                if let Err(e) = std::fs::remove_dir_all(&path) {
                    warn!(path = %path.display(), error = %e, "removing an evicted image");
                }
            }
        })
        .await;
        evicted
    }

    fn session(&self, r: &Reference) -> Session {
        Session {
            client: self.client.clone(),
            base: format!("{}://{}/v2/{}", self.scheme, r.endpoint(), r.repository),
            name: format!("{}/{}", r.registry, r.repository),
            token: Arc::default(),
        }
    }

    async fn fetch(
        &self,
        r: &Reference,
        staging: &Path,
        started: Instant,
    ) -> Result<Fetched, RuntimeError> {
        let io = |e: std::io::Error| image_error(format!("writing the image: {e}"));
        let rootfs = staging.join("rootfs");
        tokio::fs::create_dir_all(&rootfs).await.map_err(io)?;
        let session = Arc::new(self.session(r));
        let mut manifest: Manifest = session.document(&r.digest).await?;
        if let Some(list) = manifest.manifests {
            let want = oci_arch();
            let chosen = list
                .iter()
                .find(|d| {
                    d.platform
                        .as_ref()
                        .is_some_and(|p| p.os == "linux" && p.architecture == want)
                })
                .ok_or_else(|| image_error(format!("the image has no linux/{want} variant")))?;
            manifest = session.document(&chosen.digest).await?;
        }
        let config = manifest
            .config
            .ok_or_else(|| image_error("the manifest has no config"))?;
        let blob = session.small_blob(&config).await?;
        let config: ConfigBlob = serde_json::from_slice(&blob)
            .map_err(|e| image_error(format!("the image config: {e}")))?;
        if manifest.layers.len() > MAX_LAYERS {
            return Err(image_error(format!(
                "the image has more than {MAX_LAYERS} layers"
            )));
        }
        let mut layers = Vec::with_capacity(manifest.layers.len());
        for d in &manifest.layers {
            let compression = match d.media_type.as_str() {
                t if t.ends_with("tar+gzip") || t.ends_with("tar.gzip") => Compression::Gzip,
                t if t.ends_with(".tar") || t.ends_with("layer.v1.tar") => Compression::None,
                t => return Err(image_error(format!("unsupported layer type {t}"))),
            };
            if d.size > MAX_LAYER {
                return Err(image_error(format!("layer {} is too large", d.digest)));
            }
            layers.push(Layer {
                hex: digest_hex(&d.digest)?.to_string(),
                digest: d.digest.clone(),
                size: d.size,
                compression,
            });
        }

        // Layers already here feed the unpacker from their files; the rest are downloaded.
        let blobs = self.blobs();
        let mut feeds = Vec::with_capacity(layers.len());
        let mut queue = VecDeque::new();
        let mut reused = 0;
        for (i, layer) in layers.iter().enumerate() {
            let feed = Arc::new(Feed::default());
            let path = blobs.join(&layer.hex);
            match open_blob(&path, layer.size) {
                Some(file) => {
                    feed.ready(file, layer.size, path);
                    reused += layer.size;
                }
                None => queue.push_back(i),
            }
            feeds.push(feed);
        }
        let work = Arc::new(Work {
            session,
            layers,
            feeds,
            queue: Mutex::new(queue),
            blobs,
            blob_locks: self.blob_locks.clone(),
        });
        // However the pull ends (cancelled too), an unpacker still waiting stops.
        let _stop = StopFeeds(work.clone());
        let mut unpacking = {
            let work = work.clone();
            let rootfs = rootfs.clone();
            tokio::task::spawn_blocking(move || unpack_all(&work.layers, &work.feeds, &rootfs))
        };
        let mut workers = JoinSet::new();
        let to_fetch = work.queue.lock().unwrap_or_else(|e| e.into_inner()).len();
        for _ in 0..IN_FLIGHT.min(to_fetch) {
            workers.spawn(work.clone().download_some());
        }
        let mut fetched = 0;
        let mut downloaded_ms = 0;
        // Both sides run until both are done; a failure on either stops the other.
        let failed = loop {
            tokio::select! {
                joined = workers.join_next(), if !workers.is_empty() => match joined {
                    Some(Ok(Ok(n))) => {
                        fetched += n;
                        downloaded_ms = started.elapsed().as_millis() as u64;
                    }
                    Some(Ok(Err(e))) => break e,
                    Some(Err(e)) => break image_error(format!("downloading a layer: {e}")),
                    None => {}
                },
                unpacked = &mut unpacking => {
                    let unpacked = unpacked
                        .map_err(|e| image_error(format!("unpacking: {e}")))
                        .and_then(|r| r);
                    if let Err(e) = unpacked {
                        workers.abort_all();
                        return Err(e);
                    }
                    // Every layer was read whole and matched: the downloads are finishing.
                    while let Some(joined) = workers.join_next().await {
                        match joined {
                            Ok(Ok(n)) => fetched += n,
                            Ok(Err(e)) => return Err(e),
                            Err(e) => return Err(image_error(format!("downloading a layer: {e}"))),
                        }
                        downloaded_ms = started.elapsed().as_millis() as u64;
                    }
                    let json = serde_json::to_vec(&config.config)
                        .map_err(|e| image_error(e.to_string()))?;
                    tokio::fs::write(staging.join("config.json"), json)
                        .await
                        .map_err(io)?;
                    return Ok(Fetched {
                        layers: work.layers.len(),
                        fetched,
                        reused,
                        downloaded_ms,
                        layer_digests: work.layers.iter().map(|l| l.hex.clone()).collect(),
                    });
                }
            }
        };
        // A download failed: the unpacker stops at the next byte it waits for.
        for feed in &work.feeds {
            feed.fail(&failed.message);
        }
        workers.abort_all();
        let _ = unpacking.await;
        Err(failed)
    }
}

/// Where one pull talks to its registry; the anonymous token it got is shared by its downloads.
struct Session {
    client: reqwest::Client,
    /// `<scheme>://<endpoint>/v2/<repository>`.
    base: String,
    /// `<registry>/<repository>`, for messages.
    name: String,
    token: Arc<Mutex<Option<String>>>,
}

impl Session {
    /// GETs `<base>/<kind>/<digest>`, fetching an anonymous token when the registry asks.
    async fn get(&self, kind: &str, digest: &str) -> Result<reqwest::Response, RuntimeError> {
        let url = format!("{}/{kind}/{digest}", self.base);
        let mut asked = false;
        loop {
            let token = self.token.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let mut request = self.client.get(&url).header("accept", ACCEPT);
            if let Some(t) = &token {
                request = request.bearer_auth(t);
            }
            let response = request.send().await.map_err(http_error)?;
            if response.status() == reqwest::StatusCode::UNAUTHORIZED && !asked {
                let challenge = response
                    .headers()
                    .get("www-authenticate")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                let fresh = self.anonymous_token(&challenge).await?;
                *self.token.lock().unwrap_or_else(|e| e.into_inner()) = Some(fresh);
                asked = true;
                continue;
            }
            if response.status() == reqwest::StatusCode::UNAUTHORIZED {
                return Err(image_error("the registry refused an anonymous pull"));
            }
            if !response.status().is_success() {
                return Err(image_error(format!(
                    "{} {kind} {digest}: {}",
                    self.name,
                    response.status()
                )));
            }
            return Ok(response);
        }
    }

    async fn anonymous_token(&self, challenge: &str) -> Result<String, RuntimeError> {
        let params = challenge
            .strip_prefix("Bearer ")
            .map(parse_challenge)
            .ok_or_else(|| image_error("the registry wants credentials"))?;
        let realm = params
            .get("realm")
            .ok_or_else(|| image_error("the registry's challenge has no realm"))?;
        let mut url = reqwest::Url::parse(realm).map_err(|e| image_error(e.to_string()))?;
        if url.scheme() != "https" {
            return Err(image_error("the registry's token realm isn't https"));
        }
        for key in ["service", "scope"] {
            if let Some(value) = params.get(key) {
                url.query_pairs_mut().append_pair(key, value);
            }
        }
        let response = self.client.get(url).send().await.map_err(http_error)?;
        if !response.status().is_success() {
            return Err(image_error(format!("token: {}", response.status())));
        }
        #[derive(Deserialize)]
        struct Token {
            token: Option<String>,
            access_token: Option<String>,
        }
        let body = read_bounded(response, MAX_DOCUMENT).await?;
        let t: Token = serde_json::from_slice(&body).map_err(|e| image_error(e.to_string()))?;
        t.token
            .or(t.access_token)
            .ok_or_else(|| image_error("the registry gave no token"))
    }

    async fn document<T: for<'de> Deserialize<'de>>(
        &self,
        digest: &str,
    ) -> Result<T, RuntimeError> {
        let response = self.get("manifests", digest).await?;
        let body = read_bounded(response, MAX_DOCUMENT).await?;
        verify(&body, digest)?;
        serde_json::from_slice(&body).map_err(|e| image_error(format!("the manifest: {e}")))
    }

    async fn small_blob(&self, d: &Descriptor) -> Result<Vec<u8>, RuntimeError> {
        if d.size > MAX_DOCUMENT as u64 {
            return Err(image_error("the image config is too large"));
        }
        let response = self.get("blobs", &d.digest).await?;
        let body = read_bounded(response, MAX_DOCUMENT).await?;
        verify(&body, &d.digest)?;
        Ok(body)
    }
}

#[derive(Clone, Copy)]
enum Compression {
    None,
    Gzip,
}

struct Layer {
    digest: String,
    hex: String,
    size: u64,
    compression: Compression,
}

/// One pull's layers, their feeds, and the layers left to download (in the manifest's order).
struct Work {
    session: Arc<Session>,
    layers: Vec<Layer>,
    feeds: Vec<Arc<Feed>>,
    queue: Mutex<VecDeque<usize>>,
    blobs: PathBuf,
    blob_locks: Locks,
}

impl Work {
    /// Downloads layers off the queue until it's empty. Answers the bytes downloaded.
    async fn download_some(self: Arc<Self>) -> Result<u64, RuntimeError> {
        let mut fetched = 0;
        loop {
            let next = self
                .queue
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front();
            let Some(i) = next else {
                return Ok(fetched);
            };
            fetched += self.download(i).await?;
        }
    }

    /// Streams layer `i` into a file of its own as its feed, hashing as it goes and never past
    /// its declared size, then keeps it under its digest once it matches.
    async fn download(&self, i: usize) -> Result<u64, RuntimeError> {
        let (layer, feed) = (&self.layers[i], &self.feeds[i]);
        let mut writer = FeedWriter::new(feed.clone());
        let lock = lock_of(&self.blob_locks, &layer.hex);
        let _guard = lock.lock().await;
        let blob = self.blobs.join(&layer.hex);
        // Another pull kept it meanwhile.
        if let Some(file) = open_blob(&blob, layer.size) {
            writer.ready(file, layer.size, blob);
            return Ok(0);
        }
        let part = self
            .blobs
            .join(format!("{}.{}.part", layer.hex, fastrand::u64(..)));
        let mut leftover = Leftover(Some(part.clone()));
        let result = async {
            let io = |e: std::io::Error| image_error(format!("writing a layer: {e}"));
            let file = Arc::new(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(&part)
                    .map_err(io)?,
            );
            writer.start(file.clone());
            let mut response = self.session.get("blobs", &layer.digest).await?;
            let mut hash = Sha256::new();
            let mut written = 0u64;
            let mut buf = Vec::with_capacity(WRITE_BUF);
            loop {
                let chunk = response.chunk().await.map_err(http_error)?;
                if let Some(chunk) = &chunk {
                    if written + (buf.len() + chunk.len()) as u64 > layer.size {
                        return Err(image_error(format!(
                            "layer {} is larger than declared",
                            layer.digest
                        )));
                    }
                    hash.update(chunk);
                    buf.extend_from_slice(chunk);
                }
                if buf.len() >= WRITE_BUF || (chunk.is_none() && !buf.is_empty()) {
                    let data = std::mem::take(&mut buf);
                    let (f, at) = (file.clone(), written);
                    let data = tokio::task::spawn_blocking(move || {
                        f.write_all_at(&data, at).map(|()| data)
                    })
                    .await
                    .map_err(|e| image_error(format!("writing a layer: {e}")))?
                    .map_err(io)?;
                    written += data.len() as u64;
                    buf = data;
                    buf.clear();
                    writer.wrote(written);
                }
                if chunk.is_none() {
                    break;
                }
            }
            if written != layer.size || hex::encode(hash.finalize()) != layer.hex {
                return Err(image_error(format!(
                    "layer {} doesn't match its digest",
                    layer.digest
                )));
            }
            tokio::fs::rename(&part, &blob).await.map_err(io)?;
            leftover.0 = None;
            Ok(written)
        }
        .await;
        match result {
            Ok(n) => {
                writer.finish();
                Ok(n)
            }
            Err(e) => {
                writer.fail(&e.message);
                Err(e)
            }
        }
    }
}

/// A staging tree or partial layer, removed if what makes it stops before keeping it.
struct Leftover(Option<PathBuf>);

impl Drop for Leftover {
    fn drop(&mut self) {
        let Some(path) = self.0.take() else {
            return;
        };
        if !path.is_dir() {
            let _ = std::fs::remove_file(&path);
            return;
        }
        // A staging tree can be large: off the async threads when there are some.
        let remove = move || {
            let _ = std::fs::remove_dir_all(&path);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => drop(handle.spawn_blocking(remove)),
            Err(_) => remove(),
        }
    }
}

/// Fails every feed not yet whole, so an unpacker never waits on a pull that stopped.
struct StopFeeds(Arc<Work>);

impl Drop for StopFeeds {
    fn drop(&mut self) {
        for feed in &self.0.feeds {
            feed.fail("the pull stopped");
        }
    }
}

/// A layer's bytes as they arrive: a file that grows while it downloads (or one already whole),
/// read by the unpacker as far as it's written.
#[derive(Default)]
struct Feed {
    state: Mutex<FeedState>,
    changed: Condvar,
}

#[derive(Default)]
struct FeedState {
    file: Option<Arc<File>>,
    /// Bytes in the file so far.
    len: u64,
    /// All of them: a download that matched its digest, or a kept layer.
    done: bool,
    failed: Option<String>,
    /// A kept layer: checked against its digest as it's read, and dropped if it doesn't
    /// match. (A download is checked as it's written.)
    kept: Option<PathBuf>,
}

impl Feed {
    fn update(&self, f: impl FnOnce(&mut FeedState)) {
        f(&mut self.state.lock().unwrap_or_else(|e| e.into_inner()));
        self.changed.notify_all();
    }

    /// A layer kept here, whole.
    fn ready(&self, file: File, len: u64, path: PathBuf) {
        self.update(|s| {
            s.file = Some(Arc::new(file));
            s.len = len;
            s.done = true;
            s.kept = Some(path);
        });
    }

    fn fail(&self, why: &str) {
        self.update(|s| {
            if !s.done {
                s.failed.get_or_insert_with(|| why.to_string());
            }
        });
    }
}

/// A download's side of a feed. Dropped before it finished (a cancelled pull), the feed fails,
/// so the unpacker never waits for bytes that won't come.
struct FeedWriter {
    feed: Arc<Feed>,
    finished: bool,
}

impl FeedWriter {
    fn new(feed: Arc<Feed>) -> FeedWriter {
        FeedWriter {
            feed,
            finished: false,
        }
    }

    fn ready(&mut self, file: File, len: u64, path: PathBuf) {
        self.feed.ready(file, len, path);
        self.finished = true;
    }

    fn start(&self, file: Arc<File>) {
        self.feed.update(|s| s.file = Some(file));
    }

    fn wrote(&self, len: u64) {
        self.feed.update(|s| s.len = len);
    }

    fn finish(&mut self) {
        self.feed.update(|s| s.done = true);
        self.finished = true;
    }

    fn fail(&mut self, why: &str) {
        self.feed.fail(why);
        self.finished = true;
    }
}

impl Drop for FeedWriter {
    fn drop(&mut self) {
        if !self.finished {
            self.feed.fail("the layer's download stopped");
        }
    }
}

/// The unpacker's side of a feed: blocks until bytes are written, ends where the layer does.
struct FeedReader {
    feed: Arc<Feed>,
    pos: u64,
    /// Hashing a kept layer as it's read.
    hash: Option<Sha256>,
}

impl FeedReader {
    fn new(feed: Arc<Feed>) -> FeedReader {
        FeedReader {
            feed,
            pos: 0,
            hash: None,
        }
    }

    /// Reads the rest (what follows the archive's end), then checks the layer is whole and, if
    /// it was kept here, that it still matches its digest (one that doesn't is dropped).
    fn finish(&mut self, layer: &Layer) -> Result<(), RuntimeError> {
        io::copy(self, &mut io::sink())
            .map_err(|e| image_error(format!("layer {}: {e}", layer.digest)))?;
        if self.pos != layer.size {
            return Err(image_error(format!(
                "layer {} is {} bytes, not {}",
                layer.digest, self.pos, layer.size
            )));
        }
        if let Some(hash) = self.hash.take()
            && hex::encode(hash.finalize()) != layer.hex
        {
            let kept = self
                .feed
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .kept
                .clone();
            if let Some(path) = kept {
                let _ = std::fs::remove_file(path);
            }
            return Err(image_error(format!(
                "the kept layer {} no longer matches its digest; it's dropped",
                layer.digest
            )));
        }
        Ok(())
    }
}

impl Read for FeedReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut s = self.feed.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(why) = &s.failed {
                return Err(io::Error::other(why.clone()));
            }
            if s.len > self.pos
                && let Some(file) = s.file.clone()
            {
                if self.pos == 0 && s.kept.is_some() {
                    self.hash = Some(Sha256::new());
                }
                let n = (s.len - self.pos).min(buf.len() as u64) as usize;
                drop(s);
                let read = file.read_at(&mut buf[..n], self.pos)?;
                if read == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                if let Some(hash) = &mut self.hash {
                    hash.update(&buf[..read]);
                }
                self.pos += read as u64;
                return Ok(read);
            }
            if s.done {
                return Ok(0);
            }
            s = self.feed.changed.wait(s).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Unpacks every layer onto `rootfs` in order, each as its bytes arrive.
fn unpack_all(layers: &[Layer], feeds: &[Arc<Feed>], rootfs: &Path) -> Result<(), RuntimeError> {
    let mut used = Used::default();
    for (layer, feed) in layers.iter().zip(feeds) {
        let mut reader = FeedReader::new(feed.clone());
        {
            let buffered = BufReader::with_capacity(256 << 10, &mut reader);
            let stream: Box<dyn Read> = match layer.compression {
                Compression::None => Box::new(buffered),
                Compression::Gzip => Box::new(flate2::read::GzDecoder::new(buffered)),
            };
            unpack::unpack_layer(stream, rootfs, LIMITS, &mut used)
                .map_err(|e| image_error(format!("layer {}: {e}", layer.digest)))?;
        }
        reader.finish(layer)?;
    }
    Ok(())
}

/// A kept layer, if it's whole (its size: it was checked against its digest before it was kept,
/// and is checked again as it's read).
fn open_blob(path: &Path, size: u64) -> Option<File> {
    let file = File::open(path).ok()?;
    (file.metadata().ok()?.len() == size).then_some(file)
}

fn cached(dir: &Path) -> Option<Pulled> {
    let config = std::fs::read(dir.join("config.json")).ok()?;
    let rootfs = dir.join("rootfs");
    rootfs.is_dir().then_some(())?;
    Some(Pulled {
        rootfs,
        config: serde_json::from_slice(&config).ok()?,
    })
}

/// Marks the image used now (eviction goes least recently used first).
fn touch(dir: &Path) {
    let marked = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("used"))
        .and_then(|f| f.set_modified(SystemTime::now()));
    if let Err(e) = marked {
        warn!(image = %dir.display(), error = %e, "marking an image used");
    }
}

fn last_used(dir: &Path) -> SystemTime {
    std::fs::metadata(dir.join("used"))
        .or_else(|_| std::fs::metadata(dir))
        .and_then(|m| m.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

/// The layers an image is made of (none for images pulled before layers were kept).
fn layers_of(dir: &Path) -> Vec<String> {
    std::fs::read(dir.join("layers.json"))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

/// Staging trees, partial layers and evicted trees a stopped process left.
fn remove_leftovers(dir: &Path) {
    let leftovers = |dir: &Path, suffixes: &[&str]| -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| suffixes.iter().any(|s| n.ends_with(s)))
            })
            .collect()
    };
    for path in leftovers(dir, &[".tmp", ".trash"]) {
        let _ = std::fs::remove_dir_all(path);
    }
    for path in leftovers(&dir.join("blobs"), &[".part"]) {
        let _ = std::fs::remove_file(path);
    }
}

/// [`Registry::evict`]'s choice, made while no pull runs: each image to evict is renamed out of
/// the way (removed later, outside the lock), and every layer no remaining image is made of is
/// removed. Answers the renamed trees.
fn choose_and_trash(
    dir: &Path,
    keep: &HashSet<String>,
    keep_cold: usize,
    pressed: bool,
) -> Vec<PathBuf> {
    let now = SystemTime::now();
    let mut needed: HashSet<String> = HashSet::new();
    let mut cold = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !is_hex64(&name) {
            continue;
        }
        let path = entry.path();
        let used = last_used(&path);
        let recent = now.duration_since(used).is_ok_and(|d| d < RECENT);
        if recent || keep.contains(&format!("sha256:{name}")) {
            needed.extend(layers_of(&path));
        } else {
            cold.push((used, name, path));
        }
    }
    cold.sort_by_key(|c| std::cmp::Reverse(c.0));
    let spare = if pressed { 0 } else { keep_cold };
    let mut trash = Vec::new();
    for (i, (_, name, path)) in cold.into_iter().enumerate() {
        if i < spare {
            needed.extend(layers_of(&path));
            continue;
        }
        let out = dir.join(format!("{name}.{}.trash", fastrand::u64(..)));
        match std::fs::rename(&path, &out) {
            Ok(()) => {
                info!(image = %format!("sha256:{name}"), "evicted an image no machine here uses");
                trash.push(out);
            }
            Err(e) => {
                warn!(image = %name, error = %e, "evicting an image");
                needed.extend(layers_of(&path));
            }
        }
    }
    for entry in std::fs::read_dir(dir.join("blobs"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let name = entry.file_name().to_string_lossy().into_owned();
        // No pull runs: a partial layer is a stopped one's.
        if name.ends_with(".part") || (is_hex64(&name) && !needed.contains(&name)) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    trash
}

/// `realm="…",service="…",scope="…"`.
fn parse_challenge(params: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let mut rest = params.trim();
    while let Some((key, after)) = rest.split_once('=') {
        let key = key
            .trim()
            .trim_start_matches(',')
            .trim()
            .to_ascii_lowercase();
        let (value, next) = match after.strip_prefix('"') {
            Some(quoted) => match quoted.split_once('"') {
                Some((v, next)) => (v, next),
                None => (quoted, ""),
            },
            None => after.split_once(',').unwrap_or((after, "")),
        };
        out.insert(key, value.to_string());
        rest = next.trim_start_matches(',').trim();
    }
    out
}

async fn read_bounded(
    mut response: reqwest::Response,
    max: usize,
) -> Result<Vec<u8>, RuntimeError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(http_error)? {
        if body.len() + chunk.len() > max {
            return Err(image_error("a registry response is too large"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn http_error(e: reqwest::Error) -> RuntimeError {
    image_error(format!("registry: {e}"))
}

#[cfg(test)]
mod tests;

//! Pulls OCI images pinned by digest (anonymously, v1) into a content-addressed rootfs cache:
//! `<data>/images/<digest hex>/{rootfs,config.json}`. Every manifest and blob is checked
//! against its digest; layers unpack through [`super::unpack`].

use std::collections::HashMap;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use machined_proto::ErrorCode;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tracing::info;

use super::unpack::{self, Limits, Used};
use super::{ImageConfig, Reference};
use crate::runtime::RuntimeError;

const MAX_DOCUMENT: usize = 4 << 20;
const MAX_LAYER: u64 = 8 << 30;
const LIMITS: Limits = Limits {
    max_bytes: 20 << 30,
    max_entries: 2_000_000,
};
const ACCEPT: &str = "application/vnd.oci.image.index.v1+json, \
    application/vnd.oci.image.manifest.v1+json, \
    application/vnd.docker.distribution.manifest.list.v2+json, \
    application/vnd.docker.distribution.manifest.v2+json";

pub struct Pulled {
    pub rootfs: PathBuf,
    pub config: ImageConfig,
}

pub struct Registry {
    client: reqwest::Client,
    dir: PathBuf,
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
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

impl Registry {
    pub fn new(dir: PathBuf) -> anyhow::Result<Registry> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::limited(5))
            .user_agent(concat!("machined/", env!("CARGO_PKG_VERSION")))
            .build()?;
        std::fs::create_dir_all(&dir)?;
        Ok(Registry {
            client,
            dir,
            locks: Mutex::default(),
        })
    }

    /// The image's rootfs and config, pulling it the first time.
    pub async fn pull(&self, image: &str) -> Result<Pulled, RuntimeError> {
        let reference = Reference::parse(image).map_err(image_error)?;
        let hex = digest_hex(&reference.digest)?.to_string();
        let dir = self.dir.join(&hex);
        let lock = {
            let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
            locks.entry(hex.clone()).or_default().clone()
        };
        let _guard = lock.lock().await;
        if let Some(pulled) = cached(&dir) {
            return Ok(pulled);
        }
        info!(image, "pulling");
        let staging = self.dir.join(format!("{hex}.{}.tmp", fastrand::u64(..)));
        if let Err(e) = self.fetch(&reference, &staging).await {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return Err(e);
        }
        let _ = tokio::fs::remove_dir_all(staging.join("blobs")).await;
        tokio::fs::rename(&staging, &dir)
            .await
            .map_err(|e| image_error(format!("storing the image: {e}")))?;
        info!(image, "pulled");
        cached(&dir).ok_or_else(|| image_error("the pulled image is incomplete"))
    }

    async fn fetch(&self, r: &Reference, staging: &Path) -> Result<(), RuntimeError> {
        let io = |e: std::io::Error| image_error(format!("writing the image: {e}"));
        tokio::fs::create_dir_all(staging.join("blobs"))
            .await
            .map_err(io)?;
        let mut token = None;
        let mut manifest: Manifest = self.document(r, &r.digest, &mut token).await?;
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
            manifest = self.document(r, &chosen.digest, &mut token).await?;
        }
        let config = manifest
            .config
            .ok_or_else(|| image_error("the manifest has no config"))?;
        let blob = self.small_blob(r, &config, &mut token).await?;
        let config: ConfigBlob = serde_json::from_slice(&blob)
            .map_err(|e| image_error(format!("the image config: {e}")))?;

        let mut layers = Vec::new();
        for layer in &manifest.layers {
            let compression = match layer.media_type.as_str() {
                t if t.ends_with("tar+gzip") || t.ends_with("tar.gzip") => Compression::Gzip,
                t if t.ends_with(".tar") || t.ends_with("layer.v1.tar") => Compression::None,
                t => return Err(image_error(format!("unsupported layer type {t}"))),
            };
            let path = staging.join("blobs").join(digest_hex(&layer.digest)?);
            self.big_blob(r, layer, &path, &mut token).await?;
            layers.push((path, compression));
        }
        let rootfs = staging.join("rootfs");
        tokio::fs::create_dir_all(&rootfs).await.map_err(io)?;
        tokio::task::spawn_blocking(move || unpack_all(&layers, &rootfs))
            .await
            .map_err(|e| image_error(format!("unpacking: {e}")))??;
        let json = serde_json::to_vec(&config.config).map_err(|e| image_error(e.to_string()))?;
        tokio::fs::write(staging.join("config.json"), json)
            .await
            .map_err(io)?;
        Ok(())
    }

    /// GETs `/v2/<repo>/<kind>/<digest>`, fetching an anonymous token when the registry asks.
    async fn get(
        &self,
        r: &Reference,
        kind: &str,
        digest: &str,
        token: &mut Option<String>,
    ) -> Result<reqwest::Response, RuntimeError> {
        let url = format!(
            "https://{}/v2/{}/{kind}/{digest}",
            r.endpoint(),
            r.repository
        );
        for _ in 0..2 {
            let mut request = self.client.get(&url).header("accept", ACCEPT);
            if let Some(t) = token.as_ref() {
                request = request.bearer_auth(t);
            }
            let response = request.send().await.map_err(http_error)?;
            if response.status() == reqwest::StatusCode::UNAUTHORIZED && token.is_none() {
                let challenge = response
                    .headers()
                    .get("www-authenticate")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                *token = Some(self.anonymous_token(&challenge).await?);
                continue;
            }
            if !response.status().is_success() {
                return Err(image_error(format!(
                    "{}/{} {kind} {digest}: {}",
                    r.registry,
                    r.repository,
                    response.status()
                )));
            }
            return Ok(response);
        }
        Err(image_error("the registry refused an anonymous pull"))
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
        r: &Reference,
        digest: &str,
        token: &mut Option<String>,
    ) -> Result<T, RuntimeError> {
        let response = self.get(r, "manifests", digest, token).await?;
        let body = read_bounded(response, MAX_DOCUMENT).await?;
        verify(&body, digest)?;
        serde_json::from_slice(&body).map_err(|e| image_error(format!("the manifest: {e}")))
    }

    async fn small_blob(
        &self,
        r: &Reference,
        d: &Descriptor,
        token: &mut Option<String>,
    ) -> Result<Vec<u8>, RuntimeError> {
        if d.size > MAX_DOCUMENT as u64 {
            return Err(image_error("the image config is too large"));
        }
        let response = self.get(r, "blobs", &d.digest, token).await?;
        let body = read_bounded(response, MAX_DOCUMENT).await?;
        verify(&body, &d.digest)?;
        Ok(body)
    }

    /// Streams a layer to `path`, hashing as it goes; never more than the descriptor's size.
    async fn big_blob(
        &self,
        r: &Reference,
        d: &Descriptor,
        path: &Path,
        token: &mut Option<String>,
    ) -> Result<(), RuntimeError> {
        if d.size > MAX_LAYER {
            return Err(image_error(format!("layer {} is too large", d.digest)));
        }
        let mut response = self.get(r, "blobs", &d.digest, token).await?;
        let io = |e: std::io::Error| image_error(format!("writing a layer: {e}"));
        let mut file = tokio::fs::File::create(path).await.map_err(io)?;
        let mut hash = Sha256::new();
        let mut written = 0u64;
        while let Some(chunk) = response.chunk().await.map_err(http_error)? {
            written += chunk.len() as u64;
            if written > d.size {
                return Err(image_error(format!(
                    "layer {} is larger than declared",
                    d.digest
                )));
            }
            hash.update(&chunk);
            file.write_all(&chunk).await.map_err(io)?;
        }
        file.sync_all().await.map_err(io)?;
        if written != d.size || hex::encode(hash.finalize()) != digest_hex(&d.digest)? {
            return Err(image_error(format!(
                "layer {} doesn't match its digest",
                d.digest
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Compression {
    None,
    Gzip,
}

fn unpack_all(layers: &[(PathBuf, Compression)], rootfs: &Path) -> Result<(), RuntimeError> {
    let mut used = Used::default();
    for (path, compression) in layers {
        let file = std::fs::File::open(path).map_err(|e| image_error(e.to_string()))?;
        let reader: Box<dyn Read> = match compression {
            Compression::None => Box::new(BufReader::new(file)),
            Compression::Gzip => Box::new(flate2::read::GzDecoder::new(BufReader::new(file))),
        };
        unpack::unpack_layer(reader, rootfs, LIMITS, &mut used)
            .map_err(|e| image_error(e.to_string()))?;
    }
    Ok(())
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

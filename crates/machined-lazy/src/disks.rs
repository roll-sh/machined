//! A machine's volumes (its home, its writable OS layer, its memory checkpoints), as one unit:
//! made new, opened where they were, or adopted from a snapshot in object storage; snapshotted
//! and written back; prefetched.
//!
//! **Write-back** is three steps, so the control plane is the one that decides what's kept:
//! 1. [`Disks::prepare`]: freeze every volume at one instant, seal what changed (deduplicated
//!    against the base, this snapshot, and the host's cache of the account's blobs) into pack
//!    files on the host's disk with the changed index pages and the new root. Writes go on
//!    meanwhile (a frozen chunk is copied aside before it's overwritten).
//! 2. [`Disks::upload`]: each pack is one `PUT`, its SHA-256 signed.
//! 3. [`Disks::settle`], once the control plane recorded the snapshot: the root is the new
//!    base (written to the host's disk first), and chunks not written since become clean.
//!    [`Disks::abandon`] instead if anything failed or the control plane refused it: the chunks
//!    stay dirty, and the next write-back takes them again.
//!
//! A host lost at any step loses nothing the last settled snapshot holds; what it had dirty is
//! what's lost (seconds of writes).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::cache::{Cache, Plain};
use crate::crypto::{BlobId, DomainKey};
use crate::fetch::{Fetcher, Prefetched};
use crate::format::{
    BlobRef, Footer, HotChunk, MAX_PACKS, PACK_MAGIC, PAGE_ENTRIES, PackId, Page, Root, VolumeRoot,
};
use crate::volume::{Ctx, Files, Frozen, HERE_FOR, HERE_MAX, Recorder, Volume};
use crate::{Error, Result};

/// A pack holding chunks is closed past this, and the next one begun (one snapshot may be
/// several packs; only the last holds its root).
pub const PACK_MAX: u64 = 256 << 20;
/// Packs uploaded at once.
const PUT_AT_ONCE: usize = 4;
/// Chunks sealed at once.
const SEAL_AT_ONCE: usize = 8;
/// The largest root or page plaintext.
const META_MAX: usize = 64 << 20;
/// How long a wake's working set is recorded.
pub const HOT_WINDOW: Duration = Duration::from_secs(60);
/// Volumes a wake fetches whole in the background after its working set: the memory checkpoint,
/// which a restore reads all of.
pub const WAKE_FIRST: &[&str] = &["ckpt"];
/// Past this many packs a root reaches, a write-back repacks: the live blobs of the packs
/// holding the least of them are copied into its own pack, so a machine that wrote a little at
/// a time for days doesn't need thousands of packs (each a `GET` on a cold read, and a row
/// garbage collection counts). Down to three quarters of it, at most [`REPACK_MAX`] bytes a
/// round.
pub const PACKS_SOFT: usize = 1024;
pub const REPACK_MAX: u64 = 64 << 20;
/// Blobs fetched at once for a repack.
const REPACK_AT_ONCE: usize = 8;

/// What every machine on a host shares.
pub struct Store {
    pub fetcher: Arc<Fetcher>,
    pub plain: Arc<Plain>,
    /// The chunk size of new volumes.
    pub chunk: u32,
    /// Past this many packs a write-back repacks ([`PACKS_SOFT`]; tests set fewer).
    pub packs_soft: usize,
    /// This boot's id (`volume::boot_id()`).
    pub boot: Arc<str>,
}

impl Store {
    pub fn cache(&self) -> &Arc<Cache> {
        self.fetcher.cache()
    }
}

/// A volume to make: its name and size (a whole number of chunks).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeSpec {
    pub name: String,
    pub size: u64,
}

/// Where a snapshot's root is, and its number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RootAt {
    pub seq: u64,
    pub blob: BlobRef,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RootAtJson {
    seq: u64,
    pack: String,
    offset: u64,
    len: u32,
    id: String,
}

impl From<RootAt> for RootAtJson {
    fn from(r: RootAt) -> Self {
        RootAtJson {
            seq: r.seq,
            pack: r.blob.pack.hex(),
            offset: r.blob.offset,
            len: r.blob.len,
            id: r.blob.id.hex(),
        }
    }
}

impl RootAtJson {
    fn parse(&self) -> Result<RootAt> {
        let bad = || Error::Corrupt("a root's location".into());
        Ok(RootAt {
            seq: self.seq,
            blob: BlobRef {
                pack: PackId::parse(&self.pack).ok_or_else(bad)?,
                offset: self.offset,
                len: self.len,
                id: BlobId(
                    hex::decode(&self.id)
                        .ok()
                        .and_then(|b| b.try_into().ok())
                        .ok_or_else(bad)?,
                ),
            },
        })
    }
}

/// `state.json` in the machine's directory.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Local {
    domain: String,
    generation: u64,
    /// The last snapshot number used (taken, whether or not it was kept).
    seq: u64,
    root: Option<RootAtJson>,
    volumes: Vec<(String, u64, u32)>,
}

/// The current base snapshot, as this host holds it.
struct View {
    generation: u64,
    /// The generation the settled snapshot was taken at.
    root_generation: u64,
    seq: u64,
    at: Option<RootAt>,
    /// Per volume, its pages' blobs.
    pages: Vec<Vec<Option<BlobRef>>>,
    hot: Vec<HotChunk>,
}

/// What one volume's frozen chunks became: the volume, its freeze, and each chunk's blob.
type Settle = (usize, u64, Vec<(u32, Option<BlobRef>)>);

/// One pack file of a prepared snapshot.
#[derive(Clone, Debug)]
pub struct PackFile {
    pub id: PackId,
    pub path: PathBuf,
    pub len: u64,
    pub sha256: [u8; 32],
}

/// A snapshot sealed on the host, not yet settled.
pub struct Prepared {
    pub seq: u64,
    pub generation: u64,
    pub packs: Vec<PackFile>,
    pub root_at: RootAt,
    pub root: Root,
    /// Bytes of new blobs (what object storage gets).
    pub new_bytes: u64,
    /// Chunks the snapshot changed, and how many of them were already stored (deduplicated).
    pub chunks: u64,
    pub deduped: u64,
    /// Bytes of chunks the snapshot holds (not holes).
    pub stored_bytes: u64,
    /// Blobs copied out of sparse packs into this one ([`PACKS_SOFT`]).
    pub repacked: u64,
    /// Blobs new in this snapshot, by where they are: they go in the host's cache once stored.
    fresh: Vec<BlobRef>,
    settles: Vec<Settle>,
    pins: Vec<BlobId>,
    pages: Vec<Vec<Option<BlobRef>>>,
}

impl std::fmt::Debug for Prepared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Prepared")
            .field("seq", &self.seq)
            .field("packs", &self.packs.len())
            .field("new_bytes", &self.new_bytes)
            .field("chunks", &self.chunks)
            .field("deduped", &self.deduped)
            .finish_non_exhaustive()
    }
}

pub struct Disks {
    ctx: Arc<Ctx>,
    store: Arc<Store>,
    dir: PathBuf,
    pub volumes: Vec<Arc<Volume>>,
    view: Mutex<View>,
    local: Mutex<Local>,
    writeback: tokio::sync::Mutex<()>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

impl Disks {
    fn ctx(
        store: &Arc<Store>,
        machine: &str,
        domain: &str,
        key: Arc<DomainKey>,
    ) -> Result<Arc<Ctx>> {
        if !crate::cache::safe_domain(domain) {
            return Err(Error::Invalid(format!("{domain:?} isn't a domain")));
        }
        Ok(Arc::new(Ctx {
            machine: machine.to_string(),
            domain: Arc::from(domain),
            key,
            fetcher: store.fetcher.clone(),
            plain: store.plain.clone(),
            barrier: tokio::sync::RwLock::new(()),
            recorder: Recorder::default(),
            boot: store.boot.clone(),
        }))
    }

    fn save(&self) -> Result<()> {
        let local = self.local.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let bytes = serde_json::to_vec_pretty(&local).map_err(|e| Error::Invalid(e.to_string()))?;
        write_atomic(&self.dir.join("state.json"), &bytes)
    }

    /// Whether `dir` holds a machine's volumes.
    pub fn exists(dir: &Path) -> bool {
        dir.join("state.json").is_file()
    }

    /// New, empty volumes (every chunk a hole), no snapshot yet.
    pub async fn create(
        store: Arc<Store>,
        machine: &str,
        generation: u64,
        domain: &str,
        key: Arc<DomainKey>,
        specs: &[VolumeSpec],
        dir: &Path,
    ) -> Result<Disks> {
        std::fs::create_dir_all(dir)?;
        let chunk = store.chunk;
        let local = Local {
            domain: domain.to_string(),
            generation,
            seq: 0,
            root: None,
            volumes: specs
                .iter()
                .map(|s| (s.name.clone(), s.size, chunk))
                .collect(),
        };
        let view = View {
            generation,
            root_generation: generation,
            seq: 0,
            at: None,
            pages: specs
                .iter()
                .map(|s| vec![None; VolumeRoot::page_count(s.size, chunk)])
                .collect(),
            hot: Vec::new(),
        };
        let disks = Disks::assemble(store, machine, key, dir, local, view, None, true)?;
        disks.save()?;
        Ok(disks)
    }

    /// The volumes in `dir` as this host left them (after a restart).
    pub async fn open(
        store: Arc<Store>,
        machine: &str,
        key: Arc<DomainKey>,
        dir: &Path,
    ) -> Result<Disks> {
        let bytes = std::fs::read(dir.join("state.json"))?;
        let local: Local = serde_json::from_slice(&bytes)
            .map_err(|e| Error::Corrupt(format!("state.json: {e}")))?;
        let ctx = Disks::ctx(&store, machine, &local.domain, key.clone())?;
        let (view, bases) = match &local.root {
            Some(at) => {
                let at = at.parse()?;
                let (root, bases) = load(&ctx, &at).await?;
                if root.volumes.len() != local.volumes.len() {
                    return Err(Error::Corrupt("a root with other volumes".into()));
                }
                let mut view = view_of(&root, Some(at));
                let mut bases = bases;
                // Volumes made larger since that snapshot: holes past its end.
                for (i, (name, size, chunk)) in local.volumes.iter().enumerate() {
                    if root.volumes[i].size > *size || root.volumes[i].chunk != *chunk {
                        return Err(Error::Corrupt(format!("a root with another {name}")));
                    }
                    bases[i].resize((size / u64::from(*chunk)) as usize, None);
                    view.pages[i].resize(VolumeRoot::page_count(*size, *chunk), None);
                }
                (view, Some(bases))
            }
            None => (
                View {
                    generation: local.generation,
                    root_generation: local.generation,
                    seq: 0,
                    at: None,
                    pages: local
                        .volumes
                        .iter()
                        .map(|(_, size, chunk)| vec![None; VolumeRoot::page_count(*size, *chunk)])
                        .collect(),
                    hot: Vec::new(),
                },
                None,
            ),
        };
        Disks::assemble(store, machine, key, dir, local, view, bases, false)
    }

    /// The volumes of snapshot `at` (another host's, or this one's from before an eviction):
    /// nothing is fetched but its root and index pages; chunks come as they're read. Whatever
    /// `dir` held is discarded.
    pub async fn adopt(
        store: Arc<Store>,
        machine: &str,
        generation: u64,
        domain: &str,
        key: Arc<DomainKey>,
        dir: &Path,
        at: RootAt,
    ) -> Result<Disks> {
        Disks::adopt_from(store, machine, machine, generation, domain, key, dir, at).await
    }

    /// [`Disks::adopt`] of a snapshot that's `of` another machine of the domain: `machine` starts
    /// as a copy of it, sharing every chunk until one of them writes, and its own snapshots go on
    /// from there under its own name. The other machine is never touched.
    #[allow(clippy::too_many_arguments)]
    pub async fn adopt_from(
        store: Arc<Store>,
        machine: &str,
        of: &str,
        generation: u64,
        domain: &str,
        key: Arc<DomainKey>,
        dir: &Path,
        at: RootAt,
    ) -> Result<Disks> {
        std::fs::create_dir_all(dir)?;
        let ctx = Disks::ctx(&store, machine, domain, key.clone())?;
        let (root, bases) = load(&ctx, &at).await?;
        if root.machine != of {
            return Err(Error::Corrupt(format!(
                "snapshot {} is {}'s, not {of}'s",
                at.seq, root.machine
            )));
        }
        let local = Local {
            domain: domain.to_string(),
            generation,
            seq: at.seq.max(root.seq),
            root: Some(at.into()),
            volumes: root
                .volumes
                .iter()
                .map(|v| (v.name.clone(), v.size, v.chunk))
                .collect(),
        };
        let mut view = view_of(&root, Some(at));
        view.generation = generation;
        let disks = Disks::assemble(store, machine, key, dir, local, view, Some(bases), true)?;
        disks.save()?;
        Ok(disks)
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble(
        store: Arc<Store>,
        machine: &str,
        key: Arc<DomainKey>,
        dir: &Path,
        local: Local,
        view: View,
        bases: Option<Vec<Vec<Option<BlobRef>>>>,
        fresh: bool,
    ) -> Result<Disks> {
        let ctx = Disks::ctx(&store, machine, &local.domain, key)?;
        let mut volumes = Vec::new();
        for (i, (name, size, chunk)) in local.volumes.iter().enumerate() {
            let n = (size / u64::from(*chunk)) as usize;
            let base = bases
                .as_ref()
                .map(|b| b[i].clone())
                .unwrap_or_else(|| vec![None; n]);
            let files = Files::in_dir(dir, name);
            volumes.push(Arc::new(Volume::open(
                ctx.clone(),
                i as u8,
                name,
                *size,
                *chunk,
                base,
                &files,
                fresh,
            )?));
        }
        Ok(Disks {
            ctx,
            store,
            dir: dir.to_path_buf(),
            volumes,
            view: Mutex::new(view),
            local: Mutex::new(local),
            writeback: tokio::sync::Mutex::new(()),
        })
    }

    pub fn machine(&self) -> &str {
        &self.ctx.machine
    }

    pub fn domain(&self) -> &str {
        &self.ctx.domain
    }

    pub fn volume(&self, name: &str) -> Option<&Arc<Volume>> {
        self.volumes.iter().find(|v| v.name == name)
    }

    /// The settled snapshot this host's volumes are over.
    pub fn root_at(&self) -> Option<RootAt> {
        self.view.lock().unwrap_or_else(|e| e.into_inner()).at
    }

    pub fn generation(&self) -> u64 {
        self.view
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generation
    }

    /// Snapshot numbers go on past `seq` (the machine's newest anywhere, as a move's source or
    /// the control plane knows it).
    pub fn seq_at_least(&self, seq: u64) -> Result<()> {
        {
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            if local.seq >= seq {
                return Ok(());
            }
            local.seq = seq;
        }
        self.save()
    }

    /// The last snapshot number used.
    pub fn seq(&self) -> u64 {
        self.local.lock().unwrap_or_else(|e| e.into_inner()).seq
    }

    /// Takes a new generation (a move or restore here): the next snapshot carries it.
    pub fn set_generation(&self, generation: u64) -> Result<()> {
        self.view
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generation = generation;
        self.local
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generation = generation;
        self.save()
    }

    /// Makes volume `name` at least `size` bytes, while it's in use, and says whether it grew.
    /// What serves it still has to be told, and the filesystem on it. The next snapshot carries
    /// the new size; until then a restart here reads it from `state.json`.
    pub async fn grow(&self, name: &str, size: u64) -> Result<bool> {
        let _guard = self.writeback.lock().await;
        let i = self
            .volumes
            .iter()
            .position(|v| v.name == name)
            .ok_or_else(|| Error::Invalid(format!("no volume {name}")))?;
        let v = &self.volumes[i];
        if v.size() >= size {
            return Ok(false);
        }
        v.grow(size)?;
        self.view.lock().unwrap_or_else(|e| e.into_inner()).pages[i]
            .resize(VolumeRoot::page_count(size, v.chunk), None);
        self.local.lock().unwrap_or_else(|e| e.into_inner()).volumes[i].1 = size;
        self.save()?;
        Ok(true)
    }

    /// Whether anything isn't in the settled snapshot yet.
    pub fn dirty(&self) -> bool {
        self.volumes.iter().any(|v| v.dirty_chunks() > 0)
    }

    pub fn dirty_bytes(&self) -> u64 {
        self.volumes
            .iter()
            .map(|v| u64::from(v.dirty_chunks()) * u64::from(v.chunk))
            .sum()
    }

    /// Drops what stayed here after a write-back and wasn't written since
    /// ([`crate::volume::HERE_FOR`]), or all of it (`now`).
    pub async fn drop_here(&self, now: bool) -> Result<()> {
        let longest = if now { Duration::ZERO } else { HERE_FOR };
        for v in &self.volumes {
            v.drop_here(longest, HERE_MAX).await?;
        }
        Ok(())
    }

    /// Starts recording the working set (a wake, a boot).
    pub fn record_hot(&self) {
        self.ctx.recorder.arm(crate::disks::HOT_WINDOW);
    }

    /// Ends the working set's window now (a sleep).
    pub fn finish_hot(&self) {
        self.ctx.recorder.finish();
    }

    /// The snapshot's working set (in the order it was read), then `volumes` whole (every
    /// stored chunk).
    fn blobs_first(&self, volumes: &[&str]) -> Vec<BlobRef> {
        let hot = self
            .view
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .hot
            .clone();
        let mut blobs: Vec<BlobRef> = Vec::new();
        for h in &hot {
            if let Some(v) = self.volumes.get(h.volume as usize) {
                blobs.extend(v.blobs_of([h.chunk]));
            }
        }
        for name in volumes {
            if let Some(v) = self.volume(name) {
                blobs.extend(v.all_blobs());
            }
        }
        blobs
    }

    /// Fetches into the host's cache, in the background lane: the snapshot's working set first
    /// (in the order it was read), then `volumes` whole (every stored chunk). It holds none of the
    /// volumes' files: they can be let go and erased while it goes on.
    pub fn prefetch(&self, volumes: &[&str]) -> impl Future<Output = Prefetched> + Send + 'static {
        let blobs = self.blobs_first(volumes);
        let (domain, machine) = (self.ctx.domain.clone(), self.ctx.machine.clone());
        let store = self.store.clone();
        async move { store.fetcher.prefetch(&domain, &machine, &blobs).await }
    }

    /// How much of what a wake reads first (its working set and [`WAKE_FIRST`]) is in this
    /// host's cache already: (chunks here, chunks). Counted when a snapshot is adopted, it says
    /// whether the wake found its host's cache warm (the host it last rested on) or cold.
    pub fn first_warmth(&self) -> (u64, u64) {
        self.store.cache().holds(&self.ctx.domain, self.first_ids())
    }

    /// The blobs a wake reads first (its working set and [`WAKE_FIRST`]), each once.
    pub fn first_ids(&self) -> Vec<BlobId> {
        let mut seen = std::collections::HashSet::new();
        self.blobs_first(WAKE_FIRST)
            .into_iter()
            .map(|b| b.id)
            .filter(|id| seen.insert(*id))
            .collect()
    }

    /// Whether `key` is the account key these volumes are sealed under.
    pub fn sealed_with(&self, key: &DomainKey) -> bool {
        self.ctx.key.same(key)
    }

    /// Bytes of chunks the snapshot holds (not holes).
    pub fn stored_bytes(&self) -> u64 {
        self.volumes
            .iter()
            .map(|v| v.ids().len() as u64 * u64::from(v.chunk))
            .sum()
    }

    /// Step 1 of a write-back (see the module docs). `None`: nothing changed since the settled
    /// snapshot, at this generation, and it isn't `force`d (a machine coming to rest needs a
    /// snapshot that says so, even with nothing new in it).
    pub async fn prepare(&self, spool: &Path, force: bool) -> Result<Option<Prepared>> {
        let guard = self.writeback.lock().await;
        let result = self.prepare_locked(spool, force).await;
        drop(guard);
        result
    }

    async fn prepare_locked(&self, spool: &Path, force: bool) -> Result<Option<Prepared>> {
        let ctx = &self.ctx;
        // One instant for every volume.
        let members: Vec<Vec<u32>> = {
            let _alone = ctx.barrier.write().await;
            self.volumes.iter().map(|v| v.freeze()).collect()
        };
        let result = self.seal(spool, &members, force).await;
        let ks: Vec<u64> = self.volumes.iter().map(|v| v.thaw().unwrap_or(0)).collect();
        let mut prepared = match result {
            Ok(Some(p)) => p,
            Ok(None) => return Ok(None),
            Err(e) => return Err(e),
        };
        for (vol, k, _) in &mut prepared.settles {
            *k = ks[*vol];
        }
        Ok(Some(prepared))
    }

    async fn seal(
        &self,
        spool: &Path,
        members: &[Vec<u32>],
        force: bool,
    ) -> Result<Option<Prepared>> {
        let ctx = &self.ctx;
        let hot_new = ctx.recorder.take();
        let (generation, old_pages, old_hot, at, root_generation) = {
            let v = self.view.lock().unwrap_or_else(|e| e.into_inner());
            (
                v.generation,
                v.pages.clone(),
                v.hot.clone(),
                v.at,
                v.root_generation,
            )
        };
        // A new generation (a move, a restore) is a new snapshot even with nothing written, so
        // the control plane holds one taken at it.
        if !force
            && members.iter().all(Vec::is_empty)
            && hot_new.is_none()
            && at.is_some()
            && generation == root_generation
        {
            return Ok(None);
        }
        let seq = {
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            local.seq += 1;
            local.seq
        };
        self.save()?;
        std::fs::create_dir_all(spool)?;
        let mut writer = PackWriter::new(spool)?;
        let mut pins: Vec<BlobId> = Vec::new();
        let mut fresh: Vec<BlobRef> = Vec::new();
        let mut in_this: HashMap<BlobId, BlobRef> = HashMap::new();
        let mut settles = Vec::new();
        let mut new_pages = Vec::new();
        let mut chunks = 0u64;
        let mut deduped = 0u64;
        let result: Result<()> = async {
            for (vi, volume) in self.volumes.iter().enumerate() {
                let mut base = volume.base_all();
                let mut became = Vec::with_capacity(members[vi].len());
                let key = ctx.key.clone();
                let reads = futures_util::stream::iter(members[vi].iter().copied())
                    .map(|c| {
                        let volume = volume.clone();
                        let key = key.clone();
                        async move {
                            let frozen = volume.frozen(c).await?;
                            let sealed = match frozen {
                                Frozen::Hole => None,
                                Frozen::Data(d) => Some(
                                    tokio::task::spawn_blocking(move || {
                                        let id = key.id(&d);
                                        (id, d)
                                    })
                                    .await
                                    .map_err(|_| Error::Closed)?,
                                ),
                            };
                            Ok::<_, Error>((c, sealed))
                        }
                    })
                    .buffered(SEAL_AT_ONCE);
                futures_util::pin_mut!(reads);
                while let Some(next) = reads.next().await {
                    let (c, content) = next?;
                    chunks += 1;
                    let blob = match content {
                        None => None,
                        Some((id, plain)) => {
                            if let Some(b) = base[c as usize].filter(|b| b.id == id) {
                                deduped += 1;
                                Some(b)
                            } else if let Some(b) = in_this.get(&id) {
                                deduped += 1;
                                Some(*b)
                            } else if let Some(b) = self.store.cache().pin(&ctx.domain, &id) {
                                pins.push(id);
                                deduped += 1;
                                Some(b)
                            } else {
                                let key = key.clone();
                                let sealed =
                                    tokio::task::spawn_blocking(move || key.seal_as(id, &plain))
                                        .await
                                        .map_err(|_| Error::Closed)?;
                                let b = writer.append(id, &sealed, true)?;
                                in_this.insert(id, b);
                                fresh.push(b);
                                Some(b)
                            }
                        }
                    };
                    base[c as usize] = blob;
                    became.push((c, blob));
                }
                // The index pages that changed.
                let mut pages = old_pages[vi].clone();
                let touched: BTreeSet<usize> = became
                    .iter()
                    .map(|(c, _)| *c as usize / PAGE_ENTRIES)
                    .collect();
                for p in touched {
                    pages[p] = put_page(
                        &ctx.key,
                        &base,
                        p,
                        pages[p],
                        &HashSet::new(),
                        &mut writer,
                        &mut in_this,
                        &mut fresh,
                    )?;
                }
                settles.push((vi, 0, became));
                new_pages.push((pages, base));
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            writer.discard();
            for id in &pins {
                self.store.cache().unpin(&ctx.domain, id);
            }
            return Err(e);
        }
        let repacked = match self
            .repack(
                &mut new_pages,
                &mut settles,
                &mut writer,
                &mut in_this,
                &mut fresh,
            )
            .await
        {
            Ok(n) => n,
            Err(e) => {
                writer.discard();
                for id in &pins {
                    self.store.cache().unpin(&ctx.domain, id);
                }
                return Err(e);
            }
        };
        let mut packs = BTreeSet::new();
        let mut volumes = Vec::new();
        let mut pages_only = Vec::new();
        let mut stored_bytes = 0u64;
        for (vi, (pages, base)) in new_pages.into_iter().enumerate() {
            let v = &self.volumes[vi];
            stored_bytes += base.iter().flatten().count() as u64 * u64::from(v.chunk);
            packs.extend(base.iter().flatten().map(|b| b.pack));
            packs.extend(pages.iter().flatten().map(|b| b.pack));
            volumes.push(VolumeRoot {
                name: v.name.clone(),
                size: v.size(),
                chunk: v.chunk,
                pages: pages.clone(),
            });
            pages_only.push(pages);
        }
        packs.insert(writer.current_id());
        if packs.len() > MAX_PACKS {
            // Never a root nothing could read back: its chunks stay dirty, and the next round
            // repacks further.
            writer.discard();
            for id in &pins {
                self.store.cache().unpin(&ctx.domain, id);
            }
            return Err(Error::Invalid(format!(
                "a snapshot would reach {} packs (at most {MAX_PACKS})",
                packs.len()
            )));
        }
        let root = Root {
            machine: ctx.machine.clone(),
            generation,
            seq,
            created_ms: now_ms(),
            volumes,
            hot: hot_new.unwrap_or(old_hot),
            packs,
        };
        // Packs that ended up holding nothing new aren't referenced; the last always is.
        let plain = root.encode();
        if plain.len() > META_MAX {
            writer.discard();
            return Err(Error::Invalid("a root too large to store".into()));
        }
        let id = ctx.key.id(&plain);
        let sealed = ctx.key.seal_as(id, &plain);
        let (packs_done, root_blob) = writer.finish(id, &sealed)?;
        let new_bytes = packs_done.iter().map(|p| p.len).sum();
        Ok(Some(Prepared {
            seq,
            generation,
            packs: packs_done,
            root_at: RootAt {
                seq,
                blob: root_blob,
            },
            root,
            new_bytes,
            chunks,
            deduped,
            stored_bytes,
            repacked,
            fresh,
            settles,
            pins,
            pages: pages_only,
        }))
    }

    /// Past [`PACKS_SOFT`] packs, copies the live blobs of the packs holding the least of them
    /// into this write-back's pack (sealed bytes as they are: a blob's ciphertext is a function
    /// of its plaintext), then points the chunks, their pages and their settles at the copies.
    /// A blob that can't be fetched stays where it is. Returns the blobs copied.
    async fn repack(
        &self,
        volumes: &mut [(PageRefs, PageRefs)],
        settles: &mut [Settle],
        writer: &mut PackWriter,
        in_this: &mut HashMap<BlobId, BlobRef>,
        fresh: &mut Vec<BlobRef>,
    ) -> Result<u64> {
        let ours = writer.ids();
        let mut live: HashMap<PackId, u64> = HashMap::new();
        for (pages, base) in volumes.iter() {
            for b in base.iter().chain(pages.iter()).flatten() {
                if !ours.contains(&b.pack) {
                    *live.entry(b.pack).or_default() += u64::from(b.len);
                }
            }
        }
        let soft = self.store.packs_soft.max(4);
        if live.len() + ours.len() <= soft {
            return Ok(0);
        }
        let mut sparse: Vec<(u64, PackId)> = live.into_iter().map(|(p, b)| (b, p)).collect();
        sparse.sort_unstable();
        let excess = sparse.len() + ours.len() - soft * 3 / 4;
        let mut leaving = HashSet::new();
        let mut bytes = 0u64;
        for (b, p) in sparse {
            if leaving.len() >= excess || (bytes + b > REPACK_MAX && !leaving.is_empty()) {
                break;
            }
            bytes += b;
            leaving.insert(p);
        }
        // Each blob once, however many chunks name it.
        let mut wanted: Vec<BlobRef> = Vec::new();
        let mut seen = HashSet::new();
        for (_, base) in volumes.iter() {
            for b in base.iter().flatten() {
                if leaving.contains(&b.pack) && !in_this.contains_key(&b.id) && seen.insert(b.id) {
                    wanted.push(*b);
                }
            }
        }
        let (domain, machine) = (self.ctx.domain.clone(), self.ctx.machine.clone());
        let fetcher = self.store.fetcher.clone();
        let fetched = futures_util::stream::iter(wanted)
            .map(|b| {
                let (fetcher, domain, machine) = (fetcher.clone(), domain.clone(), machine.clone());
                async move { (b, fetcher.demand(&domain, &machine, &b).await) }
            })
            .buffered(REPACK_AT_ONCE);
        futures_util::pin_mut!(fetched);
        let mut copied = 0u64;
        let mut stuck = HashSet::new();
        while let Some((b, sealed)) = fetched.next().await {
            match sealed {
                Ok(sealed) if sealed.len() == b.len as usize => {
                    let nb = writer.append(b.id, &sealed, true)?;
                    in_this.insert(b.id, nb);
                    fresh.push(nb);
                    copied += 1;
                }
                Ok(_) => {
                    stuck.insert(b.pack);
                }
                Err(e) => {
                    tracing::warn!(machine = %self.ctx.machine, pack = %b.pack.hex(), error = %e, "repacking: a blob stays where it is");
                    stuck.insert(b.pack);
                }
            }
        }
        for (vi, (pages, base)) in volumes.iter_mut().enumerate() {
            let mut touched = BTreeSet::new();
            for (c, slot) in base.iter_mut().enumerate() {
                let Some(b) = *slot else { continue };
                if !leaving.contains(&b.pack) {
                    continue;
                }
                if let Some(nb) = in_this.get(&b.id).copied() {
                    *slot = Some(nb);
                    if let Some(s) = settles.iter_mut().find(|s| s.0 == vi) {
                        s.2.push((c as u32, Some(nb)));
                    }
                    touched.insert(c / PAGE_ENTRIES);
                }
            }
            for (p, page) in pages.iter().enumerate() {
                if page.is_some_and(|b| leaving.contains(&b.pack)) {
                    touched.insert(p);
                }
            }
            // A page leaves its pack unless one of its chunks couldn't.
            let moving: HashSet<PackId> = leaving.difference(&stuck).copied().collect();
            for p in touched {
                pages[p] = put_page(
                    &self.ctx.key,
                    base,
                    p,
                    pages[p],
                    &moving,
                    writer,
                    in_this,
                    fresh,
                )?;
            }
        }
        if copied > 0 {
            tracing::debug!(machine = %self.ctx.machine, packs = leaving.len(), blobs = copied, bytes, "repacked");
        }
        Ok(copied)
    }

    /// Step 2: every pack into object storage.
    pub async fn upload(&self, p: &Prepared) -> Result<()> {
        let objects = self.store.fetcher.objects().clone();
        let machine = self.ctx.machine.clone();
        let generation = p.generation;
        let puts = futures_util::stream::iter(p.packs.iter().cloned())
            .map(|f| {
                let objects = objects.clone();
                let machine = machine.clone();
                async move {
                    objects
                        .put(&machine, generation, f.id, &f.path, f.len, f.sha256)
                        .await
                }
            })
            .buffer_unordered(PUT_AT_ONCE);
        futures_util::pin_mut!(puts);
        while let Some(r) = puts.next().await {
            r?;
        }
        Ok(())
    }

    /// Step 3: the control plane holds the snapshot. It becomes the base.
    pub async fn settle(&self, p: Prepared) -> Result<()> {
        let _guard = self.writeback.lock().await;
        {
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            local.root = Some(p.root_at.into());
            local.generation = local.generation.max(p.generation);
        }
        self.save()?;
        // New blobs are in object storage now: the cache keeps them, before their chunks
        // turn clean and their bytes here are dropped.
        let cache = self.store.cache();
        let mut opened: HashMap<PackId, File> = HashMap::new();
        for b in &p.fresh {
            let Some(f) = p.packs.iter().find(|f| f.id == b.pack) else {
                continue;
            };
            let file = match opened.get(&b.pack) {
                Some(file) => file,
                None => {
                    let Ok(file) = File::open(&f.path) else {
                        continue;
                    };
                    opened.entry(b.pack).or_insert(file)
                }
            };
            let mut sealed = vec![0u8; b.len as usize];
            if std::os::unix::fs::FileExt::read_exact_at(file, &mut sealed, b.offset).is_ok() {
                let _ = cache.put(&self.ctx.domain, b, &sealed);
            }
        }
        for (vi, k, blobs) in &p.settles {
            self.volumes[*vi].settle(*k, blobs).await?;
        }
        {
            let mut view = self.view.lock().unwrap_or_else(|e| e.into_inner());
            view.at = Some(p.root_at);
            view.root_generation = p.generation;
            view.seq = p.seq;
            view.pages = p.pages.clone();
            // One made larger since this snapshot was taken stays that.
            for (pages, v) in view.pages.iter_mut().zip(&self.volumes) {
                pages.resize(VolumeRoot::page_count(v.size(), v.chunk), None);
            }
            view.hot = p.root.hot.clone();
        }
        for id in &p.pins {
            cache.unpin(&self.ctx.domain, id);
        }
        for f in &p.packs {
            let _ = std::fs::remove_file(&f.path);
        }
        Ok(())
    }

    /// The snapshot won't be kept: its chunks stay dirty for the next write-back. `gone` names
    /// packs the control plane says are gone (never deduplicate against them again).
    pub fn abandon(&self, p: Prepared, gone: &[PackId]) {
        let cache = self.store.cache();
        for id in &p.pins {
            cache.unpin(&self.ctx.domain, id);
        }
        if !gone.is_empty() {
            cache.forget_packs(&self.ctx.domain, gone);
        }
        for f in &p.packs {
            let _ = std::fs::remove_file(&f.path);
        }
    }

    /// A point in every volume's history: a move's next increment is what's written after it.
    pub fn mark(&self) -> Vec<u64> {
        self.volumes.iter().map(|v| v.mark()).collect()
    }

    /// The marks of the settled snapshot: what isn't clean is newer.
    pub fn base_marks(&self) -> Vec<u64> {
        self.volumes.iter().map(|v| v.base_mark()).collect()
    }

    /// Every chunk written since `marks`, volume by volume: read each with
    /// [`Disks::chunk_now`] (one at a time, so an increment is never whole in memory).
    pub fn changed_since(&self, marks: &[u64]) -> Vec<(u8, u32)> {
        let mut out = Vec::new();
        for (i, v) in self.volumes.iter().enumerate() {
            let k = marks.get(i).copied().unwrap_or(0);
            out.extend(v.changed_since(k).into_iter().map(|c| (i as u8, c)));
        }
        out
    }

    /// Chunk `chunk` of volume `volume` as it is now.
    pub async fn chunk_now(&self, volume: u8, chunk: u32) -> Result<Frozen> {
        self.volumes
            .get(volume as usize)
            .ok_or_else(|| Error::Invalid(format!("no volume {volume}")))?
            .chunk_now(chunk)
            .await
    }

    /// Takes a chunk a move's source sent.
    pub async fn put_chunk(&self, volume: u8, chunk: u32, data: Frozen) -> Result<()> {
        let v = self
            .volumes
            .get(volume as usize)
            .ok_or_else(|| Error::Invalid(format!("no volume {volume}")))?;
        v.put_chunk(chunk, data).await
    }

    /// Makes every write so far survive the host losing power.
    pub async fn flush(&self) -> Result<()> {
        for v in &self.volumes {
            v.flush().await?;
        }
        Ok(())
    }

    /// Erases the machine's local volumes (its directory).
    pub fn erase(dir: &Path) -> Result<()> {
        match std::fs::remove_dir_all(dir) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    }
}

/// Loads a snapshot: its root, then every index page (in parallel, coalesced), then each
/// volume's base by chunk.
/// A volume's index pages (or its chunk table): where each entry's blob is, if it has one.
type PageRefs = Vec<Option<BlobRef>>;

async fn load(ctx: &Arc<Ctx>, at: &RootAt) -> Result<(Root, Vec<Vec<Option<BlobRef>>>)> {
    let sealed = ctx
        .fetcher
        .demand(&ctx.domain, &ctx.machine, &at.blob)
        .await?;
    let plain = ctx.key.open(&at.blob.id, &sealed, META_MAX)?;
    let root = Root::decode(&plain)?;
    let page_refs: Vec<BlobRef> = root
        .volumes
        .iter()
        .flat_map(|v| v.pages.iter().flatten().copied())
        .collect();
    ctx.fetcher
        .prefetch(&ctx.domain, &ctx.machine, &page_refs)
        .await;
    let mut bases = Vec::new();
    for v in &root.volumes {
        let n = (v.size / u64::from(v.chunk)) as usize;
        let mut base = vec![None; n];
        for (p, page) in v.pages.iter().enumerate() {
            let Some(page) = page else { continue };
            let sealed = ctx.fetcher.demand(&ctx.domain, &ctx.machine, page).await?;
            let plain = ctx.key.open(&page.id, &sealed, META_MAX)?;
            let decoded = Page::decode(&plain)?;
            for (i, e) in decoded.entries.into_iter().enumerate() {
                let c = p * PAGE_ENTRIES + i;
                if c < n {
                    base[c] = e;
                } else if e.is_some() {
                    return Err(Error::Corrupt(format!(
                        "volume {}: a chunk past its end",
                        v.name
                    )));
                }
            }
        }
        bases.push(base);
    }
    Ok((root, bases))
}

fn view_of(root: &Root, at: Option<RootAt>) -> View {
    View {
        generation: root.generation,
        root_generation: root.generation,
        seq: root.seq,
        at,
        pages: root.volumes.iter().map(|v| v.pages.clone()).collect(),
        hot: root.hot.clone(),
    }
}

/// Writes blobs into pack files, starting a new one past [`PACK_MAX`].
/// Page `p` of a volume whose chunks are `base`, sealed into `writer` unless `old` already is
/// it (and isn't in a pack that's `leaving`). `None` for a page of holes.
#[allow(clippy::too_many_arguments)]
fn put_page(
    key: &DomainKey,
    base: &[Option<BlobRef>],
    p: usize,
    old: Option<BlobRef>,
    leaving: &HashSet<PackId>,
    writer: &mut PackWriter,
    in_this: &mut HashMap<BlobId, BlobRef>,
    fresh: &mut Vec<BlobRef>,
) -> Result<Option<BlobRef>> {
    let entries: Vec<Option<BlobRef>> = (0..PAGE_ENTRIES)
        .map(|i| base.get(p * PAGE_ENTRIES + i).copied().flatten())
        .collect();
    let page = Page { entries };
    if page.is_empty() {
        return Ok(None);
    }
    let plain = page.encode();
    let id = key.id(&plain);
    if let Some(b) = old
        .filter(|b| b.id == id && !leaving.contains(&b.pack))
        .or_else(|| in_this.get(&id).copied())
    {
        return Ok(Some(b));
    }
    let sealed = key.seal_as(id, &plain);
    let b = writer.append(id, &sealed, false)?;
    in_this.insert(id, b);
    fresh.push(b);
    Ok(Some(b))
}

struct PackWriter {
    dir: PathBuf,
    current: Option<Open>,
    done: Vec<PackFile>,
}

struct Open {
    id: PackId,
    path: PathBuf,
    file: std::io::BufWriter<File>,
    len: u64,
    hash: Sha256,
}

impl PackWriter {
    fn new(dir: &Path) -> Result<PackWriter> {
        let mut w = PackWriter {
            dir: dir.to_path_buf(),
            current: None,
            done: Vec::new(),
        };
        w.begin()?;
        Ok(w)
    }

    fn begin(&mut self) -> Result<()> {
        let id = PackId::random();
        let path = self.dir.join(format!("{}.pack", id.hex()));
        let mut file = std::io::BufWriter::with_capacity(1 << 20, File::create(&path)?);
        file.write_all(PACK_MAGIC)?;
        let mut hash = Sha256::new();
        hash.update(PACK_MAGIC);
        self.current = Some(Open {
            id,
            path,
            file,
            len: PACK_MAGIC.len() as u64,
            hash,
        });
        Ok(())
    }

    /// Every pack this write-back writes.
    fn ids(&self) -> HashSet<PackId> {
        self.done
            .iter()
            .map(|f| f.id)
            .chain(self.current.as_ref().map(|o| o.id))
            .collect()
    }

    fn current_id(&self) -> PackId {
        self.current
            .as_ref()
            .map(|o| o.id)
            .expect("a pack is always open")
    }

    fn close(&mut self) -> Result<()> {
        if let Some(mut o) = self.current.take() {
            // Never synced: a pack a crash loses is packed again, its chunks are still dirty. Most
            // are in object storage and removed before the host writes them to its drives at all.
            o.file.flush()?;
            self.done.push(PackFile {
                id: o.id,
                path: o.path,
                len: o.len,
                sha256: o.hash.finalize().into(),
            });
        }
        Ok(())
    }

    /// Appends a sealed blob. A chunk may start a new pack when this one is full.
    fn append(&mut self, id: BlobId, sealed: &[u8], may_split: bool) -> Result<BlobRef> {
        if may_split
            && self.current.as_ref().is_some_and(|o| {
                o.len + sealed.len() as u64 > PACK_MAX && o.len > PACK_MAGIC.len() as u64
            })
        {
            self.close()?;
            self.begin()?;
        }
        let o = self.current.as_mut().expect("a pack is always open");
        let at = BlobRef {
            pack: o.id,
            offset: o.len,
            len: sealed.len() as u32,
            id,
        };
        o.file.write_all(sealed)?;
        o.hash.update(sealed);
        o.len += sealed.len() as u64;
        Ok(at)
    }

    /// Appends the root and the footer, and closes every pack.
    fn finish(mut self, id: BlobId, sealed: &[u8]) -> Result<(Vec<PackFile>, BlobRef)> {
        let at = self.append(id, sealed, false)?;
        let footer = Footer {
            root_offset: at.offset,
            root_len: at.len,
            root_id: id,
        }
        .encode();
        let o = self.current.as_mut().expect("a pack is always open");
        o.file.write_all(&footer)?;
        o.hash.update(footer);
        o.len += footer.len() as u64;
        self.close()?;
        Ok((std::mem::take(&mut self.done), at))
    }

    fn discard(mut self) {
        if let Some(o) = self.current.take() {
            let _ = std::fs::remove_file(o.path);
        }
        for f in self.done.drain(..) {
            let _ = std::fs::remove_file(f.path);
        }
    }
}

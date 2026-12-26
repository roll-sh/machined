//! Machines' volumes in the chunk store (docs/lazy.md): each volume a [`machined_lazy::volume::Volume`]
//! over the machine's newest snapshot in object storage, with what's written since kept in the
//! machine's directory here, and served where the runtime looks by a [`Mount`] (NBD devices and
//! ext4 on Linux, files in tests).
//!
//! A move's increments are streams of whole chunks (a delta stream, below): the first one names
//! the source's newest settled snapshot, which the target adopts (fetching nothing but its root
//! and index pages), then carries every chunk written since; each later one carries the chunks
//! written since the previous mark. Chunks go over the move's own TLS connection as they are,
//! never through object storage.
//!
//! A delta stream: `RLDELTA1`, a `u32` length and a JSON [`Header`], then records (`u8` tag 1:
//! data, `u8` volume, `u32` chunk, `u32` length, the chunk; tag 2: a hole, `u8` volume, `u32`
//! chunk), then tag 0 and the `u64` count of records. Every length is bounded by the volume's
//! chunk size before anything is allocated.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use machined_lazy::crypto::BlobId;
use machined_lazy::format::{BlobRef, PackId};
use machined_lazy::volume::Frozen;
use machined_lazy::{Disks, RootAt, Store, VolumeSpec};
use machined_proto::{BlobAt, CacheUsage, SnapshotRef, Tier};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{info, warn};

use super::{Adopted, BoxFuture, Reader, Sending, Storage};
use crate::keys::DiskKey;
use crate::runtime::{Machine, Result, RuntimeError};

const MAGIC: &[u8; 8] = b"RLDELTA1";
const HEADER_MAX: u32 = 1 << 20;
const DATA: u8 = 1;
const HOLE: u8 = 2;
const END: u8 = 0;
/// A shared machine's `upper` holds runsc's overlay file (capped at the overlay size) and its
/// metadata.
const UPPER_SLACK: u64 = 256 << 20;
/// What a checkpoint volume holds besides memory: gVisor's state file, CH's config.
const CKPT_SLACK: u64 = 1 << 30;

/// Where the runtime finds a machine's volumes, and the machine's own directory for what's
/// written since its snapshot.
pub trait Mount: Send + Sync + 'static {
    /// The machine's directory, ready to use (made when missing). On a ZFS host it's an
    /// encrypted dataset opened with the machine's key, so what's written stays encrypted at
    /// rest on the host too.
    fn open_dir<'a>(&'a self, id: &'a str, key: &'a DiskKey) -> BoxFuture<'a, Result<PathBuf>>;
    /// Whether the machine has volumes here (its directory may still need its key to open).
    fn has_dir<'a>(&'a self, id: &'a str) -> BoxFuture<'a, bool>;
    /// Erases the machine's directory. Unknown ids succeed.
    fn remove_dir<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>>;
    /// Serves the volumes where the runtime looks. `fresh`: new volumes, formatted first.
    /// Safe to repeat; after a restart it serves the devices the kernel still holds again.
    fn attach<'a>(
        &'a self,
        machine: Machine<'a>,
        disks: Arc<Disks>,
        fresh: bool,
    ) -> BoxFuture<'a, Result<()>>;
    /// The attached volumes may have grown: their devices take the volumes' sizes, and the
    /// filesystems the host has mounted on them grow to fill them. Safe to repeat.
    fn grown<'a>(&'a self, _machine: Machine<'a>, _disks: Arc<Disks>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Takes the volumes from where the runtime looks. Unknown ids succeed.
    fn detach<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>>;
    /// Takes away volumes no one serves any more (a previous machined's, whose key is gone)
    /// without waiting on their I/O: their devices end first. Unknown ids succeed.
    fn abandon<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        self.detach(id)
    }
    /// How full the machine's home is, as the machine sees it, when the mount can tell.
    fn fill<'a>(&'a self, machine: Machine<'a>) -> BoxFuture<'a, Option<u64>>;
    /// What the machines' directories and the cache can use in all.
    fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>>;
    /// Writes out what the host holds in memory for the machine's volumes (its filesystems'
    /// dirty pages, a VM's buffered writes to its devices), so the volumes have everything
    /// written so far: before a snapshot is frozen and before a move's mark.
    fn sync<'a>(&'a self, _id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

/// A machine's volumes while they're held here.
struct Held {
    disks: Arc<Disks>,
    /// Marks taken here (a move's source), oldest first.
    marks: Vec<(String, Vec<u64>)>,
    /// Increments received here (a move's target), oldest first.
    received: Vec<String>,
}

pub struct Lazy<M> {
    pub(super) store: Arc<Store>,
    pub(super) mount: M,
    overlay_bytes: u64,
    held: Mutex<HashMap<String, Held>>,
}

fn internal(message: impl Into<String>) -> RuntimeError {
    RuntimeError::internal(message)
}

fn lazy_err(what: &str) -> impl Fn(machined_lazy::Error) -> RuntimeError + '_ {
    move |e| internal(format!("{what}: {e}"))
}

/// The volumes a machine has: its home (`disk_gb`), its writable OS layer, a VM's swap (its
/// memory), and its memory checkpoints. Each a whole number of chunks; all thin (a chunk never
/// written is a hole, stored nowhere).
pub fn volume_specs(machine: Machine<'_>, overlay_bytes: u64, chunk: u32) -> Vec<VolumeSpec> {
    let spec = machine.spec;
    let memory = spec.size.memory_mb << 20;
    let round = |bytes: u64| bytes.div_ceil(u64::from(chunk)) * u64::from(chunk);
    let mut specs = vec![
        VolumeSpec {
            name: "home".into(),
            size: round(u64::from(spec.size.disk_gb) << 30),
        },
        VolumeSpec {
            name: "upper".into(),
            size: round(match spec.tier {
                Tier::Shared => overlay_bytes + UPPER_SLACK,
                Tier::Vm => overlay_bytes,
            }),
        },
    ];
    if spec.tier == Tier::Vm {
        specs.push(VolumeSpec {
            name: "swap".into(),
            size: round(memory),
        });
    }
    specs.push(VolumeSpec {
        name: "ckpt".into(),
        size: round(2 * memory + CKPT_SLACK),
    });
    specs
}

/// The chunk store's root location as the protocol carries it.
pub fn snapshot_ref(at: &RootAt) -> SnapshotRef {
    SnapshotRef {
        seq: at.seq,
        root: BlobAt {
            pack: at.blob.pack.hex(),
            offset: at.blob.offset,
            len: at.blob.len,
            id: at.blob.id.hex(),
        },
        machine: None,
    }
}

/// A root location from the protocol, checked.
pub fn root_at(r: &SnapshotRef) -> Result<RootAt> {
    let bad = || internal("a snapshot whose root isn't a chunk store location");
    let id: [u8; 32] = hex::decode(&r.root.id)
        .ok()
        .and_then(|b| b.try_into().ok())
        .ok_or_else(bad)?;
    Ok(RootAt {
        seq: r.seq,
        blob: BlobRef {
            pack: PackId::parse(&r.root.pack).ok_or_else(bad)?,
            offset: r.root.offset,
            len: r.root.len,
            id: BlobId(id),
        },
    })
}

#[derive(Serialize, Deserialize)]
struct Header {
    machine: String,
    base: Option<String>,
    snapshot: String,
    /// With no base: the source's newest settled snapshot, which the target adopts first.
    root: Option<SnapshotRef>,
    /// (name, size, chunk) of each volume.
    volumes: Vec<(String, u64, u32)>,
}

impl<M: Mount> Lazy<M> {
    pub fn new(store: Arc<Store>, mount: M, overlay_bytes: u64) -> Lazy<M> {
        Lazy {
            store,
            mount,
            overlay_bytes,
            held: Mutex::default(),
        }
    }

    fn held(&self) -> MutexGuard<'_, HashMap<String, Held>> {
        self.held.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn hold(&self, id: &str, disks: Arc<Disks>) {
        self.held().insert(
            id.to_string(),
            Held {
                disks,
                marks: Vec::new(),
                received: Vec::new(),
            },
        );
    }

    fn require(&self, id: &str) -> Result<Arc<Disks>> {
        self.held()
            .get(id)
            .map(|h| h.disks.clone())
            .ok_or_else(|| internal(format!("{id}'s volumes aren't open here")))
    }

    /// Drops whatever the machine has here, and gives it an empty directory.
    async fn fresh_dir(&self, id: &str, key: &DiskKey) -> Result<PathBuf> {
        self.mount.detach(id).await?;
        self.held().remove(id);
        self.mount.remove_dir(id).await?;
        self.mount.open_dir(id, key).await
    }

    /// The machine's volumes, held: opened from its directory when they aren't yet.
    async fn load(&self, machine: Machine<'_>, key: &DiskKey) -> Result<Arc<Disks>> {
        let id = machine.spec.id.as_str();
        if let Some(d) = self.held().get(id) {
            return Ok(d.disks.clone());
        }
        let dir = self.mount.open_dir(id, key).await?;
        if !Disks::exists(&dir) {
            return Err(internal(format!("{id} has no volumes here")));
        }
        let disks = Disks::open(self.store.clone(), id, key.chunks(), &dir)
            .await
            .map_err(lazy_err("opening the volumes"))?;
        if disks.domain() != key.domain {
            return Err(internal("the volumes are another account's"));
        }
        let disks = Arc::new(disks);
        // A concurrent open may have won: keep the first.
        let mut held = self.held();
        let disks = held
            .entry(id.to_string())
            .or_insert(Held {
                disks,
                marks: Vec::new(),
                received: Vec::new(),
            })
            .disks
            .clone();
        Ok(disks)
    }

    fn take_generation(disks: &Disks, generation: u64) -> Result<()> {
        if disks.generation() < generation {
            disks
                .set_generation(generation)
                .map_err(lazy_err("storing the generation"))?;
        }
        Ok(())
    }

    /// Makes each volume as large as the machine's size asks now (its disk, its checkpoints'
    /// room for its memory), served and mounted ones too. None gets smaller.
    async fn grow_to_size(&self, machine: Machine<'_>, disks: &Disks) -> Result<()> {
        for spec in volume_specs(machine, self.overlay_bytes, self.store.chunk) {
            // One made by an earlier version may lack a volume.
            if disks.volume(&spec.name).is_none() {
                continue;
            }
            if disks
                .grow(&spec.name, spec.size)
                .await
                .map_err(lazy_err("growing a volume"))?
            {
                info!(machine = %machine.spec.id, volume = %spec.name, bytes = spec.size, "a volume grew");
            }
        }
        Ok(())
    }

    /// The delta stream of `id` from `since` (marks per volume), with `root` to adopt first.
    fn stream(disks: Arc<Disks>, header: Header, since: Vec<u64>) -> Result<Sending> {
        let mut head = MAGIC.to_vec();
        let json = serde_json::to_vec(&header).map_err(|e| internal(e.to_string()))?;
        head.extend((json.len() as u32).to_le_bytes());
        head.extend(json);
        let (mut tx, rx) = tokio::io::duplex(4 << 20);
        let writing = tokio::spawn(async move {
            let io = |e: std::io::Error| internal(format!("sending the volumes: {e}"));
            tx.write_all(&head).await.map_err(io)?;
            let mut count = 0u64;
            for (vol, chunk) in disks.changed_since(&since) {
                let data = disks
                    .chunk_now(vol, chunk)
                    .await
                    .map_err(lazy_err("reading a chunk to send"))?;
                match data {
                    Frozen::Hole => {
                        tx.write_u8(HOLE).await.map_err(io)?;
                        tx.write_u8(vol).await.map_err(io)?;
                        tx.write_u32_le(chunk).await.map_err(io)?;
                    }
                    Frozen::Data(d) => {
                        tx.write_u8(DATA).await.map_err(io)?;
                        tx.write_u8(vol).await.map_err(io)?;
                        tx.write_u32_le(chunk).await.map_err(io)?;
                        tx.write_u32_le(d.len() as u32).await.map_err(io)?;
                        tx.write_all(&d).await.map_err(io)?;
                    }
                }
                count += 1;
            }
            tx.write_u8(END).await.map_err(io)?;
            tx.write_u64_le(count).await.map_err(io)?;
            tx.shutdown().await.map_err(io)?;
            Ok(())
        });
        Ok(Sending {
            stream: Box::pin(rx),
            done: Box::pin(async move {
                writing
                    .await
                    .map_err(|_| internal("sending the volumes stopped"))?
            }),
        })
    }

    async fn apply(&self, machine: Machine<'_>, key: &DiskKey, mut rd: Reader) -> Result<()> {
        let id = machine.spec.id.as_str();
        let bad = |what: &str| internal(format!("a malformed delta stream: {what}"));
        let io = |e: std::io::Error| internal(format!("receiving the volumes: {e}"));
        let mut magic = [0u8; 8];
        rd.read_exact(&mut magic).await.map_err(io)?;
        if &magic != MAGIC {
            return Err(bad("not one"));
        }
        let len = rd.read_u32_le().await.map_err(io)?;
        if len > HEADER_MAX {
            return Err(bad("its header is too large"));
        }
        let mut json = vec![0u8; len as usize];
        rd.read_exact(&mut json).await.map_err(io)?;
        let header: Header = serde_json::from_slice(&json).map_err(|_| bad("its header"))?;
        if header.machine != id {
            return Err(internal(format!(
                "a delta stream of {}, not {id}",
                header.machine
            )));
        }
        let disks = match &header.base {
            None => {
                let dir = self.fresh_dir(id, key).await?;
                let disks = match &header.root {
                    Some(r) => Disks::adopt_from(
                        self.store.clone(),
                        id,
                        r.machine.as_deref().unwrap_or(id),
                        machine.spec.generation,
                        &key.domain,
                        key.chunks(),
                        &dir,
                        root_at(r)?,
                    )
                    .await
                    .map_err(lazy_err("adopting the source's snapshot"))?,
                    None => {
                        let mut specs = Vec::new();
                        for (name, size, chunk) in &header.volumes {
                            if *chunk != self.store.chunk {
                                return Err(internal(format!(
                                    "volumes of {chunk}-byte chunks; this host's are {}",
                                    self.store.chunk
                                )));
                            }
                            specs.push(VolumeSpec {
                                name: name.clone(),
                                size: *size,
                            });
                        }
                        Disks::create(
                            self.store.clone(),
                            id,
                            machine.spec.generation,
                            &key.domain,
                            key.chunks(),
                            &specs,
                            &dir,
                        )
                        .await
                        .map_err(lazy_err("making the volumes"))?
                    }
                };
                let disks = Arc::new(disks);
                self.hold(id, disks.clone());
                disks
            }
            Some(base) => {
                let held = self.held();
                let h = held.get(id).ok_or_else(|| {
                    internal(format!("no volumes to apply {base}'s increment on"))
                })?;
                if !h.received.contains(base) && !h.marks.iter().any(|(n, _)| n == base) {
                    return Err(internal(format!("the destination has no snapshot {base}")));
                }
                h.disks.clone()
            }
        };
        // The source's may have grown since the snapshot this began with.
        for (name, size, _) in &header.volumes {
            if disks.volume(name).is_some() {
                disks
                    .grow(name, *size)
                    .await
                    .map_err(lazy_err("growing a volume"))?;
            }
        }
        let shape: Vec<(String, u64, u32)> = disks
            .volumes
            .iter()
            .map(|v| (v.name.clone(), v.size(), v.chunk))
            .collect();
        if shape != header.volumes {
            return Err(internal("the source's volumes aren't shaped like these"));
        }
        let mut count = 0u64;
        loop {
            let tag = rd.read_u8().await.map_err(io)?;
            if tag == END {
                let sent = rd.read_u64_le().await.map_err(io)?;
                if sent != count {
                    return Err(bad("records missing"));
                }
                break;
            }
            let vol = rd.read_u8().await.map_err(io)?;
            let chunk = rd.read_u32_le().await.map_err(io)?;
            let v = disks
                .volumes
                .get(vol as usize)
                .ok_or_else(|| bad("a volume that isn't there"))?;
            if chunk >= v.chunks() {
                return Err(bad("a chunk past its volume's end"));
            }
            let data = match tag {
                HOLE => Frozen::Hole,
                DATA => {
                    let n = rd.read_u32_le().await.map_err(io)?;
                    if n != v.chunk {
                        return Err(bad("a chunk that isn't a chunk's size"));
                    }
                    let mut d = vec![0u8; n as usize];
                    rd.read_exact(&mut d).await.map_err(io)?;
                    Frozen::Data(d)
                }
                _ => return Err(bad("an unknown record")),
            };
            disks
                .put_chunk(vol, chunk, data)
                .await
                .map_err(lazy_err("writing a received chunk"))?;
            count += 1;
        }
        disks.flush().await.map_err(lazy_err("flushing"))?;
        if let Some(h) = self.held().get_mut(id) {
            h.received.push(header.snapshot);
        }
        Ok(())
    }
}

impl<M: Mount> Storage for Lazy<M> {
    fn replication(&self) -> bool {
        true
    }

    fn quota_enforced(&self) -> bool {
        true
    }

    fn create<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let id = machine.spec.id.as_str();
            let dir = self.mount.open_dir(id, key).await?;
            if self.held().contains_key(id) || Disks::exists(&dir) {
                return self.open(machine, key).await;
            }
            let specs = volume_specs(machine, self.overlay_bytes, self.store.chunk);
            let disks = Disks::create(
                self.store.clone(),
                id,
                machine.spec.generation,
                &key.domain,
                key.chunks(),
                &specs,
                &dir,
            )
            .await
            .map_err(lazy_err("making the volumes"))?;
            let disks = Arc::new(disks);
            self.hold(id, disks.clone());
            disks.record_hot();
            self.mount.attach(machine, disks, true).await
        })
    }

    fn open<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut disks = self.load(machine, key).await?;
            if disks.volumes.iter().any(|v| v.broken()) {
                let id = machine.spec.id.as_str();
                warn!(
                    machine = id,
                    "a volume stopped after a failed write: opening it again"
                );
                self.mount.abandon(id).await?;
                self.held().remove(id);
                drop(disks);
                disks = self.load(machine, key).await?;
            }
            Self::take_generation(&disks, machine.spec.generation)?;
            self.grow_to_size(machine, &disks).await?;
            self.mount.attach(machine, disks.clone(), false).await?;
            self.mount.grown(machine, disks).await
        })
    }

    fn grow<'a>(&'a self, machine: Machine<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let disks = self.require(&machine.spec.id)?;
            self.grow_to_size(machine, &disks).await?;
            self.mount.grown(machine, disks).await
        })
    }

    fn adopt<'a>(
        &'a self,
        machine: Machine<'a>,
        key: &'a DiskKey,
        at: &'a SnapshotRef,
    ) -> BoxFuture<'a, Result<Adopted>> {
        Box::pin(async move {
            let id = machine.spec.id.as_str();
            // Another machine's, for a copy of it.
            let of = at.machine.as_deref().unwrap_or(id);
            let at = root_at(at)?;
            let dir = self.fresh_dir(id, key).await?;
            let before = self.store.fetcher.stats();
            let started = Instant::now();
            let disks = Disks::adopt_from(
                self.store.clone(),
                id,
                of,
                machine.spec.generation,
                &key.domain,
                key.chunks(),
                &dir,
                at,
            )
            .await
            .map_err(lazy_err("adopting the snapshot"))?;
            let after = self.store.fetcher.stats();
            let ms = started.elapsed().as_millis() as u64;
            // Before anything is prefetched: what this host's cache held of it already.
            let (first_cached, first_chunks) = disks.first_warmth();
            let adopted = Adopted {
                gets: (after.demand_gets + after.background_gets)
                    .saturating_sub(before.demand_gets + before.background_gets),
                bytes: after.bytes.saturating_sub(before.bytes),
                stored_bytes: disks.stored_bytes(),
                first_chunks,
                first_cached,
                ms,
            };
            let disks = Arc::new(disks);
            // What it reads first is its working set: the next wake fetches that first.
            disks.record_hot();
            self.hold(id, disks);
            info!(
                machine = id,
                seq = at.seq,
                ms = adopted.ms,
                "adopted a snapshot"
            );
            Ok(adopted)
        })
    }

    fn exists<'a>(&'a self, id: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.held().contains_key(id) || self.mount.has_dir(id).await })
    }

    fn destroy<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.mount.detach(id).await?;
            self.held().remove(id);
            self.mount.remove_dir(id).await
        })
    }

    fn disks(&self, id: &str) -> Option<Arc<Disks>> {
        self.held().get(id).map(|h| h.disks.clone())
    }

    fn tidy(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let all: Vec<Arc<Disks>> = self.held().values().map(|h| h.disks.clone()).collect();
            for disks in all {
                if let Err(e) = disks.drop_here(false).await {
                    warn!(machine = disks.machine(), error = %e, "dropping what's in the snapshot already");
                }
            }
        })
    }

    fn park<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let disks = self.require(id)?;
            self.store
                .cache()
                .keep(id, disks.domain(), disks.first_ids());
            Ok(())
        })
    }

    fn unpark(&self, id: &str) -> bool {
        self.store.cache().unkeep(id)
    }

    fn is_parked(&self, id: &str) -> bool {
        self.store.cache().is_kept(id)
    }

    fn parked(&self) -> usize {
        self.store.cache().keeps()
    }

    fn drop_oldest_parked(&self) {
        self.store.cache().drop_oldest_keep();
    }

    fn take_dropped(&self) -> Vec<String> {
        let cache = self.store.cache();
        // A name dropped and kept again since (released here once more) is kept.
        cache
            .take_dropped()
            .into_iter()
            .filter(|id| !cache.is_kept(id))
            .collect()
    }

    fn dropped(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.store.cache().wait_dropped())
    }

    fn abandon<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.store.cache().unkeep(id);
            self.mount.abandon(id).await?;
            self.held().remove(id);
            self.mount.remove_dir(id).await
        })
    }

    fn snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let disks = self.require(id)?;
            // Everything written so far, the host's page cache included, is in the volumes
            // before the mark: the next increment holds whatever comes after it.
            self.mount.sync(id).await?;
            disks.flush().await.map_err(lazy_err("flushing"))?;
            let mut held = self.held();
            let h = held
                .get_mut(id)
                .ok_or_else(|| internal(format!("{id}'s volumes aren't open here")))?;
            if h.marks.iter().any(|(n, _)| n == name) || h.received.iter().any(|n| n == name) {
                return Err(internal(format!("snapshot {name} already exists")));
            }
            h.marks.push((name.to_string(), h.disks.mark()));
            Ok(())
        })
    }

    fn destroy_snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let Some(h) = self.held().get_mut(id) {
                h.marks.retain(|(n, _)| n != name);
                h.received.retain(|n| n != name);
            }
            Ok(())
        })
    }

    fn snapshots<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move {
            Ok(self
                .held()
                .get(id)
                .map(|h| {
                    h.received
                        .iter()
                        .cloned()
                        .chain(h.marks.iter().map(|(n, _)| n.clone()))
                        .collect()
                })
                .unwrap_or_default())
        })
    }

    fn send<'a>(
        &'a self,
        id: &'a str,
        base: Option<&'a str>,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Sending>> {
        Box::pin(async move {
            let (disks, since, root) = {
                let held = self.held();
                let h = held
                    .get(id)
                    .ok_or_else(|| internal(format!("{id}'s volumes aren't open here")))?;
                if !h.marks.iter().any(|(n, _)| n == name) {
                    return Err(internal(format!("no snapshot {name}")));
                }
                match base {
                    Some(b) => {
                        let (_, marks) = h
                            .marks
                            .iter()
                            .find(|(n, _)| n == b)
                            .ok_or_else(|| internal(format!("no snapshot {b} to send from")))?;
                        (h.disks.clone(), marks.clone(), None)
                    }
                    None => (
                        h.disks.clone(),
                        h.disks.base_marks(),
                        h.disks.root_at().map(|at| snapshot_ref(&at)),
                    ),
                }
            };
            let header = Header {
                machine: id.to_string(),
                base: base.map(str::to_string),
                snapshot: name.to_string(),
                root,
                volumes: disks
                    .volumes
                    .iter()
                    .map(|v| (v.name.clone(), v.size(), v.chunk))
                    .collect(),
            };
            Self::stream(disks, header, since)
        })
    }

    fn receive<'a>(
        &'a self,
        machine: Machine<'a>,
        key: &'a DiskKey,
        stream: Reader,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let result = self.apply(machine, key, stream).await;
            if let Err(e) = &result {
                warn!(machine = %machine.spec.id, error = %e, "receiving volumes");
            }
            result
        })
    }

    fn used<'a>(&'a self, id: &'a str) -> BoxFuture<'a, u64> {
        Box::pin(async move {
            self.held()
                .get(id)
                .map(|h| h.disks.dirty_bytes())
                .unwrap_or(0)
        })
    }

    fn fill<'a>(&'a self, machine: Machine<'a>) -> BoxFuture<'a, Option<u64>> {
        Box::pin(async move {
            if let Some(bytes) = self.mount.fill(machine).await {
                return Some(bytes);
            }
            // What the machine wrote and didn't discard, to a chunk.
            let disks = self.disks(&machine.spec.id)?;
            let home = disks.volume("home")?;
            let chunks = home.ids().len() as u64 + u64::from(home.dirty_chunks());
            Some((chunks * u64::from(home.chunk)).min(home.size()))
        })
    }

    fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>> {
        self.mount.pool_bytes()
    }

    fn sync<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        self.mount.sync(id)
    }

    fn cache(&self) -> Option<CacheUsage> {
        let cache = self.store.cache().stats();
        let fetched = self.store.fetcher.stats();
        Some(CacheUsage {
            bytes: cache.bytes,
            chunks: cache.blobs,
            fetched_bytes: fetched.bytes,
            hits: cache.hits,
            misses: cache.misses,
        })
    }

    fn cache_limits(&self, high: u64, low: u64) {
        let cache = self.store.cache().clone();
        cache.set_watermarks(high, low);
        // Off the caller's thread: trimming deletes files.
        tokio::task::spawn_blocking(move || cache.trim());
    }
}

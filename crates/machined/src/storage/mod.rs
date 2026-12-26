//! Machines' disks. On hosts with the chunk store ([`lazy::Lazy`], docs/lazy.md) each machine's
//! volumes (its home, its writable OS layer, a VM's swap, its memory checkpoints) are lazy:
//! served to the kernel as block devices, backed by encrypted chunks in object storage that are
//! fetched as they're read, with what's written since the last snapshot kept on the host (in
//! the machine's encrypted dataset) and written back every few seconds. Elsewhere ([`Plain`])
//! disks are the runtimes' own directories and files (XFS project quotas, sparse ext4 images)
//! and nothing leaves the host.
//!
//! A move's increments ([`Storage::send`]) are the chunks written since a mark, sent over the
//! private network as they are; a move's target adopts the source's newest snapshot and takes
//! them on top. Nothing but sealed chunks ever reaches object storage.

pub mod fake;
pub mod host;
pub mod lazy;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use machined_lazy::Disks;
use machined_proto::{CacheUsage, SnapshotRef};
use tokio::io::AsyncRead;

use crate::keys::DiskKey;
use crate::runtime::{Machine, Result, RuntimeError};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type Reader = Pin<Box<dyn AsyncRead + Send>>;

/// A send in progress: read `stream` to its end, then await `done` for the sender's verdict (a
/// stream can end early when reading the volumes fails).
pub struct Sending {
    pub stream: Reader,
    pub done: BoxFuture<'static, Result<()>>,
}

/// What adopting a snapshot fetched.
#[derive(Clone, Copy, Debug, Default)]
pub struct Adopted {
    pub gets: u64,
    pub bytes: u64,
    pub stored_bytes: u64,
    /// Chunks a wake reads first, and how many of them this host's cache already held.
    pub first_chunks: u64,
    pub first_cached: u64,
    pub ms: u64,
}

pub trait Storage: Send + Sync + 'static {
    /// Whether machines' disks are lazy volumes, written back to object storage, that can move.
    fn replication(&self) -> bool;
    /// Whether each home disk's size is enforced.
    fn quota_enforced(&self) -> bool;
    /// Makes the machine's volumes, new and empty, and puts them where the runtime looks. With
    /// volumes here already, it opens them. Safe to repeat.
    fn create<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>>;
    /// Puts the volumes held here where the runtime looks (after a restart, what an adoption
    /// or a move brought). Safe to repeat.
    fn open<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>>;
    /// Makes the volumes held here as large as the machine's size asks, while they're in use.
    /// (What isn't held here grows when it's opened.) A host without lazy volumes can't.
    fn grow<'a>(&'a self, _: Machine<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async {
            Err(RuntimeError::new(
                machined_proto::ErrorCode::InvalidState,
                "this host can't make a disk larger while it's in use",
            ))
        })
    }
    /// The machine's volumes as snapshot `at` holds them (a wake or a restore from object
    /// storage): only its root and index pages are fetched. Whatever was here is replaced.
    /// Not yet where the runtime looks: [`Storage::open`] does that.
    fn adopt<'a>(
        &'a self,
        machine: Machine<'a>,
        key: &'a DiskKey,
        at: &'a SnapshotRef,
    ) -> BoxFuture<'a, Result<Adopted>>;
    /// Whether the machine has volumes here.
    fn exists<'a>(&'a self, id: &'a str) -> BoxFuture<'a, bool>;
    /// Takes the volumes from where the runtime looks and erases them. Unknown ids succeed.
    fn destroy<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>>;
    /// The machine's volumes, while they're held here.
    fn disks(&self, id: &str) -> Option<Arc<Disks>>;
    /// Marks a point in the volumes' history: a move's next increment is what's written after.
    fn snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>>;
    fn destroy_snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>>;
    /// The machine's marks (taken here, or received from a move's source), oldest first.
    fn snapshots<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Vec<String>>>;
    /// A move's increment up to mark `name`: the chunks written since mark `base`, or (with no
    /// base) the source's newest snapshot and everything written since it.
    fn send<'a>(
        &'a self,
        id: &'a str,
        base: Option<&'a str>,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Sending>>;
    /// Takes a move's increment. The first one adopts the snapshot it names.
    fn receive<'a>(
        &'a self,
        machine: Machine<'a>,
        key: &'a DiskKey,
        stream: Reader,
    ) -> BoxFuture<'a, Result<()>>;
    /// Bytes the machine has only on this host: written since its last snapshot.
    fn used<'a>(&'a self, id: &'a str) -> BoxFuture<'a, u64>;
    /// How full the machine's home is against its `disk_gb`, as the machine sees it.
    fn fill<'a>(&'a self, machine: Machine<'a>) -> BoxFuture<'a, Option<u64>>;
    /// What machines' disks can use in all. `None`: the data dir's filesystem says.
    fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>>;
    /// Writes what the host holds in memory for the machine's volumes out to them, so a
    /// snapshot taken next has everything written so far.
    fn sync<'a>(&'a self, _id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Drops what volumes kept here for a while after a write-back, once nothing wrote it again.
    fn tidy(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    /// Keeps a released machine's copy as it is (its volumes still served where the runtime
    /// looks) as one entry in the chunk cache's order of use, pinning what its wake reads first
    /// (docs/lazy.md, "A released machine's copy"). Err when there's nothing to keep.
    fn park<'a>(&'a self, _id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(no_store()) })
    }
    /// Takes a kept copy back: true when it was still kept (it's the caller's then), false when
    /// the cache dropped it first or there was none.
    fn unpark(&self, _id: &str) -> bool {
        false
    }
    /// Whether `id`'s copy is kept now.
    fn is_parked(&self, _id: &str) -> bool {
        false
    }
    /// Copies kept here now.
    fn parked(&self) -> usize {
        0
    }
    /// Drops the least recently kept copy (its name comes from [`Storage::take_dropped`]).
    fn drop_oldest_parked(&self) {}
    /// Kept copies the cache dropped since the last call: the host erases them.
    fn take_dropped(&self) -> Vec<String> {
        Vec::new()
    }
    /// Resolves once the cache dropped a kept copy.
    fn dropped(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
    /// Erases volumes no one will serve again (a kept copy after a restart: its key is gone),
    /// without waiting on their I/O. Unknown ids succeed.
    fn abandon<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        self.destroy(id)
    }
    /// The chunk cache, when there is one.
    fn cache(&self) -> Option<CacheUsage>;
    /// The chunk cache's watermarks: past `high` bytes, the least recently used chunks go
    /// until it holds `low`.
    fn cache_limits(&self, high: u64, low: u64);
}

/// Whether a machine id or a move's snapshot name is safe in a path or on a command line.
pub fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('-')
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn no_store() -> RuntimeError {
    RuntimeError::internal("this host's disks aren't lazy volumes: nothing to snapshot or send")
}

/// No chunk store: the runtimes make their own disks (XFS project quotas, sparse files), and
/// the host takes no part in write-back or moves.
pub struct Plain;

impl Storage for Plain {
    fn replication(&self) -> bool {
        false
    }

    fn quota_enforced(&self) -> bool {
        false
    }

    fn create<'a>(&'a self, _: Machine<'a>, _: &'a DiskKey) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn open<'a>(&'a self, _: Machine<'a>, _: &'a DiskKey) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn adopt<'a>(
        &'a self,
        _: Machine<'a>,
        _: &'a DiskKey,
        _: &'a SnapshotRef,
    ) -> BoxFuture<'a, Result<Adopted>> {
        Box::pin(async { Err(no_store()) })
    }

    fn exists<'a>(&'a self, _: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async { false })
    }

    fn destroy<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn disks(&self, _: &str) -> Option<Arc<Disks>> {
        None
    }

    fn snapshot<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(no_store()) })
    }

    fn destroy_snapshot<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn snapshots<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async { Ok(vec![]) })
    }

    fn send<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Sending>> {
        Box::pin(async { Err(no_store()) })
    }

    fn receive<'a>(
        &'a self,
        _: Machine<'a>,
        _: &'a DiskKey,
        _: Reader,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(no_store()) })
    }

    fn used<'a>(&'a self, _: &'a str) -> BoxFuture<'a, u64> {
        Box::pin(async { 0 })
    }

    fn fill<'a>(&'a self, _: Machine<'a>) -> BoxFuture<'a, Option<u64>> {
        Box::pin(async { None })
    }

    fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>> {
        Box::pin(async { None })
    }

    fn cache(&self) -> Option<CacheUsage> {
        None
    }

    fn cache_limits(&self, _: u64, _: u64) {}
}

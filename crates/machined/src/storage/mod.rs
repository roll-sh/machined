//! Machines' disks as datasets: on hosts with ZFS ([`zfs::Zfs`], Linux) each machine has its own
//! natively encrypted datasets (`<root>/<id>/{home,upper,ckpt}`, zvols for a VM's `home` and
//! `upper`) that the host snapshots, sends raw and receives; elsewhere ([`Plain`]) disks are the
//! runtimes' own directories and files (XFS project quotas, sparse ext4 images) and nothing is
//! replicated. [`fake::Fake`] stands in for ZFS in tests.
//!
//! Every send is raw (`zfs send -w`): the stream holds the data still encrypted, so object
//! storage and the private network never see plaintext, and a receiver needs the machine's key
//! only to mount what it received.

pub mod fake;
pub mod zfs;

use std::future::Future;
use std::pin::Pin;

use tokio::io::AsyncRead;

use crate::keys::DiskKey;
use crate::runtime::{Machine, Result, RuntimeError};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type Reader = Pin<Box<dyn AsyncRead + Send>>;

/// A send in progress: read `stream` to its end, then await `done` for the sender's verdict (a
/// stream can end early when `zfs send` fails).
pub struct Sending {
    pub stream: Reader,
    pub done: BoxFuture<'static, Result<()>>,
}

/// Snapshot names: `r<seq>` for replicas, `mv<n>` for a move's catch-up.
pub fn replica_snapshot(seq: u64) -> String {
    format!("r{seq}")
}

pub trait Storage: Send + Sync + 'static {
    /// Whether machines' disks are encrypted datasets that can be snapshotted and sent.
    fn replication(&self) -> bool;
    /// Whether each home disk's size is enforced.
    fn quota_enforced(&self) -> bool;
    /// Makes the machine's datasets, encrypted with `key`, and mounts them where the runtime
    /// looks. Safe to repeat.
    fn create<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>>;
    /// Loads the key and mounts the datasets (after a reboot, or what a receive brought).
    /// Safe to repeat.
    fn open<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>>;
    /// Whether the machine has datasets here.
    fn exists<'a>(&'a self, id: &'a str) -> BoxFuture<'a, bool>;
    /// Unmounts and erases every dataset and snapshot of the machine. Unknown ids succeed.
    fn destroy<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>>;
    /// An atomic snapshot of all the machine's datasets.
    fn snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>>;
    fn destroy_snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>>;
    /// The machine's snapshots, oldest first.
    fn snapshots<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Vec<String>>>;
    /// A raw send of snapshot `name`: everything, or the increment since `base`.
    fn send<'a>(
        &'a self,
        id: &'a str,
        base: Option<&'a str>,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Sending>>;
    /// Receives a raw send into the machine's datasets, leaving them unmounted. An increment
    /// needs its base here.
    fn receive<'a>(&'a self, machine: Machine<'a>, stream: Reader) -> BoxFuture<'a, Result<()>>;
    /// Bytes the machine's home uses.
    fn used<'a>(&'a self, id: &'a str) -> BoxFuture<'a, u64>;
    /// How full the machine's home is against its `disk_gb`, as it fills: a shared machine's
    /// `referenced` (what its `refquota` counts, snapshots not), a VM's zvol's
    /// `logicalreferenced` (what its guest wrote and didn't discard, before compression).
    fn fill<'a>(&'a self, machine: Machine<'a>) -> BoxFuture<'a, Option<u64>>;
    /// What machines' disks can use in all (the pool's root: used plus available, a reserve
    /// counted as used). `None`: the data dir's filesystem says.
    fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>>;
}

fn no_zfs() -> RuntimeError {
    RuntimeError::internal("this host's disks aren't ZFS datasets: nothing to snapshot or send")
}

/// No datasets: the runtimes make their own disks (XFS project quotas, sparse files), and the
/// host takes no part in replication or moves.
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

    fn exists<'a>(&'a self, _: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async { false })
    }

    fn destroy<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn snapshot<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(no_zfs()) })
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
        Box::pin(async { Err(no_zfs()) })
    }

    fn receive<'a>(&'a self, _: Machine<'a>, _: Reader) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(no_zfs()) })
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
}

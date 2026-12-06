//! Machines' disks and memory as encrypted, content-addressed chunks in object storage, fetched
//! on demand and written back continuously (docs/lazy.md).
//!
//! - [`crypto`]: sealing blobs, convergent within one account's domain;
//! - [`format`]: packs, pages and roots, what's in object storage;
//! - [`objects`]: object storage through presigned URLs, or in memory;
//! - [`cache`]: the host's chunk cache (sealed, clean, least recently used out) and plaintext
//!   chunks in memory;
//! - [`fetch`]: demand and background fetches;
//! - [`volume`]: one block device over a snapshot, with its dirty chunks on the host;
//! - [`disks`]: a machine's volumes, snapshots and write-back;
//! - [`nbd`]: serving a volume to the kernel as a block device.

pub mod cache;
pub mod crypto;
pub mod disks;
pub mod fetch;
pub mod format;
pub mod nbd;
pub mod objects;
pub mod volume;

pub use disks::{Disks, Prepared, RootAt, Store, VolumeSpec};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    /// Bytes that aren't what they claim (a damaged blob, a wrong object).
    #[error("{0}")]
    Corrupt(String),
    /// An object that isn't in object storage.
    #[error("{0}")]
    Missing(String),
    /// Object storage or the control plane failed.
    #[error("{0}")]
    Remote(String),
    #[error("{0}")]
    Invalid(String),
    #[error("shutting down")]
    Closed,
}

pub type Result<T> = std::result::Result<T, Error>;

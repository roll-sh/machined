//! ZFS for tests: each machine's datasets are files in memory, snapshots are copies, and a send
//! is a stream that a receiver applies only on the snapshot it was taken from. A dataset
//! remembers its key's fingerprint, so mounting with another key fails as ZFS would.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

use super::{BoxFuture, Reader, Sending, Storage};
use crate::keys::DiskKey;
use crate::runtime::{Machine, Result, RuntimeError};

const MAGIC: &[u8] = b"FAKEZFS1\n";
/// What a fake receive reads at most.
const MAX_STREAM: u64 = 256 << 20;

type Files = BTreeMap<String, Vec<u8>>;

#[derive(Clone, Default)]
struct Dataset {
    files: Files,
    snapshots: Vec<(String, Files)>,
    key_fingerprint: String,
    mounted: bool,
}

#[derive(Serialize, Deserialize)]
struct Stream {
    base: Option<String>,
    snapshot: String,
    key_fingerprint: String,
    /// base64 of each file.
    files: BTreeMap<String, String>,
}

#[derive(Default)]
pub struct Fake {
    datasets: Mutex<HashMap<String, Dataset>>,
    fail_next_receive: Mutex<bool>,
}

fn fingerprint(key: &DiskKey) -> String {
    hex::encode(Sha256::digest(key.bytes()))
}

fn internal(message: impl Into<String>) -> RuntimeError {
    RuntimeError::internal(message)
}

impl Fake {
    pub fn new() -> Fake {
        Fake::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Dataset>> {
        self.datasets.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The machine writes `bytes` to `name` on its disk.
    pub fn write(&self, id: &str, name: &str, bytes: &[u8]) {
        if let Some(d) = self.lock().get_mut(id) {
            d.files.insert(name.into(), bytes.to_vec());
        }
    }

    pub fn remove(&self, id: &str, name: &str) {
        if let Some(d) = self.lock().get_mut(id) {
            d.files.remove(name);
        }
    }

    pub fn read(&self, id: &str, name: &str) -> Option<Vec<u8>> {
        self.lock().get(id)?.files.get(name).cloned()
    }

    pub fn mounted(&self, id: &str) -> bool {
        self.lock().get(id).is_some_and(|d| d.mounted)
    }

    pub fn snapshot_names(&self, id: &str) -> Vec<String> {
        self.lock()
            .get(id)
            .map(|d| d.snapshots.iter().map(|(n, _)| n.clone()).collect())
            .unwrap_or_default()
    }

    /// The next receive fails partway.
    pub fn fail_next_receive(&self) {
        *self
            .fail_next_receive
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = true;
    }
}

impl Storage for Fake {
    fn replication(&self) -> bool {
        true
    }

    fn quota_enforced(&self) -> bool {
        true
    }

    fn create<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut datasets = self.lock();
            let d = datasets.entry(machine.spec.id.clone()).or_default();
            if d.key_fingerprint.is_empty() {
                d.key_fingerprint = fingerprint(key);
            }
            d.mounted = true;
            Ok(())
        })
    }

    fn open<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut datasets = self.lock();
            let d = datasets
                .get_mut(&machine.spec.id)
                .ok_or_else(|| internal("the machine has no datasets here"))?;
            if d.key_fingerprint != fingerprint(key) {
                return Err(internal("zfs load-key: incorrect key provided"));
            }
            d.mounted = true;
            Ok(())
        })
    }

    fn exists<'a>(&'a self, id: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.lock().contains_key(id) })
    }

    fn destroy<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.lock().remove(id);
            Ok(())
        })
    }

    fn snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut datasets = self.lock();
            let d = datasets
                .get_mut(id)
                .ok_or_else(|| internal("no datasets to snapshot"))?;
            if d.snapshots.iter().any(|(n, _)| n == name) {
                return Err(internal(format!("snapshot {name} already exists")));
            }
            let files = d.files.clone();
            d.snapshots.push((name.into(), files));
            Ok(())
        })
    }

    fn destroy_snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let Some(d) = self.lock().get_mut(id) {
                d.snapshots.retain(|(n, _)| n != name);
            }
            Ok(())
        })
    }

    fn snapshots<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move { Ok(self.snapshot_names(id)) })
    }

    fn send<'a>(
        &'a self,
        id: &'a str,
        base: Option<&'a str>,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Sending>> {
        Box::pin(async move {
            let datasets = self.lock();
            let d = datasets.get(id).ok_or_else(|| internal("no datasets"))?;
            if let Some(base) = base
                && !d.snapshots.iter().any(|(n, _)| n == base)
            {
                return Err(internal(format!("no snapshot {base} to send from")));
            }
            let (_, files) = d
                .snapshots
                .iter()
                .find(|(n, _)| n == name)
                .ok_or_else(|| internal(format!("no snapshot {name}")))?;
            // An increment carries only the files that changed since its base.
            let base_files = base.and_then(|b| d.snapshots.iter().find(|(n, _)| n == b));
            let files = files
                .iter()
                .filter(|(f, bytes)| base_files.is_none_or(|(_, old)| old.get(*f) != Some(bytes)))
                .map(|(f, bytes)| {
                    (
                        f.clone(),
                        base64::engine::general_purpose::STANDARD.encode(bytes),
                    )
                })
                .collect();
            let stream = Stream {
                base: base.map(str::to_string),
                snapshot: name.into(),
                key_fingerprint: d.key_fingerprint.clone(),
                files,
            };
            let mut bytes = MAGIC.to_vec();
            bytes.extend(serde_json::to_vec(&stream).map_err(|e| internal(e.to_string()))?);
            Ok(Sending {
                stream: Box::pin(std::io::Cursor::new(bytes)),
                done: Box::pin(async { Ok(()) }),
            })
        })
    }

    fn receive<'a>(&'a self, machine: Machine<'a>, stream: Reader) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut bytes = Vec::new();
            stream
                .take(MAX_STREAM)
                .read_to_end(&mut bytes)
                .await
                .map_err(|e| internal(format!("receiving: {e}")))?;
            if std::mem::take(
                &mut *self
                    .fail_next_receive
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()),
            ) {
                return Err(internal("cannot receive: the stream was cut short"));
            }
            let json = bytes
                .strip_prefix(MAGIC)
                .ok_or_else(|| internal("not a send stream"))?;
            let stream: Stream =
                serde_json::from_slice(json).map_err(|_| internal("a malformed send stream"))?;
            let mut datasets = self.lock();
            let id = &machine.spec.id;
            let mut files = match (&stream.base, datasets.get(id)) {
                (None, _) => Files::new(),
                (Some(base), Some(d)) => d
                    .snapshots
                    .iter()
                    .find(|(n, _)| n == base)
                    .map(|(_, f)| f.clone())
                    .ok_or_else(|| internal(format!("the destination has no snapshot {base}")))?,
                (Some(base), None) => {
                    return Err(internal(format!(
                        "no datasets to apply {base}'s increment on"
                    )));
                }
            };
            for (f, b64) in stream.files {
                let file = base64::engine::general_purpose::STANDARD
                    .decode(b64)
                    .map_err(|_| internal("a malformed send stream"))?;
                files.insert(f, file);
            }
            let d = datasets.entry(id.clone()).or_default();
            if stream.base.is_none() {
                d.snapshots.clear();
            } else if let Some(at) = d
                .snapshots
                .iter()
                .position(|(n, _)| Some(n) == stream.base.as_ref())
            {
                // `zfs receive -F` rolls back to the base first.
                d.snapshots.truncate(at + 1);
            }
            d.key_fingerprint = stream.key_fingerprint;
            d.files = files.clone();
            d.snapshots.push((stream.snapshot, files));
            d.mounted = false;
            Ok(())
        })
    }

    fn used<'a>(&'a self, id: &'a str) -> BoxFuture<'a, u64> {
        Box::pin(async move {
            self.lock()
                .get(id)
                .map(|d| d.files.values().map(|f| f.len() as u64).sum())
                .unwrap_or(0)
        })
    }

    fn fill<'a>(&'a self, machine: Machine<'a>) -> BoxFuture<'a, Option<u64>> {
        Box::pin(async move { Some(self.used(&machine.spec.id).await) })
    }

    fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>> {
        Box::pin(async { None })
    }
}

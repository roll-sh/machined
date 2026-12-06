//! The chunk store for tests: real [`Lazy`] volumes (sealed chunks in an in-memory object
//! store, what's written since in files under a temporary directory), with a [`FakeMount`] that
//! serves them nowhere. A machine's "files" are a small map kept at the start of its `home`
//! volume (`ckpt/…` names on its `ckpt` volume), so whatever tests write goes through the
//! volumes, write-back, adoption and moves like a filesystem's blocks would.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine;
use machined_lazy::cache::{Cache, Plain};
use machined_lazy::fetch::Fetcher;
use machined_lazy::objects::Objects;
use machined_lazy::{Disks, Store};
use sha2::{Digest, Sha256};

use super::lazy::{Lazy, Mount};
use super::{BoxFuture, Storage};
use crate::keys::DiskKey;
use crate::runtime::{Machine, Result, RuntimeError};

/// Chunks in tests: small, so a test's few files touch little.
pub const CHUNK: u32 = 64 << 10;
/// The overlay size tests' machines get.
pub const OVERLAY: u64 = 1 << 30;

pub type Fake = Lazy<FakeMount>;

#[derive(Default)]
pub struct FakeMount {
    root: PathBuf,
    attached: Mutex<HashSet<String>>,
    fail_next_open: AtomicBool,
}

fn internal(message: impl Into<String>) -> RuntimeError {
    RuntimeError::internal(message)
}

fn fingerprint(key: &DiskKey) -> String {
    hex::encode(Sha256::digest(key.bytes()))
}

impl FakeMount {
    fn dir(&self, id: &str) -> PathBuf {
        self.root.join("m").join(id)
    }

    fn key_file(&self, id: &str) -> PathBuf {
        self.root.join("m").join(format!("{id}.key"))
    }
}

impl Mount for FakeMount {
    fn open_dir<'a>(&'a self, id: &'a str, key: &'a DiskKey) -> BoxFuture<'a, Result<PathBuf>> {
        Box::pin(async move {
            if self.fail_next_open.swap(false, Ordering::SeqCst) {
                return Err(internal("zfs create: out of space"));
            }
            let dir = self.dir(id);
            // The directory stands for an encrypted dataset: another key doesn't open it.
            match std::fs::read_to_string(self.key_file(id)) {
                Ok(f) if f != fingerprint(key) => {
                    return Err(internal("zfs load-key: incorrect key provided"));
                }
                Ok(_) => {}
                Err(_) => {
                    std::fs::create_dir_all(&dir).map_err(|e| internal(e.to_string()))?;
                    std::fs::write(self.key_file(id), fingerprint(key))
                        .map_err(|e| internal(e.to_string()))?;
                }
            }
            std::fs::create_dir_all(&dir).map_err(|e| internal(e.to_string()))?;
            Ok(dir)
        })
    }

    fn has_dir<'a>(&'a self, id: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async move { Disks::exists(&self.dir(id)) })
    }

    fn remove_dir<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            Disks::erase(&self.dir(id)).map_err(|e| internal(e.to_string()))?;
            let _ = std::fs::remove_file(self.key_file(id));
            Ok(())
        })
    }

    fn attach<'a>(
        &'a self,
        machine: Machine<'a>,
        _: Arc<Disks>,
        _: bool,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.attached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(machine.spec.id.clone());
            Ok(())
        })
    }

    fn detach<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.attached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(id);
            Ok(())
        })
    }

    fn fill<'a>(&'a self, _: Machine<'a>) -> BoxFuture<'a, Option<u64>> {
        Box::pin(async { None })
    }

    fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>> {
        Box::pin(async { None })
    }
}

/// Where a file lives: `ckpt/…` on the checkpoint volume, anything else on `home`.
fn volume_of(name: &str) -> &'static str {
    if name.starts_with("ckpt/") {
        "ckpt"
    } else {
        "home"
    }
}

type Files = BTreeMap<String, String>;

impl Lazy<FakeMount> {
    /// A host's store: its cache under `dir`, chunks in `objects` (shared by the hosts of a
    /// test, as object storage is).
    pub fn for_tests(dir: &Path, objects: Arc<dyn Objects>) -> Fake {
        let cache = Arc::new(Cache::open(&dir.join("cache"), u64::MAX, u64::MAX).expect("a cache"));
        let store = Arc::new(Store {
            fetcher: Arc::new(Fetcher::new(objects, cache)),
            plain: Arc::new(Plain::new(64 << 20)),
            chunk: CHUNK,
            packs_soft: machined_lazy::disks::PACKS_SOFT,
            boot: Arc::from("test-boot"),
        });
        let mount = FakeMount {
            root: dir.to_path_buf(),
            ..FakeMount::default()
        };
        Lazy::new(store, mount, OVERLAY)
    }

    async fn files(&self, id: &str, volume: &str) -> Option<Files> {
        let disks = self.disks(id)?;
        let v = disks.volume(volume)?.clone();
        let mut len = [0u8; 8];
        v.read(0, &mut len).await.ok()?;
        let len = u64::from_le_bytes(len);
        if len == 0 {
            return Some(Files::new());
        }
        let mut json = vec![0u8; usize::try_from(len).ok()?];
        v.read(8, &mut json).await.ok()?;
        serde_json::from_slice(&json).ok()
    }

    async fn put_files(&self, id: &str, volume: &str, files: &Files) {
        let Some(disks) = self.disks(id) else {
            return;
        };
        let Some(v) = disks.volume(volume).cloned() else {
            return;
        };
        let json = serde_json::to_vec(files).expect("json");
        let mut bytes = (json.len() as u64).to_le_bytes().to_vec();
        bytes.extend(json);
        // Whole chunks, so what's past the map stays a hole.
        let chunk = v.chunk as usize;
        bytes.resize(bytes.len().div_ceil(chunk) * chunk, 0);
        v.write(0, &bytes).await.expect("writing a test file");
    }

    /// The machine writes `bytes` to `name` on its disk.
    pub async fn write(&self, id: &str, name: &str, bytes: &[u8]) {
        let volume = volume_of(name);
        let Some(mut files) = self.files(id, volume).await else {
            return;
        };
        files.insert(
            name.into(),
            base64::engine::general_purpose::STANDARD.encode(bytes),
        );
        self.put_files(id, volume, &files).await;
    }

    pub async fn remove(&self, id: &str, name: &str) {
        let volume = volume_of(name);
        let Some(mut files) = self.files(id, volume).await else {
            return;
        };
        if files.remove(name).is_some() {
            self.put_files(id, volume, &files).await;
        }
    }

    pub async fn read(&self, id: &str, name: &str) -> Option<Vec<u8>> {
        let files = self.files(id, volume_of(name)).await?;
        base64::engine::general_purpose::STANDARD
            .decode(files.get(name)?)
            .ok()
    }

    /// Whether the volumes are where the runtime looks.
    pub fn mounted(&self, id: &str) -> bool {
        self.mount
            .attached
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(id)
    }

    pub async fn snapshot_names(&self, id: &str) -> Vec<String> {
        self.snapshots(id).await.unwrap_or_default()
    }

    /// The next directory opened fails, as a full pool would.
    pub fn fail_next_open(&self) {
        self.mount.fail_next_open.store(true, Ordering::SeqCst);
    }
}

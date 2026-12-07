//! The host's chunk cache: sealed blobs on the host's mirrored pool, shared by every machine
//! here, keyed by domain and blob id (so one account's machines share chunks, and no two
//! accounts ever do).
//!
//! Everything in it is **clean**: a blob enters only once it's in object storage (fetched from
//! there, or written there by a write-back whose pack was stored). So any blob may leave at any
//! time and nothing is lost; eviction is least recently used first, a blob at a time, between
//! two watermarks. A blob a write-back deduplicated against is pinned until that write-back is
//! settled, so it can still be uploaded again if its pack turns out to be gone.
//!
//! **Kept copies.** A host that releases a machine may keep its copy (machined's `parked`
//! machines: its volumes as they were, so a wake back here takes it in place). Each kept copy
//! is one entry in the same order of use, stamped when it was kept, and pins what its wake reads
//! first (its working set and memory checkpoint) while it lasts. Trimming drops a kept copy
//! before any blob used after it: its pins go, its blobs (old by then) can leave like any
//! other, and its name is handed to [`Cache::take_dropped`] for the host to erase the copy.
//!
//! Each blob is one file, `<dir>/<domain>/<id[..2]>/<id>`: a header (where it is in object
//! storage) and the sealed bytes, written to a temporary name and renamed. A torn or damaged
//! file fails to open (its seal) and is dropped like a miss.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::crypto::BlobId;
use crate::format::{BlobRef, PackId};
use crate::{Error, Result};

const HEADER: usize = 16 + 8 + 4;

/// A domain name that's safe as a path component.
pub fn safe_domain(domain: &str) -> bool {
    !domain.is_empty()
        && domain.len() <= 64
        && !domain.starts_with('.')
        && domain
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

type Key = (Arc<str>, BlobId);

struct Entry {
    at: BlobRef,
    bytes: u64,
    tick: u64,
    pins: u32,
}

/// A kept copy: its place in the order of use and the blobs it pins.
struct Keep {
    tick: u64,
    pins: Vec<Key>,
}

#[derive(Default)]
struct Index {
    entries: HashMap<Key, Entry>,
    lru: BTreeMap<u64, Key>,
    tick: u64,
    bytes: u64,
    keeps: HashMap<String, Keep>,
    /// Kept copies by their tick, oldest first.
    keep_order: BTreeMap<u64, String>,
    /// Kept copies trimming dropped, for the host to erase.
    dropped: Vec<String>,
}

impl Index {
    /// Ends a kept copy: its pins go. False when there was none.
    fn unkeep(&mut self, name: &str) -> bool {
        let Some(keep) = self.keeps.remove(name) else {
            return false;
        };
        self.keep_order.remove(&keep.tick);
        for key in keep.pins {
            if let Some(e) = self.entries.get_mut(&key) {
                e.pins = e.pins.saturating_sub(1);
            }
        }
        true
    }

    /// Drops the oldest kept copy, for the host to erase.
    fn drop_oldest_keep(&mut self) -> Option<String> {
        let (_, name) = self.keep_order.first_key_value()?;
        let name = name.clone();
        self.unkeep(&name);
        self.dropped.push(name.clone());
        Some(name)
    }

    fn touch(&mut self, key: &Key) {
        self.tick += 1;
        let tick = self.tick;
        if let Some(e) = self.entries.get_mut(key) {
            self.lru.remove(&e.tick);
            e.tick = tick;
            self.lru.insert(tick, key.clone());
        }
    }
}

/// What the cache did, for the host's reports.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub blobs: u64,
    pub bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub evicted_blobs: u64,
    pub evicted_bytes: u64,
}

pub struct Cache {
    dir: PathBuf,
    index: Mutex<Index>,
    /// Over `high` bytes, blobs leave until it holds `low`.
    high: AtomicU64,
    low: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    evicted_blobs: AtomicU64,
    evicted_bytes: AtomicU64,
    /// Rung when trimming drops a kept copy.
    dropped: tokio::sync::Notify,
}

impl Cache {
    /// Opens the cache at `dir`, taking in what a previous run left (oldest file first in its
    /// order of use).
    pub fn open(dir: &Path, high: u64, low: u64) -> Result<Cache> {
        std::fs::create_dir_all(dir)?;
        let cache = Cache {
            dir: dir.to_path_buf(),
            index: Mutex::default(),
            high: AtomicU64::new(high),
            low: AtomicU64::new(low.min(high)),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evicted_blobs: AtomicU64::new(0),
            evicted_bytes: AtomicU64::new(0),
            dropped: tokio::sync::Notify::new(),
        };
        let mut found = Vec::new();
        for domain in std::fs::read_dir(dir)? {
            let domain = domain?;
            let name = domain.file_name().to_string_lossy().into_owned();
            if !safe_domain(&name) || !domain.file_type()?.is_dir() {
                continue;
            }
            for fan in std::fs::read_dir(domain.path())? {
                let fan = fan?;
                if !fan.file_type()?.is_dir() {
                    continue;
                }
                for file in std::fs::read_dir(fan.path())? {
                    let file = file?;
                    let path = file.path();
                    let Some(id) = file
                        .file_name()
                        .to_str()
                        .and_then(|n| hex::decode(n).ok())
                        .and_then(|b| <[u8; 32]>::try_from(b).ok())
                    else {
                        let _ = std::fs::remove_file(&path);
                        continue;
                    };
                    let meta = file.metadata()?;
                    let at = match read_header(&path) {
                        Ok(h) if meta.len() == HEADER as u64 + u64::from(h.2) => BlobRef {
                            pack: h.0,
                            offset: h.1,
                            len: h.2,
                            id: BlobId(id),
                        },
                        _ => {
                            let _ = std::fs::remove_file(&path);
                            continue;
                        }
                    };
                    let used = meta.modified().ok();
                    found.push((used, Arc::<str>::from(name.as_str()), at, meta.len()));
                }
            }
        }
        found.sort_by_key(|f| f.0);
        {
            let mut index = cache.index.lock().unwrap_or_else(|e| e.into_inner());
            for (_, domain, at, bytes) in found {
                index.tick += 1;
                let tick = index.tick;
                let key = (domain, at.id);
                index.bytes += bytes;
                index.lru.insert(tick, key.clone());
                index.entries.insert(
                    key,
                    Entry {
                        at,
                        bytes,
                        tick,
                        pins: 0,
                    },
                );
            }
        }
        Ok(cache)
    }

    pub fn set_watermarks(&self, high: u64, low: u64) {
        self.high.store(high, Ordering::Relaxed);
        self.low.store(low.min(high), Ordering::Relaxed);
    }

    fn path(&self, domain: &str, id: &BlobId) -> PathBuf {
        let hex = id.hex();
        self.dir.join(domain).join(&hex[..2]).join(hex)
    }

    /// Where the blob is in object storage, if it's here (a dedupe candidate).
    pub fn locate(&self, domain: &str, id: &BlobId) -> Option<BlobRef> {
        let index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        index.entries.get(&(Arc::from(domain), *id)).map(|e| e.at)
    }

    /// Pins the blob (while a write-back references it), if it's here.
    pub fn pin(&self, domain: &str, id: &BlobId) -> Option<BlobRef> {
        let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        let e = index.entries.get_mut(&(Arc::from(domain), *id))?;
        e.pins += 1;
        Some(e.at)
    }

    pub fn unpin(&self, domain: &str, id: &BlobId) {
        let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(e) = index.entries.get_mut(&(Arc::from(domain), *id)) {
            e.pins = e.pins.saturating_sub(1);
        }
    }

    /// Keeps a released machine's copy (`name`) as one entry in the order of use, newest now,
    /// pinning `ids` of `domain` that are here (what its wake reads first) while it lasts.
    /// Keeping a name again starts it over.
    pub fn keep(&self, name: &str, domain: &str, ids: impl IntoIterator<Item = BlobId>) {
        let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        index.unkeep(name);
        let domain: Arc<str> = Arc::from(domain);
        let mut pins = Vec::new();
        for id in ids {
            let key = (domain.clone(), id);
            if let Some(e) = index.entries.get_mut(&key) {
                e.pins += 1;
                pins.push(key);
            }
        }
        index.tick += 1;
        let tick = index.tick;
        index.keep_order.insert(tick, name.to_string());
        index.keeps.insert(name.to_string(), Keep { tick, pins });
    }

    /// Takes a kept copy back (a wake here, or the host erasing it): true when it was still
    /// kept, false when trimming dropped it first (it's in [`Cache::take_dropped`]) or there
    /// was none. Whoever gets true owns the copy.
    pub fn unkeep(&self, name: &str) -> bool {
        self.index
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unkeep(name)
    }

    /// Drops the least recently kept copy now (the host keeps no more than it can serve).
    pub fn drop_oldest_keep(&self) -> Option<String> {
        let name = self
            .index
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drop_oldest_keep();
        if name.is_some() {
            self.dropped.notify_one();
        }
        name
    }

    /// Whether `name` is kept now.
    pub fn is_kept(&self, name: &str) -> bool {
        self.index
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keeps
            .contains_key(name)
    }

    /// How many copies are kept.
    pub fn keeps(&self) -> usize {
        self.index
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keeps
            .len()
    }

    /// Kept copies trimming dropped since the last call: the host erases them.
    pub fn take_dropped(&self) -> Vec<String> {
        std::mem::take(&mut self.index.lock().unwrap_or_else(|e| e.into_inner()).dropped)
    }

    /// Resolves once a kept copy was dropped (maybe before this was called).
    pub async fn wait_dropped(&self) {
        self.dropped.notified().await
    }

    /// The sealed bytes of `at`, if they're here.
    pub fn get(&self, domain: &str, at: &BlobRef) -> Option<Vec<u8>> {
        let key: Key = (Arc::from(domain), at.id);
        let known = {
            let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
            let known = index.entries.contains_key(&key);
            if known {
                index.touch(&key);
            }
            known
        };
        if !known {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        match std::fs::read(self.path(domain, &at.id)) {
            Ok(mut bytes) if bytes.len() > HEADER => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(bytes.split_off(HEADER))
            }
            _ => {
                self.forget(domain, &at.id);
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Keeps a blob that's in object storage at `at`.
    pub fn put(&self, domain: &str, at: &BlobRef, sealed: &[u8]) -> Result<()> {
        if !safe_domain(domain) {
            return Err(Error::Invalid(format!("{domain:?} isn't a domain")));
        }
        if sealed.len() != at.len as usize {
            return Err(Error::Invalid("a blob that isn't its length".into()));
        }
        let key: Key = (Arc::from(domain), at.id);
        let path = self.path(domain, &at.id);
        {
            let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(e) = index.entries.get_mut(&key) {
                // The same blob, copied to another pack (a repack): later write-backs that
                // deduplicate against it name where it is now.
                if e.at != *at {
                    let mut header = Vec::with_capacity(HEADER);
                    header.extend_from_slice(&at.pack.0);
                    header.extend_from_slice(&at.offset.to_le_bytes());
                    header.extend_from_slice(&at.len.to_le_bytes());
                    let rewritten = std::fs::OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .and_then(|f| std::os::unix::fs::FileExt::write_all_at(&f, &header, 0));
                    if rewritten.is_ok() {
                        e.at = *at;
                    }
                }
                return Ok(());
            }
        }
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension(format!("tmp{}", fastrand::u32(..)));
        let mut body = Vec::with_capacity(HEADER + sealed.len());
        body.extend_from_slice(&at.pack.0);
        body.extend_from_slice(&at.offset.to_le_bytes());
        body.extend_from_slice(&at.len.to_le_bytes());
        body.extend_from_slice(sealed);
        std::fs::write(&tmp, &body)?;
        std::fs::rename(&tmp, &path)?;
        let bytes = body.len() as u64;
        {
            let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
            index.tick += 1;
            let tick = index.tick;
            if index
                .entries
                .insert(
                    key.clone(),
                    Entry {
                        at: *at,
                        bytes,
                        tick,
                        pins: 0,
                    },
                )
                .is_none()
            {
                index.bytes += bytes;
            }
            index.lru.insert(tick, key);
        }
        self.trim();
        Ok(())
    }

    /// Drops a blob that turned out damaged or gone.
    pub fn forget(&self, domain: &str, id: &BlobId) {
        let removed = {
            let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
            let key: Key = (Arc::from(domain), *id);
            index.entries.remove(&key).map(|e| {
                index.lru.remove(&e.tick);
                index.bytes -= e.bytes;
            })
        };
        if removed.is_some() {
            let _ = std::fs::remove_file(self.path(domain, id));
        }
    }

    /// Blobs in packs that are gone from object storage can't be referenced again.
    pub fn forget_packs(&self, domain: &str, packs: &[PackId]) {
        let ids: Vec<BlobId> = {
            let index = self.index.lock().unwrap_or_else(|e| e.into_inner());
            index
                .entries
                .iter()
                .filter(|((d, _), e)| &**d == domain && packs.contains(&e.at.pack) && e.pins == 0)
                .map(|((_, id), _)| *id)
                .collect()
        };
        for id in ids {
            self.forget(domain, &id);
        }
    }

    /// Evicts least recently used, unpinned blobs while over the high watermark, down to the
    /// low one. Returns the bytes freed.
    pub fn trim(&self) -> u64 {
        let (high, low) = (
            self.high.load(Ordering::Relaxed),
            self.low.load(Ordering::Relaxed),
        );
        self.trim_to(high, low)
    }

    /// Evicts down to `low` if over `high`.
    pub fn trim_to(&self, high: u64, low: u64) -> u64 {
        let mut gone = Vec::new();
        let dropped_keeps;
        {
            let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
            if index.bytes <= high {
                return 0;
            }
            let mut skipped = Vec::new();
            while index.bytes > low {
                // A kept copy older than the next blob goes first: its pins with it.
                let next = index.lru.first_key_value().map(|(t, _)| *t);
                let oldest_keep = index.keep_order.first_key_value().map(|(t, _)| *t);
                if let Some(k) = oldest_keep
                    && next.is_none_or(|t| k < t)
                {
                    index.drop_oldest_keep();
                    // What it pinned may leave now, in its order of use.
                    for (tick, key) in skipped.drain(..) {
                        index.lru.insert(tick, key);
                    }
                    continue;
                }
                let Some((tick, key)) = index.lru.pop_first() else {
                    break;
                };
                let pinned = index.entries.get(&key).is_some_and(|e| e.pins > 0);
                if pinned {
                    skipped.push((tick, key));
                    continue;
                }
                if let Some(e) = index.entries.remove(&key) {
                    index.bytes -= e.bytes;
                    gone.push((key, e.bytes));
                }
            }
            for (tick, key) in skipped {
                index.lru.insert(tick, key);
            }
            dropped_keeps = !index.dropped.is_empty();
        }
        if dropped_keeps {
            self.dropped.notify_one();
        }
        let mut freed = 0;
        for ((domain, id), bytes) in gone {
            let _ = std::fs::remove_file(self.path(&domain, &id));
            freed += bytes;
            self.evicted_blobs.fetch_add(1, Ordering::Relaxed);
        }
        self.evicted_bytes.fetch_add(freed, Ordering::Relaxed);
        freed
    }

    pub fn stats(&self) -> CacheStats {
        let index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        CacheStats {
            blobs: index.entries.len() as u64,
            bytes: index.bytes,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evicted_blobs: self.evicted_blobs.load(Ordering::Relaxed),
            evicted_bytes: self.evicted_bytes.load(Ordering::Relaxed),
        }
    }

    /// How many of `ids` are here (a machine's warmth).
    pub fn holds(&self, domain: &str, ids: impl IntoIterator<Item = BlobId>) -> (u64, u64) {
        let index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        let domain: Arc<str> = Arc::from(domain);
        let mut n = 0;
        let mut here = 0;
        for id in ids {
            n += 1;
            if index.entries.contains_key(&(domain.clone(), id)) {
                here += 1;
            }
        }
        (here, n)
    }
}

fn read_header(path: &Path) -> std::io::Result<(PackId, u64, u32)> {
    use std::io::Read;
    let mut f = std::fs::File::open(path)?;
    let mut h = [0u8; HEADER];
    f.read_exact(&mut h)?;
    Ok((
        PackId(h[..16].try_into().expect("16 bytes")),
        u64::from_le_bytes(h[16..24].try_into().expect("8 bytes")),
        u32::from_le_bytes(h[24..28].try_into().expect("4 bytes")),
    ))
}

/// Plaintext chunks in memory, least recently used out: what keeps repeated small reads of one
/// chunk from opening it each time. Keyed by blob id, so nothing in it is ever stale.
pub struct Plain {
    cap: u64,
    inner: Mutex<PlainInner>,
}

#[derive(Default)]
struct PlainInner {
    map: HashMap<Key, (Arc<Vec<u8>>, u64)>,
    lru: BTreeMap<u64, Key>,
    tick: u64,
    bytes: u64,
}

impl Plain {
    pub fn new(cap: u64) -> Plain {
        Plain {
            cap,
            inner: Mutex::default(),
        }
    }

    pub fn get(&self, domain: &str, id: &BlobId) -> Option<Arc<Vec<u8>>> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let key: Key = (Arc::from(domain), *id);
        inner.tick += 1;
        let tick = inner.tick;
        let (value, old) = {
            let (v, t) = inner.map.get_mut(&key)?;
            let old = *t;
            *t = tick;
            (v.clone(), old)
        };
        inner.lru.remove(&old);
        inner.lru.insert(tick, key);
        Some(value)
    }

    pub fn put(&self, domain: &str, id: BlobId, value: Arc<Vec<u8>>) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let key: Key = (Arc::from(domain), id);
        if inner.map.contains_key(&key) {
            return;
        }
        inner.tick += 1;
        let tick = inner.tick;
        inner.bytes += value.len() as u64;
        inner.map.insert(key.clone(), (value, tick));
        inner.lru.insert(tick, key);
        while inner.bytes > self.cap {
            let Some((_, key)) = inner.lru.pop_first() else {
                break;
            };
            if let Some((v, _)) = inner.map.remove(&key) {
                inner.bytes -= v.len() as u64;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(n: u8, len: u32) -> BlobRef {
        BlobRef {
            pack: PackId([n | 1; 16]),
            offset: u64::from(n),
            len,
            id: BlobId([n; 32]),
        }
    }

    #[test]
    fn least_recently_used_unpinned_blobs_leave_first_and_come_back_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let blob = |n: u8| at(n, 1000);
        let entry = 1000 + HEADER as u64;
        let cache = Cache::open(dir.path(), 10 * entry, 10 * entry).unwrap();
        for n in 1..=4 {
            cache.put("d_a", &blob(n), &vec![n; 1000]).unwrap();
        }
        // 1 is used again, 2 pinned (a write-back deduplicated against it).
        assert!(cache.get("d_a", &blob(1)).is_some());
        assert!(cache.pin("d_a", &blob(2).id).is_some());
        assert_eq!(cache.trim_to(3 * entry, 2 * entry), 2 * entry);
        // 3 and 4 were the least recently used unpinned ones... and 2 stayed, pinned.
        assert!(cache.get("d_a", &blob(3)).is_none());
        assert!(cache.get("d_a", &blob(2)).is_some());
        assert!(cache.get("d_a", &blob(1)).is_some());
        // Another domain never sees these.
        assert!(cache.locate("d_b", &blob(1).id).is_none());
        assert_eq!(cache.locate("d_a", &blob(1).id), Some(blob(1)));
        drop(cache);
        let again = Cache::open(dir.path(), 10 * entry, 10 * entry).unwrap();
        assert_eq!(again.stats().blobs, 2);
        assert_eq!(again.get("d_a", &blob(1)).unwrap(), vec![1; 1000]);
    }

    #[test]
    fn a_kept_copy_lasts_as_long_as_what_was_used_after_it_and_pins_its_blobs_until_then() {
        let dir = tempfile::tempdir().unwrap();
        let blob = |n: u8| at(n, 1000);
        let entry = 1000 + HEADER as u64;
        let cache = Cache::open(dir.path(), u64::MAX, u64::MAX).unwrap();
        for n in 1..=3 {
            cache.put("d_a", &blob(n), &vec![n; 1000]).unwrap();
        }
        // m_1's copy is kept after 1-3 were used, pinning 1 (its checkpoint); 4 is used later.
        cache.keep("m_1", "d_a", [blob(1).id, blob(9).id]);
        cache.put("d_a", &blob(4), &[4; 1000]).unwrap();
        // Room for three: 2 and 3 go (older than the copy, unpinned); 1 is pinned by it.
        assert_eq!(cache.trim_to(3 * entry, 2 * entry), 2 * entry);
        // (`locate` doesn't count as a use.)
        assert!(cache.is_kept("m_1") && cache.locate("d_a", &blob(1).id).is_some());
        assert!(cache.take_dropped().is_empty());
        // Room for one: the copy is older than 4, so it goes before 4, and then its blob 1.
        assert_eq!(cache.trim_to(entry, entry), entry);
        assert!(!cache.is_kept("m_1"));
        assert_eq!(cache.take_dropped(), vec!["m_1".to_string()]);
        assert!(cache.locate("d_a", &blob(1).id).is_none());
        assert!(cache.locate("d_a", &blob(4).id).is_some());
        // Taken back by a wake first: it's the wake's, and trimming has nothing to drop.
        cache.put("d_a", &blob(5), &[5; 1000]).unwrap();
        cache.keep("m_2", "d_a", [blob(5).id]);
        assert!(cache.unkeep("m_2"));
        assert!(!cache.unkeep("m_2"));
        assert_eq!(cache.trim_to(0, 0), 2 * entry);
        assert!(cache.take_dropped().is_empty());
        // At most so many: the least recently kept goes.
        cache.keep("m_3", "d_a", []);
        cache.keep("m_4", "d_a", []);
        assert_eq!(cache.drop_oldest_keep().as_deref(), Some("m_3"));
        assert_eq!(
            (cache.keeps(), cache.take_dropped()),
            (1, vec!["m_3".to_string()])
        );
    }

    #[test]
    fn a_damaged_file_is_a_miss_and_leaves() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path(), u64::MAX, u64::MAX).unwrap();
        let b = at(7, 10);
        cache.put("d_a", &b, &[7; 10]).unwrap();
        let path = cache.path("d_a", &b.id);
        std::fs::write(&path, b"short").unwrap();
        drop(cache);
        let cache = Cache::open(dir.path(), u64::MAX, u64::MAX).unwrap();
        assert_eq!(cache.stats().blobs, 0);
        assert!(!path.exists());
    }
}

//! Getting sealed blobs to the host: from its cache, else object storage.
//!
//! Two lanes. **Demand**: a machine is waiting on this exact chunk, so it's one ranged `GET` of
//! that blob, now, with its own (larger) concurrency. **Background**: prefetching (a working
//! set, a memory image, a whole disk), coalesced into fewer, larger ranges of each pack
//! (neighbouring blobs merged up to [`RANGE_MAX`]) with fewer in flight, so it fills the link
//! without standing in front of a demand fetch for long. A blob already on its way, in either
//! lane, is never fetched twice: a demand read of a blob a background range is bringing waits
//! for that range. **Index**: the index pages of a snapshot being adopted, coalesced as the
//! background lane's are but in a lane of their own: a machine can't start before they're here,
//! and other machines' prefetching must never stand in front of them.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
use tokio::sync::Semaphore;

use crate::cache::Cache;
use crate::crypto::BlobId;
use crate::format::{BlobRef, PackId};
use crate::objects::Objects;
use crate::{Error, Result};

/// Demand fetches in flight at once.
pub const DEMAND: usize = 32;
/// Background ranges in flight at once.
pub const BACKGROUND: usize = 8;
/// Ranges of index pages in flight at once.
pub const INDEX: usize = 8;
/// The largest coalesced background range.
pub const RANGE_MAX: u64 = 8 << 20;
/// Blobs this close in one pack are fetched in one range (the gap is fetched and dropped).
pub const GAP_MAX: u64 = 256 << 10;

/// How long a demand read waits out object storage, or the link to the control plane, failing.
/// The machine sees a slow disk meanwhile; past it, a read that failed (its filesystem may stop
/// at one). The kernel itself waits for as long as it takes ([`crate::nbd`]).
pub const PATIENCE: Duration = Duration::from_secs(240);
const RETRY_FIRST: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_secs(5);

type Key = (Arc<str>, BlobId);
type Pending = Shared<BoxFuture<'static, std::result::Result<Arc<Vec<u8>>, String>>>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FetchStats {
    pub demand_gets: u64,
    pub background_gets: u64,
    pub bytes: u64,
    /// Demand reads that found the blob already coming (in either lane).
    pub joined: u64,
}

/// One prefetch's outcome.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Prefetched {
    pub blobs: u64,
    pub bytes: u64,
    pub gets: u64,
    pub already: u64,
    pub failed: u64,
    pub ms: u64,
}

pub struct Fetcher {
    objects: Arc<dyn Objects>,
    cache: Arc<Cache>,
    inflight: Mutex<HashMap<Key, Pending>>,
    demand: Semaphore,
    background: Arc<Semaphore>,
    index: Arc<Semaphore>,
    patience: Duration,
    demand_gets: AtomicU64,
    background_gets: AtomicU64,
    bytes: AtomicU64,
    joined: AtomicU64,
}

impl Fetcher {
    pub fn new(objects: Arc<dyn Objects>, cache: Arc<Cache>) -> Fetcher {
        Fetcher {
            objects,
            cache,
            inflight: Mutex::default(),
            demand: Semaphore::new(DEMAND),
            background: Arc::new(Semaphore::new(BACKGROUND)),
            index: Arc::new(Semaphore::new(INDEX)),
            patience: PATIENCE,
            demand_gets: AtomicU64::new(0),
            background_gets: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            joined: AtomicU64::new(0),
        }
    }

    /// Waits at most `patience` for a failing object storage (tests).
    pub fn with_patience(mut self, patience: Duration) -> Fetcher {
        self.patience = patience;
        self
    }

    pub fn cache(&self) -> &Arc<Cache> {
        &self.cache
    }

    pub fn objects(&self) -> &Arc<dyn Objects> {
        &self.objects
    }

    pub fn stats(&self) -> FetchStats {
        FetchStats {
            demand_gets: self.demand_gets.load(Ordering::Relaxed),
            background_gets: self.background_gets.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            joined: self.joined.load(Ordering::Relaxed),
        }
    }

    fn pending(&self, key: &Key) -> Option<Pending> {
        self.inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    /// The sealed bytes of `at`, a machine waiting on them.
    pub async fn demand(&self, domain: &str, machine: &str, at: &BlobRef) -> Result<Arc<Vec<u8>>> {
        if let Some(bytes) = self.cache.get(domain, at) {
            return Ok(Arc::new(bytes));
        }
        let key: Key = (Arc::from(domain), at.id);
        // A fetch this read joined may have failed (a background range isn't retried): then it
        // makes one of its own.
        let mut joined = false;
        loop {
            let mine = {
                let mut inflight = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
                match inflight.get(&key) {
                    Some(p) if !matches!(p.peek(), Some(Err(_))) => Err(p.clone()),
                    _ => {
                        let fut = self.patient(&key, machine, *at);
                        inflight.insert(key.clone(), fut.clone());
                        Ok(fut)
                    }
                }
            };
            let pending = match mine {
                Err(other) => {
                    self.joined.fetch_add(1, Ordering::Relaxed);
                    match other.await {
                        Err(_) if !joined => joined = true,
                        got => return got.map_err(Error::Remote),
                    }
                    continue;
                }
                Ok(mine) => mine,
            };
            let _coming = Coming {
                fetcher: self,
                keys: vec![key],
            };
            let _permit = self.demand.acquire().await.map_err(|_| Error::Closed)?;
            let bytes = pending.await.map_err(Error::Remote)?;
            self.demand_gets.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            return Ok(bytes);
        }
    }

    /// One blob from object storage, asked for again while object storage (or the control plane,
    /// which signs the URL) fails: an outage of seconds must not reach a machine as a broken
    /// disk. A pack that isn't there is an answer, not a failure.
    fn patient(&self, key: &Key, machine: &str, at: BlobRef) -> Pending {
        let objects = self.objects.clone();
        let cache = self.cache.clone();
        let patience = self.patience;
        let (domain, machine) = (key.0.clone(), machine.to_string());
        async move {
            let started = Instant::now();
            let mut pause = RETRY_FIRST;
            let got = loop {
                match objects
                    .get(&machine, at.pack, at.offset, u64::from(at.len))
                    .await
                {
                    Ok(got) => break got,
                    Err(e @ Error::Remote(_)) if started.elapsed() + pause < patience => {
                        tracing::warn!(machine, error = %e, "a read waits for object storage");
                        tokio::time::sleep(pause).await;
                        pause = (pause * 2).min(RETRY_MAX);
                    }
                    Err(e) => return Err(e.to_string()),
                }
            };
            // The cache is a copy of object storage: a blob that won't go in is still served.
            let _ = cache.put(&domain, &at, &got);
            Ok(Arc::new(got.to_vec()))
        }
        .boxed()
        .shared()
    }

    /// Brings `blobs` into the cache in the background, in the order given where it matters
    /// (the first ranges go first), coalescing neighbours in each pack.
    pub async fn prefetch(&self, domain: &str, machine: &str, blobs: &[BlobRef]) -> Prefetched {
        self.bring(&self.background, domain, machine, blobs).await
    }

    /// Brings a snapshot's index pages into the cache, a machine's wake waiting on them.
    pub async fn index(&self, domain: &str, machine: &str, pages: &[BlobRef]) -> Prefetched {
        self.bring(&self.index, domain, machine, pages).await
    }

    async fn bring(
        &self,
        lane: &Arc<Semaphore>,
        domain: &str,
        machine: &str,
        blobs: &[BlobRef],
    ) -> Prefetched {
        let started = Instant::now();
        let mut report = Prefetched::default();
        let mut wanted: Vec<BlobRef> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for b in blobs {
            if !seen.insert(b.id) {
                continue;
            }
            if self.cache.locate(domain, &b.id).is_some()
                || self.pending(&(Arc::from(domain), b.id)).is_some()
            {
                report.already += 1;
                continue;
            }
            wanted.push(*b);
        }
        let ranges = coalesce(&wanted);
        let tasks = ranges.into_iter().map(|range| {
            let domain: Arc<str> = Arc::from(domain);
            let machine = machine.to_string();
            async move { self.fetch_range(lane, domain, &machine, range).await }
        });
        let results = futures_util::future::join_all(tasks).await;
        for r in results {
            match r {
                Ok((blobs, bytes)) => {
                    report.blobs += blobs;
                    report.bytes += bytes;
                    report.gets += 1;
                }
                Err(n) => report.failed += n,
            }
        }
        report.ms = started.elapsed().as_millis() as u64;
        report
    }

    async fn fetch_range(
        &self,
        lane: &Arc<Semaphore>,
        domain: Arc<str>,
        machine: &str,
        range: Range,
    ) -> std::result::Result<(u64, u64), u64> {
        let permit = lane
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| range.blobs.len() as u64)?;
        let objects = self.objects.clone();
        let (pack, start, len) = (range.pack, range.start, range.end - range.start);
        let machine_s = machine.to_string();
        let whole: Shared<BoxFuture<'static, std::result::Result<Bytes, String>>> = async move {
            let _permit = permit;
            objects
                .get(&machine_s, pack, start, len)
                .await
                .map_err(|e| e.to_string())
        }
        .boxed()
        .shared();
        let mut mine = Vec::new();
        let mut coming = Coming {
            fetcher: self,
            keys: Vec::new(),
        };
        {
            let mut inflight = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
            for b in &range.blobs {
                let key: Key = (domain.clone(), b.id);
                if inflight.contains_key(&key) {
                    continue;
                }
                let whole = whole.clone();
                let cache = self.cache.clone();
                let (d, b) = (domain.clone(), *b);
                let one: Pending = async move {
                    let all = whole.await?;
                    let from = (b.offset - start) as usize;
                    let sealed = all.slice(from..from + b.len as usize);
                    let _ = cache.put(&d, &b, &sealed);
                    Ok(Arc::new(sealed.to_vec()))
                }
                .boxed()
                .shared();
                inflight.insert(key.clone(), one.clone());
                coming.keys.push(key);
                mine.push(one);
            }
        }
        let got = whole.await;
        let mut blobs = 0;
        for one in mine {
            if one.await.is_ok() {
                blobs += 1;
            }
        }
        drop(coming);
        match got {
            Ok(bytes) => {
                self.background_gets.fetch_add(1, Ordering::Relaxed);
                self.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                Ok((blobs, bytes.len() as u64))
            }
            Err(_) => Err(range.blobs.len() as u64),
        }
    }
}

/// Blobs a fetch is bringing: no longer in flight once it ends, however it ends. One dropped
/// halfway (its machine's disk going away) once left its entry behind for good, and an entry
/// that had failed answered every later read of that blob with the same failure.
struct Coming<'a> {
    fetcher: &'a Fetcher,
    keys: Vec<Key>,
}

impl Drop for Coming<'_> {
    fn drop(&mut self) {
        let mut inflight = self
            .fetcher
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for key in &self.keys {
            inflight.remove(key);
        }
    }
}

/// A run of blobs of one pack fetched as one range.
#[derive(Debug, PartialEq, Eq)]
struct Range {
    pack: PackId,
    start: u64,
    end: u64,
    blobs: Vec<BlobRef>,
}

/// Groups blobs into ranges: same pack, at most [`GAP_MAX`] apart, at most [`RANGE_MAX`] long.
/// Ranges come in the order of their first blob in `blobs`.
fn coalesce(blobs: &[BlobRef]) -> Vec<Range> {
    // Where each blob comes first: looked up, never searched for (a memory checkpoint is a
    // hundred thousand of them).
    let mut first: HashMap<BlobId, usize> = HashMap::with_capacity(blobs.len());
    let mut by_pack: BTreeMap<PackId, Vec<BlobRef>> = BTreeMap::new();
    for (i, b) in blobs.iter().enumerate() {
        first.entry(b.id).or_insert(i);
        by_pack.entry(b.pack).or_default().push(*b);
    }
    let mut ranges: Vec<(usize, Range)> = Vec::new();
    for (pack, mut list) in by_pack {
        list.sort_by_key(|b| b.offset);
        let order_of = |b: &BlobRef| first[&b.id];
        let mut current: Option<(usize, Range)> = None;
        for b in list {
            let end = b.offset + u64::from(b.len);
            match &mut current {
                Some((order, r))
                    if b.offset <= r.end + GAP_MAX
                        && end - r.start <= RANGE_MAX
                        && b.offset >= r.start =>
                {
                    r.end = r.end.max(end);
                    r.blobs.push(b);
                    *order = (*order).min(order_of(&b));
                }
                _ => {
                    if let Some(done) = current.take() {
                        ranges.push(done);
                    }
                    current = Some((
                        order_of(&b),
                        Range {
                            pack,
                            start: b.offset,
                            end,
                            blobs: vec![b],
                        },
                    ));
                }
            }
        }
        if let Some(done) = current {
            ranges.push(done);
        }
    }
    ranges.sort_by_key(|(order, _)| *order);
    ranges.into_iter().map(|(_, r)| r).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(pack: u8, offset: u64, len: u32, id: u8) -> BlobRef {
        BlobRef {
            pack: PackId([pack; 16]),
            offset,
            len,
            id: BlobId([id; 32]),
        }
    }

    #[test]
    fn neighbours_in_a_pack_go_in_one_range_and_far_ones_dont() {
        let blobs = [
            b(1, 0, 100, 1),
            b(1, 100, 100, 2),
            b(1, 100 + 200 + GAP_MAX, 100, 3),
            b(3, 0, 10, 4),
            b(1, 50 << 20, 100, 5),
        ];
        let ranges = coalesce(&blobs);
        assert_eq!(ranges.len(), 4);
        assert_eq!(
            (ranges[0].start, ranges[0].end, ranges[0].blobs.len()),
            (0, 200, 2)
        );
        assert_eq!(ranges[1].blobs[0].id, BlobId([3; 32]));
        assert_eq!(ranges[2].pack, PackId([3; 16]));
        // Nothing longer than RANGE_MAX.
        let many: Vec<_> = (0..20u64)
            .map(|i| b(9, i << 20, 1 << 20, i as u8))
            .collect();
        let ranges = coalesce(&many);
        assert!(ranges.iter().all(|r| r.end - r.start <= RANGE_MAX));
        assert_eq!(ranges.iter().map(|r| r.blobs.len()).sum::<usize>(), 20);
    }
}

//! One volume of a machine: a block device whose clean chunks live in object storage (and the
//! host's cache) and whose dirty ones live on the host until a write-back puts them up.
//!
//! Each chunk is in one of three states:
//! - **clean**: it's what the base snapshot says (a blob, or a hole). Reads come from the
//!   host's cache, else object storage, on demand;
//! - **data**: written here since; its bytes are in the volume's data file (a sparse file in the
//!   machine's own encrypted dataset), at the chunk's offset;
//! - **zero**: discarded or zeroed here since.
//!
//! **Writes never wait for the network** unless they cover part of a clean chunk that holds data,
//! whose rest must be fetched first (once; then the chunk is local).
//!
//! **What survives a crash.** The state of every chunk is written to two maps: `live`, at every
//! change (it survives machined dying, since the kernel's page cache does), and `durable`, at
//! every flush, after the data file is synced (it survives the host losing power). After a
//! machined restart on the same boot the live map is used; after a reboot the durable one, so
//! exactly the writes acknowledged by a flush survive, as a disk's do.
//!
//! **Snapshots** ([`Volume::freeze`]): at one instant, every chunk that isn't clean is frozen.
//! The write-back then reads them; a write to a frozen chunk it hasn't read yet first copies the
//! chunk aside, so the snapshot is exactly the volume at that instant, and writes never wait for
//! it. Once the snapshot is in object storage (and the control plane took it), chunks not
//! written since become clean again and their bytes leave the data file.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::RwLock;

use crate::cache::Plain;
use crate::crypto::{BlobId, DomainKey};
use crate::fetch::{Fetcher, Prefetched};
use crate::format::{BlobRef, HotChunk};
use crate::{Error, Result};

const CLEAN: u8 = 0;
const DATA: u8 = 1;
const ZERO: u8 = 2;
/// Chunks fetched ahead of a read that missed the host's cache.
const READ_AHEAD: u32 = 8;
const STRIPES: usize = 4096;
/// The live map's first bytes: the boot it was written in.
const BOOT_LEN: usize = 64;

/// What every volume of one machine shares.
pub struct Ctx {
    pub machine: String,
    pub domain: Arc<str>,
    pub key: Arc<DomainKey>,
    pub fetcher: Arc<Fetcher>,
    pub plain: Arc<Plain>,
    /// Writes hold it shared; a freeze holds it alone for an instant, so a snapshot of all the
    /// machine's volumes is one instant.
    pub barrier: RwLock<()>,
    pub recorder: Recorder,
    /// This boot's id ([`boot_id`]): a live map is trusted only on the boot that wrote it.
    pub boot: Arc<str>,
    /// Set while the machine is let go of here ([`crate::Disks::let_go`]).
    pub gone: tokio::sync::watch::Sender<bool>,
}

impl Ctx {
    /// [`Fetcher::prefetch`] for this machine, dropped as soon as the machine is let go of.
    pub async fn prefetch(&self, blobs: &[BlobRef]) -> Prefetched {
        let mut gone = self.gone.subscribe();
        tokio::select! {
            biased;
            _ = gone.wait_for(|gone| *gone) => Prefetched::default(),
            done = self.fetcher.prefetch(&self.domain, &self.machine, blobs) => done,
        }
    }
}

/// The chunks a machine touches first after a wake, in order: its working set.
pub struct Recorder {
    inner: Mutex<RecorderInner>,
}

struct RecorderInner {
    until: Option<Instant>,
    seen: HashSet<HotChunk>,
    list: Vec<HotChunk>,
    /// A finished list the next snapshot takes.
    done: Option<Vec<HotChunk>>,
}

impl Default for Recorder {
    fn default() -> Self {
        Recorder {
            inner: Mutex::new(RecorderInner {
                until: None,
                seen: HashSet::new(),
                list: Vec::new(),
                done: None,
            }),
        }
    }
}

impl Recorder {
    /// Starts recording for `window` (a wake).
    pub fn arm(&self, window: Duration) {
        let mut r = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        r.until = Some(Instant::now() + window);
        r.seen.clear();
        r.list.clear();
    }

    fn touch(&self, volume: u8, chunk: u32) {
        let mut r = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(until) = r.until else { return };
        if Instant::now() >= until || r.list.len() >= crate::format::MAX_HOT {
            let list = std::mem::take(&mut r.list);
            r.until = None;
            r.seen.clear();
            r.done = Some(list);
            return;
        }
        let h = HotChunk { volume, chunk };
        if r.seen.insert(h) {
            r.list.push(h);
        }
    }

    /// The finished working set, once its window is over.
    pub fn take(&self) -> Option<Vec<HotChunk>> {
        let mut r = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(until) = r.until
            && Instant::now() >= until
        {
            let list = std::mem::take(&mut r.list);
            r.until = None;
            r.seen.clear();
            r.done = Some(list);
        }
        r.done.take()
    }

    /// Ends the window now (a sleep: what it read so far is the set).
    pub fn finish(&self) {
        let mut r = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if r.until.take().is_some() {
            let list = std::mem::take(&mut r.list);
            r.seen.clear();
            r.done = Some(list);
        }
    }
}

enum Captured {
    Data(Vec<u8>),
    Zero,
}

/// Where a frozen chunk's copy went: the volume's capture file (at the chunk's offset), or
/// nowhere (it was a hole).
#[derive(Clone, Copy)]
enum Aside {
    File,
    Zero,
}

struct Freeze {
    k: u64,
    member: HashSet<u32>,
    read: HashSet<u32>,
    captured: HashMap<u32, Aside>,
}

struct Meta {
    state: Vec<u8>,
    epoch: Vec<u64>,
    epoch_now: u64,
    /// Chunks whose state changed since the last flush.
    unflushed: HashSet<u32>,
    base: Vec<Option<BlobRef>>,
    freeze: Option<Freeze>,
    /// The freeze the base snapshot was taken at: every chunk that isn't clean was written
    /// after it.
    base_k: u64,
}

/// One chunk of a frozen snapshot, as the write-back reads it.
pub enum Frozen {
    Hole,
    Data(Vec<u8>),
}

/// The paths of a volume's files.
pub struct Files {
    pub data: PathBuf,
    pub live: PathBuf,
    pub durable: PathBuf,
    pub capture: PathBuf,
}

impl Files {
    pub fn in_dir(dir: &Path, name: &str) -> Files {
        Files {
            data: dir.join(format!("{name}.data")),
            live: dir.join(format!("{name}.live")),
            durable: dir.join(format!("{name}.durable")),
            capture: dir.join(format!("{name}.capture")),
        }
    }
}

pub struct Volume {
    ctx: Arc<Ctx>,
    pub index: u8,
    pub name: String,
    /// Bytes, a whole number of chunks. It only grows ([`Volume::grow`]).
    size: AtomicU64,
    pub chunk: u32,
    data: File,
    live: File,
    durable: File,
    /// Frozen chunks copied aside before a write, at their offsets (sparse, emptied by thaw).
    capture: File,
    meta: Mutex<Meta>,
    stripes: Vec<RwLock<()>>,
    /// A failed write left bytes this can't account for: nothing more is served until the volume
    /// is opened again, which puts its files right.
    broken: AtomicBool,
    /// Why the last request that failed did, for whoever has to say why the machine didn't start.
    trouble: Mutex<Option<(Instant, String)>>,
    /// Flushes begun, and (held while one runs) the last that finished: see [`Volume::flush`].
    flushes: AtomicU64,
    flushed: tokio::sync::Mutex<u64>,
}

/// This boot's id (Linux), so a live map is trusted only on the boot that wrote it.
pub fn boot_id() -> String {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "no-boot-id".into())
}

fn io(context: &str) -> impl Fn(std::io::Error) -> Error + '_ {
    move |e| Error::Io(std::io::Error::new(e.kind(), format!("{context}: {e}")))
}

/// The most given back of a file at once, and never across a multiple of it.
///
/// ZFS can stop for good, with every disk on the host, when a range is given back that spans two
/// or more of a file's level 2 indirect blocks while what was written there is still on its way
/// to the drives (openzfs/zfs#20398, in every release so far). One of those covers `recordsize` x
/// 2^20: 32 GiB with the host's 32 KiB records. Up to 8 GiB of them, ZFS frees in one step, and
/// never searches backwards for what to free, which has the same fault.
const GIVE_BACK: u64 = 8 << 30;

/// The same, for what was written a moment ago: one level 1 indirect block's worth (32 KiB
/// records), so ZFS never has to look for others in between.
const GIVE_BACK_FRESH: u64 = 32 << 20;

/// `len` bytes at `offset` as ranges that don't cross a multiple of `by`.
fn pieces(offset: u64, len: u64, by: u64) -> impl Iterator<Item = (u64, u64)> {
    let end = offset + len;
    let mut at = offset;
    std::iter::from_fn(move || {
        (at < end).then(|| {
            let n = (by - at % by).min(end - at);
            at += n;
            (at - n, n)
        })
    })
}

/// Gives a range of a file back (a hole), or writes zeros where holes can't be made.
fn zero_range(file: &File, offset: u64, len: u64) -> Result<()> {
    pieces(offset, len, GIVE_BACK).try_for_each(|(at, n)| zero_piece(file, at, n))
}

/// Empties a file that may hold a lot, written just now: never by truncating it whole (see
/// [`GIVE_BACK`]). Its length is `size` then.
fn empty(file: &File, size: u64) -> std::io::Result<()> {
    let was = file.metadata()?.len();
    #[cfg(target_os = "linux")]
    if pieces(0, was, GIVE_BACK).all(|(at, n)| punch(file, at, n)) {
        return file.set_len(size);
    }
    if was > 0 {
        file.set_len(0)?;
    }
    file.set_len(size)
}

/// Removes a file that may hold a lot, emptied first (see [`GIVE_BACK`]).
fn remove(path: &Path) -> std::io::Result<()> {
    let gone = |e: &std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
    match std::fs::OpenOptions::new().write(true).open(path) {
        Ok(f) => empty(&f, 0)?,
        Err(e) if gone(&e) => return Ok(()),
        Err(e) => return Err(e),
    }
    std::fs::remove_file(path).or_else(|e| if gone(&e) { Ok(()) } else { Err(e) })
}

/// Makes a hole; false where the filesystem can't.
#[cfg(target_os = "linux")]
fn punch(file: &File, offset: u64, len: u64) -> bool {
    use std::os::fd::AsRawFd;
    // SAFETY: a descriptor we own.
    let r = unsafe {
        libc::fallocate(
            file.as_raw_fd(),
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            offset as libc::off_t,
            len as libc::off_t,
        )
    };
    r == 0
}

fn zero_piece(file: &File, offset: u64, len: u64) -> Result<()> {
    #[cfg(target_os = "linux")]
    if punch(file, offset, len) {
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let hole = libc::fpunchhole_t {
            fp_flags: 0,
            reserved: 0,
            fp_offset: offset as libc::off_t,
            fp_length: len as libc::off_t,
        };
        // SAFETY: F_PUNCHHOLE reads one fpunchhole_t.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PUNCHHOLE, &hole) } == 0 {
            return Ok(());
        }
    }
    let zeros = vec![0u8; (len as usize).min(1 << 20)];
    let mut done = 0;
    while done < len {
        let n = (len - done).min(zeros.len() as u64) as usize;
        file.write_all_at(&zeros[..n], offset + done)
            .map_err(io("zeroing the data file"))?;
        done += n as u64;
    }
    Ok(())
}

pub fn all_zero(bytes: &[u8]) -> bool {
    let (head, words, tail) = unsafe { bytes.align_to::<u128>() };
    head.iter().all(|b| *b == 0) && words.iter().all(|w| *w == 0) && tail.iter().all(|b| *b == 0)
}

impl Volume {
    /// Opens (or makes) the volume's files. `base` is the snapshot it's over, a blob or hole per
    /// chunk. `fresh` discards whatever local state the files held (a volume adopted from a
    /// snapshot, or made new).
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        ctx: Arc<Ctx>,
        index: u8,
        name: &str,
        size: u64,
        chunk: u32,
        base: Vec<Option<BlobRef>>,
        files: &Files,
        fresh: bool,
    ) -> Result<Volume> {
        if chunk == 0 || !size.is_multiple_of(u64::from(chunk)) {
            return Err(Error::Invalid(format!(
                "volume {name}: {size} bytes isn't a whole number of {chunk}-byte chunks"
            )));
        }
        let n = u32::try_from(size / u64::from(chunk))
            .map_err(|_| Error::Invalid(format!("volume {name} is too large")))?;
        if base.len() != n as usize {
            return Err(Error::Invalid(format!(
                "volume {name}: a base of {} chunks, not {n}",
                base.len()
            )));
        }
        if fresh {
            for p in [&files.data, &files.live, &files.durable] {
                remove(p).map_err(io("clearing a volume"))?;
            }
        }
        let opts = || {
            let mut o = std::fs::OpenOptions::new();
            o.read(true).write(true).create(true).truncate(false);
            o
        };
        let data = opts()
            .open(&files.data)
            .map_err(io("opening a volume's data"))?;
        // A new data file is one hole already: nothing in it to clear.
        let new_data = data
            .metadata()
            .map_err(io("opening a volume's data"))?
            .len()
            == 0;
        data.set_len(size).map_err(io("sizing a volume's data"))?;
        let live = opts()
            .open(&files.live)
            .map_err(io("opening a volume's map"))?;
        let durable = opts()
            .open(&files.durable)
            .map_err(io("opening a volume's map"))?;
        let capture = opts()
            .open(&files.capture)
            .map_err(io("opening a volume's capture"))?;
        empty(&capture, size).map_err(io("emptying a volume's capture"))?;
        let boot = ctx.boot.clone();
        let mut header = [0u8; BOOT_LEN];
        let _ = live.read_at(&mut header, 0);
        let blen = boot.len().min(BOOT_LEN);
        let same_boot =
            header[..blen] == boot.as_bytes()[..blen] && header[blen..].iter().all(|b| *b == 0);
        let mut state = vec![CLEAN; n as usize];
        let (from, at) = if same_boot {
            (&live, BOOT_LEN as u64)
        } else {
            (&durable, 0)
        };
        let mut got = 0;
        while got < state.len() {
            let r = from
                .read_at(&mut state[got..], at + got as u64)
                .map_err(io("reading a volume's map"))?;
            if r == 0 {
                break;
            }
            got += r;
        }
        for s in &mut state {
            if *s > ZERO {
                return Err(Error::Corrupt(format!("volume {name}'s map holds {s}")));
            }
        }
        // The live map now says what this boot's volume is.
        let mut head = [0u8; BOOT_LEN];
        head[..boot.len().min(BOOT_LEN)]
            .copy_from_slice(&boot.as_bytes()[..boot.len().min(BOOT_LEN)]);
        live.write_all_at(&head, 0)
            .map_err(io("writing a volume's map"))?;
        live.write_all_at(&state, BOOT_LEN as u64)
            .map_err(io("writing a volume's map"))?;
        live.set_len(BOOT_LEN as u64 + u64::from(n))
            .map_err(io("writing a volume's map"))?;
        durable
            .set_len(u64::from(n))
            .map_err(io("writing a volume's map"))?;
        if !same_boot {
            durable
                .write_all_at(&state, 0)
                .map_err(io("writing a volume's map"))?;
        }
        // Clean chunks have no bytes in the data file (after a reboot, writes the durable map
        // doesn't know of go too).
        let mut run: Option<u32> = None;
        for c in (0..=n).filter(|_| !new_data) {
            let clean = c < n && state[c as usize] != DATA;
            match (clean, run) {
                (true, None) => run = Some(c),
                (false, Some(start)) => {
                    zero_range(
                        &data,
                        u64::from(start) * u64::from(chunk),
                        u64::from(c - start) * u64::from(chunk),
                    )?;
                    run = None;
                }
                _ => {}
            }
        }
        let epoch = state.iter().map(|s| u64::from(*s != CLEAN)).collect();
        Ok(Volume {
            ctx,
            index,
            name: name.to_string(),
            size: AtomicU64::new(size),
            chunk,
            data,
            live,
            durable,
            capture,
            meta: Mutex::new(Meta {
                state,
                epoch,
                epoch_now: 1,
                unflushed: HashSet::new(),
                base,
                freeze: None,
                base_k: 0,
            }),
            stripes: (0..STRIPES).map(|_| RwLock::new(())).collect(),
            broken: AtomicBool::new(false),
            trouble: Mutex::default(),
            flushes: AtomicU64::new(0),
            flushed: tokio::sync::Mutex::default(),
        })
    }

    /// Its size in bytes.
    pub fn size(&self) -> u64 {
        self.size.load(Ordering::Acquire)
    }

    pub fn chunks(&self) -> u32 {
        (self.size() / u64::from(self.chunk)) as u32
    }

    /// Makes it `size` bytes while it's in use: what's past its old end is holes. The caller
    /// keeps write-backs out ([`crate::Disks::grow`]). A size it already has is nothing to do.
    pub fn grow(&self, size: u64) -> Result<()> {
        let was = self.size();
        if size == was {
            return Ok(());
        }
        let n = u32::try_from(size / u64::from(self.chunk)).ok();
        let Some(n) = n.filter(|_| {
            size > was
                && size.is_multiple_of(u64::from(self.chunk))
                && size <= crate::format::MAX_VOLUME_BYTES
        }) else {
            return Err(Error::Invalid(format!(
                "volume {} of {was} bytes can't become {size}",
                self.name
            )));
        };
        // The files first: nobody asks past the old end until the size says so.
        self.data
            .set_len(size)
            .map_err(io("growing a volume's data"))?;
        self.live
            .set_len(BOOT_LEN as u64 + u64::from(n))
            .map_err(io("growing a volume's map"))?;
        self.durable
            .set_len(u64::from(n))
            .map_err(io("growing a volume's map"))?;
        let mut meta = self.meta();
        self.capture
            .set_len(size)
            .map_err(io("growing a volume's capture"))?;
        meta.state.resize(n as usize, CLEAN);
        meta.epoch.resize(n as usize, 0);
        meta.base.resize(n as usize, None);
        self.size.store(size, Ordering::Release);
        Ok(())
    }

    /// Whether it stopped serving (a failed write it couldn't undo): open it again.
    pub fn broken(&self) -> bool {
        self.broken.load(Ordering::Relaxed)
    }

    /// Notes why a request failed.
    pub(crate) fn failed(&self, error: &Error) {
        *self.trouble.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((Instant::now(), error.to_string()));
    }

    /// Why the last request that failed in the last `within` did.
    pub fn trouble(&self, within: Duration) -> Option<String> {
        let trouble = self.trouble.lock().unwrap_or_else(|e| e.into_inner());
        trouble
            .as_ref()
            .filter(|(at, _)| at.elapsed() < within)
            .map(|(_, why)| format!("{}: {why}", self.name))
    }

    /// Chunk `c`'s bytes in the data file after a write to them failed part way, under its write
    /// lock: a chunk that wasn't there yet is a hole again (its state still says where to read
    /// it), one that was may be half new, as on any disk, and counts as written since the last
    /// snapshot. Only when even that fails does the volume stop.
    fn undo(&self, c: u32) {
        let chunk = u64::from(self.chunk);
        let mut meta = self.meta();
        let undone = if meta.state[c as usize] == DATA {
            self.set_state(&mut meta, c, DATA)
        } else {
            zero_range(&self.data, u64::from(c) * chunk, chunk)
        };
        if undone.is_err() {
            self.broken.store(true, Ordering::Relaxed);
        }
    }

    fn meta(&self) -> std::sync::MutexGuard<'_, Meta> {
        self.meta.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn stripe(&self, c: u32) -> &RwLock<()> {
        &self.stripes[c as usize % STRIPES]
    }

    fn check(&self, offset: u64, len: u64) -> Result<()> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(Error::Invalid(format!(
                "volume {} stopped after a failed write",
                self.name
            )));
        }
        match offset.checked_add(len) {
            Some(end) if end <= self.size() => Ok(()),
            _ => Err(Error::Invalid(format!(
                "{len} bytes at {offset} is past volume {}'s end",
                self.name
            ))),
        }
    }

    /// The base blob of chunk `c`.
    pub fn base(&self, c: u32) -> Option<BlobRef> {
        self.meta().base[c as usize]
    }

    /// Every base blob, by chunk.
    pub fn base_all(&self) -> Vec<Option<BlobRef>> {
        self.meta().base.clone()
    }

    /// Chunks that aren't clean.
    pub fn dirty_chunks(&self) -> u32 {
        self.meta().state.iter().filter(|s| **s != CLEAN).count() as u32
    }

    /// The plaintext of a clean chunk (`None`: a hole).
    async fn base_plain(&self, c: u32) -> Result<Option<Arc<Vec<u8>>>> {
        match self.base(c) {
            Some(at) => self.plain_of(c, at).await.map(Some),
            None => Ok(None),
        }
    }

    /// The plaintext of chunk `c`'s blob `at`. It may come from object storage, which takes as
    /// long as it takes: never asked for under a lock a write or a freeze needs, or one chunk
    /// that's slow to come stops every write of the machine.
    async fn plain_of(&self, c: u32, at: BlobRef) -> Result<Arc<Vec<u8>>> {
        let ctx = &self.ctx;
        if let Some(p) = ctx.plain.get(&ctx.domain, &at.id) {
            return Ok(p);
        }
        let sealed = ctx.fetcher.demand(&ctx.domain, &ctx.machine, &at).await?;
        let plain = match ctx.key.open(&at.id, &sealed, self.chunk as usize) {
            Ok(p) => p,
            Err(e) => {
                // A damaged copy in the cache is dropped; the next read fetches it again.
                ctx.fetcher.cache().forget(&ctx.domain, &at.id);
                return Err(e);
            }
        };
        if plain.len() != self.chunk as usize {
            return Err(Error::Corrupt(format!(
                "chunk {c} of {} is {} bytes",
                self.name,
                plain.len()
            )));
        }
        let plain = Arc::new(plain);
        ctx.plain.put(&ctx.domain, at.id, plain.clone());
        Ok(plain)
    }

    /// The base blob of a chunk that's clean now.
    fn clean_base(&self, c: u32) -> Option<BlobRef> {
        let meta = self.meta();
        (meta.state[c as usize] == CLEAN)
            .then(|| meta.base[c as usize])
            .flatten()
    }

    /// What a write (or a zeroing) of `len` bytes at `offset` needs of the snapshot: the chunks
    /// at its ends that it covers only part of, when they're clean and hold data. Fetched here,
    /// before any lock.
    async fn ends(&self, offset: u64, len: u64) -> Result<Vec<(BlobRef, Arc<Vec<u8>>)>> {
        let chunk = u64::from(self.chunk);
        let end = offset + len;
        let mut parts = Vec::new();
        if !offset.is_multiple_of(chunk) || len < chunk {
            parts.push((offset / chunk) as u32);
        }
        if !end.is_multiple_of(chunk) {
            parts.push((end / chunk) as u32);
        }
        parts.dedup();
        let mut ends = Vec::new();
        for c in parts {
            if len > 0
                && let Some(at) = self.clean_base(c)
            {
                ends.push((at, self.plain_of(c, at).await?));
            }
        }
        Ok(ends)
    }

    /// The plaintext of clean chunk `c`, under its lock: one of `ends`, unless a write-back
    /// settled the chunk since (and then this host's cache has it).
    async fn rest_of(
        &self,
        c: u32,
        ends: &[(BlobRef, Arc<Vec<u8>>)],
    ) -> Result<Option<Arc<Vec<u8>>>> {
        let Some(at) = self.base(c) else {
            return Ok(None);
        };
        match ends.iter().find(|(e, _)| e.id == at.id) {
            Some((_, plain)) => Ok(Some(plain.clone())),
            None => self.plain_of(c, at).await.map(Some),
        }
    }

    /// Reads `buf.len()` bytes at `offset`.
    pub async fn read(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.check(offset, buf.len() as u64)?;
        let chunk = u64::from(self.chunk);
        let mut done = 0usize;
        while done < buf.len() {
            let at = offset + done as u64;
            let c = (at / chunk) as u32;
            let within = (at % chunk) as usize;
            let n = (buf.len() - done).min(self.chunk as usize - within);
            let out = &mut buf[done..done + n];
            self.ctx.recorder.touch(self.index, c);
            // What the chunk is, at one instant. A clean one's bytes are its blob's, whatever
            // is written to the chunk after that instant, so they're fetched without the lock.
            let blob = loop {
                let lock = self.stripe(c).read().await;
                let (state, base) = {
                    let meta = self.meta();
                    (meta.state[c as usize], meta.base[c as usize])
                };
                match (state, base) {
                    (DATA, _) => {
                        self.data
                            .read_exact_at(out, at)
                            .map_err(io("reading a volume"))?;
                        break None;
                    }
                    (ZERO, _) | (_, None) => {
                        out.fill(0);
                        break None;
                    }
                    (_, Some(blob)) => {
                        drop(lock);
                        self.read_ahead(c);
                        match self.plain_of(c, blob).await {
                            Ok(plain) => break Some(plain),
                            // Written or written back since: what it is now can be read.
                            Err(_) if self.clean_base(c) != Some(blob) => continue,
                            Err(e) => return Err(e),
                        }
                    }
                }
            };
            if let Some(plain) = blob {
                out.copy_from_slice(&plain[within..within + n]);
            }
            done += n;
        }
        Ok(())
    }

    /// A read of a clean chunk that isn't on this host: the chunks after it are likely next (a
    /// file, a directory's files, a memory image), so they're fetched in the background lane
    /// while this one comes in the demand lane.
    fn read_ahead(&self, c: u32) {
        let ctx = &self.ctx;
        let Some(at) = self.base(c) else { return };
        if ctx.plain.get(&ctx.domain, &at.id).is_some()
            || ctx.fetcher.cache().locate(&ctx.domain, &at.id).is_some()
        {
            return;
        }
        let end = c.saturating_add(READ_AHEAD).min(self.chunks());
        let next = self.blobs_of(c + 1..end);
        if next.is_empty() {
            return;
        }
        let ctx = ctx.clone();
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                ctx.prefetch(&next).await;
            });
        }
    }

    /// The current bytes of chunk `c` (under its stripe lock).
    async fn current(&self, c: u32) -> Result<Captured> {
        let state = self.meta().state[c as usize];
        match state {
            DATA => {
                let mut buf = vec![0u8; self.chunk as usize];
                self.data
                    .read_exact_at(&mut buf, u64::from(c) * u64::from(self.chunk))
                    .map_err(io("reading a volume"))?;
                Ok(Captured::Data(buf))
            }
            ZERO => Ok(Captured::Zero),
            _ => Ok(match self.base_plain(c).await? {
                Some(p) => Captured::Data(p.to_vec()),
                None => Captured::Zero,
            }),
        }
    }

    /// Copies a frozen chunk aside before its first write since the freeze. Under the chunk's
    /// write lock.
    async fn capture_if_frozen(&self, c: u32) -> Result<()> {
        {
            let meta = self.meta();
            let Some(f) = &meta.freeze else { return Ok(()) };
            let needed = f.member.contains(&c)
                && !f.read.contains(&c)
                && !f.captured.contains_key(&c)
                && meta.epoch[c as usize] <= f.k;
            if !needed {
                return Ok(());
            }
        }
        let aside = match self.current(c).await? {
            Captured::Data(d) => {
                self.capture
                    .write_all_at(&d, u64::from(c) * u64::from(self.chunk))
                    .map_err(io("copying a frozen chunk aside"))?;
                Aside::File
            }
            Captured::Zero => Aside::Zero,
        };
        let kept = match &mut self.meta().freeze {
            Some(f) => {
                f.captured.insert(c, aside);
                true
            }
            None => false,
        };
        // Thawed meanwhile: nobody reads the copy, and nobody else gives it back.
        if !kept && matches!(aside, Aside::File) {
            self.give_back(&[c]);
        }
        Ok(())
    }

    fn set_state(&self, meta: &mut Meta, c: u32, state: u8) -> Result<()> {
        meta.epoch[c as usize] = meta.epoch_now;
        if meta.state[c as usize] != state {
            meta.state[c as usize] = state;
            meta.unflushed.insert(c);
            self.live
                .write_all_at(&[state], BOOT_LEN as u64 + u64::from(c))
                .map_err(io("writing a volume's map"))?;
        }
        Ok(())
    }

    /// Writes `bytes` at `offset`.
    pub async fn write(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        self.check(offset, bytes.len() as u64)?;
        let ends = self.ends(offset, bytes.len() as u64).await?;
        let _barrier = self.ctx.barrier.read().await;
        let chunk = u64::from(self.chunk);
        let mut done = 0usize;
        while done < bytes.len() {
            let at = offset + done as u64;
            let c = (at / chunk) as u32;
            let within = (at % chunk) as usize;
            let n = (bytes.len() - done).min(self.chunk as usize - within);
            self.ctx.recorder.touch(self.index, c);
            let _w = self.stripe(c).write().await;
            self.capture_if_frozen(c).await?;
            let state = self.meta().state[c as usize];
            let start = u64::from(c) * chunk;
            if state == CLEAN && n < self.chunk as usize {
                // The rest of the chunk comes from its base (a hole is already zeros here).
                if let Some(p) = self.rest_of(c, &ends).await? {
                    self.data.write_all_at(&p, start).map_err(|e| {
                        self.undo(c);
                        io("writing a volume")(e)
                    })?;
                }
            }
            self.data
                .write_all_at(&bytes[done..done + n], at)
                .map_err(|e| {
                    self.undo(c);
                    io("writing a volume")(e)
                })?;
            let mut meta = self.meta();
            self.set_state(&mut meta, c, DATA)?;
            done += n;
        }
        Ok(())
    }

    /// Zeros `len` bytes at `offset` (a discard or write-zeroes): whole chunks become holes.
    pub async fn zero(&self, offset: u64, len: u64) -> Result<()> {
        self.check(offset, len)?;
        let ends = self.ends(offset, len).await?;
        let _barrier = self.ctx.barrier.read().await;
        let chunk = u64::from(self.chunk);
        let mut done = 0u64;
        while done < len {
            let at = offset + done;
            let c = (at / chunk) as u32;
            let within = at % chunk;
            let n = (len - done).min(chunk - within);
            let _w = self.stripe(c).write().await;
            self.capture_if_frozen(c).await?;
            let start = u64::from(c) * chunk;
            if n == chunk {
                zero_range(&self.data, start, chunk)?;
                let mut meta = self.meta();
                self.set_state(&mut meta, c, ZERO)?;
            } else {
                let state = self.meta().state[c as usize];
                if state == CLEAN {
                    match self.rest_of(c, &ends).await? {
                        Some(p) => self.data.write_all_at(&p, start).map_err(|e| {
                            self.undo(c);
                            io("writing a volume")(e)
                        })?,
                        None => {
                            // Zeros over a hole change nothing.
                            done += n;
                            continue;
                        }
                    }
                }
                if state != ZERO {
                    zero_range(&self.data, at, n)?;
                    let mut meta = self.meta();
                    self.set_state(&mut meta, c, DATA)?;
                }
            }
            done += n;
        }
        Ok(())
    }

    /// Makes every write so far survive the host losing power.
    ///
    /// One at a time: a second one beside a first finds nothing left to put in the map, and
    /// would say so before the first has written it. Those that waited share the next one, so
    /// many callers at once (a build's `fsync`s) cost a flush or two, not one each.
    pub async fn flush(&self) -> Result<()> {
        let next = self.flushes.load(Ordering::SeqCst) + 1;
        let mut finished = self.flushed.lock().await;
        if *finished >= next {
            return Ok(()); // One begun after this was called is done.
        }
        let this = self.flushes.fetch_add(1, Ordering::SeqCst) + 1;
        self.flush_now().await?;
        *finished = this;
        Ok(())
    }

    async fn flush_now(&self) -> Result<()> {
        // The chunks whose state changed before the data's sync starts: their bytes were
        // written before their state was, so the sync makes them durable, and only then does
        // the durable map say so. A chunk changed meanwhile waits for the next flush.
        let changed: Vec<u32> = self.meta().unflushed.drain().collect();
        let result = self.flush_changed(&changed).await;
        if result.is_err() {
            self.meta().unflushed.extend(changed);
        }
        result
    }

    async fn flush_changed(&self, changed: &[u32]) -> Result<()> {
        let data = self.data.try_clone().map_err(io("flushing a volume"))?;
        tokio::task::spawn_blocking(move || data.sync_data())
            .await
            .map_err(|_| Error::Closed)?
            .map_err(io("flushing a volume"))?;
        if changed.is_empty() {
            return Ok(());
        }
        let states: Vec<u8> = {
            let meta = self.meta();
            changed.iter().map(|c| meta.state[*c as usize]).collect()
        };
        for (c, s) in changed.iter().zip(states) {
            self.durable
                .write_all_at(&[s], u64::from(*c))
                .map_err(io("writing a volume's map"))?;
        }
        let durable = self.durable.try_clone().map_err(io("flushing a volume"))?;
        tokio::task::spawn_blocking(move || durable.sync_data())
            .await
            .map_err(|_| Error::Closed)?
            .map_err(io("flushing a volume"))
    }

    /// Freezes every chunk that isn't clean, at this instant (the caller holds the machine's
    /// barrier alone). Returns them.
    pub fn freeze(&self) -> Vec<u32> {
        let mut meta = self.meta();
        let k = meta.epoch_now;
        meta.epoch_now += 1;
        let member: Vec<u32> = (0..meta.state.len() as u32)
            .filter(|c| meta.state[*c as usize] != CLEAN)
            .collect();
        meta.freeze = Some(Freeze {
            k,
            member: member.iter().copied().collect(),
            read: HashSet::new(),
            captured: HashMap::new(),
        });
        member
    }

    /// Chunk `c` as it was at the freeze.
    pub async fn frozen(&self, c: u32) -> Result<Frozen> {
        let _r = self.stripe(c).read().await;
        let aside = {
            let mut meta = self.meta();
            let epoch = meta.epoch[c as usize];
            let f = meta
                .freeze
                .as_mut()
                .ok_or_else(|| Error::Invalid("no freeze".into()))?;
            f.read.insert(c);
            match f.captured.get(&c) {
                Some(a) => Some(*a),
                None if epoch > f.k => {
                    return Err(Error::Invalid(format!(
                        "chunk {c} of {} changed without a copy",
                        self.name
                    )));
                }
                None => None,
            }
        };
        let copy = match aside {
            Some(Aside::Zero) => Captured::Zero,
            Some(Aside::File) => {
                let mut buf = vec![0u8; self.chunk as usize];
                self.capture
                    .read_exact_at(&mut buf, u64::from(c) * u64::from(self.chunk))
                    .map_err(io("reading a frozen chunk"))?;
                Captured::Data(buf)
            }
            None => self.current(c).await?,
        };
        Ok(match copy {
            Captured::Zero => Frozen::Hole,
            Captured::Data(d) if all_zero(&d) => Frozen::Hole,
            Captured::Data(d) => Frozen::Data(d),
        })
    }

    /// The freeze is over (everything frozen was read, or the write-back gave up). Returns its
    /// epoch.
    pub fn thaw(&self) -> Option<u64> {
        let f = self.meta().freeze.take()?;
        let mut copied: Vec<u32> = f
            .captured
            .iter()
            .filter(|(_, a)| matches!(a, Aside::File))
            .map(|(c, _)| *c)
            .collect();
        copied.sort_unstable();
        self.give_back(&copied);
        Some(f.k)
    }

    /// Gives back what the capture file holds of `chunks` (in order), and only that. What can't
    /// be given back only takes room until the next copy there, or the next open.
    fn give_back(&self, chunks: &[u32]) {
        let chunk = u64::from(self.chunk);
        for run in chunks.chunk_by(|a, b| a + 1 == *b) {
            let (at, len) = (u64::from(run[0]) * chunk, run.len() as u64 * chunk);
            for (at, n) in pieces(at, len, GIVE_BACK_FRESH) {
                let _ = zero_piece(&self.capture, at, n);
            }
        }
    }

    /// A snapshot taken at freeze `k` is in object storage and the control plane holds it:
    /// `blobs` is what each frozen chunk became. Its new base; chunks not written since become
    /// clean and their bytes leave the data file. The durable map says so before any bytes go.
    pub async fn settle(&self, k: u64, blobs: &[(u32, Option<BlobRef>)]) -> Result<()> {
        let mut cleaned = Vec::new();
        self.meta().base_k = k;
        for (c, at) in blobs {
            let _w = self.stripe(*c).write().await;
            let mut meta = self.meta();
            meta.base[*c as usize] = *at;
            if meta.epoch[*c as usize] <= k && meta.state[*c as usize] != CLEAN {
                meta.state[*c as usize] = CLEAN;
                meta.unflushed.remove(c);
                self.live
                    .write_all_at(&[CLEAN], BOOT_LEN as u64 + u64::from(*c))
                    .map_err(io("writing a volume's map"))?;
                self.durable
                    .write_all_at(&[CLEAN], u64::from(*c))
                    .map_err(io("writing a volume's map"))?;
                cleaned.push(*c);
            }
        }
        if cleaned.is_empty() {
            return Ok(());
        }
        let durable = self.durable.try_clone().map_err(io("settling a volume"))?;
        tokio::task::spawn_blocking(move || durable.sync_data())
            .await
            .map_err(|_| Error::Closed)?
            .map_err(io("settling a volume"))?;
        for c in cleaned {
            let _w = self.stripe(c).write().await;
            // Written again while the map was synced: its bytes stay.
            if self.meta().state[c as usize] == CLEAN {
                zero_range(
                    &self.data,
                    u64::from(c) * u64::from(self.chunk),
                    u64::from(self.chunk),
                )?;
            }
        }
        Ok(())
    }

    /// The chunks written since mark `k` (a move's increment): read each with
    /// [`Volume::chunk_now`]. Not a point in time: a chunk written while it's read is sent again
    /// by the next increment, and the last one is taken with the machine stopped.
    pub fn changed_since(&self, k: u64) -> Vec<u32> {
        let meta = self.meta();
        (0..meta.epoch.len() as u32)
            .filter(|c| meta.epoch[*c as usize] > k)
            .collect()
    }

    /// Chunk `c`'s bytes now (a hole when they're all zeros).
    pub async fn chunk_now(&self, c: u32) -> Result<Frozen> {
        if c >= self.chunks() {
            return Err(Error::Invalid(format!(
                "chunk {c} is past volume {}'s end",
                self.name
            )));
        }
        let _r = self.stripe(c).read().await;
        Ok(match self.current(c).await? {
            Captured::Zero => Frozen::Hole,
            Captured::Data(d) if all_zero(&d) => Frozen::Hole,
            Captured::Data(d) => Frozen::Data(d),
        })
    }

    /// Marks a point in the volume's history (a move's increment is what changed after it).
    pub fn mark(&self) -> u64 {
        let mut meta = self.meta();
        let k = meta.epoch_now;
        meta.epoch_now += 1;
        k
    }

    /// The epoch every chunk that isn't clean is newer than: the base snapshot's.
    pub fn base_mark(&self) -> u64 {
        self.meta().base_k
    }

    /// Takes a chunk a move's source sent (its bytes, or a hole).
    pub async fn put_chunk(&self, c: u32, chunk: Frozen) -> Result<()> {
        if c >= self.chunks() {
            return Err(Error::Invalid(format!(
                "chunk {c} is past volume {}'s end",
                self.name
            )));
        }
        let start = u64::from(c) * u64::from(self.chunk);
        match chunk {
            Frozen::Hole => self.zero(start, u64::from(self.chunk)).await,
            Frozen::Data(d) if d.len() == self.chunk as usize => self.write(start, &d).await,
            Frozen::Data(d) => Err(Error::Invalid(format!("a chunk of {} bytes", d.len()))),
        }
    }

    /// The base blobs of `chunks` (for a prefetch), skipping holes and chunks that aren't clean.
    pub fn blobs_of(&self, chunks: impl IntoIterator<Item = u32>) -> Vec<BlobRef> {
        let meta = self.meta();
        chunks
            .into_iter()
            .filter(|c| (*c as usize) < meta.state.len() && meta.state[*c as usize] == CLEAN)
            .filter_map(|c| meta.base[c as usize])
            .collect()
    }

    /// Every clean, stored chunk's blob, in order.
    pub fn all_blobs(&self) -> Vec<BlobRef> {
        self.blobs_of(0..self.chunks())
    }

    pub fn ids(&self) -> Vec<BlobId> {
        self.meta().base.iter().flatten().map(|b| b.id).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    #[test]
    fn what_is_given_back_never_crosses_a_boundary() {
        let all: Vec<_> = pieces(5 * GIB, 100 * GIB, GIVE_BACK).collect();
        assert_eq!(all[0], (5 * GIB, 3 * GIB));
        assert_eq!(all.last(), Some(&(104 * GIB, GIB)));
        let mut at = 5 * GIB;
        for (start, len) in all {
            assert_eq!(start, at, "in order, with nothing left out");
            assert!(len > 0);
            assert_eq!(start / GIVE_BACK, (start + len - 1) / GIVE_BACK);
            at += len;
        }
        assert_eq!(at, 105 * GIB);
        assert_eq!(pieces(0, 0, GIVE_BACK).count(), 0);
        assert_eq!(pieces(4096, 4096, GIVE_BACK).count(), 1);
    }

    #[test]
    fn an_emptied_file_reads_as_zeros_and_a_removed_one_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        // Over a boundary, sparse.
        file.write_all_at(&[7; 8192], GIVE_BACK - 4096).unwrap();
        file.write_all_at(&[7; 4096], 0).unwrap();
        empty(&file, GIVE_BACK + 8192).unwrap();
        assert_eq!(file.metadata().unwrap().len(), GIVE_BACK + 8192);
        let mut buf = [1; 8192];
        for at in [0, GIVE_BACK - 4096, GIVE_BACK] {
            file.read_exact_at(&mut buf, at).unwrap();
            assert!(all_zero(&buf), "at {at}");
        }
        remove(&path).unwrap();
        assert!(!path.exists());
        remove(&path).unwrap();
    }
}

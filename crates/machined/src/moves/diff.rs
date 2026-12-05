//! A memory image sent as what changed since a base the target already holds: files cut into
//! 64 KiB blocks hashed with xxh3 in parallel, only differing blocks sent (zstd), or, when most
//! blocks moved (the layout shifted), zstd with the base file as its dictionary (as `zstd
//! --patch-from` does). All of it blocking: run it on a blocking thread.
//!
//! The receiving side never trusts a length it's sent: a file grows only to its announced
//! length, a block record is at most one compressed block, and a decompressed block at most
//! [`BLOCK`].

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;

use xxhash_rust::xxh3::xxh3_64;

use super::wire::Encoding;

pub const BLOCK: usize = 64 << 10;
/// zstd level for blocks and whole files: fast, since this runs in the pause.
const LEVEL: i32 = 1;
/// Past this share of changed blocks, a patch is tried instead.
const PATCH_ABOVE: f64 = 0.5;
/// zstd's dictionary window tops out at 2 GiB.
const PATCH_MAX: u64 = (1 << 31) - 1;
const RECORD_HEAD: usize = 12;

fn threads() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .clamp(1, 8)
}

fn blocks(len: u64) -> u64 {
    len.div_ceil(BLOCK as u64)
}

/// xxh3 of each block of the file, read in parallel.
pub fn hashes(path: &Path) -> io::Result<Vec<u64>> {
    let file = File::open(path)?;
    let n = blocks(file.metadata()?.len()) as usize;
    let per = n.div_ceil(threads()).max(1);
    let mut out = vec![0u64; n];
    std::thread::scope(|scope| {
        let handles: Vec<_> = out
            .chunks_mut(per)
            .enumerate()
            .map(|(i, part)| {
                let file = &file;
                scope.spawn(move || -> io::Result<()> {
                    let mut buf = vec![0u8; BLOCK];
                    for (j, slot) in part.iter_mut().enumerate() {
                        let offset = ((i * per + j) * BLOCK) as u64;
                        let got = read_block(file, offset, &mut buf)?;
                        *slot = xxh3_64(&buf[..got]);
                    }
                    Ok(())
                })
            })
            .collect();
        handles.into_iter().try_for_each(|h| {
            h.join()
                .unwrap_or_else(|_| Err(io::Error::other("a hasher panicked")))
        })
    })?;
    Ok(out)
}

fn read_block(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
    let mut got = 0;
    while got < buf.len() {
        let n = file.read_at(&mut buf[got..], offset + got as u64)?;
        if n == 0 {
            break;
        }
        got += n;
    }
    Ok(got)
}

/// The blocks of `new` that differ from the base's (or lie past its end).
pub fn changed(base: &[u64], new: &Path) -> io::Result<Vec<u64>> {
    let now = hashes(new)?;
    Ok(now
        .iter()
        .enumerate()
        .filter(|(i, h)| base.get(*i) != Some(h))
        .map(|(i, _)| i as u64)
        .collect())
}

/// How to send `new` given its base's hashes.
pub fn choose(base: Option<(&[u64], u64)>, new_len: u64, changed: usize) -> Encoding {
    let Some((_, base_len)) = base else {
        return Encoding::Whole;
    };
    let total = blocks(new_len).max(1) as f64;
    if changed as f64 / total > PATCH_ABOVE && base_len <= PATCH_MAX && new_len <= PATCH_MAX {
        Encoding::Patch
    } else {
        Encoding::Blocks
    }
}

/// Block records for the changed blocks, compressed in parallel, in block order.
pub fn encode_blocks(
    new: &Path,
    changed: &[u64],
    mut out: impl FnMut(Vec<u8>) -> io::Result<()>,
) -> io::Result<()> {
    let file = File::open(new)?;
    let per = changed.len().div_ceil(threads()).max(1);
    // Batches keep memory to a few MB per thread at a time.
    for batch in changed.chunks(per * threads() * 4) {
        let records: Vec<io::Result<Vec<u8>>> = std::thread::scope(|scope| {
            let handles: Vec<_> = batch
                .chunks(per.min(batch.len()).max(1))
                .map(|part| {
                    let file = &file;
                    scope.spawn(move || -> io::Result<Vec<u8>> {
                        let mut buf = vec![0u8; BLOCK];
                        let mut records = Vec::new();
                        for &index in part {
                            let got = read_block(file, index * BLOCK as u64, &mut buf)?;
                            let z = zstd::bulk::compress(&buf[..got], LEVEL)?;
                            records.extend_from_slice(&index.to_le_bytes());
                            records.extend_from_slice(&(z.len() as u32).to_le_bytes());
                            records.extend_from_slice(&z);
                        }
                        Ok(records)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(io::Error::other("a compressor panicked")))
                })
                .collect()
        });
        for r in records {
            out(r?)?;
        }
    }
    Ok(())
}

/// A writer that hands out what it's given in chunks.
struct Chunks<F: FnMut(Vec<u8>) -> io::Result<()>> {
    out: F,
    buf: Vec<u8>,
}

impl<F: FnMut(Vec<u8>) -> io::Result<()>> Write for Chunks<F> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(bytes);
        if self.buf.len() >= super::wire::MAX_DATA {
            self.flush()?;
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            (self.out)(std::mem::take(&mut self.buf))?;
        }
        Ok(())
    }
}

/// zstd of the whole file, streamed out in chunks.
pub fn encode_whole(new: &Path, out: impl FnMut(Vec<u8>) -> io::Result<()>) -> io::Result<()> {
    let mut chunks = Chunks {
        out,
        buf: Vec::new(),
    };
    zstd::stream::copy_encode(File::open(new)?, &mut chunks, LEVEL)?;
    chunks.flush()
}

fn window_log(len: u64) -> u32 {
    (64 - len.max(1 << 20).leading_zeros()).clamp(20, 31)
}

/// zstd of `new` with `base` as its dictionary.
pub fn encode_patch(
    base: &Path,
    new: &Path,
    out: impl FnMut(Vec<u8>) -> io::Result<()>,
) -> io::Result<()> {
    let dictionary = std::fs::read(base)?;
    let len = std::fs::metadata(new)?.len().max(dictionary.len() as u64);
    let mut chunks = Chunks {
        out,
        buf: Vec::new(),
    };
    {
        let mut encoder =
            zstd::stream::write::Encoder::with_ref_prefix(&mut chunks, LEVEL, &dictionary)?;
        encoder.long_distance_matching(true)?;
        encoder.window_log(window_log(len))?;
        io::copy(&mut File::open(new)?, &mut encoder)?;
        encoder.finish()?;
    }
    chunks.flush()
}

/// Writes the file `out` (at most `len` bytes) from what `input` carries. For `blocks` the file
/// starts as the base (the caller's own copy, changed in place); for `patch`, the base is the
/// dictionary.
pub fn apply(
    encoding: Encoding,
    base: Option<&Path>,
    out: &Path,
    len: u64,
    mut input: impl Read,
) -> io::Result<()> {
    let bounded = |r: &mut dyn Read, w: &mut File| -> io::Result<()> {
        let n = io::copy(&mut r.take(len + 1), w)?;
        if n != len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the file is {n} bytes, not the {len} announced"),
            ));
        }
        Ok(())
    };
    match encoding {
        Encoding::Whole => {
            let mut file = File::create(out)?;
            let mut decoder = zstd::stream::read::Decoder::new(input)?;
            decoder.window_log_max(31)?;
            bounded(&mut decoder, &mut file)
        }
        Encoding::Patch => {
            let base = base.ok_or_else(|| io::Error::other("a patch needs its base"))?;
            let dictionary = std::fs::read(base)?;
            let mut file = File::create(out)?;
            let mut decoder = zstd::stream::read::Decoder::with_ref_prefix(
                io::BufReader::new(input),
                &dictionary,
            )?;
            decoder.window_log_max(31)?;
            bounded(&mut decoder, &mut file)
        }
        Encoding::Blocks => {
            let base = base.ok_or_else(|| io::Error::other("blocks need their base"))?;
            if base != out {
                std::fs::copy(base, out)?;
            }
            let file = OpenOptions::new().write(true).open(out)?;
            let max_record = zstd::zstd_safe::compress_bound(BLOCK);
            let mut head = [0u8; RECORD_HEAD];
            let mut z = Vec::with_capacity(max_record);
            loop {
                match input.read_exact(&mut head) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(e) => return Err(e),
                }
                let index = u64::from_le_bytes(head[..8].try_into().expect("8 bytes"));
                let size = u32::from_le_bytes(head[8..].try_into().expect("4 bytes")) as usize;
                let offset = index
                    .checked_mul(BLOCK as u64)
                    .filter(|o| *o < len)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "a block past the file")
                    })?;
                if size > max_record {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "a block record past its bound",
                    ));
                }
                z.resize(size, 0);
                input.read_exact(&mut z)?;
                let block = zstd::bulk::decompress(&z, BLOCK)?;
                if offset + block.len() as u64 > len {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "a block past the file",
                    ));
                }
                file.write_all_at(&block, offset)?;
            }
            file.set_len(len)?;
            file.sync_all()
        }
    }
}

/// A `Read` over chunks sent from async code (`blocking_recv` on a blocking thread).
pub struct ChannelReader {
    rx: tokio::sync::mpsc::Receiver<Vec<u8>>,
    chunk: Vec<u8>,
    at: usize,
}

impl ChannelReader {
    pub fn new(rx: tokio::sync::mpsc::Receiver<Vec<u8>>) -> ChannelReader {
        ChannelReader {
            rx,
            chunk: Vec::new(),
            at: 0,
        }
    }
}

impl Read for ChannelReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.at >= self.chunk.len() {
            match self.rx.blocking_recv() {
                Some(chunk) => {
                    self.chunk = chunk;
                    self.at = 0;
                }
                None => return Ok(0),
            }
        }
        let n = buf.len().min(self.chunk.len() - self.at);
        buf[..n].copy_from_slice(&self.chunk[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn noise(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed | 1;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    fn collect(
        f: impl FnOnce(&mut dyn FnMut(Vec<u8>) -> io::Result<()>) -> io::Result<()>,
    ) -> Vec<u8> {
        let mut all = Vec::new();
        f(&mut |c| {
            all.extend(c);
            Ok(())
        })
        .unwrap();
        all
    }

    #[test]
    fn only_changed_blocks_travel_and_rebuild_the_image() {
        let dir = tempfile::tempdir().unwrap();
        let (base, new) = (dir.path().join("base"), dir.path().join("new"));
        let old = noise(40 * BLOCK + 123, 7);
        std::fs::write(&base, &old).unwrap();
        let mut now = old.clone();
        now[3 * BLOCK + 5..3 * BLOCK + 900].fill(0xaa);
        now[17 * BLOCK] ^= 1;
        now.extend(noise(2 * BLOCK, 9)); // it grew
        std::fs::write(&new, &now).unwrap();

        let base_hashes = hashes(&base).unwrap();
        assert_eq!(base_hashes.len(), 41);
        let changed = changed(&base_hashes, &new).unwrap();
        assert_eq!(changed, [3, 17, 40, 41, 42]);
        assert_eq!(
            choose(
                Some((&base_hashes, old.len() as u64)),
                now.len() as u64,
                changed.len()
            ),
            Encoding::Blocks
        );
        let records = collect(|out| encode_blocks(&new, &changed, out));
        assert!(records.len() < 6 * BLOCK);

        // The target applies them to its own copy of the base.
        let copy = dir.path().join("image");
        std::fs::copy(&base, &copy).unwrap();
        apply(
            Encoding::Blocks,
            Some(&copy),
            &copy,
            now.len() as u64,
            &records[..],
        )
        .unwrap();
        assert_eq!(std::fs::read(&copy).unwrap(), now);

        // It shrinks too.
        std::fs::write(&new, &old[..10 * BLOCK]).unwrap();
        let changed = super::changed(&base_hashes, &new).unwrap();
        assert!(changed.is_empty());
        std::fs::copy(&base, &copy).unwrap();
        apply(
            Encoding::Blocks,
            Some(&copy),
            &copy,
            10 * BLOCK as u64,
            &[][..],
        )
        .unwrap();
        assert_eq!(std::fs::read(&copy).unwrap(), &old[..10 * BLOCK]);
    }

    #[test]
    fn a_shifted_layout_goes_as_a_patch_from_the_base() {
        let dir = tempfile::tempdir().unwrap();
        let (base, new) = (dir.path().join("base"), dir.path().join("new"));
        let old = noise(20 * BLOCK, 3);
        std::fs::write(&base, &old).unwrap();
        // Everything moved by 100 bytes: every block differs, but it's all in the base.
        let mut now = vec![1u8; 100];
        now.extend_from_slice(&old);
        std::fs::write(&new, &now).unwrap();
        let base_hashes = hashes(&base).unwrap();
        let changed = changed(&base_hashes, &new).unwrap();
        assert_eq!(changed.len(), 21);
        assert_eq!(
            choose(
                Some((&base_hashes, old.len() as u64)),
                now.len() as u64,
                changed.len()
            ),
            Encoding::Patch
        );
        let patch = collect(|out| encode_patch(&base, &new, out));
        assert!(patch.len() < BLOCK, "the patch is {} bytes", patch.len());
        let out = dir.path().join("out");
        apply(
            Encoding::Patch,
            Some(&base),
            &out,
            now.len() as u64,
            &patch[..],
        )
        .unwrap();
        assert_eq!(std::fs::read(&out).unwrap(), now);
    }

    #[test]
    fn lengths_from_the_sender_are_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let (src, out) = (dir.path().join("src"), dir.path().join("out"));
        std::fs::write(&src, noise(3 * BLOCK, 5)).unwrap();
        let whole = collect(|o| encode_whole(&src, o));
        // A file longer than announced is refused.
        let e = apply(Encoding::Whole, None, &out, BLOCK as u64, &whole[..]).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
        apply(Encoding::Whole, None, &out, 3 * BLOCK as u64, &whole[..]).unwrap();
        assert_eq!(std::fs::read(&out).unwrap(), std::fs::read(&src).unwrap());
        // A block record claiming 4 GiB, and a block past the file.
        std::fs::write(&out, vec![0u8; BLOCK]).unwrap();
        let mut huge = 0u64.to_le_bytes().to_vec();
        huge.extend(u32::MAX.to_le_bytes());
        assert!(apply(Encoding::Blocks, Some(&out), &out, BLOCK as u64, &huge[..]).is_err());
        let mut past = 9u64.to_le_bytes().to_vec();
        past.extend(4u32.to_le_bytes());
        past.extend([0u8; 4]);
        assert!(apply(Encoding::Blocks, Some(&out), &out, BLOCK as u64, &past[..]).is_err());
    }
}

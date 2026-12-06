//! What's in object storage: packs of sealed blobs, and the index (roots and pages) that says
//! which blob holds each chunk of each volume.
//!
//! - A **pack** is one object, written once by one write-back: `PACK_MAGIC`, then sealed blobs
//!   back to back, then a fixed [`Footer`] locating the snapshot's root. One write-back is one
//!   `PUT`, however many chunks changed.
//! - A **chunk** is a fixed-size piece of a volume (its root says the size). Chunks that are all
//!   zeros are holes: never stored, never fetched.
//! - A **page** maps [`PAGE_ENTRIES`] consecutive chunks of a volume to blobs ([`BlobRef`]).
//!   Pages are blobs too, so a page nothing in changed is the same blob in the next snapshot.
//! - A **root** is one snapshot of a machine: its volumes (size, chunk size, pages), the chunks
//!   it read first after its last wake (its working set, fetched first next time), and every
//!   pack any of its blobs is in, which is what garbage collection counts.
//!
//! A blob is addressed by its pack, offset and length, and named by its id: a reader fetches
//! exactly those bytes, and opening them with the id's key proves they're the blob.

use std::collections::BTreeSet;

use crate::crypto::BlobId;
use crate::{Error, Result};

pub const PACK_MAGIC: &[u8; 8] = b"RLPACK01";
const FOOTER_MAGIC: &[u8; 8] = b"RLROOT01";
const PAGE_MAGIC: &[u8; 4] = b"RLPG";
const ROOT_MAGIC: &[u8; 4] = b"RLRT";
/// Chunks per index page: 1 GiB of a volume at 1 MiB chunks.
pub const PAGE_ENTRIES: usize = 1024;
/// The most chunks a root's working set lists.
pub const MAX_HOT: usize = 16_384;
/// Bounds on what a root may claim, checked before anything is allocated from it.
pub const MAX_VOLUMES: usize = 8;
pub const MAX_PACKS: usize = 4096;
pub const MAX_CHUNK: u32 = 16 << 20;
pub const MIN_CHUNK: u32 = 64 << 10;
/// A volume of at most 64 TiB.
pub const MAX_VOLUME_BYTES: u64 = 64 << 40;
const REF_BYTES: usize = 16 + 8 + 4 + 32;

/// A pack's name: 16 random bytes, made by the host that writes it. Its object key is the
/// control plane's (`packs/<domain>/<hex>`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PackId(pub [u8; 16]);

impl PackId {
    pub fn random() -> PackId {
        let mut id = [0u8; 16];
        for b in &mut id {
            *b = fastrand::u8(..);
        }
        // Never the all-zero id, which encodes "no pack".
        id[0] |= 1;
        PackId(id)
    }

    pub fn hex(&self) -> String {
        hex::encode(self.0)
    }

    pub fn parse(hex_id: &str) -> Option<PackId> {
        let bytes = hex::decode(hex_id).ok()?;
        let id: [u8; 16] = bytes.try_into().ok()?;
        (id != [0; 16]).then_some(PackId(id))
    }
}

impl std::fmt::Debug for PackId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.hex())
    }
}

/// Where a blob is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BlobRef {
    pub pack: PackId,
    pub offset: u64,
    pub len: u32,
    pub id: BlobId,
}

impl BlobRef {
    fn put(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.pack.0);
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.len.to_le_bytes());
        out.extend_from_slice(&self.id.0);
    }

    fn take(r: &mut Reader<'_>) -> Result<BlobRef> {
        let pack = PackId(r.array()?);
        if pack.0 == [0; 16] {
            return Err(Error::Corrupt("a reference to no pack".into()));
        }
        Ok(BlobRef {
            pack,
            offset: r.u64()?,
            len: r.u32()?,
            id: BlobId(r.array()?),
        })
    }
}

/// [`PAGE_ENTRIES`] chunks of a volume: each a blob, or a hole (zeros).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub entries: Vec<Option<BlobRef>>,
}

impl Page {
    pub fn empty() -> Page {
        Page {
            entries: vec![None; PAGE_ENTRIES],
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.iter().all(Option::is_none)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + PAGE_ENTRIES / 8 + PAGE_ENTRIES * REF_BYTES / 4);
        out.extend_from_slice(PAGE_MAGIC);
        out.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        put_bitmap(&mut out, self.entries.iter().map(Option::is_some));
        for r in self.entries.iter().flatten() {
            r.put(&mut out);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Page> {
        let mut r = Reader(bytes);
        if r.take(4)? != PAGE_MAGIC {
            return Err(Error::Corrupt("not an index page".into()));
        }
        let n = r.u32()? as usize;
        if n != PAGE_ENTRIES {
            return Err(Error::Corrupt(format!("a page of {n} entries")));
        }
        let present = take_bitmap(&mut r, n)?;
        let mut entries = Vec::with_capacity(n);
        for here in present {
            entries.push(if here {
                Some(BlobRef::take(&mut r)?)
            } else {
                None
            });
        }
        r.end()?;
        Ok(Page { entries })
    }
}

/// One volume of a snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VolumeRoot {
    pub name: String,
    pub size: u64,
    pub chunk: u32,
    /// One per [`PAGE_ENTRIES`] chunks; `None` is a page of holes.
    pub pages: Vec<Option<BlobRef>>,
}

impl VolumeRoot {
    pub fn chunks(size: u64, chunk: u32) -> u64 {
        size.div_ceil(u64::from(chunk))
    }

    pub fn page_count(size: u64, chunk: u32) -> usize {
        Self::chunks(size, chunk).div_ceil(PAGE_ENTRIES as u64) as usize
    }
}

/// A chunk in a working set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HotChunk {
    pub volume: u8,
    pub chunk: u32,
}

/// One snapshot of a machine's volumes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Root {
    pub machine: String,
    pub generation: u64,
    pub seq: u64,
    pub created_ms: u64,
    pub volumes: Vec<VolumeRoot>,
    /// What the machine read first after its last wake, in order: fetched first next time.
    pub hot: Vec<HotChunk>,
    /// Every pack holding a blob this root reaches (its pages and their chunks).
    pub packs: BTreeSet<PackId>,
}

impl Root {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(ROOT_MAGIC);
        out.push(1);
        put_str(&mut out, &self.machine);
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        out.extend_from_slice(&self.created_ms.to_le_bytes());
        out.push(self.volumes.len() as u8);
        for v in &self.volumes {
            put_str(&mut out, &v.name);
            out.extend_from_slice(&v.size.to_le_bytes());
            out.extend_from_slice(&v.chunk.to_le_bytes());
            out.extend_from_slice(&(v.pages.len() as u32).to_le_bytes());
            put_bitmap(&mut out, v.pages.iter().map(Option::is_some));
            for p in v.pages.iter().flatten() {
                p.put(&mut out);
            }
        }
        out.extend_from_slice(&(self.hot.len() as u32).to_le_bytes());
        for h in &self.hot {
            out.push(h.volume);
            out.extend_from_slice(&h.chunk.to_le_bytes());
        }
        out.extend_from_slice(&(self.packs.len() as u32).to_le_bytes());
        for p in &self.packs {
            out.extend_from_slice(&p.0);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Root> {
        let mut r = Reader(bytes);
        if r.take(4)? != ROOT_MAGIC || r.u8()? != 1 {
            return Err(Error::Corrupt("not a root".into()));
        }
        let machine = r.str()?;
        let generation = r.u64()?;
        let seq = r.u64()?;
        let created_ms = r.u64()?;
        let n = r.u8()? as usize;
        if n > MAX_VOLUMES {
            return Err(Error::Corrupt(format!("a root of {n} volumes")));
        }
        let mut volumes = Vec::with_capacity(n);
        for _ in 0..n {
            let name = r.str()?;
            let size = r.u64()?;
            let chunk = r.u32()?;
            if !(MIN_CHUNK..=MAX_CHUNK).contains(&chunk)
                || !chunk.is_power_of_two()
                || size > MAX_VOLUME_BYTES
            {
                return Err(Error::Corrupt(format!(
                    "volume {name}: {size} bytes in chunks of {chunk}"
                )));
            }
            let count = r.u32()? as usize;
            if count != VolumeRoot::page_count(size, chunk) {
                return Err(Error::Corrupt(format!("volume {name}: {count} pages")));
            }
            let present = take_bitmap(&mut r, count)?;
            let mut pages = Vec::with_capacity(count);
            for here in present {
                pages.push(if here {
                    Some(BlobRef::take(&mut r)?)
                } else {
                    None
                });
            }
            volumes.push(VolumeRoot {
                name,
                size,
                chunk,
                pages,
            });
        }
        let hot_n = r.u32()? as usize;
        if hot_n > MAX_HOT || hot_n * 5 > r.0.len() {
            return Err(Error::Corrupt(format!("a working set of {hot_n}")));
        }
        let mut hot = Vec::with_capacity(hot_n);
        for _ in 0..hot_n {
            hot.push(HotChunk {
                volume: r.u8()?,
                chunk: r.u32()?,
            });
        }
        let packs_n = r.u32()? as usize;
        if packs_n > MAX_PACKS || packs_n * 16 > r.0.len() {
            return Err(Error::Corrupt(format!("a root naming {packs_n} packs")));
        }
        let mut packs = BTreeSet::new();
        for _ in 0..packs_n {
            packs.insert(PackId(r.array()?));
        }
        r.end()?;
        Ok(Root {
            machine,
            generation,
            seq,
            created_ms,
            volumes,
            hot,
            packs,
        })
    }
}

/// The last [`Footer::LEN`] bytes of a pack: where its root is, so a pack can be read without
/// anything else (a suffix `GET`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Footer {
    pub root_offset: u64,
    pub root_len: u32,
    pub root_id: BlobId,
}

impl Footer {
    pub const LEN: usize = 8 + 8 + 4 + 32;

    pub fn encode(&self) -> [u8; Footer::LEN] {
        let mut out = [0u8; Footer::LEN];
        out[..8].copy_from_slice(FOOTER_MAGIC);
        out[8..16].copy_from_slice(&self.root_offset.to_le_bytes());
        out[16..20].copy_from_slice(&self.root_len.to_le_bytes());
        out[20..].copy_from_slice(&self.root_id.0);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Footer> {
        let mut r = Reader(bytes);
        if r.take(8)? != FOOTER_MAGIC {
            return Err(Error::Corrupt("not a pack's footer".into()));
        }
        let f = Footer {
            root_offset: r.u64()?,
            root_len: r.u32()?,
            root_id: BlobId(r.array()?),
        };
        r.end()?;
        Ok(f)
    }
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    out.push(b.len().min(255) as u8);
    out.extend_from_slice(&b[..b.len().min(255)]);
}

fn put_bitmap(out: &mut Vec<u8>, bits: impl Iterator<Item = bool>) {
    let mut byte = 0u8;
    let mut n = 0;
    for bit in bits {
        if bit {
            byte |= 1 << (n % 8);
        }
        n += 1;
        if n % 8 == 0 {
            out.push(byte);
            byte = 0;
        }
    }
    if n % 8 != 0 {
        out.push(byte);
    }
}

fn take_bitmap(r: &mut Reader<'_>, n: usize) -> Result<Vec<bool>> {
    let bytes = r.take(n.div_ceil(8))?;
    Ok((0..n).map(|i| bytes[i / 8] & (1 << (i % 8)) != 0).collect())
}

/// Reads untrusted bytes, failing on anything short.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.0.len() < n {
            return Err(Error::Corrupt("cut short".into()));
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("took N bytes"))
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn str(&mut self) -> Result<String> {
        let n = self.u8()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| Error::Corrupt("a name".into()))
    }

    fn end(&self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::Corrupt(format!("{} bytes too many", self.0.len())))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob(n: u8) -> BlobRef {
        BlobRef {
            pack: PackId([n | 1; 16]),
            offset: u64::from(n) * 1000,
            len: 4096 + u32::from(n),
            id: BlobId([n; 32]),
        }
    }

    #[test]
    fn pages_and_roots_round_trip_and_refuse_garbage() {
        let mut page = Page::empty();
        page.entries[0] = Some(blob(1));
        page.entries[1023] = Some(blob(2));
        let bytes = page.encode();
        assert_eq!(Page::decode(&bytes).unwrap(), page);
        assert!(Page::decode(&bytes[..bytes.len() - 1]).is_err());
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(Page::decode(&longer).is_err());

        let root = Root {
            machine: "m_a".into(),
            generation: 3,
            seq: 9,
            created_ms: 1,
            volumes: vec![VolumeRoot {
                name: "home".into(),
                size: 3 << 30,
                chunk: 1 << 20,
                pages: vec![Some(blob(3)), None, Some(blob(5))],
            }],
            hot: vec![HotChunk {
                volume: 0,
                chunk: 7,
            }],
            packs: [blob(3).pack, blob(5).pack].into_iter().collect(),
        };
        let bytes = root.encode();
        assert_eq!(Root::decode(&bytes).unwrap(), root);
        assert!(Root::decode(&bytes[..10]).is_err());
        // A root can't claim more than its bytes hold.
        let mut lying = bytes.clone();
        let at = lying.len() - 4 - 2 * 16;
        lying[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(Root::decode(&lying).is_err());

        let f = Footer {
            root_offset: 8,
            root_len: 100,
            root_id: BlobId([9; 32]),
        };
        assert_eq!(Footer::decode(&f.encode()).unwrap(), f);
    }
}

//! Sealing blobs (chunks, index pages, roots) before they leave the host.
//!
//! Every blob is **convergent within one account's domain**: its id is a keyed hash of its
//! plaintext (`HMAC-SHA256(id_key, plaintext)`), and it's encrypted with a key derived from that
//! id (`HMAC-SHA256(enc_key, id)`, AES-256-GCM, the id as associated data). The same plaintext in
//! one domain is the same blob, so it's stored once; another domain's keys make other ids and
//! other ciphertext, so nothing is shared, or comparable, across accounts.
//!
//! Each key seals exactly one plaintext (the key is a function of it), so the nonce is fixed:
//! GCM's rule (never two plaintexts under one key and nonce) holds by construction.
//!
//! What someone who can read object storage, without the domain's key, learns: which blobs of
//! one domain are equal (across its machines and snapshots), each blob's compressed size, and
//! which packs a snapshot references. Never a plaintext byte, and nothing across domains.
//! Plaintext is compressed (zstd) before it's sealed, as ZFS's raw sends were.

use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use aws_lc_rs::hmac;
use zeroize::Zeroizing;

use crate::{Error, Result};

/// A blob's id: the keyed hash of its plaintext.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobId(pub [u8; 32]);

impl BlobId {
    pub fn hex(&self) -> String {
        hex::encode(self.0)
    }
}

impl std::fmt::Debug for BlobId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", &self.hex()[..16])
    }
}

const FLAG_ZSTD: u8 = 1;
/// zstd's level: fast enough to seal a few hundred MB a second on one core.
const ZSTD_LEVEL: i32 = 1;
pub const TAG_LEN: usize = 16;

/// One account's keys. Held in memory only; never printed.
pub struct DomainKey {
    id: hmac::Key,
    enc: hmac::Key,
}

impl std::fmt::Debug for DomainKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DomainKey(<redacted>)")
    }
}

impl DomainKey {
    /// Both keys from the domain's 32-byte secret.
    pub fn new(secret: &[u8; 32]) -> DomainKey {
        let root = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let derive = |label: &[u8]| {
            let bytes = Zeroizing::new(hmac::sign(&root, label).as_ref().to_vec());
            hmac::Key::new(hmac::HMAC_SHA256, &bytes)
        };
        DomainKey {
            id: derive(b"roll lazy store v1: blob ids"),
            enc: derive(b"roll lazy store v1: blob keys"),
        }
    }

    /// Whether `other` is the same key (compared by what each makes of one fixed label, in
    /// constant time; neither key is exposed).
    pub fn same(&self, other: &DomainKey) -> bool {
        const LABEL: &[u8] = b"roll lazy store v1: same key";
        let (a, b) = (self.id(LABEL), other.id(LABEL));
        a.0.iter()
            .zip(b.0.iter())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
    }

    pub fn id(&self, plaintext: &[u8]) -> BlobId {
        let tag = hmac::sign(&self.id, plaintext);
        let mut id = [0u8; 32];
        id.copy_from_slice(tag.as_ref());
        BlobId(id)
    }

    fn cipher(&self, id: &BlobId) -> LessSafeKey {
        let key = Zeroizing::new(hmac::sign(&self.enc, &id.0).as_ref().to_vec());
        // A 32-byte key is always a valid AES-256 key.
        LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &key).expect("a 32-byte AES key"))
    }

    /// The sealed blob for `plaintext`, and its id.
    pub fn seal(&self, plaintext: &[u8]) -> (BlobId, Vec<u8>) {
        let id = self.id(plaintext);
        (id, self.seal_as(id, plaintext))
    }

    /// Seals `plaintext` whose id is already known.
    pub fn seal_as(&self, id: BlobId, plaintext: &[u8]) -> Vec<u8> {
        let compressed = zstd::bulk::compress(plaintext, ZSTD_LEVEL)
            .ok()
            .filter(|c| c.len() < plaintext.len());
        let (flag, body) = match &compressed {
            Some(c) => (FLAG_ZSTD, c.as_slice()),
            None => (0, plaintext),
        };
        let mut out = Vec::with_capacity(1 + body.len() + TAG_LEN);
        out.push(flag);
        out.extend_from_slice(body);
        let mut sealed = out.split_off(1);
        self.cipher(&id)
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key([0u8; 12]),
                Aad::from(id.0),
                &mut sealed,
            )
            .expect("sealing never fails for in-memory buffers");
        out.extend_from_slice(&sealed);
        out
    }

    /// Opens a sealed blob that should be `id`, whose plaintext is at most `max` bytes. Anything
    /// that isn't exactly what was sealed as `id` (a wrong object, a flipped byte, a blob of
    /// another domain) fails.
    pub fn open(&self, id: &BlobId, sealed: &[u8], max: usize) -> Result<Vec<u8>> {
        let (&flag, rest) = sealed
            .split_first()
            .ok_or_else(|| Error::Corrupt("an empty blob".into()))?;
        if rest.len() < TAG_LEN || rest.len() > max + TAG_LEN + 1024 {
            return Err(Error::Corrupt(format!(
                "a blob of {} bytes can't be {id:?}",
                sealed.len()
            )));
        }
        let mut buf = rest.to_vec();
        let plain = self
            .cipher(id)
            .open_in_place(
                Nonce::assume_unique_for_key([0u8; 12]),
                Aad::from(id.0),
                &mut buf,
            )
            .map_err(|_| Error::Corrupt(format!("blob {id:?} doesn't open with its key")))?;
        match flag {
            0 => Ok(plain.to_vec()),
            FLAG_ZSTD => zstd::bulk::decompress(plain, max)
                .map_err(|e| Error::Corrupt(format!("blob {id:?} doesn't decompress: {e}"))),
            other => Err(Error::Corrupt(format!("blob {id:?} has flags {other}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blob_opens_only_as_itself_and_only_in_its_domain() {
        let a = DomainKey::new(&[1; 32]);
        let b = DomainKey::new(&[2; 32]);
        let text = b"hello hello hello hello hello hello".repeat(100);
        let (id, sealed) = a.seal(&text);
        assert_eq!(a.open(&id, &sealed, text.len()).unwrap(), text);
        assert!(sealed.len() < text.len(), "compressed before sealing");
        assert!(
            !sealed.windows(5).any(|w| w == b"hello"),
            "no plaintext in a blob"
        );
        // Same plaintext, same domain: the same blob (dedupe). Another domain: nothing alike.
        assert_eq!(a.seal(&text), (id, sealed.clone()));
        let (other_id, other) = b.seal(&text);
        assert_ne!(other_id, id);
        assert_ne!(other, sealed);
        assert!(b.open(&id, &sealed, text.len()).is_err());
        assert!(a.open(&other_id, &other, text.len()).is_err());
        let mut flipped = sealed.clone();
        let last = flipped.len() - 1;
        flipped[last] ^= 1;
        assert!(a.open(&id, &flipped, text.len()).is_err());
        let (id2, _) = a.seal(b"something else");
        assert!(
            a.open(&id2, &sealed, text.len()).is_err(),
            "a blob under another id"
        );
    }

    #[test]
    fn incompressible_blobs_are_stored_as_they_are() {
        let k = DomainKey::new(&[3; 32]);
        let mut rng = fastrand::Rng::with_seed(7);
        let text: Vec<u8> = (0..4096).map(|_| rng.u8(..)).collect();
        let (id, sealed) = k.seal(&text);
        assert_eq!(sealed[0], 0);
        assert_eq!(sealed.len(), text.len() + 1 + TAG_LEN);
        assert_eq!(k.open(&id, &sealed, text.len()).unwrap(), text);
        assert!(
            k.open(&id, &sealed, 100).is_err(),
            "bounded by what it may be"
        );
    }
}

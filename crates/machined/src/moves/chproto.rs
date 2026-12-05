//! Cloud Hypervisor's live-migration protocol (`vm-migration/src/protocol.rs`), as far as a
//! relay between two VMMs needs it: every request and response is a 16-byte header (a `u16`
//! command or status, 6 bytes of padding or command headers, a `u64` payload length; both
//! VMMs' native byte order, little-endian on every host we run), then the payload. A `memory`
//! request's payload is a table of `(gpa, length)` ranges, followed by those ranges' bytes.
//!
//! The relay never allocates from these lengths: it copies exactly that many bytes through in
//! bounded chunks.

pub const HEADER: usize = 16;

pub const START: u16 = 1;
pub const CONFIG: u16 = 2;
pub const STATE: u16 = 3;
pub const MEMORY: u16 = 4;
pub const COMPLETE: u16 = 5;
pub const COMPLETE_PAUSED: u16 = 8;

pub const STATUS_OK: u16 = 1;
pub const STATUS_ERROR: u16 = 2;

/// One memory range in a `memory` request's table.
pub const RANGE: u64 = 16;

pub fn encode(code: u16, length: u64) -> [u8; HEADER] {
    let mut h = [0u8; HEADER];
    h[..2].copy_from_slice(&code.to_le_bytes());
    h[8..].copy_from_slice(&length.to_le_bytes());
    h
}

/// The command (or status) and payload length of a header.
pub fn decode(h: &[u8; HEADER]) -> (u16, u64) {
    let code = u16::from_le_bytes([h[0], h[1]]);
    let length = u64::from_le_bytes(h[8..].try_into().expect("8 bytes"));
    (code, length)
}

/// The bytes of one range entry: `gpa`, then `length`.
pub fn range(gpa: u64, length: u64) -> [u8; RANGE as usize] {
    let mut r = [0u8; RANGE as usize];
    r[..8].copy_from_slice(&gpa.to_le_bytes());
    r[8..].copy_from_slice(&length.to_le_bytes());
    r
}

pub fn range_length(r: &[u8; RANGE as usize]) -> u64 {
    u64::from_le_bytes(r[8..].try_into().expect("8 bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_are_cloud_hypervisors() {
        // `Request::complete()` as Cloud Hypervisor lays it out: command 5, no payload.
        assert_eq!(
            encode(COMPLETE, 0),
            [5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
        );
        let h = encode(MEMORY, 32);
        assert_eq!(decode(&h), (MEMORY, 32));
        assert_eq!(&h[8..], &32u64.to_le_bytes());
        assert_eq!(range_length(&range(0x1000, 4096)), 4096);
    }
}

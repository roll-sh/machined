//! A sleeping VM's snapshot (`<data>/checkpoints/<id>`) and the rule for when it's usable:
//! only once Cloud Hypervisor wrote it whole *and* the VMM it came from has ended, which the
//! `complete` marker says. A new snapshot removes the marker before anything else, and a
//! restore drops the snapshot once memory is copied back, so a crash at any point leaves
//! either a usable snapshot or none (and the next wake cold-boots).
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::io;
use std::path::Path;

pub const COMPLETE: &str = "complete";
/// What Cloud Hypervisor writes into a snapshot besides guest memory.
const FILES: &[&str] = &["config.json", "state.json"];

/// Whether the snapshot can be restored: marked complete, with Cloud Hypervisor's files.
pub fn usable(dir: &Path) -> bool {
    dir.join(COMPLETE).is_file() && FILES.iter().all(|f| dir.join(f).is_file())
}

/// An empty dir for a new snapshot, with no marker.
pub fn begin(dir: &Path) -> io::Result<()> {
    drop(dir)?;
    std::fs::create_dir_all(dir)
}

/// The guest's memory in a snapshot, as Cloud Hypervisor names it.
const MEMORY: &str = "memory-ranges";
/// What's looked at for zeros at a time: small enough to find nearly all of them, large enough
/// that a scattered guest doesn't leave the file in a million pieces.
const PIECE: usize = 64 << 10;

/// Makes the zeros in the snapshot's memory holes, and answers how many bytes they were. Memory
/// the guest gave back (its free page reports) is written as zeros, and a restore that copies them
/// takes it all from the host again: for good, as the guest's kernel thinks it's still given back.
/// A restore doesn't touch what's a hole.
pub fn drop_zeros(dir: &Path) -> io::Result<u64> {
    use std::os::unix::fs::FileExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join(MEMORY))?;
    let size = file.metadata()?.len();
    let mut buf = vec![0u8; 16 * PIECE];
    let (mut at, mut run, mut dropped) = (0u64, 0u64, 0u64);
    // `run` zeros end at `at`.
    let mut punch = |at: u64, run: &mut u64| -> io::Result<()> {
        if *run > 0 {
            make_hole(&file, at - *run, *run)?;
            dropped += *run;
            *run = 0;
        }
        Ok(())
    };
    while at < size {
        let n = (size - at).min(buf.len() as u64) as usize;
        file.read_exact_at(&mut buf[..n], at)?;
        for piece in buf[..n].chunks(PIECE) {
            if machined_lazy::volume::all_zero(piece) {
                run += piece.len() as u64;
            } else {
                punch(at, &mut run)?;
            }
            at += piece.len() as u64;
        }
    }
    punch(at, &mut run)?;
    Ok(dropped)
}

#[cfg(target_os = "linux")]
fn make_hole(file: &std::fs::File, at: u64, len: u64) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: a descriptor we own.
    let done = unsafe {
        libc::fallocate(
            file.as_raw_fd(),
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            at as libc::off_t,
            len as libc::off_t,
        )
    };
    if done == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Only hosts have snapshots; elsewhere the file stays as it is.
#[cfg(not(target_os = "linux"))]
fn make_hole(_: &std::fs::File, _: u64, _: u64) -> io::Result<()> {
    Ok(())
}

/// Marks the snapshot usable, durably. Call only after the VMM that wrote it has ended.
pub fn seal(dir: &Path) -> io::Result<()> {
    if !FILES.iter().all(|f| dir.join(f).is_file()) {
        return Err(io::Error::other("the snapshot is missing files"));
    }
    let marker = std::fs::File::create(dir.join(COMPLETE))?;
    marker.sync_all()?;
    std::fs::File::open(dir)?.sync_all()
}

/// Removes the snapshot. With lazy volumes the dir is the checkpoint volume's mountpoint: it's emptied,
/// not removed.
pub fn drop(dir: &Path) -> io::Result<()> {
    crate::files::clear_dir(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshots_zeros_are_holes_and_its_bytes_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(MEMORY);
        // Used, given back, used, a little given back, and zeros to an end that's no whole piece.
        let mut memory = vec![1u8; 2 << 20];
        memory.extend(vec![0u8; 8 << 20]);
        memory.extend(vec![2u8; PIECE]);
        memory.extend(vec![0u8; PIECE]);
        memory.extend(vec![3u8; 5000]);
        memory.resize(12 << 20, 0);
        memory.extend(vec![0u8; 4096]);
        std::fs::write(&path, &memory).unwrap();
        let zeros = (8 << 20) + PIECE + (2 << 20) - 3 * PIECE + 4096;
        assert_eq!(drop_zeros(dir.path()).unwrap(), zeros as u64);
        assert!(std::fs::read(&path).unwrap() == memory);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let held = std::fs::metadata(&path).unwrap().blocks() * 512;
            assert!(held < 3 << 20, "{held} bytes still held");
        }
    }

    #[test]
    fn only_a_sealed_whole_snapshot_is_usable() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("m_vm");
        assert!(!usable(&dir), "no snapshot at all");

        begin(&dir).unwrap();
        assert!(!usable(&dir), "an empty, unsealed one");
        assert!(
            seal(&dir).is_err(),
            "sealing what Cloud Hypervisor didn't write"
        );
        assert!(!usable(&dir));

        for f in FILES {
            std::fs::write(dir.join(f), b"{}").unwrap();
        }
        assert!(
            !usable(&dir),
            "written but not sealed (the VMM may still run)"
        );
        seal(&dir).unwrap();
        assert!(usable(&dir));

        // A broken one: a file gone after sealing.
        std::fs::remove_file(dir.join("state.json")).unwrap();
        assert!(!usable(&dir));

        // The next sleep starts by taking the marker away with everything else.
        std::fs::write(dir.join("state.json"), b"{}").unwrap();
        begin(&dir).unwrap();
        assert!(!dir.join(COMPLETE).exists());
        assert!(!usable(&dir));

        drop(&dir).unwrap();
        drop(&dir).unwrap();
        assert!(!dir.exists());
    }
}

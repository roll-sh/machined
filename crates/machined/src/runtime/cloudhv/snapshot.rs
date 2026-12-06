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

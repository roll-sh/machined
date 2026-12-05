//! Home disks (a directory per machine with an XFS project quota when the filesystem has
//! them) and the encryption check on the data dir.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

/// Bytes the directory's files take on disk, never following symlinks.
pub fn used(dir: &Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            total = total.saturating_add(meta.blocks().saturating_mul(512));
            if meta.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    total
}

#[cfg(target_os = "linux")]
pub use linux::*;

#[cfg(target_os = "linux")]
mod linux {
    use std::os::unix::fs::MetadataExt;
    use std::path::{Path, PathBuf};

    use anyhow::{Context, bail};
    use tokio::process::Command;
    use tracing::{info, warn};

    const XFS_MAGIC: i64 = 0x5846_5342;
    /// Project ids for homes are this plus the machine's slot.
    const PROJECT_BASE: u32 = 100_000;

    /// Refuses a data dir that isn't on a dm-crypt device, unless allowed.
    pub fn require_encrypted(data_dir: &Path, allow_unencrypted: bool) -> anyhow::Result<()> {
        let dev = std::fs::metadata(data_dir)
            .with_context(|| format!("reading {}", data_dir.display()))?
            .dev();
        let (major, minor) = (nix::sys::stat::major(dev), nix::sys::stat::minor(dev));
        let sys = PathBuf::from(format!("/sys/dev/block/{major}:{minor}"));
        if is_crypt(&sys, 0) {
            info!(data_dir = %data_dir.display(), "the data dir is on an encrypted device");
            return Ok(());
        }
        if allow_unencrypted {
            warn!(data_dir = %data_dir.display(), "the data dir is NOT on an encrypted device (--allow-unencrypted)");
            return Ok(());
        }
        bail!(
            "{} isn't on a dm-crypt device; machines' disks must be encrypted at rest \
             (--allow-unencrypted for development)",
            data_dir.display()
        )
    }

    /// A dm-crypt device, or a device (LVM, a partition) stacked on one.
    fn is_crypt(sys: &Path, depth: u32) -> bool {
        if depth > 8 {
            return false;
        }
        let uuid = std::fs::read_to_string(sys.join("dm/uuid")).unwrap_or_default();
        if uuid.starts_with("CRYPT-") {
            return true;
        }
        let Ok(slaves) = std::fs::read_dir(sys.join("slaves")) else {
            return false;
        };
        slaves.flatten().any(|s| {
            is_crypt(
                &Path::new("/sys/class/block").join(s.file_name()),
                depth + 1,
            )
        })
    }

    /// Whether the filesystem holding `dir` enforces XFS project quotas, and its mount point.
    pub fn project_quotas(dir: &Path) -> Option<PathBuf> {
        let fs = nix::sys::statfs::statfs(dir).ok()?;
        if fs.filesystem_type().0 as i64 != XFS_MAGIC {
            return None;
        }
        let dir = std::fs::canonicalize(dir).ok()?;
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
        let (mount, options) = mountinfo
            .lines()
            .filter_map(|line| {
                let fields: Vec<&str> = line.split(' ').collect();
                let mount = PathBuf::from(fields.get(4)?);
                let sep = fields.iter().position(|f| *f == "-")?;
                let super_options = fields.get(sep + 3)?.to_string();
                dir.starts_with(&mount).then_some((mount, super_options))
            })
            .max_by_key(|(mount, _)| mount.components().count())?;
        options
            .split(',')
            .any(|o| matches!(o, "prjquota" | "pquota" | "pqnoenforce"))
            .then_some(mount)
    }

    /// Puts a hard quota of `bytes` on `dir`. False when the filesystem can't enforce one.
    pub async fn set_quota(dir: &Path, slot: u32, bytes: u64) -> anyhow::Result<bool> {
        let Some(mount) = project_quotas(dir) else {
            return Ok(false);
        };
        let project = PROJECT_BASE + slot;
        let dir = dir.to_string_lossy();
        xfs_quota(&mount, &format!("project -s -p {dir} {project}")).await?;
        xfs_quota(&mount, &format!("limit -p bhard={bytes} {project}")).await?;
        Ok(true)
    }

    pub async fn clear_quota(dir: &Path, slot: u32) {
        let Some(mount) = project_quotas(dir) else {
            return;
        };
        let project = PROJECT_BASE + slot;
        if let Err(e) = xfs_quota(&mount, &format!("limit -p bhard=0 {project}")).await {
            warn!(error = %e, "clearing a quota");
        }
    }

    async fn xfs_quota(mount: &Path, command: &str) -> anyhow::Result<()> {
        let out = Command::new("xfs_quota")
            .arg("-x")
            .arg("-c")
            .arg(command)
            .arg(mount)
            .output()
            .await
            .context("running xfs_quota")?;
        if !out.status.success() {
            bail!(
                "xfs_quota {command}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(())
    }
}

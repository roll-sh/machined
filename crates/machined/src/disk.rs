//! Home disks (a directory per machine with an XFS project quota when the filesystem has
//! them) and the encryption check on the data and state dirs.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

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

/// A block device by its numbers (major, minor).
pub type DevNum = (u32, u32);

/// Whether a directory's storage is encrypted at rest: `Ok` with how, `Err` with why not. It is
/// when the block device under it is dm-crypt (or stacked on it: LVM, a partition), or when it's
/// a ZFS dataset whose pool's every device is. `sys` is sysfs' root, `mountinfo`
/// `/proc/self/mountinfo`, `dir` canonical and `dir_dev` its `st_dev`; `zpool_list` answers
/// `zpool list -v -H -P <pool>`, and `dev_of` a device path's `st_rdev`.
pub fn encryption(
    sys: &Path,
    mountinfo: &str,
    dir: &Path,
    dir_dev: DevNum,
    zpool_list: impl Fn(&str) -> Result<String, String>,
    dev_of: impl Fn(&Path) -> Option<DevNum>,
) -> Result<String, String> {
    let Some(dataset) = zfs_dataset(mountinfo, dir) else {
        return if crypt_device(sys, dir_dev) {
            Ok("on a dm-crypt device".into())
        } else {
            Err("isn't on a dm-crypt device".into())
        };
    };
    // A dataset's st_dev is an anonymous device with nothing under it in sysfs: its pool's
    // devices are what hold its blocks.
    let pool = dataset.split('/').next().unwrap_or_default();
    let listed =
        zpool_list(pool).map_err(|e| format!("is on ZFS pool {pool}, which can't be read: {e}"))?;
    let devices = pool_devices(&listed);
    if devices.is_empty() {
        return Err(format!("is on ZFS pool {pool}, which lists no devices"));
    }
    if let Some(plain) = devices
        .iter()
        .find(|d| !dev_of(d).is_some_and(|dev| crypt_device(sys, dev)))
    {
        return Err(format!(
            "is on ZFS pool {pool}, whose device {} isn't on dm-crypt",
            plain.display()
        ));
    }
    Ok(format!(
        "on ZFS pool {pool}, all of whose devices are dm-crypt"
    ))
}

/// The ZFS dataset holding `dir` (canonical), from mountinfo: the deepest mount containing it
/// (the last of equally deep ones, which is on top), if that's ZFS.
pub fn zfs_dataset(mountinfo: &str, dir: &Path) -> Option<String> {
    let mut best: Option<(usize, String, String)> = None;
    for line in mountinfo.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        let (Some(mount), Some(sep)) = (fields.get(4), fields.iter().position(|f| *f == "-"))
        else {
            continue;
        };
        let (Some(fstype), Some(source)) = (fields.get(sep + 1), fields.get(sep + 2)) else {
            continue;
        };
        let mount = PathBuf::from(unescape(mount));
        let depth = mount.components().count();
        if dir.starts_with(&mount) && best.as_ref().is_none_or(|(d, _, _)| depth >= *d) {
            best = Some((depth, fstype.to_string(), unescape(source)));
        }
    }
    let (_, fstype, source) = best?;
    (fstype == "zfs").then_some(source)
}

/// mountinfo writes space, tab, newline and backslash as octal escapes (`\040`).
fn unescape(field: &str) -> String {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let code = (bytes[i] == b'\\')
            .then(|| field.get(i + 1..i + 4))
            .flatten()
            .and_then(|c| u8::from_str_radix(c, 8).ok());
        match code {
            Some(b) => {
                out.push(b);
                i += 4;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A pool's devices from `zpool list -v -H -P`: every vdev row naming a path (data, log, cache
/// and spare devices alike: all hold the pool's data).
pub fn pool_devices(listed: &str) -> Vec<PathBuf> {
    listed
        .lines()
        .filter_map(|line| line.split('\t').map(str::trim).find(|f| !f.is_empty()))
        .filter(|name| name.starts_with('/'))
        .map(PathBuf::from)
        .collect()
}

/// A dm-crypt device, or a device (LVM, a partition) stacked on one. `sys` is sysfs' root.
pub fn crypt_device(sys: &Path, (major, minor): DevNum) -> bool {
    is_crypt(sys, &sys.join(format!("dev/block/{major}:{minor}")), 0)
}

fn is_crypt(sys: &Path, dev: &Path, depth: u32) -> bool {
    if depth > 8 {
        return false;
    }
    let uuid = fs::read_to_string(dev.join("dm/uuid")).unwrap_or_default();
    if uuid.starts_with("CRYPT-") {
        return true;
    }
    let Ok(slaves) = fs::read_dir(dev.join("slaves")) else {
        return false;
    };
    slaves
        .flatten()
        .any(|s| is_crypt(sys, &sys.join("class/block").join(s.file_name()), depth + 1))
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

    /// Refuses a directory (the data dir, the state dir) whose storage isn't encrypted at rest
    /// ([`super::encryption`]), unless allowed.
    pub fn require_encrypted(dir: &Path, allow_unencrypted: bool) -> anyhow::Result<()> {
        let canonical =
            std::fs::canonicalize(dir).with_context(|| format!("reading {}", dir.display()))?;
        let dev = std::fs::metadata(&canonical)?.dev();
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
        let verdict = super::encryption(
            Path::new("/sys"),
            &mountinfo,
            &canonical,
            numbers(dev),
            zpool_list,
            |device| std::fs::metadata(device).ok().map(|m| numbers(m.rdev())),
        );
        match verdict {
            Ok(how) => {
                info!(dir = %dir.display(), "encrypted at rest: {how}");
                Ok(())
            }
            Err(why) if allow_unencrypted => {
                warn!(dir = %dir.display(), "NOT encrypted at rest (--allow-unencrypted): it {why}");
                Ok(())
            }
            Err(why) => bail!(
                "{} {why}; machines' data must be encrypted at rest (the installer puts the \
                 pool on LUKS; --allow-unencrypted for development)",
                dir.display()
            ),
        }
    }

    fn numbers(dev: u64) -> super::DevNum {
        (
            nix::sys::stat::major(dev) as u32,
            nix::sys::stat::minor(dev) as u32,
        )
    }

    fn zpool_list(pool: &str) -> Result<String, String> {
        let out = std::process::Command::new("zpool")
            .args(["list", "-v", "-H", "-P", pool])
            .output()
            .map_err(|e| format!("running zpool: {e}"))?;
        if !out.status.success() {
            return Err(String::from_utf8_lossy(&out.stderr).trim().to_string());
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A sysfs with LUKS on two NVMe partitions (dm-0, dm-1), a plain partition (nvme0n1p2), and
    /// LVM on LUKS (dm-3 on dm-2).
    fn sysfs() -> tempfile::TempDir {
        let sys = tempfile::tempdir().unwrap();
        let dev = |name: &str, num: &str, uuid: Option<&str>, slaves: &[&str]| {
            let dir = sys.path().join("class/block").join(name);
            fs::create_dir_all(dir.join("slaves")).unwrap();
            for s in slaves {
                fs::create_dir_all(dir.join("slaves").join(s)).unwrap();
            }
            if let Some(uuid) = uuid {
                fs::create_dir_all(dir.join("dm")).unwrap();
                fs::write(dir.join("dm/uuid"), uuid).unwrap();
            }
            fs::create_dir_all(sys.path().join("dev/block")).unwrap();
            std::os::unix::fs::symlink(&dir, sys.path().join("dev/block").join(num)).unwrap();
        };
        dev("nvme0n1p2", "259:2", None, &[]);
        dev("nvme0n1p4", "259:4", None, &[]);
        dev("nvme1n1p4", "259:9", None, &[]);
        dev(
            "dm-0",
            "252:0",
            Some("CRYPT-LUKS2-aaaa-machined-aaaa"),
            &["nvme0n1p4"],
        );
        dev(
            "dm-1",
            "252:1",
            Some("CRYPT-LUKS2-bbbb-machined-bbbb"),
            &["nvme1n1p4"],
        );
        dev(
            "dm-2",
            "252:2",
            Some("CRYPT-LUKS2-cccc-root"),
            &["nvme0n1p2"],
        );
        dev("dm-3", "252:3", Some("LVM-xyz"), &["dm-2"]);
        sys
    }

    const MOUNTS: &str = "\
22 1 9:2 / / rw,relatime shared:1 - ext4 /dev/md2 rw
90 22 0:50 / /srv/machined rw,noatime shared:40 - zfs fleet/srv rw,xattr,posixacl
91 22 0:51 / /var/lib/machined rw,noatime shared:41 - zfs fleet/state rw,xattr,posixacl
92 22 252:3 / /mnt/lvm\\040data rw,relatime shared:42 - xfs /dev/mapper/vg-data rw
";

    fn devices(path: &Path) -> Option<DevNum> {
        Some(match path.to_str()? {
            "/dev/mapper/machined-aaaa" => (252, 0),
            "/dev/mapper/machined-bbbb" => (252, 1),
            "/dev/nvme1n1p4" => (259, 9),
            _ => return None,
        })
    }

    #[test]
    fn data_counts_as_encrypted_only_when_every_device_under_it_is_dm_crypt() {
        let sys = sysfs();
        let pool = |devs: &'static str| {
            move |name: &str| -> Result<String, String> {
                assert_eq!(name, "fleet");
                Ok(format!(
                    "fleet\t888G\t1.2G\t887G\t-\t-\t0%\t0%\t1.00x\tONLINE\t-\n\
                     \tmirror-0\t888G\t1.2G\t887G\t-\t-\t0%\t0.13%\t-\tONLINE\n{devs}"
                ))
            }
        };
        let check = |dir: &str, dev: DevNum, list: &dyn Fn(&str) -> Result<String, String>| {
            encryption(sys.path(), MOUNTS, Path::new(dir), dev, list, devices)
        };
        let both = "\t/dev/mapper/machined-aaaa\t888G\t-\t-\t-\t-\t-\t-\t-\tONLINE\n\
                    \t/dev/mapper/machined-bbbb\t888G\t-\t-\t-\t-\t-\t-\t-\tONLINE\n";
        let one_plain = "\t/dev/mapper/machined-aaaa\t888G\t-\t-\t-\t-\t-\t-\t-\tONLINE\n\
                         \t/dev/nvme1n1p4\t888G\t-\t-\t-\t-\t-\t-\t-\tONLINE\n";
        let with_plain_cache =
            format!("{both}cache\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-\n\t/dev/nvme1n1p4\t100G\n");

        // ZFS on LUKS: the data dir and the state dir, whatever their datasets' own st_dev.
        assert!(check("/srv/machined/images", (0, 50), &pool(both)).is_ok());
        assert!(check("/var/lib/machined", (0, 51), &pool(both)).is_ok());
        // Any device of the pool in the clear (a mirror half, a cache device) refuses it.
        let e = check("/srv/machined", (0, 50), &pool(one_plain)).unwrap_err();
        assert!(e.contains("/dev/nvme1n1p4 isn't on dm-crypt"), "{e}");
        assert!(check("/srv/machined", (0, 50), &pool(with_plain_cache.leak())).is_err());
        // A pool that lists nothing, or can't be read, isn't taken on trust.
        assert!(check("/srv/machined", (0, 50), &pool("")).is_err());
        assert!(check("/srv/machined", (0, 50), &|_: &str| Err("no pool".into())).is_err());
        // Not ZFS: the block device itself, through LVM and partitions.
        assert!(check("/mnt/lvm data/x", (252, 3), &pool("")).is_ok());
        assert!(
            check("/opt", (9, 2), &pool("")).is_err(),
            "the root's md is plain"
        );
    }
}

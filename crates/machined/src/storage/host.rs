//! Where a host's runtimes find machines' lazy volumes (Linux): each volume an NBD device served
//! by machined ([`machined_lazy::nbd`]), formatted ext4 by the host where the host reads it.
//!
//! - shared (gVisor): `home` at `<data>/machines/<id>/home`, `upper` (runsc's overlay) at
//!   `<data>/machines/<id>/overlay`, `ckpt` at `<data>/checkpoints/<id>`;
//! - vm (Cloud Hypervisor): `home.ext4`, `scratch.ext4` and `swap.img` in the machine's dir are
//!   links to the devices (the host formats home; the guest formats scratch and swap at each
//!   cold boot), `ckpt` mounted at `<data>/checkpoints/<id>`.
//!
//! Filesystems are mounted with `discard`: what a machine deletes becomes holes, which are
//! stored nowhere. A machine's own directory (what it wrote since its snapshot, and the
//! volumes' state) is `<data>/lazy/m/<id>`; with a ZFS root it's an encrypted dataset of its
//! own (AES-256-GCM, its raw key fed on stdin, never on disk), so the host keeps nothing of a
//! machine readable without the key. `devices.json` there names the devices it's served on, so
//! a restarted machined serves the same devices again (the kernel holds their I/O meanwhile,
//! up to `machined_lazy::nbd::linux::DEAD_CONN_SECS`).
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::path::PathBuf;

use machined_proto::Tier;

use crate::runtime::Machine;

#[derive(Clone, Debug)]
pub struct Layout {
    pub data_dir: PathBuf,
    /// The parent of machines' encrypted datasets (`fleet/m`), made by the installer with
    /// `mountpoint=none`. Without one, machines' directories are plain.
    pub zfs_root: Option<String>,
}

impl Layout {
    pub fn dir(&self, id: &str) -> PathBuf {
        self.data_dir.join("lazy").join("m").join(id)
    }

    pub fn dataset(&self, id: &str) -> Option<String> {
        self.zfs_root.as_ref().map(|root| format!("{root}/{id}"))
    }

    /// The volumes mounted on the host, and where.
    pub fn mounts(&self, machine: Machine<'_>) -> Vec<(&'static str, PathBuf)> {
        let id = machine.spec.id.as_str();
        let dir = self.data_dir.join("machines").join(id);
        let mut mounts = Vec::new();
        if machine.spec.tier == Tier::Shared {
            mounts.push(("home", dir.join("home")));
            mounts.push(("upper", dir.join("overlay")));
        }
        mounts.push(("ckpt", self.data_dir.join("checkpoints").join(id)));
        mounts
    }

    /// A VM's links to its devices, by volume.
    pub fn links(&self, machine: Machine<'_>) -> Vec<(&'static str, PathBuf)> {
        if machine.spec.tier != Tier::Vm {
            return Vec::new();
        }
        let dir = self.data_dir.join("machines").join(&machine.spec.id);
        vec![
            ("home", dir.join("home.ext4")),
            ("upper", dir.join("scratch.ext4")),
            ("swap", dir.join("swap.img")),
        ]
    }

    /// The volumes the host formats on a new machine.
    pub fn formatted(&self, machine: Machine<'_>) -> Vec<&'static str> {
        match machine.spec.tier {
            Tier::Shared => vec!["home", "upper", "ckpt"],
            Tier::Vm => vec!["home", "ckpt"],
        }
    }
}

/// How a machine's own data is kept: a disk's writes are mostly a few KiB, each synced, and a
/// block is read, compressed, encrypted and written again whole for each. With ZFS' own 128 KiB
/// and zstd, six times the cores went to the same saves, and a host with busy processors did less
/// than a third as many. Smaller blocks than these cost big files more than they save.
const DATASET: [(&str, &str); 2] = [("compression", "lz4"), ("recordsize", "32K")];

/// What to set on which dataset for all under a root to be kept as [`DATASET`] says, from
/// `zfs get -H -o name,property,value` of its properties.
fn unlike(got: &str, root: &str) -> Vec<(String, String)> {
    let line = |l: &str| {
        let mut f = l.split('\t');
        let (name, property, value) = (f.next()?, f.next()?, f.next()?);
        let wanted = DATASET.iter().find(|(p, _)| *p == property)?.1;
        (name != root && value != wanted)
            .then(|| (format!("{property}={wanted}"), name.to_string()))
    };
    got.lines().filter_map(line).collect()
}

/// Bytes in a block group of the filesystems made here (4 KiB blocks).
const EXT4_GROUP: u64 = 128 << 20;

/// The size in bytes of the ext4 this superblock (the 1024 bytes at 1024) is of.
fn ext4_bytes(superblock: &[u8; 1024]) -> Option<u64> {
    let u32_at = |at: usize| {
        u32::from_le_bytes([
            superblock[at],
            superblock[at + 1],
            superblock[at + 2],
            superblock[at + 3],
        ])
    };
    if superblock[0x38..0x3a] != [0x53, 0xef] {
        return None;
    }
    let log_block = u32_at(0x18);
    // Block numbers are 64 bits wide with the `64bit` feature.
    let high = if u32_at(0x60) & 0x80 != 0 {
        u32_at(0x150)
    } else {
        0
    };
    let blocks = u64::from(high) << 32 | u64::from(u32_at(0x4));
    (log_block <= 6).then(|| blocks.saturating_mul(1024 << log_block))
}

#[cfg(target_os = "linux")]
pub use linux::HostMount;

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::Stdio;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use machined_lazy::Disks;
    use machined_lazy::nbd::{self, Attached};
    use serde::{Deserialize, Serialize};
    use tokio::io::AsyncWriteExt;
    use tracing::{info, warn};

    use super::Layout;
    use crate::bundle::home_owner;
    use crate::keys::DiskKey;
    use crate::runtime::{Machine, Result, RuntimeError};
    use crate::storage::lazy::Mount;
    use crate::storage::{BoxFuture, safe_name};

    pub struct HostMount {
        layout: Layout,
        /// The runtime that serves the devices (and nothing else that could block).
        io: tokio::runtime::Handle,
        /// Each machine's devices while they're served.
        attached: Mutex<HashMap<String, Vec<Attached>>>,
    }

    /// `devices.json`: the devices a machine's volumes are served on, this boot.
    #[derive(Serialize, Deserialize)]
    struct Devices {
        boot: String,
        devices: Vec<(String, u32)>,
    }

    fn internal(message: impl Into<String>) -> RuntimeError {
        RuntimeError::internal(message)
    }

    fn check(id: &str) -> Result<()> {
        if safe_name(id) {
            Ok(())
        } else {
            Err(internal(format!("{id:?} isn't a usable machine id")))
        }
    }

    /// Runs `cmd <args>`, feeding `stdin` (a key) when given. Errors carry its stderr, which
    /// never holds the key.
    async fn run(cmd: &str, args: &[&str], stdin: Option<&[u8]>) -> Result<String> {
        // One that never ends would hold its machine's lock for good, and nothing could be done
        // with the machine any more, not even deleting it.
        match tokio::time::timeout(RUN_WITHIN, run_on(cmd, args, stdin)).await {
            Ok(result) => result,
            Err(_) => Err(internal(format!(
                "{cmd} {}: still running after {} minutes",
                args.first().copied().unwrap_or(""),
                RUN_WITHIN.as_secs() / 60
            ))),
        }
    }

    const RUN_WITHIN: Duration = Duration::from_secs(10 * 60);

    async fn run_on(cmd: &str, args: &[&str], stdin: Option<&[u8]>) -> Result<String> {
        let mut c = crate::child::tokio(cmd);
        c.args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .kill_on_drop(true);
        let mut child = c
            .spawn()
            .map_err(|e| internal(format!("running {cmd}: {e}")))?;
        if let (Some(bytes), Some(mut input)) = (stdin, child.stdin.take()) {
            input
                .write_all(bytes)
                .await
                .map_err(|e| internal(format!("{cmd}'s stdin: {e}")))?;
        }
        let out = child
            .wait_with_output()
            .await
            .map_err(|e| internal(format!("running {cmd}: {e}")))?;
        if !out.status.success() {
            let op = args.first().copied().unwrap_or("");
            return Err(internal(format!(
                "{cmd} {op}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    async fn zfs_get(property: &str, dataset: &str) -> Result<String> {
        Ok(run(
            "zfs",
            &["get", "-H", "-p", "-o", "value", property, dataset],
            None,
        )
        .await?
        .trim()
        .to_string())
    }

    /// `syncfs` on each of the machine's mounted volumes (a shared machine's), and `fsync` on
    /// each device a VM opens: everything written so far reaches the volumes.
    ///
    /// In processes of their own: they wait for disks that this process serves. A thread of ours
    /// that waits there can't be killed, so if this process ended meanwhile (a crash, the OOM
    /// killer), it would never quite end, and no new machined would be started to serve them.
    async fn sync_volumes(data: &Path, id: &str) -> Result<()> {
        let dir = data.join("machines").join(id);
        for path in [
            dir.join("home"),
            dir.join("overlay"),
            data.join("checkpoints").join(id),
        ] {
            if mounted(&path) {
                run("sync", &["-f", &path.to_string_lossy()], None).await?;
            }
        }
        for link in ["home.ext4", "scratch.ext4", "swap.img"] {
            let path = dir.join(link);
            if std::fs::symlink_metadata(&path).is_ok() {
                run("sync", &[&path.to_string_lossy()], None).await?;
            }
        }
        Ok(())
    }

    /// Whether `path` is a mount point now.
    fn mounted(path: &Path) -> bool {
        let Ok(info) = std::fs::read_to_string("/proc/self/mountinfo") else {
            return false;
        };
        let want = path.to_string_lossy();
        info.lines()
            .filter_map(|l| l.split(' ').nth(4))
            .any(|m| m == want)
    }

    /// `owner`: the uid and gid its root is given (a home's).
    async fn mkfs(device: &Path, owner: Option<(u32, u32)>) -> Result<()> {
        let mut extended = "lazy_itable_init=1,lazy_journal_init=1,nodiscard".to_string();
        if let Some((uid, gid)) = owner {
            extended = format!("root_owner={uid}:{gid},{extended}");
        }
        let device = device.to_string_lossy();
        run(
            "mkfs.ext4",
            &["-q", "-F", "-m", "0", "-E", &extended, &device],
            None,
        )
        .await
        .map(drop)
    }

    /// Whether the ext4 on `device` leaves a block group or more of its `size` bytes unused.
    async fn smaller_than_device(device: &Path, size: u64) -> Result<bool> {
        let device = device.to_path_buf();
        // Off the runtime: it reads one of our own devices.
        let has = tokio::task::spawn_blocking(move || {
            use std::os::unix::fs::FileExt;
            let mut superblock = [0u8; 1024];
            std::fs::File::open(&device)?.read_exact_at(&mut superblock, 1024)?;
            Ok::<_, std::io::Error>(super::ext4_bytes(&superblock))
        })
        .await
        .map_err(|e| internal(e.to_string()))?
        .map_err(|e| internal(format!("reading a filesystem's size: {e}")))?;
        // A last group too small to use is left out by resize2fs too.
        Ok(has.is_some_and(|has| has + super::EXT4_GROUP <= size))
    }

    /// Has the datasets made before [`super::DATASET`] kept like the new ones: what's written from
    /// now on is compressed so, and files made from now on have the new size of blocks.
    ///
    /// The pool too, which everything else of the host's is kept like: the cache and packs hold
    /// sealed bytes, which zstd only tried in vain.
    async fn lighten(root: String) {
        let pool = root.split('/').next().unwrap_or(&root);
        match run(
            "zfs",
            &["get", "-H", "-o", "value", "compression", pool],
            None,
        )
        .await
        {
            Ok(now) if now.trim() == "lz4" => {}
            _ => match run("zfs", &["set", "compression=lz4", pool], None).await {
                Ok(_) => info!(%pool, "the pool compresses the lighter way"),
                Err(e) => warn!(%pool, error = %e, "the pool compresses as before"),
            },
        }
        let properties = super::DATASET.map(|(p, _)| p).join(",");
        let args = ["get", "-H", "-r", "-d", "1", "-t", "filesystem", "-o"];
        let args = [&args[..], &["name,property,value", &properties, &root]].concat();
        let got = match run("zfs", &args, None).await {
            Ok(got) => got,
            Err(e) => return warn!(error = %e, "reading how machines' data is kept"),
        };
        let unlike = super::unlike(&got, &root);
        // One by one: each waits for the pool to write out.
        for (setting, dataset) in &unlike {
            if let Err(e) = run("zfs", &["set", setting, dataset], None).await {
                // Its machine may have been deleted meanwhile.
                warn!(%dataset, %setting, error = %e, "a machine's data is kept as before");
            }
        }
        if !unlike.is_empty() {
            info!(
                settings = unlike.len(),
                "machines' data is kept the lighter way"
            );
        }
    }

    impl HostMount {
        /// Checks the ZFS root exists, when there's one.
        pub async fn new(layout: Layout, io: tokio::runtime::Handle) -> anyhow::Result<HostMount> {
            if let Some(root) = &layout.zfs_root {
                run("zfs", &["list", "-H", root], None)
                    .await
                    .map_err(|e| anyhow::anyhow!("the ZFS root {root}: {e}"))?;
                info!(%root, "machines' own data is in encrypted ZFS datasets");
                tokio::spawn(lighten(root.clone()));
            }
            std::fs::create_dir_all(layout.data_dir.join("lazy").join("m"))?;
            Ok(HostMount {
                layout,
                io,
                attached: Mutex::default(),
            })
        }

        fn devices_file(&self, id: &str) -> PathBuf {
            self.layout.dir(id).join("devices.json")
        }

        /// The devices a previous machined served the volumes on, this boot.
        fn previous(&self, id: &str) -> HashMap<String, u32> {
            let Ok(bytes) = std::fs::read(self.devices_file(id)) else {
                return HashMap::new();
            };
            match serde_json::from_slice::<Devices>(&bytes) {
                Ok(d) if d.boot == machined_lazy::volume::boot_id() => {
                    d.devices.into_iter().collect()
                }
                _ => HashMap::new(),
            }
        }

        /// A sandbox that was just killed can still hold its disk: a process in a sync ends only
        /// once that's on the disk.
        async fn unmount(&self, path: &Path) -> Result<()> {
            let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while mounted(path) {
                match run("umount", &[&path.to_string_lossy()], None).await {
                    Ok(_) => break,
                    Err(e) if std::time::Instant::now() >= until => return Err(e),
                    Err(_) => tokio::time::sleep(std::time::Duration::from_millis(200)).await,
                }
            }
            Ok(())
        }
    }

    impl Mount for HostMount {
        fn open_dir<'a>(&'a self, id: &'a str, key: &'a DiskKey) -> BoxFuture<'a, Result<PathBuf>> {
            Box::pin(async move {
                check(id)?;
                let dir = self.layout.dir(id);
                let Some(ds) = self.layout.dataset(id) else {
                    std::fs::create_dir_all(&dir).map_err(|e| internal(e.to_string()))?;
                    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
                        .map_err(|e| internal(e.to_string()))?;
                    return Ok(dir);
                };
                let path = dir.to_string_lossy().into_owned();
                if zfs_get("type", &ds).await.is_err() {
                    let mountpoint = format!("mountpoint={path}");
                    let kept = super::DATASET.map(|(p, v)| format!("{p}={v}"));
                    let options = [
                        "encryption=aes-256-gcm",
                        "keyformat=raw",
                        "keylocation=prompt",
                        "canmount=noauto",
                        &mountpoint,
                    ];
                    let options = options.into_iter().chain(kept.iter().map(String::as_str));
                    let mut args = vec!["create"];
                    args.extend(options.flat_map(|o| ["-o", o]));
                    args.push(&ds);
                    run("zfs", &args, Some(key.bytes())).await?;
                } else if zfs_get("keystatus", &ds).await? != "available" {
                    run("zfs", &["load-key", "-L", "prompt", &ds], Some(key.bytes())).await?;
                }
                if zfs_get("mounted", &ds).await? != "yes" {
                    std::fs::create_dir_all(&dir).map_err(|e| internal(e.to_string()))?;
                    run("zfs", &["mount", &ds], None).await?;
                }
                Ok(dir)
            })
        }

        fn has_dir<'a>(&'a self, id: &'a str) -> BoxFuture<'a, bool> {
            Box::pin(async move {
                match self.layout.dataset(id) {
                    Some(ds) if safe_name(id) => zfs_get("type", &ds).await.is_ok(),
                    _ => Disks::exists(&self.layout.dir(id)),
                }
            })
        }

        fn remove_dir<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                check(id)?;
                let dir = self.layout.dir(id);
                if let Some(ds) = self.layout.dataset(id)
                    && zfs_get("type", &ds).await.is_ok()
                {
                    // Whatever last read a volume here may still be closing its files, and a delete
                    // that fails once waits for somebody to ask again.
                    let mut tries = 0;
                    while let Err(e) = run("zfs", &["destroy", "-r", "-f", &ds], None).await {
                        tries += 1;
                        if tries == 10 || !e.message.contains("busy") {
                            return Err(e);
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
                match std::fs::remove_dir_all(&dir) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                        Err(internal(format!("erasing {}: {e}", dir.display())))
                    }
                    _ => Ok(()),
                }
            })
        }

        fn attach<'a>(
            &'a self,
            machine: Machine<'a>,
            disks: Arc<Disks>,
            fresh: bool,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                let id = machine.spec.id.as_str();
                check(id)?;
                let alive = self
                    .attached
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(id)
                    .map(|served| served.iter().all(|a| !a.serving.is_finished()));
                match alive {
                    Some(true) => return Ok(()),
                    // A device nobody serves answers every request with an error, for good: made
                    // again, from the same volumes.
                    Some(false) => {
                        warn!(
                            machine = id,
                            "a volume's device died: serving the volumes anew"
                        );
                        self.abandon(id).await?;
                    }
                    None => {}
                }
                let previous = self.previous(id);
                let mut served = Vec::new();
                let mut devices = HashMap::new();
                for v in &disks.volumes {
                    let again = previous.get(&v.name).filter(|i| {
                        Path::new(&format!("/sys/block/nbd{i}/pid")).exists()
                            || Path::new(&format!("/sys/block/nbd{i}/size")).exists()
                                && mounted_device(**i)
                    });
                    let a = match again {
                        Some(&i) => nbd::reattach(i, v.clone(), &self.io),
                        None => nbd::attach(v.clone(), &self.io),
                    };
                    let a = match a {
                        Ok(a) => a,
                        Err(e) => {
                            for a in served {
                                drop_device(a).await;
                            }
                            return Err(internal(format!("serving {}: {e}", v.name)));
                        }
                    };
                    devices.insert(v.name.clone(), a.index);
                    crate::drives::serves(a.index, id, &v.name);
                    served.push(a);
                }
                let record = Devices {
                    boot: machined_lazy::volume::boot_id(),
                    devices: devices.iter().map(|(n, i)| (n.clone(), *i)).collect(),
                };
                let device = |name: &str| {
                    devices
                        .get(name)
                        .map(|i| PathBuf::from(format!("/dev/nbd{i}")))
                        .ok_or_else(|| internal(format!("no {name} volume")))
                };
                let result: Result<()> = async {
                    std::fs::write(
                        self.devices_file(id),
                        serde_json::to_vec(&record).map_err(|e| internal(e.to_string()))?,
                    )
                    .map_err(|e| internal(e.to_string()))?;
                    if fresh {
                        // Each its own device: made at once, each run to its end.
                        let owner = home_owner(machine.spec);
                        let made = futures_util::future::join_all(
                            self.layout
                                .formatted(machine)
                                .into_iter()
                                .map(|name| (name, device(name)))
                                .map(|(name, dev)| async move {
                                    mkfs(&dev?, (name == "home").then_some(owner)).await
                                }),
                        )
                        .await;
                        made.into_iter().collect::<Result<Vec<()>>>()?;
                    }
                    for (name, path) in self.layout.mounts(machine) {
                        if mounted(&path) {
                            continue;
                        }
                        std::fs::create_dir_all(&path).map_err(|e| internal(e.to_string()))?;
                        let dev = device(name)?;
                        run(
                            "mount",
                            &[
                                "-t",
                                "ext4",
                                "-o",
                                // A machine may make files as root in its home
                                // (`own_users`): never setuid or a device to the host.
                                "noatime,discard,nosuid,nodev",
                                &dev.to_string_lossy(),
                                &path.to_string_lossy(),
                            ],
                            None,
                        )
                        .await?;
                    }
                    for (name, link) in self.layout.links(machine) {
                        let dev = device(name)?;
                        if let Some(dir) = link.parent() {
                            std::fs::create_dir_all(dir).map_err(|e| internal(e.to_string()))?;
                        }
                        let _ = std::fs::remove_file(&link);
                        std::os::unix::fs::symlink(&dev, &link)
                            .map_err(|e| internal(format!("linking {}: {e}", link.display())))?;
                    }
                    Ok(())
                }
                .await;
                if let Err(e) = result {
                    for (_, path) in self.layout.mounts(machine) {
                        let _ = self.unmount(&path).await;
                    }
                    for a in served {
                        drop_device(a).await;
                    }
                    let _ = std::fs::remove_file(self.devices_file(id));
                    return Err(e);
                }
                self.attached
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(id.to_string(), served);
                Ok(())
            })
        }

        fn grown<'a>(
            &'a self,
            machine: Machine<'a>,
            disks: Arc<Disks>,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                let id = machine.spec.id.as_str();
                let devices: HashMap<String, u32> = self.previous(id);
                let mounts = self.layout.mounts(machine);
                for v in &disks.volumes {
                    let Some(&index) = devices.get(&v.name) else {
                        continue;
                    };
                    let size = v.size();
                    let has = nbd::linux::size(index).map_err(|e| internal(e.to_string()))?;
                    if has < size {
                        nbd::linux::resize(index, size)
                            .map_err(|e| internal(format!("growing {}'s device: {e}", v.name)))?;
                    }
                    let Some((_, path)) = mounts.iter().find(|(name, _)| *name == v.name) else {
                        continue; // The guest's own filesystem: its init grows it.
                    };
                    let device = PathBuf::from(format!("/dev/nbd{index}"));
                    if !mounted(path) || !smaller_than_device(&device, size).await? {
                        continue;
                    }
                    let started = std::time::Instant::now();
                    run("resize2fs", &[&device.to_string_lossy()], None).await?;
                    info!(
                        machine = id,
                        volume = %v.name,
                        bytes = size,
                        ms = started.elapsed().as_millis() as u64,
                        "a filesystem grew"
                    );
                }
                Ok(())
            })
        }

        fn sync<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                check(id)?;
                sync_volumes(&self.layout.data_dir, id).await
            })
        }

        fn detach<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                check(id)?;
                let data = &self.layout.data_dir;
                for path in [
                    data.join("machines").join(id).join("home"),
                    data.join("machines").join(id).join("overlay"),
                    data.join("checkpoints").join(id),
                ] {
                    self.unmount(&path).await?;
                }
                for link in ["home.ext4", "scratch.ext4", "swap.img"] {
                    let _ = std::fs::remove_file(data.join("machines").join(id).join(link));
                }
                let served = self
                    .attached
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(id);
                match served {
                    Some(served) => {
                        for a in served {
                            drop_device(a).await;
                        }
                    }
                    // Devices a previous machined served and nobody reattached.
                    None => {
                        for (_, i) in self.previous(id) {
                            let _ = nbd::linux::disconnect(i);
                        }
                    }
                }
                let _ = std::fs::remove_file(self.devices_file(id));
                Ok(())
            })
        }

        fn abandon<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                check(id)?;
                // Nobody serves these devices again: ended first, their I/O fails at once
                // instead of waiting out the dead-connection timeout under an unmount.
                if !self
                    .attached
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains_key(id)
                {
                    for (_, i) in self.previous(id) {
                        let _ = nbd::linux::disconnect(i);
                    }
                }
                let data = &self.layout.data_dir;
                for path in [
                    data.join("machines").join(id).join("home"),
                    data.join("machines").join(id).join("overlay"),
                    data.join("checkpoints").join(id),
                ] {
                    if self.unmount(&path).await.is_err() {
                        let _ = run("umount", &["-l", &path.to_string_lossy()], None).await;
                    }
                }
                self.detach(id).await
            })
        }

        fn fill<'a>(&'a self, machine: Machine<'a>) -> BoxFuture<'a, Option<u64>> {
            Box::pin(async move {
                let (_, home) = self
                    .layout
                    .mounts(machine)
                    .into_iter()
                    .find(|(n, _)| *n == "home")?;
                if !mounted(&home) {
                    return None;
                }
                let s = nix::sys::statvfs::statvfs(&home).ok()?;
                let used = (s.blocks() as u64).saturating_sub(s.blocks_free() as u64);
                Some(used * s.fragment_size() as u64)
            })
        }

        fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>> {
            Box::pin(async move {
                let root = self.layout.zfs_root.as_ref()?;
                let pool = root.split('/').next().unwrap_or(root);
                let used: u64 = zfs_get("used", pool).await.ok()?.parse().ok()?;
                let available: u64 = zfs_get("available", pool).await.ok()?.parse().ok()?;
                Some(used.saturating_add(available))
            })
        }
    }

    /// Whether a device a previous machined served still backs a mount (its I/O held).
    fn mounted_device(index: u32) -> bool {
        let Ok(info) = std::fs::read_to_string("/proc/self/mountinfo") else {
            return false;
        };
        let want = format!("/dev/nbd{index}");
        info.lines().any(|l| {
            l.split(" - ")
                .nth(1)
                .and_then(|rest| rest.split(' ').nth(1))
                == Some(want.as_str())
        })
    }

    async fn drop_device(a: Attached) {
        crate::drives::gone(a.index);
        if let Err(e) = nbd::linux::disconnect(a.index) {
            warn!(device = a.index, error = %e, "disconnecting a device");
        }
        let mut serving = a.serving;
        if tokio::time::timeout(Duration::from_secs(10), &mut serving)
            .await
            .is_err()
        {
            // Never left behind to serve a device that's someone else's by now.
            serving.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_is_kept_another_way_is_set() {
        let got = "fleet/m\tcompression\tzstd\n\
            fleet/m\trecordsize\t128K\n\
            fleet/m/m_a\tcompression\tzstd\n\
            fleet/m/m_a\trecordsize\t128K\n\
            fleet/m/m_b\tcompression\tlz4\n\
            fleet/m/m_b\trecordsize\t32K\n";
        let set = |setting: &str| (setting.to_string(), "fleet/m/m_a".to_string());
        assert_eq!(
            unlike(got, "fleet/m"),
            [set("compression=lz4"), set("recordsize=32K")]
        );
    }
}

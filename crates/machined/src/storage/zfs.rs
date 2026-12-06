//! ZFS datasets per machine, driven through the `zfs` command (Linux).
//!
//! `<root>/<id>` is the machine's encryption root (AES-256-GCM, a raw 32-byte key fed on stdin,
//! `keylocation=prompt`: the key is never on disk), zstd-compressed, never mounted itself. Under
//! it:
//! - `home`: the home disk. A filesystem with `refquota` = `disk_gb` mounted at
//!   `<data>/machines/<id>/home` (shared), or a sparse zvol of `disk_gb` holding an ext4 (vm);
//! - `upper`: the writable OS layer. A filesystem at `<data>/machines/<id>/overlay` (shared), or a
//!   sparse zvol the guest formats at each cold boot (vm);
//! - `swap` (vm only): the guest's swap disk, a sparse zvol the size of its memory that the
//!   guest formats at each cold boot. It's the guest's memory, so it's encrypted with the rest
//!   and moves with it. VMs made before it existed have none (their guest runs zram only);
//! - `ckpt`: memory checkpoints, a filesystem at `<data>/checkpoints/<id>`.
//!
//! The runtimes keep their paths: a VM's `home.ext4`, `scratch.ext4` and `swap.img` in its
//! machine dir are symlinks to its zvols. Filesystems are `canmount=noauto` (a reboot mounts nothing before
//! its key comes), and a receive excludes `mountpoint` and `canmount`, so what a host received
//! is mounted only where this host says, once its key is loaded.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::path::PathBuf;

use machined_proto::Tier;

use crate::runtime::Machine;

/// A shared machine's `upper` holds runsc's overlay file (capped at the overlay size) and its
/// metadata.
const UPPER_SLACK: u64 = 256 << 20;
/// ZFS's block size for zvols: ext4 writes 4 KiB blocks, but bigger blocks compress better
/// and keep sends small.
const VOLBLOCKSIZE: &str = "16k";

#[derive(Clone, Debug)]
pub struct Layout {
    /// The parent of every machine's datasets (`fleet/m`), made by the installer with
    /// `mountpoint=none`.
    pub root: String,
    pub data_dir: PathBuf,
    /// The cap on writes outside home.
    pub overlay_bytes: u64,
}

fn s(v: impl Into<String>) -> String {
    v.into()
}

impl Layout {
    pub fn dataset(&self, id: &str) -> String {
        format!("{}/{id}", self.root)
    }

    pub fn zvol(&self, id: &str, child: &str) -> PathBuf {
        PathBuf::from(format!("/dev/zvol/{}/{child}", self.dataset(id)))
    }

    /// The links a VM's runtime opens its disks by.
    pub fn vm_links(&self, id: &str) -> [(PathBuf, PathBuf); 2] {
        let dir = self.data_dir.join("machines").join(id);
        [
            (dir.join("home.ext4"), self.zvol(id, "home")),
            (dir.join("scratch.ext4"), self.zvol(id, "upper")),
        ]
    }

    /// A VM's swap zvol and its link, which only VMs made since it existed have.
    pub fn swap_link(&self, id: &str) -> (PathBuf, PathBuf) {
        let dir = self.data_dir.join("machines").join(id);
        (dir.join("swap.img"), self.zvol(id, "swap"))
    }

    /// The machine's filesystems and where this host mounts them.
    pub fn mounts(&self, machine: Machine<'_>) -> Vec<(String, PathBuf)> {
        let id = machine.spec.id.as_str();
        let ds = self.dataset(id);
        let dir = self.data_dir.join("machines").join(id);
        let mut mounts = Vec::new();
        if machine.spec.tier == Tier::Shared {
            mounts.push((format!("{ds}/home"), dir.join("home")));
            mounts.push((format!("{ds}/upper"), dir.join("overlay")));
        }
        mounts.push((
            format!("{ds}/ckpt"),
            self.data_dir.join("checkpoints").join(id),
        ));
        mounts
    }

    /// `zfs create` for the encryption root (the key on stdin), then each dataset under it.
    pub fn create_args(&self, machine: Machine<'_>) -> Vec<Vec<String>> {
        let id = machine.spec.id.as_str();
        let ds = self.dataset(id);
        let disk = format!("{}G", machine.spec.size.disk_gb);
        let mut all = vec![vec![
            s("create"),
            s("-o"),
            s("encryption=aes-256-gcm"),
            s("-o"),
            s("keyformat=raw"),
            s("-o"),
            s("keylocation=prompt"),
            s("-o"),
            s("compression=zstd"),
            s("-o"),
            s("canmount=off"),
            s("-o"),
            s("mountpoint=none"),
            ds.clone(),
        ]];
        let fs = |child: &str, extra: Vec<String>| {
            let mut args = vec![s("create"), s("-o"), s("canmount=noauto")];
            args.extend(extra);
            args.push(format!("{ds}/{child}"));
            args
        };
        match machine.spec.tier {
            Tier::Shared => {
                all.push(fs(
                    "home",
                    vec![s("-o"), format!("refquota={disk}"), s("-o"), s("atime=off")],
                ));
                all.push(fs(
                    "upper",
                    vec![
                        s("-o"),
                        format!("refquota={}", self.overlay_bytes + UPPER_SLACK),
                    ],
                ));
            }
            Tier::Vm => {
                let swap = format!("{}M", machine.spec.size.memory_mb);
                for (child, size) in [
                    ("home", disk),
                    ("upper", self.overlay_bytes.to_string()),
                    ("swap", swap),
                ] {
                    all.push(vec![
                        s("create"),
                        s("-s"),
                        s("-V"),
                        size,
                        s("-o"),
                        format!("volblocksize={VOLBLOCKSIZE}"),
                        format!("{ds}/{child}"),
                    ]);
                }
            }
        }
        all.push(fs("ckpt", vec![]));
        all
    }

    /// A raw, recursive send of `<id>@<name>`: whole, or the increment since `base`.
    pub fn send_args(&self, id: &str, base: Option<&str>, name: &str) -> Vec<String> {
        let mut args = vec![s("send"), s("-w"), s("-R")];
        if let Some(base) = base {
            args.extend([s("-i"), format!("@{base}")]);
        }
        args.push(format!("{}@{name}", self.dataset(id)));
        args
    }

    /// Receives unmounted, rolling back to the stream's base first, with this host's own
    /// mountpoints.
    pub fn receive_args(&self, id: &str) -> Vec<String> {
        vec![
            s("receive"),
            s("-u"),
            s("-F"),
            s("-x"),
            s("mountpoint"),
            s("-x"),
            s("canmount"),
            self.dataset(id),
        ]
    }
}

/// Whether a ZFS name component is safe: machine ids and snapshot names are checked before
/// they reach a command line.
pub fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('-')
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The pool that holds `root`.
pub fn pool(root: &str) -> &str {
    root.split('/').next().unwrap_or(root)
}

#[cfg(target_os = "linux")]
pub use linux::Zfs;

#[cfg(target_os = "linux")]
mod linux {
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::process::Command;
    use tracing::info;

    use machined_proto::Tier;

    use super::{Layout, safe_name};
    use crate::bundle::{GID, UID};
    use crate::keys::DiskKey;
    use crate::runtime::{Machine, Result, RuntimeError};
    use crate::storage::{BoxFuture, Reader, Sending, Storage};

    /// How long udev takes to make a zvol's `/dev/zvol` link, at most.
    const ZVOL_WAIT: Duration = Duration::from_secs(20);

    pub struct Zfs {
        layout: Layout,
    }

    fn internal(message: impl Into<String>) -> RuntimeError {
        RuntimeError::internal(message)
    }

    fn check_name(name: &str) -> Result<()> {
        if safe_name(name) {
            Ok(())
        } else {
            Err(internal(format!("{name:?} isn't a usable dataset name")))
        }
    }

    /// Runs `zfs <args>`, feeding `stdin` (a key) when given. Errors carry zfs's stderr, which
    /// never holds the key.
    async fn zfs(args: &[String], stdin: Option<&[u8]>) -> Result<String> {
        let mut cmd = Command::new("zfs");
        cmd.args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .map_err(|e| internal(format!("running zfs: {e}")))?;
        if let (Some(bytes), Some(mut input)) = (stdin, child.stdin.take()) {
            input
                .write_all(bytes)
                .await
                .map_err(|e| internal(format!("zfs's stdin: {e}")))?;
        }
        let out = child
            .wait_with_output()
            .await
            .map_err(|e| internal(format!("running zfs: {e}")))?;
        if !out.status.success() {
            let op = args.first().map(String::as_str).unwrap_or("zfs");
            return Err(internal(format!(
                "zfs {op}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    async fn get(property: &str, dataset: &str) -> Result<String> {
        let args = ["get", "-H", "-p", "-o", "value", property, dataset].map(String::from);
        Ok(zfs(&args, None).await?.trim().to_string())
    }

    async fn wait_for(path: &Path) -> Result<()> {
        let deadline = Instant::now() + ZVOL_WAIT;
        while !path.exists() {
            if Instant::now() > deadline {
                return Err(internal(format!("{} never appeared", path.display())));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }

    impl Zfs {
        /// Checks the root dataset exists.
        pub async fn new(layout: Layout) -> anyhow::Result<Zfs> {
            check_name(&layout.root.replace('/', "-")).map_err(anyhow::Error::msg)?;
            zfs(&["list".into(), "-H".into(), layout.root.clone()], None)
                .await
                .map_err(|e| anyhow::anyhow!("the ZFS root {}: {e}", layout.root))?;
            info!(root = %layout.root, "machines' disks are encrypted ZFS datasets");
            Ok(Zfs { layout })
        }

        async fn load_key(&self, id: &str, key: &DiskKey) -> Result<()> {
            let ds = self.layout.dataset(id);
            if get("keystatus", &ds).await? == "available" {
                return Ok(());
            }
            let args = ["load-key", "-L", "prompt", &ds].map(String::from);
            zfs(&args, Some(key.bytes())).await.map(drop)
        }

        /// Mounts the filesystems at this host's paths, and links a VM's zvols.
        async fn mount(&self, machine: Machine<'_>) -> Result<()> {
            for (ds, path) in self.layout.mounts(machine) {
                if get("canmount", &ds).await? != "noauto" {
                    zfs(&["set".into(), "canmount=noauto".into(), ds.clone()], None).await?;
                }
                let want = path.to_string_lossy().into_owned();
                if get("mountpoint", &ds).await? != want {
                    zfs(
                        &["set".into(), format!("mountpoint={want}"), ds.clone()],
                        None,
                    )
                    .await?;
                }
                if get("mounted", &ds).await? != "yes" {
                    std::fs::create_dir_all(&path)
                        .map_err(|e| internal(format!("making {}: {e}", path.display())))?;
                    zfs(&["mount".into(), ds.clone()], None).await?;
                }
            }
            if machine.spec.tier == machined_proto::Tier::Vm {
                for (link, device) in self.layout.vm_links(&machine.spec.id) {
                    wait_for(&device).await?;
                    if let Some(dir) = link.parent() {
                        std::fs::create_dir_all(dir).map_err(|e| internal(e.to_string()))?;
                    }
                    let _ = std::fs::remove_file(&link);
                    std::os::unix::fs::symlink(&device, &link)
                        .map_err(|e| internal(format!("linking {}: {e}", link.display())))?;
                }
                let (link, device) = self.layout.swap_link(&machine.spec.id);
                let swap = format!("{}/swap", self.layout.dataset(&machine.spec.id));
                if get("type", &swap).await.is_ok() {
                    wait_for(&device).await?;
                    let _ = std::fs::remove_file(&link);
                    std::os::unix::fs::symlink(&device, &link)
                        .map_err(|e| internal(format!("linking {}: {e}", link.display())))?;
                }
            }
            Ok(())
        }
    }

    impl Storage for Zfs {
        fn replication(&self) -> bool {
            true
        }

        fn quota_enforced(&self) -> bool {
            true
        }

        fn create<'a>(
            &'a self,
            machine: Machine<'a>,
            key: &'a DiskKey,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                let id = machine.spec.id.as_str();
                check_name(id)?;
                if self.exists(id).await {
                    return self.open(machine, key).await;
                }
                let steps = self.layout.create_args(machine);
                let result = async {
                    for (i, args) in steps.iter().enumerate() {
                        zfs(args, (i == 0).then_some(key.bytes().as_slice())).await?;
                    }
                    self.mount(machine).await?;
                    match machine.spec.tier {
                        machined_proto::Tier::Shared => {
                            let home = self.layout.data_dir.join("machines").join(id).join("home");
                            std::os::unix::fs::chown(&home, Some(UID), Some(GID))
                                .map_err(|e| internal(format!("chown home: {e}")))?;
                            std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o750))
                                .map_err(|e| internal(format!("chmod home: {e}")))?;
                        }
                        machined_proto::Tier::Vm => {
                            mkfs_home(&self.layout.zvol(id, "home")).await?;
                        }
                    }
                    Ok(())
                }
                .await;
                if result.is_err() {
                    let _ = self.destroy(id).await;
                }
                result
            })
        }

        fn open<'a>(&'a self, machine: Machine<'a>, key: &'a DiskKey) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                check_name(&machine.spec.id)?;
                self.load_key(&machine.spec.id, key).await?;
                self.mount(machine).await
            })
        }

        fn exists<'a>(&'a self, id: &'a str) -> BoxFuture<'a, bool> {
            Box::pin(async move {
                safe_name(id)
                    && zfs(&["list".into(), "-H".into(), self.layout.dataset(id)], None)
                        .await
                        .is_ok()
            })
        }

        fn destroy<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                check_name(id)?;
                if !self.exists(id).await {
                    return Ok(());
                }
                zfs(
                    &[
                        "destroy".into(),
                        "-r".into(),
                        "-f".into(),
                        self.layout.dataset(id),
                    ],
                    None,
                )
                .await
                .map(drop)
            })
        }

        fn snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                check_name(id)?;
                check_name(name)?;
                let at = format!("{}@{name}", self.layout.dataset(id));
                zfs(&["snapshot".into(), "-r".into(), at], None)
                    .await
                    .map(drop)
            })
        }

        fn destroy_snapshot<'a>(&'a self, id: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                check_name(id)?;
                check_name(name)?;
                let at = format!("{}@{name}", self.layout.dataset(id));
                zfs(&["destroy".into(), "-r".into(), at], None)
                    .await
                    .map(drop)
            })
        }

        fn snapshots<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Vec<String>>> {
            Box::pin(async move {
                check_name(id)?;
                let ds = self.layout.dataset(id);
                let args = [
                    "list",
                    "-H",
                    "-o",
                    "name",
                    "-t",
                    "snapshot",
                    "-s",
                    "createtxg",
                    "-d",
                    "1",
                    &ds,
                ]
                .map(String::from);
                let out = zfs(&args, None).await?;
                Ok(out
                    .lines()
                    .filter_map(|l| l.trim().strip_prefix(&format!("{ds}@")).map(str::to_string))
                    .collect())
            })
        }

        fn send<'a>(
            &'a self,
            id: &'a str,
            base: Option<&'a str>,
            name: &'a str,
        ) -> BoxFuture<'a, Result<Sending>> {
            Box::pin(async move {
                check_name(id)?;
                check_name(name)?;
                if let Some(base) = base {
                    check_name(base)?;
                }
                let mut child = Command::new("zfs")
                    .args(self.layout.send_args(id, base, name))
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .kill_on_drop(true)
                    .spawn()
                    .map_err(|e| internal(format!("running zfs send: {e}")))?;
                let stdout = child
                    .stdout
                    .take()
                    .ok_or_else(|| internal("zfs send's stdout"))?;
                let mut stderr = child
                    .stderr
                    .take()
                    .ok_or_else(|| internal("zfs send's stderr"))?;
                let done = async move {
                    let mut err = Vec::new();
                    let _ = (&mut stderr).take(16 << 10).read_to_end(&mut err).await;
                    let status = child
                        .wait()
                        .await
                        .map_err(|e| internal(format!("zfs send: {e}")))?;
                    if !status.success() {
                        return Err(internal(format!(
                            "zfs send: {}",
                            String::from_utf8_lossy(&err).trim()
                        )));
                    }
                    Ok(())
                };
                Ok(Sending {
                    stream: Box::pin(stdout),
                    done: Box::pin(done),
                })
            })
        }

        fn receive<'a>(
            &'a self,
            machine: Machine<'a>,
            mut stream: Reader,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                let id = machine.spec.id.as_str();
                check_name(id)?;
                let mut child = Command::new("zfs")
                    .args(self.layout.receive_args(id))
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped())
                    .kill_on_drop(true)
                    .spawn()
                    .map_err(|e| internal(format!("running zfs receive: {e}")))?;
                let mut stdin = child
                    .stdin
                    .take()
                    .ok_or_else(|| internal("zfs receive's stdin"))?;
                let copied = tokio::io::copy(&mut stream, &mut stdin).await;
                drop(stdin);
                let out = child
                    .wait_with_output()
                    .await
                    .map_err(|e| internal(format!("zfs receive: {e}")))?;
                if !out.status.success() {
                    return Err(internal(format!(
                        "zfs receive: {}",
                        String::from_utf8_lossy(&out.stderr).trim()
                    )));
                }
                copied.map_err(|e| internal(format!("receiving: {e}")))?;
                Ok(())
            })
        }

        fn fill<'a>(&'a self, machine: Machine<'a>) -> BoxFuture<'a, Option<u64>> {
            Box::pin(async move {
                let ds = format!("{}/home", self.layout.dataset(&machine.spec.id));
                let property = match machine.spec.tier {
                    Tier::Shared => "referenced",
                    Tier::Vm => "logicalreferenced",
                };
                get(property, &ds).await.ok()?.parse().ok()
            })
        }

        fn pool_bytes(&self) -> BoxFuture<'_, Option<u64>> {
            Box::pin(async move {
                let pool = super::pool(&self.layout.root);
                let used: u64 = get("used", pool).await.ok()?.parse().ok()?;
                let available: u64 = get("available", pool).await.ok()?.parse().ok()?;
                Some(used.saturating_add(available))
            })
        }

        fn used<'a>(&'a self, id: &'a str) -> BoxFuture<'a, u64> {
            Box::pin(async move {
                let ds = format!("{}/home", self.layout.dataset(id));
                get("used", &ds)
                    .await
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0)
            })
        }
    }

    /// The home zvol's ext4, its root owned by the machine's user.
    async fn mkfs_home(device: &Path) -> Result<()> {
        wait_for(device).await?;
        let owner =
            format!("root_owner={UID}:{GID},lazy_itable_init=1,lazy_journal_init=1,nodiscard");
        let out = Command::new("mkfs.ext4")
            .args([
                "-q",
                "-F",
                "-m",
                "0",
                "-t",
                "ext4",
                "-L",
                "machined-home",
                "-E",
                &owner,
            ])
            .arg(device)
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|e| internal(format!("running mkfs.ext4: {e}")))?;
        if !out.status.success() {
            return Err(internal(format!(
                "mkfs.ext4: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use machined_proto::{Env, MachineSpec, NetworkPolicy, Size};

    use super::*;

    fn spec(tier: Tier) -> MachineSpec {
        MachineSpec {
            id: "m_a".into(),
            image: "alpine@sha256:00".into(),
            size: Size {
                vcpus: 1,
                memory_mb: 512,
                disk_gb: 8,
            },
            tier,
            env: Env::default(),
            command: vec![],
            home: "/home/roll".into(),
            metadata: BTreeMap::new(),
            network: NetworkPolicy::Public,
            address: None,
            generation: 1,
        }
    }

    fn layout() -> Layout {
        Layout {
            root: "fleet/m".into(),
            data_dir: "/srv/machined".into(),
            overlay_bytes: 2 << 30,
        }
    }

    fn joined(args: &[Vec<String>]) -> Vec<String> {
        args.iter().map(|a| a.join(" ")).collect()
    }

    #[test]
    fn a_shared_machine_gets_encrypted_filesystems_where_gvisor_looks() {
        let spec = spec(Tier::Shared);
        let m = Machine {
            spec: &spec,
            slot: 2,
        };
        assert_eq!(
            joined(&layout().create_args(m)),
            [
                "create -o encryption=aes-256-gcm -o keyformat=raw -o keylocation=prompt \
                 -o compression=zstd -o canmount=off -o mountpoint=none fleet/m/m_a",
                "create -o canmount=noauto -o refquota=8G -o atime=off fleet/m/m_a/home",
                "create -o canmount=noauto -o refquota=2415919104 fleet/m/m_a/upper",
                "create -o canmount=noauto fleet/m/m_a/ckpt",
            ]
        );
        assert_eq!(
            layout().mounts(m),
            [
                (
                    "fleet/m/m_a/home".into(),
                    "/srv/machined/machines/m_a/home".into()
                ),
                (
                    "fleet/m/m_a/upper".into(),
                    "/srv/machined/machines/m_a/overlay".into()
                ),
                (
                    "fleet/m/m_a/ckpt".into(),
                    "/srv/machined/checkpoints/m_a".into()
                ),
            ]
        );
    }

    #[test]
    fn a_vm_gets_sparse_zvols_linked_where_cloud_hypervisor_looks() {
        let spec = spec(Tier::Vm);
        let m = Machine {
            spec: &spec,
            slot: 2,
        };
        let args = joined(&layout().create_args(m));
        assert_eq!(
            args[1],
            "create -s -V 8G -o volblocksize=16k fleet/m/m_a/home"
        );
        assert_eq!(
            args[2],
            "create -s -V 2147483648 -o volblocksize=16k fleet/m/m_a/upper"
        );
        assert_eq!(
            args[3],
            "create -s -V 512M -o volblocksize=16k fleet/m/m_a/swap"
        );
        assert_eq!(args[4], "create -o canmount=noauto fleet/m/m_a/ckpt");
        assert_eq!(layout().mounts(m).len(), 1, "only ckpt is a filesystem");
        assert_eq!(
            layout().swap_link("m_a"),
            (
                "/srv/machined/machines/m_a/swap.img".into(),
                "/dev/zvol/fleet/m/m_a/swap".into()
            )
        );
        assert_eq!(
            layout().vm_links("m_a"),
            [
                (
                    "/srv/machined/machines/m_a/home.ext4".into(),
                    "/dev/zvol/fleet/m/m_a/home".into()
                ),
                (
                    "/srv/machined/machines/m_a/scratch.ext4".into(),
                    "/dev/zvol/fleet/m/m_a/upper".into()
                ),
            ]
        );
    }

    #[test]
    fn sends_are_raw_and_recursive_and_receives_keep_this_hosts_mountpoints() {
        let l = layout();
        assert_eq!(
            l.send_args("m_a", None, "r1").join(" "),
            "send -w -R fleet/m/m_a@r1"
        );
        assert_eq!(
            l.send_args("m_a", Some("r1"), "r2").join(" "),
            "send -w -R -i @r1 fleet/m/m_a@r2"
        );
        assert_eq!(
            l.receive_args("m_a").join(" "),
            "receive -u -F -x mountpoint -x canmount fleet/m/m_a"
        );
    }

    #[test]
    fn only_plain_names_reach_a_command_line() {
        for ok in ["m_a", "r12", "mv3", "fleet-m"] {
            assert!(safe_name(ok), "{ok}");
        }
        for bad in ["", "a/b", "a@b", "-o", "a b", "../x", &"x".repeat(65)] {
            assert!(!safe_name(bad), "{bad}");
        }
        assert_eq!(pool("fleet/m"), "fleet");
    }
}

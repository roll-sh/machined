//! The VM tier on Linux: one `cloud-hypervisor` process per running VM, in its own cgroup and
//! session (it outlives a machined restart, which finds it again by its API socket).

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use machined_init::{GuestReport, MAX_REPORT};
use machined_proto::{ErrorCode, RuntimeKind, Tier};
use tokio::io::AsyncReadExt;
use tracing::{debug, info, warn};

use super::api::{Api, VmState};
use super::layout::{self, Boot, Layout};
use super::{cpio, snapshot};
use crate::image::registry::{Pulled, Registry};
use crate::network::fabric::Fabric;
use crate::network::{self, setup};
use crate::runtime::{HostStats, Machine, Observed, Result, Runtime, RuntimeError, SandboxUsage};
use crate::{files, usage};

const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
/// After the power button: the guest's init gives the command 10 s, then powers off.
const STOP_TIMEOUT: Duration = Duration::from_secs(25);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(600);
const API: Duration = Duration::from_secs(10);
const CGROUP_ROOT: &str = "/sys/fs/cgroup";

pub struct Options {
    pub state_dir: PathBuf,
    pub data_dir: PathBuf,
    /// The cap on each VM's writes outside home (its scratch disk).
    pub overlay_bytes: u64,
    /// `cloud-hypervisor`.
    pub binary: PathBuf,
    /// The guest kernel (`vmlinux` on x86_64, `Image` on aarch64).
    pub kernel: PathBuf,
    /// `machined-init`, a static Linux binary: the guest's PID 1.
    pub init: PathBuf,
    /// Make each VM a sparse swap file in its machine dir (the data dir is encrypted). Off
    /// with lazy volumes, where a VM's swap is a volume of its own.
    pub swap_files: bool,
    /// Mark guest memory mergeable for the host's KSM (`--ksm`; off by default: page
    /// deduplication across tenants is a side channel, docs in the README).
    pub ksm: bool,
}

pub struct CloudHv {
    opts: Options,
    layout: Layout,
    registry: Arc<Registry>,
    fabric: Arc<Fabric>,
    /// One build at a time per image's ext4.
    images: Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
    /// Each VM's last memory report from its guest (untrusted: warnings only).
    reports: Arc<Mutex<HashMap<String, GuestReport>>>,
    /// The task listening for each VM's reports.
    listeners: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    /// Some VM's disk cache is being dropped.
    dropping: Arc<AtomicBool>,
    guest_bridge: bool,
}

/// How long a guest has to send its report on a connection.
const REPORT_TIMEOUT: Duration = Duration::from_secs(2);

fn internal(context: &str) -> impl Fn(std::io::Error) -> RuntimeError + '_ {
    move |e| RuntimeError::internal(format!("{context}: {e}"))
}

/// Whether a guest kernel is roll's own (deploy/kernel): what it says of itself, uncompressed in
/// the file, is `Linux version <release>-roll …`.
fn rolls_kernel(mut file: impl std::io::Read) -> std::io::Result<bool> {
    const SAYS: &[u8] = b"Linux version ";
    /// Longer than any release.
    const RELEASE: usize = 128;
    let mut buf = vec![0u8; 1 << 20];
    let mut held = 0;
    loop {
        let n = file.read(&mut buf[held..])?;
        let have = &buf[..held + n];
        let mut at = 0;
        while let Some(i) = memchr::memmem::find(&have[at..], SAYS) {
            let release = &have[at + i + SAYS.len()..];
            let end = release
                .iter()
                .take(RELEASE)
                .position(|b| *b == b' ' || *b == 0);
            if end.is_some_and(|end| release[..end].ends_with(b"-roll")) {
                return Ok(true);
            }
            at += i + SAYS.len();
        }
        if n == 0 {
            return Ok(false);
        }
        // What says it may be cut by the end of this piece.
        let keep = have.len().min(SAYS.len() + RELEASE);
        let from = have.len() - keep;
        buf.copy_within(from..from + keep, 0);
        held = keep;
    }
}

impl CloudHv {
    /// Why this host can't run the VM tier, if it can't.
    pub fn unavailable(opts: &Options) -> Option<String> {
        if !Path::new("/dev/kvm").exists() {
            return Some("there's no /dev/kvm".into());
        }
        for (what, path) in [
            ("cloud-hypervisor", &opts.binary),
            ("the guest kernel", &opts.kernel),
            ("machined-init", &opts.init),
        ] {
            if !path.is_file() {
                return Some(format!("{what} isn't at {}", path.display()));
            }
        }
        let on_path = |name: &str| {
            std::env::var_os("PATH")
                .is_some_and(|p| std::env::split_paths(&p).any(|dir| dir.join(name).is_file()))
        };
        if !on_path("mkfs.ext4") {
            return Some("mkfs.ext4 isn't on PATH (e2fsprogs)".into());
        }
        None
    }

    pub async fn new(
        opts: Options,
        fabric: Arc<Fabric>,
        registry: Arc<Registry>,
    ) -> anyhow::Result<CloudHv> {
        let layout = Layout::new(opts.state_dir.clone(), opts.data_dir.clone())
            .map_err(anyhow::Error::msg)?;
        for dir in ["machines", "checkpoints", "vm"] {
            std::fs::create_dir_all(opts.data_dir.join(dir))?;
        }
        files::private_dir(&opts.state_dir.join("vm"))?;
        files::private_dir(&layout.logs())?;
        // The initramfs is rebuilt from the installed init at every start.
        let init = std::fs::read(&opts.init)?;
        let initramfs = layout.initramfs();
        let tmp = initramfs.with_extension("tmp");
        std::fs::write(&tmp, cpio::initramfs(&init))?;
        std::fs::rename(&tmp, &initramfs)?;
        let guest_bridge =
            rolls_kernel(std::io::BufReader::new(std::fs::File::open(&opts.kernel)?))?;
        info!(kernel = %opts.kernel.display(), guest_bridge, "the vm tier is on");
        Ok(CloudHv {
            opts,
            layout,
            registry,
            fabric,
            images: Mutex::default(),
            reports: Arc::default(),
            listeners: Mutex::default(),
            dropping: Arc::default(),
            guest_bridge,
        })
    }

    /// Drops the host's own cache of a VM's disks (a VM started before they went past it, and its
    /// image): the guest has what it read in its memory. Nothing of the guest's memory goes: its
    /// cgroup has no swap.
    fn drop_disk_cache(&self, id: &str) {
        const WORTH_IT: u64 = 256 << 20;
        let dir = crate::memory::cgroup_dir(&layout::cgroup(id));
        let cached = std::fs::read_to_string(dir.join("memory.stat"))
            .ok()
            .and_then(|stat| crate::memory::counter(&stat, "file"))
            .unwrap_or(0);
        if cached < WORTH_IT || self.dropping.swap(true, Ordering::SeqCst) {
            return;
        }
        let dropping = self.dropping.clone();
        tokio::task::spawn_blocking(move || {
            // EAGAIN: some of it is being written; the next look asks again.
            let _ = std::fs::write(dir.join("memory.reclaim"), cached.to_string());
            dropping.store(false, Ordering::SeqCst);
        });
    }

    /// Listens for the VM's guest reports, unless that's already so (a restarted machined
    /// listens again from its next usage pass). One connection at a time, each read for at
    /// most [`MAX_REPORT`] bytes and [`REPORT_TIMEOUT`]: a hostile guest gets one small task.
    fn listen(&self, id: &str) {
        let mut listeners = self.listeners.lock().unwrap_or_else(|e| e.into_inner());
        if listeners.get(id).is_some_and(|t| !t.is_finished()) {
            return;
        }
        let path = self.layout.reports(id);
        let _ = std::fs::remove_file(&path);
        let listener = match tokio::net::UnixListener::bind(&path) {
            Ok(l) => l,
            Err(e) => {
                warn!(machine = id, error = %e, "listening for the guest's reports");
                return;
            }
        };
        let (id_owned, reports) = (id.to_string(), self.reports.clone());
        let task = tokio::spawn(async move {
            while let Ok((mut conn, _)) = listener.accept().await {
                let mut buf = Vec::with_capacity(MAX_REPORT);
                let mut bounded = (&mut conn).take(MAX_REPORT as u64);
                let read = bounded.read_to_end(&mut buf);
                if tokio::time::timeout(REPORT_TIMEOUT, read).await.is_err() {
                    continue;
                }
                let Some(mut report) = GuestReport::decode(&buf) else {
                    continue;
                };
                let mut reports = reports.lock().unwrap_or_else(|e| e.into_inner());
                // Once the command ended, how it ended stays until the next boot.
                if let Some(before) = reports.get(&id_owned) {
                    report.exit_oom = report.exit_oom.or(before.exit_oom);
                    report.killed = report.killed.or_else(|| before.killed.clone());
                }
                reports.insert(id_owned.clone(), report);
            }
        });
        listeners.insert(id.to_string(), task);
    }

    fn stop_listening(&self, id: &str) {
        if let Some(task) = self
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id)
        {
            task.abort();
        }
        let _ = std::fs::remove_file(self.layout.reports(id));
    }

    /// The guest's swap disk: a fresh sparse file the size of its memory, or (lazy volumes) the link to
    /// its volume. False when it has none.
    fn swap_disk(&self, machine: Machine<'_>) -> Result<bool> {
        let disk = self.layout.swap_disk(&machine.spec.id);
        if !self.opts.swap_files {
            return Ok(std::fs::metadata(&disk).is_ok());
        }
        let _ = std::fs::remove_file(&disk);
        sparse(&disk, machine.spec.size.memory_mb << 20)?;
        Ok(true)
    }

    fn api(&self, id: &str) -> Api {
        Api::new(&self.layout.api_socket(id))
    }

    /// The VM's state, or `None` when no VMM answers.
    async fn state(&self, id: &str) -> Option<VmState> {
        self.api(id).state(API).await.ok()
    }

    /// The image's rootfs as a read-only ext4, built once per digest.
    async fn rootfs_image(&self, pulled: &Pulled) -> Result<PathBuf> {
        let image = pulled.rootfs.with_file_name("rootfs.ext4");
        let lock = {
            let mut images = self.images.lock().unwrap_or_else(|e| e.into_inner());
            images.entry(image.clone()).or_default().clone()
        };
        let _guard = lock.lock().await;
        if image.is_file() {
            return Ok(image);
        }
        let rootfs = pulled.rootfs.clone();
        let (used, entries) = tokio::task::spawn_blocking(move || layout::rootfs_contents(&rootfs))
            .await
            .map_err(|e| RuntimeError::internal(e.to_string()))?;
        let (bytes, inodes) = layout::rootfs_image_size(used, entries);
        let tmp = image.with_extension(format!("{}.tmp", fastrand::u64(..)));
        let result = async {
            sparse(&tmp, bytes)?;
            mkfs(
                &tmp,
                &[
                    "-O",
                    "^has_journal",
                    "-N",
                    &inodes.to_string(),
                    "-L",
                    "machined-root",
                    "-d",
                    &pulled.rootfs.to_string_lossy(),
                ],
            )
            .await?;
            std::fs::rename(&tmp, &image).map_err(internal("storing the rootfs image"))
        }
        .await;
        if let Err(e) = result {
            let _ = std::fs::remove_file(&tmp);
            return Err(RuntimeError::new(
                ErrorCode::Image,
                format!("building the image's disk: {e}"),
            ));
        }
        info!(image = %image.display(), mib = bytes >> 20, "built a rootfs disk");
        Ok(image)
    }

    /// The home disk, made once: a sparse ext4 of `disk_gb`, its root owned by the machine's
    /// user.
    async fn home_disk(&self, machine: Machine<'_>) -> Result<()> {
        let disk = self.layout.home_disk(&machine.spec.id);
        // A file, or (lazy volumes) a link to the machine's device, made with its filesystem already.
        if std::fs::metadata(&disk).is_ok() {
            return Ok(());
        }
        std::fs::create_dir_all(self.layout.machine_dir(&machine.spec.id))
            .map_err(internal("making the machine's dir"))?;
        let tmp = disk.with_extension("tmp");
        let (uid, gid) = crate::bundle::home_owner(machine.spec);
        let owner = format!("root_owner={uid}:{gid},lazy_itable_init=1,lazy_journal_init=1");
        let result = async {
            sparse(&tmp, u64::from(machine.spec.size.disk_gb) << 30)?;
            mkfs(&tmp, &["-L", "machined-home", "-E", &owner]).await?;
            std::fs::rename(&tmp, &disk).map_err(internal("storing the home disk"))
        }
        .await;
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result
    }

    /// A fresh scratch disk (the overlay's upper layer): every cold boot starts from the image.
    async fn scratch_disk(&self, id: &str) -> Result<()> {
        use std::os::unix::fs::FileTypeExt;
        let disk = self.layout.scratch_disk(id);
        let device = std::fs::metadata(&disk).is_ok_and(|m| m.file_type().is_block_device());
        let options = if device {
            // A device (a lazy volume): a new filesystem on it, without discarding every block.
            "lazy_itable_init=1,lazy_journal_init=1,nodiscard"
        } else {
            let _ = std::fs::remove_file(&disk);
            sparse(&disk, self.opts.overlay_bytes)?;
            "lazy_itable_init=1,lazy_journal_init=1"
        };
        mkfs(&disk, &["-L", "machined-scratch", "-E", options]).await
    }

    /// Makes the disks, the config disk and the network, then boots the VM.
    async fn boot(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        self.end_vmm(id).await;
        std::fs::create_dir_all(self.layout.machine_dir(id))
            .map_err(internal("making the machine's dir"))?;
        // The image and the machine's own disks don't wait on each other.
        let image = async {
            let pulled = self.registry.pull(&machine.spec.image).await?;
            let rootfs = self.rootfs_image(&pulled).await?;
            Ok::<_, RuntimeError>((pulled, rootfs))
        };
        let disks = async {
            tokio::try_join!(self.home_disk(machine), self.scratch_disk(id))?;
            self.swap_disk(machine)
        };
        let ((pulled, rootfs), swap) = tokio::try_join!(image, disks)?;
        let config = layout::guest_config(machine, &pulled.config)
            .map_err(|e| RuntimeError::new(ErrorCode::Image, e))?;
        layout::write_config_disk(&self.layout, id, &config)
            .map_err(internal("writing the config disk"))?;
        self.fabric.track(machine).await?;
        setup::tap_up(&network::tap_for(machine))
            .await
            .map_err(|e| RuntimeError::internal(format!("setting up the TAP: {e:#}")))?;
        let args = layout::boot_args(&Boot {
            layout: &self.layout,
            machine,
            kernel: &self.opts.kernel,
            rootfs_image: &rootfs,
            dns: self.fabric.dns(),
            swap,
            ksm: self.opts.ksm,
        });
        self.reports
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        self.listen(id);
        let result = async {
            match self.spawn(machine, &args).await? {
                VmState::Running => Ok(()),
                state => Err(RuntimeError::internal(format!(
                    "the VM is {state:?} after booting"
                ))),
            }
        }
        .await;
        if result.is_err() {
            self.end_vmm(id).await;
        }
        result
    }

    /// Starts `cloud-hypervisor` in the VM's cgroup and its own session, and waits for its API.
    async fn spawn(&self, machine: Machine<'_>, args: &[String]) -> Result<VmState> {
        self.spawn_vmm(machine, args, false)
            .await
            .map(|state| state.unwrap_or(VmState::Created))
    }

    /// [`Self::spawn`]; with `empty`, a VMM with no VM yet (to receive one), waited for by its
    /// `vmm.ping` instead of the VM's state.
    async fn spawn_vmm(
        &self,
        machine: Machine<'_>,
        args: &[String],
        empty: bool,
    ) -> Result<Option<VmState>> {
        let id = machine.spec.id.as_str();
        files::private_dir(&self.layout.vm_dir(id)).map_err(internal("making the VM's dir"))?;
        let _ = std::fs::remove_file(self.layout.api_socket(id));
        let log_path = self.layout.log(id);
        let _ = std::fs::remove_file(&log_path);
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .map_err(internal("opening the VMM's log"))?;
        let procs = cgroup_prepare(id, machine)?;
        let procs_fd = procs.as_raw_fd();
        let mut command = crate::child::std(&self.opts.binary);
        command
            .args(args)
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(internal("the VMM's log"))?)
            .stderr(log);
        // SAFETY: only async-signal-safe calls between fork and exec: its own session (so it
        // outlives machined), then into its cgroup before it allocates guest memory.
        unsafe {
            command.pre_exec(move || {
                if libc::setsid() < 0 || libc::write(procs_fd, b"0".as_ptr().cast(), 1) != 1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = tokio::process::Command::from(command)
            .spawn()
            .map_err(internal("starting cloud-hypervisor"))?;
        drop(procs);
        let pid = child.id().unwrap_or(0);
        files::write_private(&self.layout.pid_file(id), pid.to_string().as_bytes())
            .map_err(internal("writing the VMM's pid"))?;
        let deadline = Instant::now() + BOOT_TIMEOUT;
        let state = loop {
            if let Ok(Some(_)) = child.try_wait() {
                return Err(self.vmm_error(id, "cloud-hypervisor exited"));
            }
            if empty {
                if self.api(id).get("vmm.ping", API).await.is_ok() {
                    break None;
                }
            } else if let Some(state) = self.state(id).await {
                break Some(state);
            }
            if Instant::now() > deadline {
                return Err(self.vmm_error(id, "cloud-hypervisor didn't answer in time"));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        // Reap it whenever it exits; a machined restart leaves that to init.
        tokio::spawn(async move {
            let _ = child.wait().await;
        });
        Ok(state)
    }

    /// An error from the VMM's own log (never the guest's console).
    fn vmm_error(&self, id: &str, what: &str) -> RuntimeError {
        let log = std::fs::read_to_string(self.layout.log(id)).unwrap_or_default();
        RuntimeError::internal(format!("{what}: {}", layout::vmm_error(&log)))
    }

    /// The VMM's pid, if it's still the VMM this machine's API socket belongs to.
    fn vmm_pid(&self, id: &str) -> Option<i32> {
        let pid: i32 = std::fs::read_to_string(self.layout.pid_file(id))
            .ok()?
            .trim()
            .parse()
            .ok()?;
        let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
        let socket = self.layout.api_socket(id);
        let ours = String::from_utf8_lossy(&cmdline).contains(&*socket.to_string_lossy());
        (ours && !zombie(pid)).then_some(pid)
    }

    /// Waits up to `limit` for the VMM to exit.
    async fn exited_within(&self, id: &str, limit: Duration) -> bool {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if self.vmm_pid(id).is_none() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.vmm_pid(id).is_none()
    }

    /// Kills the VMM if there is one, and takes down what a running VM holds (TAP, cgroup,
    /// socket). Disks, the config disk and snapshots stay.
    async fn end_vmm(&self, id: &str) {
        if let Some(pid) = self.vmm_pid(id) {
            // SAFETY: a plain syscall on a pid checked to be this machine's VMM.
            unsafe { libc::kill(pid, libc::SIGKILL) };
            if !self.exited_within(id, Duration::from_secs(5)).await {
                warn!(machine = id, pid, "the VMM didn't exit after SIGKILL");
            }
        }
        self.release(id).await;
    }

    async fn release(&self, id: &str) {
        self.stop_listening(id);
        for path in [
            self.layout.api_socket(id),
            self.layout.pid_file(id),
            self.layout.vsock(id),
        ] {
            let _ = std::fs::remove_file(path);
        }
        let _ = std::fs::remove_dir(
            Path::new(CGROUP_ROOT).join(layout::cgroup(id).trim_start_matches('/')),
        );
    }

    async fn release_net(&self, machine: Machine<'_>) {
        setup::tap_down(&network::tap_for(machine)).await;
    }
}

impl Runtime for CloudHv {
    /// Facts name the runtime of the shared tier ([`super::super::tiered::Tiered`] asks that
    /// one); a host's VMs show in `facts.tiers`, not here.
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Gvisor
    }

    fn tiers(&self) -> Vec<Tier> {
        vec![Tier::Vm]
    }

    async fn adopt(
        &self,
        machines: &[Machine<'_>],
        forwards: &HashMap<String, Ipv4Addr>,
    ) -> Result<()> {
        self.fabric.adopt(machines, forwards).await
    }

    async fn forward(&self, machine: Machine<'_>, via: Ipv4Addr) -> Result<()> {
        self.fabric.forward(machine, via).await
    }

    async fn create(&self, machine: Machine<'_>) -> Result<()> {
        self.boot(machine).await
    }

    async fn start(&self, machine: Machine<'_>) -> Result<()> {
        self.boot(machine).await
    }

    /// The ACPI power button (the guest's init stops the command, then powers off), then
    /// SIGKILL if the VM is still there.
    async fn stop(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        if self.vmm_pid(id).is_some() {
            if let Err(e) = self.api(id).put("vm.power-button", None, API).await {
                warn!(machine = id, error = %e, "the power button");
            }
            if !self.exited_within(id, STOP_TIMEOUT).await {
                warn!(machine = id, "the VM didn't power off; killing its VMM");
            }
        }
        self.end_vmm(id).await;
        self.release_net(machine).await;
        Ok(())
    }

    /// Plugs memory in live (virtio-mem, `vm.resize`): the VMM's cgroup is raised first, and
    /// put back when the VMM refuses. A VM can grow to what it booted with plus its hotplug
    /// region ([`layout::HOTPLUG_FACTOR`]); a VM booted before hotplug has none.
    async fn resize(&self, machine: Machine<'_>, memory_mb: u64) -> Result<()> {
        let id = machine.spec.id.as_str();
        let api = self.api(id);
        if self.state(id).await != Some(VmState::Running) {
            return Err(RuntimeError::internal("no running VM to resize"));
        }
        let (boot, hotplug) = api.memory(API).await.map_err(RuntimeError::internal)?;
        let want = memory_mb << 20;
        if want > boot + hotplug {
            return Err(RuntimeError::new(
                machined_proto::ErrorCode::InvalidState,
                format!(
                    "this VM can grow to {} MiB while it runs; stop it, resize it and start it \
                     for more",
                    (boot + hotplug) >> 20
                ),
            ));
        }
        limit_memory(id, &layout::memory_max_for(memory_mb).to_string())
            .map_err(internal("raising the VM's memory.max"))?;
        let body = serde_json::json!({ "desired_ram": want });
        if let Err(e) = api.put("vm.resize", Some(&body), API).await {
            let _ = limit_memory(id, &layout::memory_max(machine).to_string());
            return Err(RuntimeError::internal(format!("vm.resize: {e}")));
        }
        Ok(())
    }

    /// Tells the VMM its home disk's new size: the guest sees a larger disk, and its init grows
    /// the filesystem ([`machined_init`]). One booted with an init from before that takes the
    /// room at its next cold boot.
    async fn grow_disk(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let size = std::fs::File::open(self.layout.home_disk(id))
            .and_then(|mut f| std::io::Seek::seek(&mut f, std::io::SeekFrom::End(0)))
            .map_err(internal("reading the home disk's size"))?;
        let api = self.api(id);
        let disk = api
            .disk(machined_init::HOME_SERIAL, API)
            .await
            .map_err(RuntimeError::internal)?;
        let body = serde_json::json!({ "id": disk, "desired_size": size });
        api.put("vm.resize-disk", Some(&body), API)
            .await
            .map(drop)
            .map_err(|e| RuntimeError::internal(format!("vm.resize-disk: {e}")))
    }

    /// Pause, snapshot to the checkpoints dir, end the VMM, then mark the snapshot complete.
    /// A failed snapshot resumes the VM.
    ///
    /// The VMM's `memory.max` is lifted meanwhile: what it writes of the snapshot counts as its
    /// memory until it's on disk, and next to a guest whose memory is full that went over the
    /// limit and the kernel killed the VMM, the machine's memory with it. The guest is paused, so
    /// it can't use the room, and the file's pages are the host's to write out and take back.
    async fn checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let api = self.api(id);
        if self.state(id).await != Some(VmState::Running) {
            return Err(RuntimeError::internal("no running VM to snapshot"));
        }
        let dir = self.layout.snapshot(id);
        snapshot::begin(&dir).map_err(internal("making the snapshot dir"))?;
        let taken = async {
            api.put("vm.pause", None, API).await?;
            if let Err(e) = limit_memory(id, "max") {
                warn!(machine = id, error = %e, "lifting the VM's memory.max for its snapshot");
            }
            let url = serde_json::json!({ "destination_url": format!("file://{}", dir.display()) });
            api.put("vm.snapshot", Some(&url), SNAPSHOT_TIMEOUT).await?;
            Ok::<_, String>(())
        }
        .await;
        if let Err(e) = taken {
            let _ = snapshot::drop(&dir);
            if let Err(resume) = api.put("vm.resume", None, API).await {
                warn!(machine = id, error = %resume, "resuming after a failed snapshot");
            }
            // Last: the file is gone by now, so its pages can't push the VMM over the limit.
            if let Err(e) = limit_memory(id, &layout::memory_max(machine).to_string()) {
                warn!(machine = id, error = %e, "putting the VM's memory.max back");
            }
            return Err(self.vmm_error(id, &format!("snapshot: {e}")));
        }
        if let Err(e) = api.put("vmm.shutdown", None, API).await {
            warn!(machine = id, error = %e, "shutting the VMM down after its snapshot");
        }
        if !self.exited_within(id, Duration::from_secs(10)).await {
            warn!(
                machine = id,
                "the VMM didn't exit after its snapshot; killing it"
            );
        }
        self.end_vmm(id).await;
        self.release_net(machine).await;
        let memory = dir.clone();
        match tokio::task::spawn_blocking(move || snapshot::drop_zeros(&memory)).await {
            Ok(Ok(dropped)) => debug!(machine = id, dropped, "memory it had given back isn't kept"),
            // It can be restored all the same: the VM holds more of the host's memory then.
            Ok(Err(e)) => warn!(machine = id, error = %e, "looking for zeros in a snapshot"),
            Err(e) => warn!(machine = id, error = %e, "looking for zeros in a snapshot"),
        }
        snapshot::seal(&dir).map_err(internal("marking the snapshot"))
    }

    /// Restores the snapshot into a new VMM and resumes it; the snapshot is dropped once its
    /// memory is back. Any failure leaves no VMM, and the agent cold-boots instead.
    async fn restore(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let dir = self.layout.snapshot(id);
        if !snapshot::usable(&dir) {
            return Err(RuntimeError::internal("there's no complete snapshot"));
        }
        for disk in [self.layout.home_disk(id), self.layout.config_disk(id)] {
            if std::fs::metadata(&disk).is_err() {
                return Err(RuntimeError::internal(format!(
                    "{} is gone",
                    disk.display()
                )));
            }
        }
        self.end_vmm(id).await;
        self.fabric.track(machine).await?;
        setup::tap_up(&network::tap_for(machine))
            .await
            .map_err(|e| RuntimeError::internal(format!("setting up the TAP: {e:#}")))?;
        self.listen(id);
        let result = async {
            let state = self
                .spawn(machine, &layout::restore_args(&self.layout, id))
                .await?;
            if state != VmState::Running {
                self.api(id)
                    .put("vm.resume", None, API)
                    .await
                    .map_err(|e| self.vmm_error(id, &e))?;
            }
            match self.state(id).await {
                Some(VmState::Running) => Ok(()),
                state => Err(self.vmm_error(id, &format!("the VM is {state:?} after restoring"))),
            }
        }
        .await;
        if let Err(e) = result {
            self.end_vmm(id).await;
            self.release_net(machine).await;
            return Err(e);
        }
        // Memory was copied in whole: the snapshot isn't needed, and mustn't be restored twice.
        snapshot::drop(&dir).map_err(internal("dropping the restored snapshot"))
    }

    async fn drop_checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        snapshot::drop(&self.layout.snapshot(&machine.spec.id))
            .map_err(internal("removing the snapshot"))
    }

    async fn delete(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        self.end_vmm(id).await;
        self.drop_checkpoint(machine).await?;
        self.release_net(machine).await;
        self.fabric.untrack(id).await?;
        for dir in [self.layout.machine_dir(id), self.layout.vm_dir(id)] {
            match tokio::fs::remove_dir_all(&dir).await {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(RuntimeError::internal(format!(
                        "erasing {}: {e}",
                        dir.display()
                    )));
                }
                _ => {}
            }
        }
        let _ = std::fs::remove_file(self.layout.log(id));
        Ok(())
    }

    async fn list(&self) -> Result<Vec<Observed>> {
        let mut observed: HashMap<String, Observed> = HashMap::new();
        let vms = self.opts.state_dir.join("vm");
        for entry in std::fs::read_dir(&vms)
            .map_err(internal("listing VMs"))?
            .flatten()
        {
            if !entry.path().is_dir() {
                continue;
            }
            let id = entry.file_name().to_string_lossy().into_owned();
            let running = self.state(&id).await == Some(VmState::Running);
            observed.insert(
                id.clone(),
                Observed {
                    id,
                    running,
                    checkpoint: false,
                },
            );
        }
        let running = crate::runtime::running(&observed);
        let snapshots = self.opts.data_dir.join("checkpoints");
        let usable = crate::runtime::checkpoints(&snapshots, &running, snapshot::usable)
            .await
            .map_err(internal("listing snapshots"))?;
        for id in usable {
            observed
                .entry(id.clone())
                .or_insert(Observed {
                    id,
                    running: false,
                    checkpoint: false,
                })
                .checkpoint = true;
        }
        Ok(observed.into_values().collect())
    }

    /// Memory is the VMM's (its cgroup: guest memory it touched plus its own), CPU from
    /// `cpu.stat`.
    async fn usage(&self) -> Vec<SandboxUsage> {
        let Ok(listed) = self.list().await else {
            return vec![];
        };
        listed
            .into_iter()
            .filter(|o| o.running)
            .filter_map(|o| {
                let (memory_bytes, cpu_total_ms) = usage::cgroup_stats(&layout::cgroup(&o.id))?;
                self.listen(&o.id);
                self.drop_disk_cache(&o.id);
                let memory = self
                    .reports
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&o.id)
                    .map(|r| crate::memory::Signals {
                        oom_kills: r.oom_kills,
                        high_events: 0,
                        swap_bytes: r.swap_bytes,
                        // The guest kernel has no PSI; the VMM's own cgroup says whether the
                        // host is starving it.
                        full_avg10: crate::memory::signals(&crate::memory::cgroup_dir(
                            &layout::cgroup(&o.id),
                        ))
                        .map_or(0.0, |s| s.full_avg10),
                        killed: r.killed.as_deref().map(crate::memory::killed_text),
                        from_guest: true,
                        split: None,
                    });
                let cpu = crate::cpu::cgroup(&crate::memory::cgroup_dir(&layout::cgroup(&o.id)));
                Some(SandboxUsage {
                    id: o.id,
                    memory_bytes,
                    cpu_total_ms,
                    memory,
                    cpu,
                })
            })
            .collect()
    }

    async fn host(&self) -> HostStats {
        usage::read_host(&self.opts.data_dir)
    }

    /// The home disk's allocated blocks (the file is sparse; its size is the quota).
    async fn disk_used(&self, machine: Machine<'_>) -> u64 {
        std::fs::metadata(self.layout.home_disk(&machine.spec.id))
            .map(|m| m.blocks().saturating_mul(512))
            .unwrap_or(0)
    }

    fn guest_bridge(&self) -> bool {
        self.guest_bridge
    }

    async fn warm(&self, image: &str, _tier: Option<Tier>) -> Result<()> {
        let pulled = self.registry.pull(image).await?;
        self.rootfs_image(&pulled).await.map(drop)
    }

    fn warm_images(&self) -> Vec<String> {
        self.registry.ready()
    }

    async fn evict_images(&self, keep: std::collections::HashSet<String>, pressed: bool) -> usize {
        self.registry
            .evict(|| keep, crate::runtime::KEEP_COLD, pressed)
            .await
    }

    /// The rootfs disk and the config disk, so a migration's VM finds them where its config
    /// names them, and the network.
    async fn prepare(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let pulled = self.registry.pull(&machine.spec.image).await?;
        self.rootfs_image(&pulled).await?;
        let config = layout::guest_config(machine, &pulled.config)
            .map_err(|e| RuntimeError::new(ErrorCode::Image, e))?;
        files::private_dir(&self.layout.vm_dir(id)).map_err(internal("making the VM's dir"))?;
        layout::write_config_disk(&self.layout, id, &config)
            .map_err(internal("writing the config disk"))?;
        self.fabric.track(machine).await
    }

    /// `vm.send-migration` to the UNIX socket (a move's relay listens there). Cloud Hypervisor
    /// resumes the VM here when it fails; when it succeeds the VMM is ended.
    async fn migrate_send(&self, machine: Machine<'_>, socket: &Path) -> Result<()> {
        let id = machine.spec.id.as_str();
        let body = serde_json::json!({
            "destination_url": format!("unix:{}", socket.display()),
            "local": false,
        });
        self.api(id)
            .put("vm.send-migration", Some(&body), SNAPSHOT_TIMEOUT)
            .await
            .map_err(|e| self.vmm_error(id, &format!("send-migration: {e}")))?;
        self.end_vmm(id).await;
        self.release_net(machine).await;
        Ok(())
    }

    /// A VMM with no VM, then `vm.receive-migration` on the UNIX socket; the VM runs here
    /// when it returns. Its disks, config disk and TAP must be ready (`prepare`, and the
    /// volumes opened before the source's `state`).
    async fn migrate_receive(&self, machine: Machine<'_>, socket: &Path) -> Result<()> {
        let id = machine.spec.id.as_str();
        self.end_vmm(id).await;
        self.scratch_ready(machine).await?;
        setup::tap_up(&network::tap_for(machine))
            .await
            .map_err(|e| RuntimeError::internal(format!("setting up the TAP: {e:#}")))?;
        let _ = std::fs::remove_file(socket);
        self.listen(id);
        let args = layout::vmm_only_args(&self.layout, id);
        let result = async {
            self.spawn_vmm(machine, &args, true).await?;
            let body = serde_json::json!({ "receiver_url": format!("unix:{}", socket.display()) });
            self.api(id)
                .put("vm.receive-migration", Some(&body), SNAPSHOT_TIMEOUT)
                .await
                .map_err(|e| self.vmm_error(id, &format!("receive-migration: {e}")))?;
            match self.state(id).await {
                Some(VmState::Running) => Ok(()),
                state => Err(self.vmm_error(id, &format!("the VM is {state:?} after migrating"))),
            }
        }
        .await;
        if result.is_err() {
            self.end_vmm(id).await;
            self.release_net(machine).await;
        }
        result
    }

    async fn paused(&self, machine: Machine<'_>) -> bool {
        self.state(&machine.spec.id).await == Some(VmState::Paused)
    }

    async fn cpu_ms(&self, machine: Machine<'_>) -> Option<u64> {
        usage::cgroup_stats(&layout::cgroup(&machine.spec.id)).map(|(_, cpu)| cpu)
    }

    /// The guest's init says, as the VM powers off, whether the OOM killer ended its command.
    /// The guest could lie: that only gets its own machine restarted.
    async fn out_of_memory(&self, machine: Machine<'_>) -> Option<String> {
        let reports = self.reports.lock().unwrap_or_else(|e| e.into_inner());
        let report = reports.get(&machine.spec.id)?;
        (report.exit_oom == Some(true)).then(|| {
            let which = report
                .killed
                .as_deref()
                .map(|k| format!(" (it ended {})", crate::memory::killed_text(k)))
                .unwrap_or_default();
            format!(
                "out of memory: the machine's command used all of its {} MiB of memory and its \
                 swap, and the VM's OOM killer ended it{which}, as its guest reported",
                machine.spec.size.memory_mb
            )
        })
    }
}

impl CloudHv {
    /// The scratch disk a migrated VM's config names: a lazy volume's device (its contents came with the
    /// disk's increments) or a file that must exist.
    async fn scratch_ready(&self, machine: Machine<'_>) -> Result<()> {
        let disk = self.layout.scratch_disk(&machine.spec.id);
        if std::fs::metadata(&disk).is_ok() {
            return Ok(());
        }
        Err(RuntimeError::internal(format!(
            "{} isn't here to migrate onto",
            disk.display()
        )))
    }
}

/// The VMM's cgroup, `memory.max` set, with controllers on above it; its `cgroup.procs` open
/// for the child to move itself into.
fn cgroup_prepare(id: &str, machine: Machine<'_>) -> Result<std::fs::File> {
    let memory_max = layout::memory_max(machine);
    let root = Path::new(CGROUP_ROOT);
    let parent = root.join(crate::config::cgroup_parent());
    let dir = root.join(layout::cgroup(id).trim_start_matches('/'));
    std::fs::create_dir_all(&dir).map_err(internal("making the VM's cgroup"))?;
    for at in [root, parent.as_path()] {
        for controller in ["+memory", "+cpu", "+pids"] {
            // Already on, or not offered: either way the write below says if memory isn't.
            let _ = std::fs::write(at.join("cgroup.subtree_control"), controller);
        }
    }
    std::fs::write(dir.join("memory.max"), memory_max.to_string())
        .map_err(internal("setting the VM's memory.max"))?;
    // No host swap for guest memory, a VM's CPU weight over shared machines' (under them all for
    // a spare one), and its vCPUs (plus a little for the VMM) as its CPU cap.
    let tuning = crate::memory::vm(machine.spec.size, machine.spec.spare);
    if let Err(e) = crate::memory::apply(&dir, &tuning) {
        warn!(machine = id, error = %e, "tuning the VM's cgroup");
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join("cgroup.procs"))
        .map_err(internal("opening the VM's cgroup"))
}

/// Sets the `memory.max` of a running VMM's cgroup.
fn limit_memory(id: &str, max: &str) -> std::io::Result<()> {
    let dir = Path::new(CGROUP_ROOT).join(layout::cgroup(id).trim_start_matches('/'));
    std::fs::write(dir.join("memory.max"), max)
}

fn zombie(pid: i32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|s| {
            let after = s.rsplit_once(')')?.1;
            after.split_whitespace().next().map(|state| state == "Z")
        })
        .unwrap_or(true)
}

fn sparse(path: &Path, bytes: u64) -> Result<()> {
    let file = std::fs::File::create(path).map_err(internal("making a disk"))?;
    file.set_len(bytes).map_err(internal("sizing a disk"))
}

/// `mkfs.ext4` on a file: no mount, no root needed.
async fn mkfs(image: &Path, args: &[&str]) -> Result<()> {
    let out = crate::child::tokio("mkfs.ext4")
        .args(["-q", "-F", "-m", "0", "-t", "ext4"])
        .args(args)
        .arg(image)
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(internal("running mkfs.ext4"))?;
    if !out.status.success() {
        return Err(RuntimeError::internal(format!(
            "mkfs.ext4: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// roll's guest kernel is told by what it says of itself, wherever that is in the file.
    #[test]
    fn rolls_kernel_is_known_by_its_release() {
        let kernel = |at: usize, says: &str| {
            let mut file = vec![0u8; at];
            file.extend_from_slice(b"Linux version 6 of nothing\0Linux version ");
            file.extend_from_slice(says.as_bytes());
            file.resize(file.len() + 4096, 0);
            rolls_kernel(&file[..]).unwrap()
        };
        for at in [0, 1000, (1 << 20) - 60, (1 << 20) - 20, 3 << 20] {
            assert!(kernel(at, "7.2.8-roll (roll@roll)"), "{at}");
            assert!(!kernel(at, "7.2.8 (runner@github)"), "{at}");
        }
    }
}

use std::ffi::CString;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use machined_init::{
    CONFIG_SERIAL, DOCKER_DATA, DOCKERD, GuestConfig, GuestReport, HOME_SERIAL, MAX_CONFIG,
    REPORT_PORT, ROOT_SERIAL, SCRATCH_SERIAL, SWAP_SERIAL,
};

type Result<T> = std::result::Result<T, String>;

/// The command's process group (its pid), for the power button.
static COMMAND: AtomicI32 = AtomicI32::new(0);
/// Where the home disk is mounted, to unmount it cleanly at the end.
static HOME: OnceLock<String> = OnceLock::new();

/// How long the command has between SIGTERM and SIGKILL after the power button. The host
/// waits longer than this before it kills the VMM.
const STOP_GRACE: Duration = Duration::from_secs(10);
/// How often init looks whether the home disk grew.
const GROW_EVERY: Duration = Duration::from_secs(3);
const DISKS_TIMEOUT: Duration = Duration::from_secs(10);
const DOCKER_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const NOFILE: libc::rlim_t = 65536;
/// How often the guest tells the host about its memory.
const REPORT_EVERY: Duration = Duration::from_secs(10);
/// zram's share of the VM's memory (its compressed pages live in that memory), and the swap
/// priorities: zram first, the disk after.
const ZRAM_PERCENT: u64 = 50;
const ZRAM_PRIORITY: i32 = 100;
const DISK_PRIORITY: i32 = 10;
/// Docker's daemon is the last thing the OOM killer should pick after init (which it never
/// picks): the customer's biggest process goes first, and the VM stays up.
const DOCKERD_OOM_SCORE_ADJ: &str = "-900";

pub fn main() {
    if std::process::id() != 1 {
        eprintln!("machined-init: runs as a VM's init (pid 1) only");
        std::process::exit(2);
    }
    match run() {
        Ok((how, oom)) => {
            if oom {
                say(&format!(
                    "the command ran out of memory: the OOM killer ended it ({how}); powering off"
                ));
            } else {
                say(&format!("the command exited ({how}); powering off"));
            }
            let mut report = memory_report();
            report.exit_oom = Some(oom);
            for _ in 0..3 {
                if send_report(&report).is_ok() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(200));
            }
        }
        Err(e) => say(&format!("{e}; powering off")),
    }
    shutdown();
}

fn say(message: &str) {
    eprintln!("machined-init: {message}");
}

fn run() -> Result<(String, bool)> {
    early_mounts()?;
    let disks = find_disks()?;
    let config = read_config(&disks.config)?;
    if !config.home.starts_with('/') || config.home == "/" || config.home.contains("..") {
        return Err(format!("{} isn't a usable home", config.home));
    }
    if config.command.is_empty() {
        return Err("there's no command to run".into());
    }
    mount_root(&disks, &config)?;
    let home_disk = disks.home.clone();
    switch_root()?;
    late_mounts()?;
    set_hostname(&config.hostname);
    if let Err(e) = loopback_up() {
        say(&format!("bringing lo up: {e}"));
    }
    write_net_files(&config.hostname);
    swap_on(disks.swap.as_deref());
    let docker = docker_gid();
    if let Some(dockerd) = DOCKERD.iter().find(|p| Path::new(p).exists()) {
        start_dockerd(dockerd, &config);
    }
    let kills_before = oom_kills();
    let child = spawn_command(&config, docker)?;
    COMMAND.store(child, Ordering::SeqCst);
    watch_power_button();
    std::thread::spawn(|| {
        loop {
            std::thread::sleep(REPORT_EVERY);
            // The host may not listen (an older machined): the next report tries again.
            let _ = send_report(&memory_report());
        }
    });
    std::thread::spawn(trim_loop);
    let home = config.home.clone();
    std::thread::spawn(move || grow_loop(&home_disk, &home));
    let status = reap_until(child);
    // Killed (SIGKILL) while the OOM killer's count rose: it was the OOM killer.
    let oom = status != -1
        && libc::WIFSIGNALED(status)
        && libc::WTERMSIG(status) == libc::SIGKILL
        && oom_kills() > kills_before;
    Ok((describe(status), oom))
}

/// Grows the home's filesystem to its disk: what the disk was given while the VM was stopped,
/// then whatever it's given as it runs (the kernel sees the new size at once).
fn grow_loop(disk: &Path, home: &str) {
    let Some(name) = disk.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    let size_file = format!("/sys/class/block/{name}/size");
    let mut grown = 0;
    loop {
        let bytes = fs::read_to_string(&size_file)
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map_or(0, |sectors| sectors * 512);
        if bytes > grown {
            match grow_fs(home, bytes) {
                Ok(true) => say(&format!("{home} is {} MiB now", bytes >> 20)),
                Ok(false) => {}
                Err(e) => say(&format!("growing {home}: {e}")),
            }
            // Not again for the same size, whatever came of it.
            grown = bytes;
        }
        std::thread::sleep(GROW_EVERY);
    }
}

/// Makes the ext4 mounted at `path` fill its disk of `bytes`, as `resize2fs` does on a mounted
/// one. False when it does already.
fn grow_fs(path: &str, bytes: u64) -> io::Result<bool> {
    // `_IOW('f', 16, __u64)`: the filesystem's new size in its blocks.
    const EXT4_IOC_RESIZE_FS: u64 = 0x4008_6610;
    let dir = fs::File::open(path)?;
    let c = CString::new(path)?;
    let blocks_now = || -> io::Result<(u64, u64)> {
        // SAFETY: statvfs fills what it's given.
        let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((s.f_blocks as u64, s.f_frsize as u64))
    };
    let (before, block) = blocks_now()?;
    let blocks: u64 = bytes / block.max(1024);
    // SAFETY: the ioctl reads one u64.
    if unsafe { libc::ioctl(dir.as_raw_fd(), EXT4_IOC_RESIZE_FS as _, &blocks) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(blocks_now()?.0 > before)
}

/// Gives an idle guest's file cache back ([`machined_init::trim_bytes`]) through the
/// root cgroup's `memory.reclaim`, file pages only. A kernel that refuses it (no memory
/// controller, or no `swappiness=` key) is left alone after it says so once.
fn trim_loop() {
    let mut last: Option<(u64, u64)> = None;
    let mut idle_since: Option<Instant> = None;
    let mut joined = false;
    loop {
        std::thread::sleep(machined_init::TRIM_EVERY);
        let ticks = fs::read_to_string("/proc/stat")
            .ok()
            .and_then(|s| machined_init::cpu_ticks(&s));
        let idle = match (last, ticks) {
            (Some((b0, t0)), Some((b1, t1))) if t1 > t0 => {
                (b1.saturating_sub(b0) as f64 / (t1 - t0) as f64) < machined_init::TRIM_IDLE_BUSY
            }
            _ => false,
        };
        last = ticks;
        if !idle {
            idle_since = None;
            joined = false;
            continue;
        }
        let since = *idle_since.get_or_insert_with(Instant::now);
        // Idle for a whole sample already before `since` was set.
        let idle_for = since.elapsed() + machined_init::TRIM_EVERY;
        let meminfo = fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let Some(bytes) = machined_init::trim_bytes(&meminfo, idle_for) else {
            // Nothing left to trim: what's free but in small pieces is joined up, once for each
            // time the guest is idle.
            if idle_for >= machined_init::TRIM_IDLE && !joined {
                joined = true;
                join_free_memory(&meminfo);
            }
            continue;
        };
        if let Err(e) = fs::write(
            "/sys/fs/cgroup/memory.reclaim",
            format!("{bytes} swappiness=0"),
        ) {
            // EAGAIN: it couldn't reclaim that much (everything left is hot); try next time.
            if e.raw_os_error() != Some(libc::EAGAIN) {
                say(&format!("giving file cache back: {e}; not trying again"));
                return;
            }
        }
    }
}

fn join_free_memory(meminfo: &str) {
    let total = machined_init::proc_value(meminfo, "MemTotal").unwrap_or(0) * 1024;
    let buddyinfo = fs::read_to_string("/proc/buddyinfo").unwrap_or_default();
    if machined_init::worth_joining(&buddyinfo, total)
        && let Err(e) = fs::write("/proc/sys/vm/compact_memory", "1")
    {
        say(&format!("joining free memory up: {e}"));
    }
}

fn oom_kills() -> u64 {
    let vmstat = fs::read_to_string("/proc/vmstat").unwrap_or_default();
    machined_init::proc_value(&vmstat, "oom_kill").unwrap_or(0)
}

fn memory_report() -> GuestReport {
    let meminfo = fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let kib = |name| machined_init::proc_value(&meminfo, name).unwrap_or(0) * 1024;
    let kills = oom_kills();
    GuestReport {
        oom_kills: kills,
        swap_bytes: kib("SwapTotal").saturating_sub(kib("SwapFree")),
        available_bytes: kib("MemAvailable"),
        exit_oom: None,
        killed: (kills > 0)
            .then(|| machined_init::last_killed(&kernel_log()))
            .flatten(),
    }
}

/// What's in the kernel's log now (`/dev/kmsg`, one record per read), up to 1 MiB.
fn kernel_log() -> String {
    use std::os::unix::fs::OpenOptionsExt;
    let Ok(mut kmsg) = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open("/dev/kmsg")
    else {
        return String::new();
    };
    let mut log = String::new();
    let mut record = [0u8; 8192];
    while log.len() < 1 << 20 {
        match kmsg.read(&mut record) {
            Ok(0) => break,
            Ok(n) => log.push_str(&String::from_utf8_lossy(&record[..n])),
            // EPIPE: a record was overwritten while reading; the next read goes on.
            Err(e) if e.raw_os_error() == Some(libc::EPIPE) => continue,
            Err(_) => break,
        }
    }
    log
}

/// One report to the host over vsock (CID 2), on a connection of its own.
fn send_report(report: &GuestReport) -> io::Result<()> {
    use std::os::fd::FromRawFd;
    // SAFETY: a socket syscall; the fd is owned by the File below from here on.
    let fd = unsafe { libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd is a fresh socket nothing else owns; the File closes it.
    let mut socket = unsafe { fs::File::from_raw_fd(fd) };
    // SAFETY: a zeroed sockaddr_vm is valid; connect reads exactly its size.
    let rc = unsafe {
        let mut addr: libc::sockaddr_vm = std::mem::zeroed();
        addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
        addr.svm_cid = libc::VMADDR_CID_HOST;
        addr.svm_port = REPORT_PORT;
        libc::connect(
            fd,
            (&addr as *const libc::sockaddr_vm).cast(),
            std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    socket.write_all(&report.encode())
}

/// Swap, so a VM that fills its memory slows down instead of the OOM killer ending its
/// processes: zram (compressed, inside the VM's own memory) first, then the swap disk the host
/// gave it, when it has one. Neither is fatal: without them the VM runs as before.
///
/// Init's own `oom_score_adj` stays as it is: the kernel never kills PID 1 anyway, and everything
/// it starts would inherit it. With nothing left it may kill, a VM out of memory panics.
fn swap_on(disk: Option<&Path>) {
    let meminfo = fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let total = machined_init::proc_value(&meminfo, "MemTotal").unwrap_or(0) * 1024;
    if Path::new("/sys/block/zram0").exists() && total > 0 {
        let size = total / 100 * ZRAM_PERCENT;
        match fs::write("/sys/block/zram0/disksize", size.to_string())
            .map_err(|e| e.to_string())
            .and_then(|()| make_swap(Path::new("/dev/zram0"), size, ZRAM_PRIORITY, false))
        {
            Ok(()) => say(&format!("zram swap: {} MiB", size >> 20)),
            Err(e) => say(&format!("zram swap: {e}")),
        }
    }
    if let Some(disk) = disk {
        let name = disk.file_name().map(|n| n.to_string_lossy().into_owned());
        let sectors = name
            .and_then(|n| fs::read_to_string(format!("/sys/block/{n}/size")).ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        match make_swap(disk, sectors * 512, DISK_PRIORITY, true) {
            Ok(()) => say(&format!("disk swap: {} MiB", (sectors * 512) >> 20)),
            Err(e) => say(&format!("disk swap: {e}")),
        }
    }
}

fn make_swap(device: &Path, bytes: u64, priority: i32, discard: bool) -> Result<()> {
    // SAFETY: a plain sysconf call.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
    let header = machined_init::swap_header(page, bytes)
        .ok_or_else(|| format!("{} is too small for swap", device.display()))?;
    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .write(true)
            .open(device)
            .map_err(|e| format!("opening {}: {e}", device.display()))?;
        f.write_all(&header)
            .and_then(|()| f.sync_all())
            .map_err(|e| format!("writing {}: {e}", device.display()))?;
    }
    const SWAP_FLAG_PREFER: libc::c_int = 0x8000;
    const SWAP_FLAG_DISCARD: libc::c_int = 0x10000;
    let mut flags = SWAP_FLAG_PREFER | (priority & 0x7fff);
    if discard {
        flags |= SWAP_FLAG_DISCARD;
    }
    let path = cstring(path_str(device)?)?;
    // SAFETY: a valid C string.
    if unsafe { libc::swapon(path.as_ptr(), flags) } != 0 {
        return Err(format!("swapon: {}", io::Error::last_os_error()));
    }
    Ok(())
}

fn cstring(s: &str) -> Result<CString> {
    CString::new(s).map_err(|_| format!("{s:?} holds a NUL"))
}

fn mount(
    source: Option<&str>,
    target: &str,
    fstype: Option<&str>,
    flags: libc::c_ulong,
    data: Option<&str>,
) -> Result<()> {
    let source = source.map(cstring).transpose()?;
    let target_c = cstring(target)?;
    let fstype = fstype.map(cstring).transpose()?;
    let data = data.map(cstring).transpose()?;
    let ptr = |s: &Option<CString>| s.as_ref().map_or(std::ptr::null(), |s| s.as_ptr());
    // SAFETY: every pointer is a valid NUL-terminated string or null, alive for the call.
    let rc = unsafe {
        libc::mount(
            ptr(&source),
            target_c.as_ptr(),
            ptr(&fstype),
            flags,
            ptr(&data).cast(),
        )
    };
    if rc != 0 {
        return Err(format!("mounting {target}: {}", io::Error::last_os_error()));
    }
    Ok(())
}

fn mkdir(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref();
    fs::create_dir_all(path).map_err(|e| format!("making {}: {e}", path.display()))
}

fn early_mounts() -> Result<()> {
    for dir in ["/dev", "/proc", "/sys"] {
        mkdir(dir)?;
    }
    mount(
        Some("devtmpfs"),
        "/dev",
        Some("devtmpfs"),
        libc::MS_NOSUID,
        Some("mode=0755"),
    )?;
    mount(Some("proc"), "/proc", Some("proc"), 0, None)?;
    mount(Some("sysfs"), "/sys", Some("sysfs"), 0, None)
}

struct Disks {
    root: PathBuf,
    scratch: PathBuf,
    home: PathBuf,
    config: PathBuf,
    swap: Option<PathBuf>,
}

/// The disks by their virtio serial, waiting a moment for them to appear.
fn find_disks() -> Result<Disks> {
    let deadline = Instant::now() + DISKS_TIMEOUT;
    loop {
        let mut found = std::collections::HashMap::new();
        for entry in fs::read_dir("/sys/block").into_iter().flatten().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let serial = fs::read_to_string(entry.path().join("serial")).unwrap_or_default();
            let serial = serial.trim_matches(|c: char| c == '\0' || c.is_whitespace());
            found.insert(serial.to_string(), Path::new("/dev").join(name));
        }
        let mut take = |serial: &str| found.remove(serial);
        if let (Some(root), Some(scratch), Some(home), Some(config)) = (
            take(ROOT_SERIAL),
            take(SCRATCH_SERIAL),
            take(HOME_SERIAL),
            take(CONFIG_SERIAL),
        ) {
            return Ok(Disks {
                root,
                scratch,
                home,
                config,
                swap: take(SWAP_SERIAL),
            });
        }
        if Instant::now() > deadline {
            return Err("the VM's disks didn't appear".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn read_config(device: &Path) -> Result<GuestConfig> {
    let mut bytes = Vec::new();
    File::open(device)
        .and_then(|f| f.take(MAX_CONFIG as u64).read_to_end(&mut bytes))
        .map_err(|e| format!("reading the config disk: {e}"))?;
    machined_init::decode(&bytes).map_err(|e| e.to_string())
}

fn path_str(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| format!("{} isn't UTF-8", path.display()))
}

/// The image read-only under an overlay on the scratch disk, at /newroot; home on top.
fn mount_root(disks: &Disks, config: &GuestConfig) -> Result<()> {
    for dir in ["/lower", "/scratch", "/newroot"] {
        mkdir(dir)?;
    }
    mount(
        Some(path_str(&disks.root)?),
        "/lower",
        Some("ext4"),
        libc::MS_RDONLY,
        None,
    )?;
    // The host made these sparse with uninitialized inode tables (which read as zeros):
    // noinit_itable keeps the guest from writing zeros over them, growing the host's files.
    mount(
        Some(path_str(&disks.scratch)?),
        "/scratch",
        Some("ext4"),
        libc::MS_NOATIME,
        Some("noinit_itable"),
    )?;
    mkdir("/scratch/upper")?;
    mkdir("/scratch/work")?;
    mount(
        Some("overlay"),
        "/newroot",
        Some("overlay"),
        0,
        Some("lowerdir=/lower,upperdir=/scratch/upper,workdir=/scratch/work"),
    )?;
    let home = format!("/newroot{}", config.home);
    mkdir(&home)?;
    // Deletes give their blocks back to the host's sparse file.
    mount(
        Some(path_str(&disks.home)?),
        &home,
        Some("ext4"),
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOATIME,
        Some("discard,noinit_itable"),
    )?;
    let _ = HOME.set(config.home.clone());
    Ok(())
}

/// /newroot becomes /, keeping /dev.
fn switch_root() -> Result<()> {
    for dir in ["/newroot/dev", "/newroot/proc", "/newroot/sys"] {
        mkdir(dir)?;
    }
    mount(Some("/dev"), "/newroot/dev", None, libc::MS_MOVE, None)?;
    for dir in ["/proc", "/sys"] {
        let dir = cstring(dir)?;
        // SAFETY: a valid C string.
        unsafe { libc::umount2(dir.as_ptr(), libc::MNT_DETACH) };
    }
    std::env::set_current_dir("/newroot").map_err(|e| format!("chdir /newroot: {e}"))?;
    mount(Some("."), "/", None, libc::MS_MOVE, None)?;
    let dot = cstring(".")?;
    // SAFETY: a valid C string.
    if unsafe { libc::chroot(dot.as_ptr()) } != 0 {
        return Err(format!("chroot: {}", io::Error::last_os_error()));
    }
    std::env::set_current_dir("/").map_err(|e| format!("chdir /: {e}"))
}

fn late_mounts() -> Result<()> {
    mount(Some("proc"), "/proc", Some("proc"), 0, None)?;
    mount(
        Some("sysfs"),
        "/sys",
        Some("sysfs"),
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        None,
    )?;
    mkdir("/sys/fs/cgroup")?;
    mount(
        Some("cgroup2"),
        "/sys/fs/cgroup",
        Some("cgroup2"),
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        None,
    )?;
    mkdir("/dev/pts")?;
    mount(
        Some("devpts"),
        "/dev/pts",
        Some("devpts"),
        libc::MS_NOSUID | libc::MS_NOEXEC,
        Some("mode=0620,ptmxmode=0666"),
    )?;
    mkdir("/dev/shm")?;
    mount(
        Some("shm"),
        "/dev/shm",
        Some("tmpfs"),
        libc::MS_NOSUID | libc::MS_NODEV,
        Some("mode=1777"),
    )?;
    mkdir("/run")?;
    mount(
        Some("tmpfs"),
        "/run",
        Some("tmpfs"),
        libc::MS_NOSUID | libc::MS_NODEV,
        Some("mode=0755"),
    )
}

fn set_hostname(name: &str) {
    // SAFETY: the pointer and length describe `name`'s bytes.
    if unsafe { libc::sethostname(name.as_ptr().cast(), name.len()) } != 0 {
        say(&format!("sethostname: {}", io::Error::last_os_error()));
    }
}

/// The kernel brings eth0 up from `ip=`; lo is ours.
fn loopback_up() -> io::Result<()> {
    // SAFETY: plain syscalls on a socket we own, with a zeroed ifreq naming "lo".
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut ifr: libc::ifreq = std::mem::zeroed();
        for (dst, src) in ifr.ifr_name.iter_mut().zip(b"lo\0") {
            *dst = *src as libc::c_char;
        }
        let mut rc = libc::ioctl(fd, libc::SIOCGIFFLAGS as _, &mut ifr);
        if rc == 0 {
            ifr.ifr_ifru.ifru_flags |= libc::IFF_UP as libc::c_short;
            rc = libc::ioctl(fd, libc::SIOCSIFFLAGS as _, &ifr);
        }
        let err = io::Error::last_os_error();
        libc::close(fd);
        if rc != 0 {
            return Err(err);
        }
    }
    Ok(())
}

/// resolv.conf from the resolvers on the kernel command line (`/proc/net/pnp`), and hosts.
fn write_net_files(hostname: &str) {
    let _ = fs::create_dir_all("/etc");
    let pnp = fs::read_to_string("/proc/net/pnp").unwrap_or_default();
    let resolv: String = pnp
        .lines()
        .filter(|l| l.starts_with("nameserver ") || l.starts_with("search "))
        .map(|l| format!("{l}\n"))
        .collect();
    for (path, contents) in [
        ("/etc/resolv.conf", resolv),
        (
            "/etc/hosts",
            format!("127.0.0.1\tlocalhost\n127.0.1.1\t{hostname}\n"),
        ),
    ] {
        // The image may have a symlink (to systemd-resolved's file): replace it.
        let _ = fs::remove_file(path);
        if let Err(e) = fs::write(path, contents) {
            say(&format!("writing {path}: {e}"));
        }
    }
}

fn docker_gid() -> Option<libc::gid_t> {
    let group = fs::read_to_string("/etc/group").ok()?;
    group.lines().find_map(|line| {
        let mut fields = line.split(':');
        (fields.next()? == "docker")
            .then(|| fields.nth(1)?.parse().ok())
            .flatten()
    })
}

/// Docker without bridge networking: the guest kernel has no netfilter or bridge (see the
/// README), so containers use `--network host`. Its data lives on the home disk.
fn start_dockerd(dockerd: &str, config: &GuestConfig) {
    let data = format!("{}/{DOCKER_DATA}", config.home.trim_end_matches('/'));
    let _ = fs::create_dir_all("/var/log");
    let log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open("/var/log/dockerd.log");
    let (out, err) = match log.and_then(|f| Ok((f.try_clone()?, f))) {
        Ok((a, b)) => (Stdio::from(a), Stdio::from(b)),
        Err(_) => (Stdio::null(), Stdio::null()),
    };
    let spawned = Command::new(dockerd)
        .args([
            "--data-root",
            &data,
            "--bridge=none",
            "--iptables=false",
            "--ip6tables=false",
        ])
        .env_clear()
        .env("PATH", DEFAULT_PATH)
        .stdin(Stdio::null())
        .stdout(out)
        .stderr(err)
        .spawn();
    match spawned {
        Err(e) => {
            say(&format!("starting dockerd: {e}"));
            return;
        }
        Ok(child) => {
            let _ = fs::write(
                format!("/proc/{}/oom_score_adj", child.id()),
                DOCKERD_OOM_SCORE_ADJ,
            );
        }
    }
    let deadline = Instant::now() + DOCKER_TIMEOUT;
    while Instant::now() < deadline {
        if ["/run/docker.sock", "/var/run/docker.sock"]
            .iter()
            .any(|s| Path::new(s).exists())
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    say("dockerd didn't open its socket in time (see /var/log/dockerd.log)");
}

/// Leaves root only what switching users takes. Its exec gives it no more than the bounding set,
/// and with no new privileges nothing after it does either. Async-signal-safe.
fn only_to_switch_users() -> bool {
    // linux/capability.h: CAP_KILL, CAP_SETGID, CAP_SETUID.
    const KEEP: [libc::c_ulong; 3] = [5, 6, 7];
    // SAFETY: prctl with integer arguments.
    unsafe {
        for cap in 0..64 {
            // EINVAL past the kernel's last capability.
            if !KEEP.contains(&cap)
                && libc::prctl(libc::PR_CAPBSET_READ, cap, 0, 0, 0) == 1
                && libc::prctl(libc::PR_CAPBSET_DROP, cap, 0, 0, 0) != 0
            {
                return false;
            }
        }
        libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0
    }
}

fn spawn_command(config: &GuestConfig, docker: Option<libc::gid_t>) -> Result<i32> {
    let (uid, gid) = (config.uid, config.gid);
    let groups: Vec<libc::gid_t> = docker.into_iter().collect();
    let switches = config.switches_users;
    let mut command = Command::new(&config.command[0]);
    command
        .args(&config.command[1..])
        .env_clear()
        .envs(config.env.iter().map(|(n, v)| (n, v)))
        .current_dir(&config.home)
        .stdin(Stdio::null());
    // SAFETY: only async-signal-safe calls between fork and exec.
    unsafe {
        command.pre_exec(move || {
            let limit = libc::rlimit {
                rlim_cur: NOFILE,
                rlim_max: NOFILE,
            };
            let ok = libc::setsid() >= 0
                && libc::setrlimit(libc::RLIMIT_NOFILE, &limit) == 0
                && libc::setgroups(groups.len() as _, groups.as_ptr()) == 0
                && libc::setgid(gid) == 0
                && libc::setuid(uid) == 0
                && (!switches || only_to_switch_users());
            if ok {
                Ok(())
            } else {
                Err(io::Error::last_os_error())
            }
        });
    }
    let child = command
        .spawn()
        .map_err(|e| format!("starting {}: {e}", config.command[0]))?;
    Ok(child.id() as i32)
}

/// SIGTERM to the command on the power button, then SIGKILL after the grace.
fn watch_power_button() {
    const EV_KEY: u16 = 0x01;
    const KEY_POWER: u16 = 116;
    let Ok(entries) = fs::read_dir("/dev/input") else {
        say("no /dev/input: the power button won't stop the command");
        return;
    };
    for entry in entries.flatten() {
        if !entry.file_name().to_string_lossy().starts_with("event") {
            continue;
        }
        let path = entry.path();
        std::thread::spawn(move || {
            let Ok(mut device) = File::open(&path) else {
                return;
            };
            let at = std::mem::size_of::<libc::timeval>();
            let mut event = [0u8; std::mem::size_of::<libc::input_event>()];
            while device.read_exact(&mut event).is_ok() {
                let u16_at = |i: usize| u16::from_ne_bytes([event[i], event[i + 1]]);
                let value = i32::from_ne_bytes(event[at + 4..at + 8].try_into().expect("4"));
                if u16_at(at) == EV_KEY && u16_at(at + 2) == KEY_POWER && value == 1 {
                    stop_command();
                }
            }
        });
    }
}

fn stop_command() {
    let pid = COMMAND.load(Ordering::SeqCst);
    if pid <= 0 {
        return;
    }
    say("the power button: stopping the command");
    // SAFETY: plain syscalls.
    unsafe { libc::kill(-pid, libc::SIGTERM) };
    std::thread::sleep(STOP_GRACE);
    // SAFETY: plain syscalls.
    unsafe { libc::kill(-pid, libc::SIGKILL) };
}

/// Reaps every child (init adopts orphans) until the command exits; its wait status.
fn reap_until(child: i32) -> libc::c_int {
    loop {
        let mut status = 0;
        // SAFETY: a plain syscall with a valid status pointer.
        let pid = unsafe { libc::waitpid(-1, &mut status, 0) };
        if pid == child {
            return status;
        }
        if pid < 0 && io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return -1;
        }
    }
}

fn describe(status: libc::c_int) -> String {
    if status == -1 {
        "lost".into()
    } else if libc::WIFEXITED(status) {
        format!("status {}", libc::WEXITSTATUS(status))
    } else if libc::WIFSIGNALED(status) {
        format!("signal {}", libc::WTERMSIG(status))
    } else {
        format!("wait status {status}")
    }
}

/// Everything else gets SIGTERM, then SIGKILL; disks are synced and the VM powers off (the
/// VMM exits with it).
fn shutdown() -> ! {
    // SAFETY: plain syscalls.
    unsafe { libc::kill(-1, libc::SIGTERM) };
    reap_for(Duration::from_secs(5));
    // SAFETY: plain syscalls.
    unsafe { libc::kill(-1, libc::SIGKILL) };
    reap_for(Duration::from_secs(2));
    // SAFETY: plain syscalls with valid C strings.
    unsafe {
        libc::sync();
        if let Some(home) = HOME.get().and_then(|h| CString::new(h.as_str()).ok()) {
            libc::umount2(home.as_ptr(), 0);
        }
        let root = c"/";
        libc::mount(
            std::ptr::null(),
            root.as_ptr(),
            std::ptr::null(),
            libc::MS_REMOUNT | libc::MS_RDONLY,
            std::ptr::null(),
        );
        libc::sync();
        libc::reboot(libc::RB_POWER_OFF);
    }
    loop {
        std::thread::sleep(Duration::from_secs(3600));
    }
}

/// Reaps children until there are none or `limit` passes.
fn reap_for(limit: Duration) {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        let mut status = 0;
        // SAFETY: a plain syscall with a valid status pointer.
        let pid = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
        if pid < 0 {
            return; // No children left.
        }
        if pid == 0 {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

#[cfg(test)]
mod tests {
    /// Dropping capabilities is per thread, so the test's own thread takes it.
    #[test]
    fn a_command_that_switches_users_holds_only_what_that_takes() {
        // SAFETY: plain getters.
        let can =
            unsafe { libc::geteuid() == 0 && libc::prctl(libc::PR_CAPBSET_READ, 8, 0, 0, 0) == 1 };
        if !can {
            eprintln!("skipped: it needs root with CAP_SETPCAP");
            return;
        }
        assert!(super::only_to_switch_users());
        let out = std::process::Command::new("grep")
            .args([
                "-E",
                "^(CapPrm|CapEff|CapBnd|NoNewPrivs):",
                "/proc/self/status",
            ])
            .output()
            .unwrap();
        let said: Vec<String> = String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .map(|l| {
                l.split_whitespace()
                    .last()
                    .unwrap()
                    .trim_start_matches('0')
                    .to_string()
            })
            .collect();
        assert_eq!(said, ["e0", "e0", "e0", "1"]);
    }
}

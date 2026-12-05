use std::ffi::CString;
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use machined_init::{
    CONFIG_SERIAL, DOCKER_DATA, DOCKERD, GuestConfig, HOME_SERIAL, MAX_CONFIG, ROOT_SERIAL,
    SCRATCH_SERIAL,
};

type Result<T> = std::result::Result<T, String>;

/// The command's process group (its pid), for the power button.
static COMMAND: AtomicI32 = AtomicI32::new(0);
/// Where the home disk is mounted, to unmount it cleanly at the end.
static HOME: OnceLock<String> = OnceLock::new();

/// How long the command has between SIGTERM and SIGKILL after the power button. The host
/// waits longer than this before it kills the VMM.
const STOP_GRACE: Duration = Duration::from_secs(10);
const DISKS_TIMEOUT: Duration = Duration::from_secs(10);
const DOCKER_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const NOFILE: libc::rlim_t = 65536;

pub fn main() {
    if std::process::id() != 1 {
        eprintln!("machined-init: runs as a VM's init (pid 1) only");
        std::process::exit(2);
    }
    match run() {
        Ok(how) => say(&format!("the command exited ({how}); powering off")),
        Err(e) => say(&format!("{e}; powering off")),
    }
    shutdown();
}

fn say(message: &str) {
    eprintln!("machined-init: {message}");
}

fn run() -> Result<String> {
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
    switch_root()?;
    late_mounts()?;
    set_hostname(&config.hostname);
    if let Err(e) = loopback_up() {
        say(&format!("bringing lo up: {e}"));
    }
    write_net_files(&config.hostname);
    let docker = docker_gid();
    if let Some(dockerd) = DOCKERD.iter().find(|p| Path::new(p).exists()) {
        start_dockerd(dockerd, &config);
    }
    let child = spawn_command(&config, docker)?;
    COMMAND.store(child, Ordering::SeqCst);
    watch_power_button();
    Ok(describe(reap_until(child)))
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
    if let Err(e) = spawned {
        say(&format!("starting dockerd: {e}"));
        return;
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

fn spawn_command(config: &GuestConfig, docker: Option<libc::gid_t>) -> Result<i32> {
    let (uid, gid) = (config.uid, config.gid);
    let groups: Vec<libc::gid_t> = docker.into_iter().collect();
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
                && libc::setuid(uid) == 0;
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

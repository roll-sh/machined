use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::builder::BoolishValueParser;
use clap::{Parser, Subcommand, ValueEnum};
use machined::{Config, runtime};

#[derive(Parser)]
#[command(
    version = machined::VERSION,
    about = "Runs machines (gVisor sandboxes and Cloud Hypervisor VMs) for the machines control plane"
)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Enroll if needed, then keep the link to the control plane and run its commands.
    Run(Box<RunArgs>),
    /// The egress gateway role: route fleet addresses to their hosts, NAT the fleet's traffic.
    #[command(subcommand)]
    Gateway(GatewayCmd),
    /// Watch machined on this server: start it again when it stands still (and the server, when
    /// that doesn't help), and send the server's log to the control plane. machined installs it.
    Guard(GuardArgs),
    /// The data disks: LUKS2 under the pool, keyed by the control plane.
    #[command(subcommand)]
    Disk(DiskCmd),
}

#[derive(clap::Args)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
struct GuardArgs {
    /// The control plane's base URL.
    #[arg(long, env = "MACHINED_CONTROL_PLANE")]
    control_plane: String,
    /// The host's enrollment.
    #[arg(
        long,
        env = "MACHINED_HOST_FILE",
        default_value = "/var/lib/machined/host.json"
    )]
    host_file: PathBuf,
    /// The guard's own directory, on the root disk.
    #[arg(long, default_value = "/var/lib/machined-guard")]
    dir: PathBuf,
    /// The pulse machined writes.
    #[arg(long, default_value = machined::pulse::FILE)]
    pulse: PathBuf,
    /// Never start the server again, only machined.
    #[arg(long)]
    no_reboot: bool,
    #[arg(long, default_value_t = 5)]
    every_secs: u64,
}

#[derive(Subcommand)]
enum DiskCmd {
    /// Enroll if needed, fetch the host's disk key (`POST /v1/hosts/disk-key`) and open each
    /// device as /dev/mapper/machined-<LUKS UUID>, printing the mapped paths. With --format, a
    /// blank device is made LUKS2 first (the installer). The key stays in memory.
    Open(DiskOpenArgs),
}

#[derive(clap::Args)]
struct DiskOpenArgs {
    /// The control plane's base URL.
    #[arg(long, env = "MACHINED_CONTROL_PLANE")]
    control_plane: String,
    #[arg(long, default_value = "/var/lib/machined")]
    state_dir: PathBuf,
    /// The host's enrollment (default `<state dir>/host.json`): outside the encrypted state
    /// dir, since it's what fetches the key.
    #[arg(long, env = "MACHINED_HOST_FILE")]
    host_file: Option<PathBuf>,
    /// The one-use enrollment token, when not enrolled yet; deleted after enrolling.
    #[arg(long)]
    enroll_token_file: Option<PathBuf>,
    /// The devices (comma-separated in MACHINED_DISKS).
    #[arg(
        long = "device",
        env = "MACHINED_DISKS",
        value_delimiter = ',',
        required = true
    )]
    devices: Vec<PathBuf>,
    /// Make a device that isn't LUKS yet (and holds nothing) LUKS2 first; every failure is an
    /// error. Without it a missing or failing device is skipped, so a mirror comes up degraded.
    #[arg(long)]
    format: bool,
}

#[derive(Subcommand)]
enum GatewayCmd {
    /// Enroll as a gateway if needed, then keep the link and apply its routes.
    Run(GatewayRunArgs),
    /// Write the pair's keepalived and conntrackd configs (the installer runs this).
    Config(GatewayConfigArgs),
}

/// Where a gateway sits on its networks: shared by `run` and `config`.
#[derive(clap::Args, Clone)]
struct GatewayNetArgs {
    /// The interface the pair's public address is on (the vRack's, when the Additional IP
    /// block is routed to the vRack).
    #[arg(long, env = "MACHINED_PUBLIC_IFACE")]
    public_iface: String,
    /// The pair's public address (an OVH Additional IP): the fleet's traffic leaves from it.
    #[arg(long, env = "MACHINED_PUBLIC_ADDR")]
    public_addr: std::net::Ipv4Addr,
    /// This gateway's own address on the private network; it names the private interface.
    #[arg(long, env = "MACHINED_PRIVATE_ADDR")]
    private_addr: std::net::Ipv4Addr,
    /// The pair's address on the private network, with its prefix (`10.0.255.1/16`): hosts'
    /// `--gateway`.
    #[arg(long, env = "MACHINED_GATEWAY_VIP")]
    vip: machined::moves::Net,
}

#[derive(clap::Args)]
struct GatewayRunArgs {
    /// The control plane's base URL.
    #[arg(long)]
    control_plane: String,
    #[arg(long, default_value = "/var/lib/machined")]
    state_dir: PathBuf,
    /// The one-use enrollment token; deleted after enrolling.
    #[arg(long)]
    enroll_token_file: Option<PathBuf>,
    /// The site's name: every gateway of a site gets the same routes.
    #[arg(long, env = "MACHINED_SITE")]
    site: String,
    #[command(flatten)]
    net: GatewayNetArgs,
    /// The public address's next hop, when it isn't the server's default route's (an
    /// Additional IP block routed to the vRack has its own gateway).
    #[arg(long, env = "MACHINED_PUBLIC_GATEWAY")]
    public_gateway: Option<std::net::Ipv4Addr>,
    /// The WireGuard interface AWS hosts' tunnels end on (made by the installer).
    #[arg(long, env = "MACHINED_WIREGUARD_IFACE")]
    wireguard_iface: Option<String>,
    #[arg(long, default_value_t = machined::gateway::render::WIREGUARD_PORT)]
    wireguard_port: u16,
}

#[derive(clap::Args)]
struct GatewayConfigArgs {
    #[command(flatten)]
    net: GatewayNetArgs,
    /// The other gateway's private address.
    #[arg(long)]
    peer: std::net::Ipv4Addr,
    /// This gateway's name in keepalived (`gra-1`).
    #[arg(long)]
    router_id: String,
    /// The higher starts as the primary.
    #[arg(long, default_value_t = 100)]
    priority: u8,
    /// The pair's VRRP id, the same on both.
    #[arg(long, default_value_t = 64)]
    vrid: u8,
    #[arg(long, default_value = "/etc/keepalived/keepalived.conf")]
    keepalived: PathBuf,
    #[arg(long, default_value = "/etc/conntrackd/conntrackd.conf")]
    conntrackd: PathBuf,
    /// What keepalived runs on a change of role (`deploy/gateway-failover.sh`).
    #[arg(long, default_value = "/usr/local/lib/machined/gateway-failover")]
    notify: PathBuf,
    #[arg(long, default_value = "/var/run/conntrackd.ctl")]
    conntrackd_socket: PathBuf,
    #[arg(long, default_value = "/var/lock/conntrackd.lock")]
    conntrackd_lock: PathBuf,
}

#[derive(clap::Args)]
struct RunArgs {
    /// The control plane's base URL.
    #[arg(long)]
    control_plane: String,
    /// The state database (machines' specs with their env), runsc state and logs. Must be
    /// encrypted at rest.
    #[arg(long, default_value = "/var/lib/machined")]
    state_dir: PathBuf,
    /// Machines' disks, checkpoints and images. Must be encrypted at rest.
    #[arg(long, default_value = "/srv/machined")]
    data_dir: PathBuf,
    /// The host's enrollment, its id and token (default `<state dir>/host.json`).
    #[arg(long, env = "MACHINED_HOST_FILE")]
    host_file: Option<PathBuf>,
    /// The one-use enrollment token; deleted after enrolling.
    #[arg(long)]
    enroll_token_file: Option<PathBuf>,
    #[arg(long, value_enum, default_value_t = RuntimeArg::Gvisor)]
    runtime: RuntimeArg,
    /// Where machined shows it still moves, in memory, for its guard.
    #[arg(long, default_value = machined::pulse::FILE)]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pulse: PathBuf,
    /// Run on a data or state dir that isn't encrypted at rest (development only).
    #[arg(long)]
    allow_unencrypted: bool,
    /// Stop the heaviest machines when available memory drops under this.
    #[arg(long, default_value_t = 1024)]
    pressure_available_mb: u64,
    /// How long a machine stays stalled on memory (PSI) before usage says it's thrashing.
    #[arg(long, default_value_t = 60)]
    thrash_after_secs: u64,
    /// Usage says a machine is `cpu_starved` once it has waited for a CPU (past its own quota)
    /// a fifth of the time for this long.
    #[arg(long, default_value_t = machined_proto::STARVED_FOR_SECS)]
    starve_after_secs: u64,
    /// How often usage carries each running machine's disk use (for its owner's warnings) and
    /// the host's disk size (for its watermarks).
    #[arg(long, default_value_t = 60)]
    disk_every_secs: u64,
    /// The writable OS layer's cap per machine (writes outside home).
    #[arg(long, default_value_t = 2048)]
    overlay_mb: u64,
    /// DNS resolvers machines use (public addresses).
    #[arg(long, value_delimiter = ',', default_value = "1.1.1.1,8.8.8.8")]
    dns: Vec<std::net::Ipv4Addr>,
    /// Run `vm` machines too (Cloud Hypervisor microVMs), when the host has /dev/kvm,
    /// cloud-hypervisor, the guest kernel and machined-init; otherwise it says why and runs
    /// `shared` machines only.
    #[arg(long, env = "MACHINED_VM", value_parser = BoolishValueParser::new())]
    vm: bool,
    #[arg(long, default_value = "/usr/local/bin/cloud-hypervisor")]
    cloud_hypervisor: PathBuf,
    /// The guest kernel (vmlinux on x86_64, Image on aarch64).
    #[arg(long, default_value = "/usr/local/lib/machined/vmlinux")]
    vm_kernel: PathBuf,
    /// The guest's init, a static Linux binary.
    #[arg(long, default_value = "/usr/local/lib/machined/machined-init")]
    vm_init: PathBuf,
    /// Mark VMs' memory mergeable for the host's KSM (the installer's `--ksm` turns KSM on).
    /// Off by default: merging identical pages across tenants is a side channel (README,
    /// "The VM tier").
    #[arg(long, env = "MACHINED_KSM", value_parser = BoolishValueParser::new())]
    ksm: bool,
    /// Machines' disks are lazy volumes (docs/lazy.md): served from encrypted chunks in object
    /// storage, fetched as they're read, written back every `--writeback-secs`. The host then
    /// takes part in moves, and in wakes and restores from object storage.
    #[arg(long, env = "MACHINED_LAZY_VOLUMES", value_parser = BoolishValueParser::new())]
    lazy_volumes: bool,
    /// With lazy volumes: keep each machine's own data here (what it wrote since its last
    /// snapshot) in a natively encrypted ZFS dataset of its own under this one (made by the
    /// installer, `mountpoint=none`), so the data dir needn't be on dm-crypt.
    #[arg(long, env = "MACHINED_ZFS_ROOT")]
    zfs_root: Option<String>,
    /// The host's chunk cache (sealed chunks, every one in object storage), shared by every
    /// machine. Default: `<data dir>/lazy/cache`.
    #[arg(long, env = "MACHINED_CHUNK_CACHE")]
    chunk_cache: Option<PathBuf>,
    /// Chunk size of new volumes, in KiB: a power of two from 64 to 16384 (docs/lazy.md has
    /// how 1024 was chosen).
    #[arg(long, default_value_t = 1024)]
    chunk_kib: u32,
    /// Plaintext chunks kept in memory for reads, MiB.
    #[arg(long, default_value_t = 256)]
    plain_cache_mib: u64,
    /// Copies of released machines kept here at most, so a wake back here takes one in place
    /// (docs/lazy.md, "A released machine's copy"). 0: a release erases the copy.
    #[arg(long, default_value_t = machined::config::PARKED_MAX)]
    parked_max: usize,
    /// Tests only: the initial network namespace (`/proc/1/ns/net`), when machined runs in
    /// another. NBD's netlink family is only there.
    #[arg(long, hide = true)]
    nbd_netns: Option<PathBuf>,
    /// The host's address on the fleet's private network (the vRack, or WireGuard on AWS).
    /// The move listener binds there; without it the host takes no part in moves.
    #[arg(long, env = "MACHINED_PRIVATE_ADDR")]
    private_addr: Option<std::net::Ipv4Addr>,
    #[arg(long, default_value_t = machined::config::DEFAULT_MOVE_PORT)]
    move_port: u16,
    /// Where move connections may come from: the private network's ranges.
    #[arg(long, value_delimiter = ',', default_value = "10.0.0.0/8")]
    fleet_network: Vec<machined::moves::Net>,
    /// Write machines' changed volumes back to object storage this often (0: never). Each
    /// round a machine wrote in is a few `PUT`s: docs/lazy.md has what it costs.
    #[arg(long, default_value_t = 5)]
    writeback_secs: u64,
    /// Memory images in flight during a move: tmpfs, so a cut-over never waits on a disk.
    #[arg(long, default_value = "/dev/shm/machined-moves")]
    move_dir: PathBuf,
    /// The host is an AWS instance: watch the instance metadata service for a spot
    /// interruption, and say `leaving` when one comes.
    #[arg(long)]
    aws: bool,
    #[arg(long, default_value = "http://169.254.169.254")]
    imds_url: String,
    /// The cgroup (from the root) machines' cgroups go under; another for each machined
    /// sharing a host's cgroups (the moves e2e runs two).
    #[arg(long, default_value = "machined")]
    cgroup_parent: String,
    /// Send fleet machines' traffic through the egress gateways: the pair's address on the
    /// private network (needs --private-addr). Without it, it leaves by the host's own routes.
    #[arg(long, env = "MACHINED_GATEWAY")]
    gateway: Option<std::net::Ipv4Addr>,
    /// Private ranges reached only through the gateways: the AWS hosts' WireGuard network on
    /// an OVH host, the vRack on an AWS host.
    #[arg(long, value_delimiter = ',', env = "MACHINED_VIA_GATEWAY")]
    via_gateway: Vec<machined::moves::Net>,
    /// The private address is on a WireGuard interface (an AWS host's tunnel to the
    /// gateways): its public key goes in the facts and its peers come from the control plane.
    #[arg(long, env = "MACHINED_WIREGUARD", value_parser = BoolishValueParser::new())]
    wireguard: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum RuntimeArg {
    Gvisor,
    Fake,
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        // Logs on stderr: stdout is for what a command answers (`disk open`'s mapped devices).
        .with_writer(std::io::stderr)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .init();
    #[cfg(target_os = "linux")]
    machined::takeover::from_an_older_build().map_err(anyhow::Error::msg)?;
    machined::install_crypto();
    match Cli::parse().command {
        Cmd::Run(args) => {
            let binary = std::env::current_exe().context("finding machined's own binary")?;
            #[cfg(target_os = "linux")]
            if let Ok(passed) = std::env::var(DEVICES) {
                // SAFETY: nothing else runs yet; the variable is ours, from the machined this
                // process was, and is taken once.
                unsafe {
                    std::env::remove_var(DEVICES);
                    machined_lazy::nbd::inherit(&passed);
                }
            }
            // Before anything touches the pool: what hangs on it is what the pulse shows.
            let pulse = Arc::new(machined::pulse::Pulse::default());
            #[cfg(target_os = "linux")]
            {
                pulse.write_to(args.pulse.clone(), &args.state_dir)?;
                if let Err(e) = machined::guard::ensure() {
                    tracing::warn!(error = %format!("{e:#}"), "installing the guard");
                }
            }
            let runtime = runtime()?;
            runtime.block_on(run(*args, pulse.clone()))?;
            pulse.leave();
            Err(become_new(runtime, &binary))
        }
        #[cfg(target_os = "linux")]
        Cmd::Guard(args) => machined::guard::run(machined::guard::Options {
            control_plane: args.control_plane,
            host_file: args.host_file,
            dir: args.dir,
            pulse: args.pulse,
            reboot: !args.no_reboot,
            every: std::time::Duration::from_secs(args.every_secs.max(1)),
        }),
        #[cfg(not(target_os = "linux"))]
        Cmd::Guard(_) => anyhow::bail!("the guard runs on Linux only"),
        Cmd::Gateway(GatewayCmd::Run(args)) => {
            tokio::runtime::Runtime::new()?.block_on(gateway(args))
        }
        Cmd::Gateway(GatewayCmd::Config(args)) => gateway_config(args),
        Cmd::Disk(DiskCmd::Open(args)) => tokio::runtime::Runtime::new()?.block_on(disk_open(args)),
    }
}

/// The volumes' connections a machined passes to the one it becomes (`nbd::hand_over`).
#[cfg(target_os = "linux")]
const DEVICES: &str = "MACHINED_DEVICES";

/// The names of [`runtime`]'s threads.
const THREADS: &str = "machined-run";

/// A new machined is in place (an update): this process becomes it, with the connections the
/// kernel reads and writes machines' volumes on, so no machine's I/O waits for more than that
/// moment. Whatever still touches a volume ends first, while the volumes are served: a thread
/// waiting on one that nobody serves can't be ended, and the `exec` would wait on it for ever.
fn become_new(runtime: tokio::runtime::Runtime, binary: &std::path::Path) -> anyhow::Error {
    use std::os::unix::process::CommandExt;
    use std::time::{Duration, Instant};

    runtime.shutdown_timeout(Duration::from_secs(30));
    let since = Instant::now();
    while busy() > 0 && since.elapsed() < Duration::from_secs(300) {
        std::thread::sleep(Duration::from_millis(100));
    }
    if busy() > 0 {
        tracing::warn!(threads = busy(), "still busy: going on without them");
    }
    let mut new = machined::child::std(binary);
    new.args(std::env::args_os().skip(1));
    #[cfg(target_os = "linux")]
    if let Ok(io) = io_runtime() {
        let passed = io.block_on(machined_lazy::nbd::hand_over(Duration::from_secs(30)));
        new.env(DEVICES, passed);
    }
    // Only returns when it failed: systemd starts the new one then (`Restart=always`).
    anyhow::Error::new(new.exec()).context("starting the new machined")
}

/// How many of [`runtime`]'s threads haven't ended (0 where there's no `/proc`).
fn busy() -> usize {
    std::fs::read_dir("/proc/self/task")
        .into_iter()
        .flatten()
        .flatten()
        .filter(|t| {
            std::fs::read_to_string(t.path().join("comm")).is_ok_and(|name| name.trim() == THREADS)
        })
        .count()
}

/// The runtime machined runs on.
fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all().thread_name(THREADS);
    flusher(&mut builder);
    builder.build()
}

/// Lazy volumes' own runtime: serving their devices to the kernel and fetching their chunks
/// from object storage, and nothing else. Anything else in machined may block a thread on a
/// path that lives on a volume (a `stat`, a checkpoint read); the kernel answers that only once
/// this runtime has served the read, so it never shares threads with anything that could be
/// the one waiting (a task woken into a blocked thread's slot is stuck with it).
#[cfg(target_os = "linux")]
fn io_runtime() -> std::io::Result<tokio::runtime::Handle> {
    static IO: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    if let Some(rt) = IO.get() {
        return Ok(rt.handle().clone());
    }
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .enable_all()
        .thread_name("machined-io")
        // A thread waits for the pool on every read and write, so more than the CPUs would say.
        .worker_threads(machined::usage::cpus().clamp(8, 32) as usize);
    flusher(&mut builder);
    let rt = builder.build()?;
    let handle = rt.handle().clone();
    if let Err(rt) = IO.set(rt) {
        // Another call won (never, as machined starts): a runtime can't be dropped here, in
        // an async context.
        std::mem::forget(rt);
        return Ok(IO.get().map_or(handle, |rt| rt.handle().clone()));
    }
    Ok(handle)
}

/// Threads that serve lazy volumes are I/O flushers (`machined_lazy::nbd::io_flusher`).
fn flusher(builder: &mut tokio::runtime::Builder) {
    #[cfg(target_os = "linux")]
    builder.on_thread_start(|| {
        if let Err(e) = machined_lazy::nbd::io_flusher() {
            tracing::warn!(error = %e, "PR_SET_IO_FLUSHER: lazy volumes may stall under memory pressure");
        }
    });
    #[cfg(not(target_os = "linux"))]
    let _ = builder;
}

fn gateway_config(args: GatewayConfigArgs) -> anyhow::Result<()> {
    use machined::gateway::render;
    let private_iface = iface_of_blocking(args.net.private_addr)?;
    let pair = render::Pair {
        router_id: args.router_id,
        private_iface,
        self_addr: args.net.private_addr,
        peer_addr: args.peer,
        priority: args.priority,
        vrid: args.vrid,
        vip: args.net.vip,
        public_iface: args.net.public_iface,
        public_addr: args.net.public_addr,
        notify: args.notify,
        conntrackd_conf: args.conntrackd.clone(),
        conntrackd_socket: args.conntrackd_socket,
        conntrackd_lock: args.conntrackd_lock,
    };
    for (path, text) in [
        (&args.keepalived, render::keepalived(&pair)),
        (&args.conntrackd, render::conntrackd(&pair)),
    ] {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(path, text).with_context(|| format!("writing {}", path.display()))?;
        println!("wrote {}", path.display());
    }
    Ok(())
}

/// The interface holding `addr` (Linux); elsewhere the name can't be known, so it's an error.
fn iface_of_blocking(addr: std::net::Ipv4Addr) -> anyhow::Result<String> {
    #[cfg(target_os = "linux")]
    {
        tokio::runtime::Runtime::new()?.block_on(machined::network::setup::iface_of(addr))
    }
    #[cfg(not(target_os = "linux"))]
    {
        anyhow::bail!("no interface holds {addr} here: gateways run on Linux")
    }
}

#[cfg(target_os = "linux")]
async fn gateway(args: GatewayRunArgs) -> anyhow::Result<()> {
    use machined::gateway::{self, GatewayConfig, Kernel, render::Interfaces};
    let mut link = Config::new(
        args.control_plane.clone(),
        args.state_dir.clone(),
        args.state_dir.clone(),
    );
    link.enroll_token_file = args.enroll_token_file.clone();
    let private_iface = machined::network::setup::iface_of(args.net.private_addr).await?;
    let config = GatewayConfig {
        link,
        site: args.site,
        interfaces: Interfaces {
            public_iface: args.net.public_iface,
            public_addr: args.net.public_addr,
            public_gateway: args.public_gateway,
            private_iface,
            wireguard_iface: args.wireguard_iface.clone(),
            wireguard_port: args.wireguard_port,
        },
        vip: args.net.vip.0,
        private_addr: args.net.private_addr,
    };
    let wireguard = args.wireguard_iface.clone().map(|iface| {
        Arc::new(machined::wireguard::Wg { iface }) as Arc<dyn machined::wireguard::Wireguard>
    });
    let system = Arc::new(Kernel {
        wireguard_iface: args.wireguard_iface,
    });
    gateway::run(config, system, wireguard).await
}

#[cfg(not(target_os = "linux"))]
async fn gateway(_: GatewayRunArgs) -> anyhow::Result<()> {
    anyhow::bail!("the gateway runs on Linux only")
}

async fn disk_open(args: DiskOpenArgs) -> anyhow::Result<()> {
    let mut config = Config::new(args.control_plane, args.state_dir, PathBuf::new());
    if let Some(file) = args.host_file {
        config.host_file = file;
    }
    config.enroll_token_file = args.enroll_token_file;
    // Enrolled before machined first runs: its facts are replaced by its first hello's.
    let host = machined::enroll::ensure(&config, machined::usage::enroll_facts()).await?;
    let key = machined::luks::fetch_key(&config, &host).await?;
    for mapped in machined::luks::open(&args.devices, &key, args.format).await? {
        println!("{}", mapped.display());
    }
    Ok(())
}

async fn run(args: RunArgs, pulse: Arc<machined::pulse::Pulse>) -> anyhow::Result<()> {
    let mut config = Config::new(
        args.control_plane.clone(),
        args.state_dir.clone(),
        args.data_dir.clone(),
    );
    if let Some(file) = &args.host_file {
        config.host_file = file.clone();
    }
    config.enroll_token_file = args.enroll_token_file.clone();
    config.pressure_available_bytes = args.pressure_available_mb << 20;
    config.thrash_after = std::time::Duration::from_secs(args.thrash_after_secs);
    config.starve_after = std::time::Duration::from_secs(args.starve_after_secs);
    config.disk_every = std::time::Duration::from_secs(args.disk_every_secs.max(1));
    config.private_addr = args.private_addr;
    config.move_port = args.move_port;
    config.fleet_networks = args.fleet_network.clone();
    config.writeback_every =
        (args.writeback_secs > 0).then(|| std::time::Duration::from_secs(args.writeback_secs));
    config.move_dir = args.move_dir.clone();
    config.imds_url = args.aws.then(|| args.imds_url.clone());
    config.parked_max = args.parked_max;
    // Updates replace this binary and the VMs' init (`--vm-init`), wherever they are.
    config.update = Some(machined::update::Paths {
        binary: std::env::current_exe().context("finding machined's own binary")?,
        init: args.vm_init.clone(),
    });
    machined::config::set_cgroup_parent(&args.cgroup_parent);
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("creating {}", config.data_dir.display()))?;
    match args.runtime {
        RuntimeArg::Fake => machined::run(config, Arc::new(runtime::fake::Fake::new())).await,
        RuntimeArg::Gvisor => real(config, args, pulse).await,
    }
}

/// gVisor for `shared` machines, and Cloud Hypervisor for `vm` ones when the tier is on, over
/// one network fabric and one image cache.
#[cfg(target_os = "linux")]
async fn real(
    config: Config,
    args: RunArgs,
    pulse: Arc<machined::pulse::Pulse>,
) -> anyhow::Result<()> {
    use machined::image::registry::Registry;
    use machined::network::fabric::Fabric;
    use machined::runtime::cloudhv::{self, CloudHv};
    use machined::runtime::gvisor::{self, Gvisor};
    use machined::runtime::tiered::Tiered;

    use machined::Parts;
    use machined::storage::Storage;

    let overlay_bytes = args.overlay_mb << 20;
    // The data dir holds images, the chunk cache and (without lazy volumes) every disk; the
    // state dir machines' env, their output and the move listener's key. Machines' own
    // datasets under --zfs-root are encrypted again with their own keys.
    machined::files::private_dir(&config.state_dir)?;
    for dir in [&config.data_dir, &config.state_dir] {
        machined::disk::require_encrypted(dir, args.allow_unencrypted)?;
    }
    let (storage, hub): (Arc<dyn Storage>, _) = if args.lazy_volumes {
        if let Some(ns) = &args.nbd_netns {
            machined_lazy::nbd::linux::use_netns(ns)
                .with_context(|| format!("--nbd-netns {}", ns.display()))?;
        }
        io_runtime()?.spawn(pulse.clone().beat_on(machined::pulse::Part::Io));
        let hub = Arc::new(machined::packs::Hub::default());
        let store = lazy_store(&config, &args, hub.clone())?;
        let mount = machined::storage::host::HostMount::new(
            machined::storage::host::Layout {
                data_dir: config.data_dir.clone(),
                zfs_root: args.zfs_root.clone(),
            },
            io_runtime()?,
        )
        .await?;
        let lazy = machined::storage::lazy::Lazy::new(store, mount, overlay_bytes);
        (Arc::new(lazy), Some(hub))
    } else {
        if args.zfs_root.is_some() {
            anyhow::bail!("--zfs-root is for lazy volumes' own data: it needs --lazy-volumes");
        }
        (Arc::new(machined::storage::Plain), None)
    };
    let private_iface = match args.private_addr {
        Some(addr) => Some(machined::network::setup::iface_of(addr).await?),
        None => None,
    };
    let egress = match (args.gateway, &private_iface) {
        (Some(vip), Some(iface)) => Some(machined::network::gateway::Egress {
            vip,
            iface: iface.clone(),
            wireguard: args.wireguard,
            via: args.via_gateway.clone(),
        }),
        (Some(_), None) => anyhow::bail!("--gateway needs --private-addr"),
        (None, _) => None,
    };
    let wireguard = match (&private_iface, args.wireguard) {
        (Some(iface), true) => Some(Arc::new(machined::wireguard::Wg {
            iface: iface.clone(),
        }) as Arc<dyn machined::wireguard::Wireguard>),
        (None, true) => anyhow::bail!("--wireguard needs --private-addr (the tunnel's address)"),
        (_, false) => None,
    };
    let fabric = Arc::new(Fabric::new(args.dns, private_iface, egress));
    let registry = Arc::new(Registry::new(config.data_dir.join("images"))?);
    let shared = Gvisor::new(
        gvisor::Options {
            state_dir: config.state_dir.clone(),
            data_dir: config.data_dir.clone(),
            overlay_bytes,
            // A move sends the last sleep's checkpoint ahead as its memory base: it must be
            // raw pages to diff against.
            uncompressed_checkpoints: storage.replication(),
        },
        fabric.clone(),
        registry.clone(),
    )
    .await?;
    let vm = if args.vm {
        let opts = cloudhv::Options {
            state_dir: config.state_dir.clone(),
            data_dir: config.data_dir.clone(),
            overlay_bytes,
            binary: args.cloud_hypervisor,
            kernel: args.vm_kernel,
            init: args.vm_init,
            // With lazy volumes a VM's swap is a volume of its own (in its encrypted dataset
            // or on dm-crypt), never a file in the data dir.
            swap_files: !storage.replication(),
            ksm: args.ksm,
        };
        match CloudHv::unavailable(&opts) {
            None => Some(CloudHv::new(opts, fabric, registry).await?),
            Some(why) => {
                tracing::warn!("the vm tier is asked for but off: {why}");
                None
            }
        }
    } else {
        None
    };
    let parts = Parts {
        storage,
        wireguard,
        hub,
        pulse,
        ..Parts::plain()
    };
    machined::run_with(config, Arc::new(Tiered::new(shared, vm)), parts).await
}

/// The chunk store: its cache on this host (watermarks from the control plane; until then 70%
/// and 65% of the cache's filesystem), object storage through URLs the control plane signs.
#[cfg(target_os = "linux")]
fn lazy_store(
    config: &Config,
    args: &RunArgs,
    hub: Arc<machined::packs::Hub>,
) -> anyhow::Result<Arc<machined_lazy::Store>> {
    use machined_lazy::cache::{Cache, Plain};
    use machined_lazy::fetch::Fetcher;
    use machined_lazy::objects::Http;

    let kib = args.chunk_kib;
    if !kib.is_power_of_two() || !(64..=16384).contains(&kib) {
        anyhow::bail!("--chunk-kib must be a power of two from 64 to 16384");
    }
    let dir = args
        .chunk_cache
        .clone()
        .unwrap_or_else(|| config.data_dir.join("lazy").join("cache"));
    std::fs::create_dir_all(&dir)?;
    let fs = nix::sys::statvfs::statvfs(&dir)?;
    let total = fs.blocks() as u64 * fs.fragment_size() as u64;
    let cache = Cache::open(&dir, total / 100 * 70, total / 100 * 65)?;
    // Presigned URLs never redirect.
    let http = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    Ok(Arc::new(machined_lazy::Store {
        fetcher: Arc::new(Fetcher::new(
            Arc::new(Http::new(http, hub, Some(io_runtime()?))),
            cache,
        )),
        plain: Arc::new(Plain::new(args.plain_cache_mib << 20)),
        chunk: kib << 10,
        packs_soft: machined_lazy::disks::PACKS_SOFT,
        boot: Arc::from(machined_lazy::volume::boot_id().as_str()),
    }))
}

#[cfg(not(target_os = "linux"))]
async fn real(_: Config, _: RunArgs, _: Arc<machined::pulse::Pulse>) -> anyhow::Result<()> {
    anyhow::bail!("the gvisor and vm runtimes run on Linux only; use --runtime fake")
}

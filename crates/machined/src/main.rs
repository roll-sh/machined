use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use machined::{Config, runtime};

#[derive(Parser)]
#[command(
    version,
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
    /// Host token, state database and runsc state.
    #[arg(long, default_value = "/var/lib/machined")]
    state_dir: PathBuf,
    /// Machines' disks, checkpoints and images. Must be on an encrypted device.
    #[arg(long, default_value = "/srv/machined")]
    data_dir: PathBuf,
    /// The one-use enrollment token; deleted after enrolling.
    #[arg(long)]
    enroll_token_file: Option<PathBuf>,
    #[arg(long, value_enum, default_value_t = RuntimeArg::Gvisor)]
    runtime: RuntimeArg,
    /// Run on a data dir that isn't on an encrypted device (development only).
    #[arg(long)]
    allow_unencrypted: bool,
    /// Stop the heaviest machines when available memory drops under this.
    #[arg(long, default_value_t = 1024)]
    pressure_available_mb: u64,
    /// How long a machine stays stalled on memory (PSI) before usage says it's thrashing.
    #[arg(long, default_value_t = 60)]
    thrash_after_secs: u64,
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
    #[arg(long, env = "MACHINED_VM")]
    vm: bool,
    #[arg(long, default_value = "/usr/local/bin/cloud-hypervisor")]
    cloud_hypervisor: PathBuf,
    /// The guest kernel (vmlinux on x86_64, Image on aarch64).
    #[arg(long, default_value = "/usr/local/lib/machined/vmlinux")]
    vm_kernel: PathBuf,
    /// The guest's init, a static Linux binary.
    #[arg(long, default_value = "/usr/local/lib/machined/machined-init")]
    vm_init: PathBuf,
    /// Keep machines' disks as natively encrypted ZFS datasets under this dataset (made by the
    /// installer, `mountpoint=none`). The host then snapshots and replicates them and takes
    /// part in moves; the data dir needn't be on dm-crypt.
    #[arg(long, env = "MACHINED_ZFS_ROOT")]
    zfs_root: Option<String>,
    /// The host's address on the fleet's private network (the vRack, or WireGuard on AWS).
    /// The move listener binds there; without it the host takes no part in moves.
    #[arg(long, env = "MACHINED_PRIVATE_ADDR")]
    private_addr: Option<std::net::Ipv4Addr>,
    #[arg(long, default_value_t = machined::config::DEFAULT_MOVE_PORT)]
    move_port: u16,
    /// Where move connections may come from: the private network's ranges.
    #[arg(long, value_delimiter = ',', default_value = "10.0.0.0/8")]
    fleet_network: Vec<machined::moves::Net>,
    /// Snapshot and upload running machines this often (0: never).
    #[arg(long, default_value_t = 60)]
    replicate_every_secs: u64,
    /// Memory images in flight during a move: tmpfs, so a cut-over never waits on a disk.
    #[arg(long, default_value = "/dev/shm/machined-moves")]
    move_dir: PathBuf,
    /// Ranged GETs in flight when fetching a replica object (a cold wake, a restore, a move's
    /// target).
    #[arg(long, default_value_t = 8)]
    fetch_parallel: usize,
    /// MiB per ranged GET.
    #[arg(long, default_value_t = 16)]
    fetch_part_mb: u64,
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
    #[arg(long, env = "MACHINED_WIREGUARD")]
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
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();
    machined::install_crypto();
    match Cli::parse().command {
        Cmd::Run(args) => tokio::runtime::Runtime::new()?.block_on(run(*args)),
        Cmd::Gateway(GatewayCmd::Run(args)) => {
            tokio::runtime::Runtime::new()?.block_on(gateway(args))
        }
        Cmd::Gateway(GatewayCmd::Config(args)) => gateway_config(args),
    }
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

async fn run(args: RunArgs) -> anyhow::Result<()> {
    let mut config = Config::new(
        args.control_plane.clone(),
        args.state_dir.clone(),
        args.data_dir.clone(),
    );
    config.enroll_token_file = args.enroll_token_file.clone();
    config.pressure_available_bytes = args.pressure_available_mb << 20;
    config.thrash_after = std::time::Duration::from_secs(args.thrash_after_secs);
    config.disk_every = std::time::Duration::from_secs(args.disk_every_secs.max(1));
    config.private_addr = args.private_addr;
    config.move_port = args.move_port;
    config.fleet_networks = args.fleet_network.clone();
    config.replicate_every = (args.replicate_every_secs > 0)
        .then(|| std::time::Duration::from_secs(args.replicate_every_secs));
    config.move_dir = args.move_dir.clone();
    config.fetch = machined::fetch::Fetch {
        parallel: args.fetch_parallel.clamp(1, 64),
        part: args.fetch_part_mb.clamp(1, 256) << 20,
    };
    config.imds_url = args.aws.then(|| args.imds_url.clone());
    machined::config::set_cgroup_parent(&args.cgroup_parent);
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("creating {}", config.data_dir.display()))?;
    match args.runtime {
        RuntimeArg::Fake => machined::run(config, Arc::new(runtime::fake::Fake::new())).await,
        RuntimeArg::Gvisor => real(config, args).await,
    }
}

/// gVisor for `shared` machines, and Cloud Hypervisor for `vm` ones when the tier is on, over
/// one network fabric and one image cache.
#[cfg(target_os = "linux")]
async fn real(config: Config, args: RunArgs) -> anyhow::Result<()> {
    use machined::image::registry::Registry;
    use machined::network::fabric::Fabric;
    use machined::runtime::cloudhv::{self, CloudHv};
    use machined::runtime::gvisor::{self, Gvisor};
    use machined::runtime::tiered::Tiered;

    use machined::Parts;
    use machined::storage::{Storage, zfs};

    let overlay_bytes = args.overlay_mb << 20;
    let storage: Arc<dyn Storage> = match &args.zfs_root {
        // Natively encrypted datasets, each with its machine's own key.
        Some(root) => Arc::new(
            zfs::Zfs::new(zfs::Layout {
                root: root.clone(),
                data_dir: config.data_dir.clone(),
                overlay_bytes,
            })
            .await?,
        ),
        None => {
            machined::disk::require_encrypted(&config.data_dir, args.allow_unencrypted)?;
            Arc::new(machined::storage::Plain)
        }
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
            // With ZFS a VM's swap is an encrypted zvol of its own; the data dir isn't
            // encrypted there, so no swap file goes in it.
            swap_files: !storage.replication(),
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
        ..Parts::plain()
    };
    machined::run_with(config, Arc::new(Tiered::new(shared, vm)), parts).await
}

#[cfg(not(target_os = "linux"))]
async fn real(_: Config, _: RunArgs) -> anyhow::Result<()> {
    anyhow::bail!("the gvisor and vm runtimes run on Linux only; use --runtime fake")
}

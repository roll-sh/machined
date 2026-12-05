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
    Run(RunArgs),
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
    let Cmd::Run(args) = Cli::parse().command;
    tokio::runtime::Runtime::new()?.block_on(run(args))
}

async fn run(args: RunArgs) -> anyhow::Result<()> {
    let mut config = Config::new(
        args.control_plane.clone(),
        args.state_dir.clone(),
        args.data_dir.clone(),
    );
    config.enroll_token_file = args.enroll_token_file.clone();
    config.pressure_available_bytes = args.pressure_available_mb << 20;
    config.private_addr = args.private_addr;
    config.move_port = args.move_port;
    config.fleet_networks = args.fleet_network.clone();
    config.replicate_every = (args.replicate_every_secs > 0)
        .then(|| std::time::Duration::from_secs(args.replicate_every_secs));
    config.move_dir = args.move_dir.clone();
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
    let fabric = Arc::new(Fabric::new(args.dns, private_iface));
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
        ..Parts::plain()
    };
    machined::run_with(config, Arc::new(Tiered::new(shared, vm)), parts).await
}

#[cfg(not(target_os = "linux"))]
async fn real(_: Config, _: RunArgs) -> anyhow::Result<()> {
    anyhow::bail!("the gvisor and vm runtimes run on Linux only; use --runtime fake")
}

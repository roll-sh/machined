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

    machined::disk::require_encrypted(&config.data_dir, args.allow_unencrypted)?;
    let fabric = Arc::new(Fabric::new(args.dns));
    let registry = Arc::new(Registry::new(config.data_dir.join("images"))?);
    let overlay_bytes = args.overlay_mb << 20;
    let shared = Gvisor::new(
        gvisor::Options {
            state_dir: config.state_dir.clone(),
            data_dir: config.data_dir.clone(),
            overlay_bytes,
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
    machined::run(config, Arc::new(Tiered::new(shared, vm))).await
}

#[cfg(not(target_os = "linux"))]
async fn real(_: Config, _: RunArgs) -> anyhow::Result<()> {
    anyhow::bail!("the gvisor and vm runtimes run on Linux only; use --runtime fake")
}

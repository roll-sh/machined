use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use machined::{Config, runtime};

#[derive(Parser)]
#[command(
    version,
    about = "Runs machines (gVisor sandboxes) for the machines control plane"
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
    let mut config = Config::new(args.control_plane, args.state_dir, args.data_dir);
    config.enroll_token_file = args.enroll_token_file;
    config.pressure_available_bytes = args.pressure_available_mb << 20;
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("creating {}", config.data_dir.display()))?;
    match args.runtime {
        RuntimeArg::Fake => machined::run(config, Arc::new(runtime::fake::Fake::new())).await,
        RuntimeArg::Gvisor => {
            gvisor(config, args.allow_unencrypted, args.overlay_mb, args.dns).await
        }
    }
}

#[cfg(target_os = "linux")]
async fn gvisor(
    config: Config,
    allow_unencrypted: bool,
    overlay_mb: u64,
    dns: Vec<std::net::Ipv4Addr>,
) -> anyhow::Result<()> {
    machined::disk::require_encrypted(&config.data_dir, allow_unencrypted)?;
    let fabric = Arc::new(machined::network::fabric::Fabric::new(dns));
    let runtime = runtime::gvisor::Gvisor::new(
        runtime::gvisor::Options {
            state_dir: config.state_dir.clone(),
            data_dir: config.data_dir.clone(),
            overlay_bytes: overlay_mb << 20,
        },
        fabric,
    )
    .await?;
    machined::run(config, Arc::new(runtime)).await
}

#[cfg(not(target_os = "linux"))]
async fn gvisor(_: Config, _: bool, _: u64, _: Vec<std::net::Ipv4Addr>) -> anyhow::Result<()> {
    anyhow::bail!("the gvisor runtime runs on Linux only; use --runtime fake")
}

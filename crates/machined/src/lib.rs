//! machined: the agent on each server of the machine fleet. See the README for the design.

pub mod agent;
pub mod bundle;
pub mod child;
pub mod config;
pub mod cpu;
pub mod disk;
#[cfg(target_os = "linux")]
pub mod drives;
pub mod enroll;
pub mod files;
pub mod gateway;
pub mod guard;
pub mod image;
pub mod keys;
pub mod link;
pub mod log;
pub mod luks;
pub mod memory;
pub mod moves;
pub mod network;
pub mod nvme;
pub mod packs;
pub mod pulse;
pub mod quiet;
pub mod runtime;
pub mod storage;
pub mod store;
#[cfg(target_os = "linux")]
pub mod takeover;
pub mod update;
pub mod usage;
pub mod wireguard;

use std::sync::Arc;

use anyhow::Context;
use tokio::task::JoinSet;

pub use agent::Parts;

/// The git revision this build is from (`build.rs`): `--version`, and facts' `machined_version`.
pub const VERSION: &str = env!("MACHINED_VERSION");
pub use config::Config;
use runtime::Runtime;

/// Runs what may block for a while (a commit to the state database, waiting for its lock) without
/// taking a runtime's thread from everything else on it.
pub(crate) fn blocking<T>(f: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current() {
        Ok(h) if h.runtime_flavor() == RuntimeFlavor::MultiThread => tokio::task::block_in_place(f),
        _ => f(),
    }
}

/// Installs aws-lc-rs as rustls' provider; reqwest and tungstenite both use whatever is installed.
pub fn install_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Enrolls if needed, then runs the link, the usage loop and the commands until an error, or
/// until an update put a new machined in place (`Ok`: the process should exit for systemd to
/// start the new one). Dropping the future stops everything it started.
pub async fn run<R: Runtime>(config: Config, runtime: Arc<R>) -> anyhow::Result<()> {
    run_with(config, runtime, Parts::plain()).await
}

/// [`run`], with the host's storage (the chunk store or not) and flow probe given. A host whose
/// disks are lazy volumes writes them back, and with a private address takes part in moves.
pub async fn run_with<R: Runtime>(
    config: Config,
    runtime: Arc<R>,
    mut parts: Parts,
) -> anyhow::Result<()> {
    install_crypto();
    files::private_dir(&config.state_dir)?;
    let replication = parts.storage.replication();
    parts.moves.replication = replication;
    parts.moves.quota_enforced = parts.storage.quota_enforced();
    if let Some(wg) = &parts.wireguard {
        parts.moves.wireguard_key = Some(wg.public_key().await.context("the WireGuard key")?);
    }
    // The move listener is bound before enrolling, so the facts carry its port and certificate.
    let mover = match config.private_addr {
        Some(addr) if replication => {
            let identity =
                moves::tls::Identity::load_or_create(&config.state_dir.join("move-tls"))?;
            let listener = tokio::net::TcpListener::bind((addr, config.move_port))
                .await
                .with_context(|| format!("binding the move listener on {addr}"))?;
            let port = listener.local_addr()?.port();
            parts.moves.private_addr = Some(addr.to_string());
            parts.moves.move_port = Some(port);
            parts.moves.move_cert_sha256 = Some(identity.sha256.clone());
            tracing::info!(%addr, port, "move listener");
            Some((
                listener,
                tokio_rustls::TlsAcceptor::from(identity.server_config()?),
            ))
        }
        Some(_) => {
            tracing::warn!("a private address, but disks aren't lazy volumes: no moves here");
            None
        }
        None => None,
    };
    let facts = usage::facts(
        &runtime.host().await,
        runtime.kind(),
        runtime.tiers(),
        &parts.moves,
    );
    let host = enroll::ensure(&config, facts).await?;
    tracing::info!(host_id = %host.host_id, runtime = ?runtime.kind(), "starting");

    let store = store::Store::open(&config.state_dir.join("machined.db"))
        .context("opening the state database")?;
    let agent = Arc::new(agent::Agent::new(
        config.clone(),
        runtime,
        store,
        host.host_id.clone(),
        parts,
    )?);
    agent.reconcile().await?;

    let (commands_tx, mut commands_rx) = tokio::sync::mpsc::channel(256);
    let mut tasks = JoinSet::new();
    tasks.spawn(link::run(
        config.clone(),
        host,
        Arc::new(link::Machines {
            agent: agent.clone(),
            commands: commands_tx,
        }),
    ));
    tasks.spawn(agent.clone().usage_loop());
    tasks.spawn(agent.clone().care_loop());
    tasks.spawn(agent.pulse.clone().beat_on(pulse::Part::Main));
    tasks.spawn(agent.clone().parked_loop());
    tasks.spawn(agent.clone().quiet_loop());
    tasks.spawn(agent.clone().warm_loop());
    if let Some(every) = config.writeback_every
        && replication
    {
        tasks.spawn(agent.clone().writeback_loop(every));
        tasks.spawn(agent.clone().tidy_loop());
    }
    if let Some((listener, acceptor)) = mover {
        tasks.spawn(moves::listen(
            listener,
            acceptor,
            config.fleet_networks.clone(),
            agent.clone(),
        ));
    }
    if let Some(imds) = config.imds_url.clone() {
        tasks.spawn(agent.clone().leaving_loop(imds));
    }

    // Commands run in this set so that dropping `run` drops them too; a link that reconnects
    // doesn't cancel a command in flight.
    let mut commands = JoinSet::new();
    loop {
        tokio::select! {
            Some(cmd) = commands_rx.recv() => {
                let agent = agent.clone();
                commands.spawn(async move { agent.handle(cmd).await });
            }
            Some(_) = commands.join_next(), if !commands.is_empty() => {}
            () = agent.restarting() => {
                tracing::info!("exiting for the new machined to start");
                return Ok(());
            }
            Some(done) = tasks.join_next() => {
                return match done {
                    Ok(result) => result,
                    Err(e) => Err(e.into()),
                };
            }
        }
    }
}

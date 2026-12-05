//! machined: the agent on each server of the machine fleet. See the README for the design.

pub mod agent;
pub mod bundle;
pub mod config;
pub mod disk;
pub mod enroll;
pub mod files;
pub mod image;
pub mod link;
pub mod network;
pub mod runtime;
pub mod store;
pub mod usage;

use std::sync::Arc;

use anyhow::Context;
use tokio::task::JoinSet;

pub use config::Config;
use runtime::Runtime;

/// Installs aws-lc-rs as rustls' provider; reqwest and tungstenite both use whatever is installed.
pub fn install_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Enrolls if needed, then runs the link, the usage loop and the commands until an error.
/// Dropping the future stops everything it started.
pub async fn run<R: Runtime>(config: Config, runtime: Arc<R>) -> anyhow::Result<()> {
    install_crypto();
    files::private_dir(&config.state_dir)?;
    let facts = usage::facts(&runtime.host().await, runtime.kind(), runtime.tiers());
    let host = enroll::ensure(&config, facts).await?;
    tracing::info!(host_id = %host.host_id, runtime = ?runtime.kind(), "starting");

    let store = store::Store::open(&config.state_dir.join("machined.db"))
        .context("opening the state database")?;
    let agent = Arc::new(agent::Agent::new(
        config.clone(),
        runtime,
        store,
        host.host_id.clone(),
    )?);
    agent.reconcile().await?;

    let (commands_tx, mut commands_rx) = tokio::sync::mpsc::channel(256);
    let mut tasks = JoinSet::new();
    tasks.spawn(link::run(config.clone(), host, agent.clone(), commands_tx));
    tasks.spawn(agent.clone().usage_loop());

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
            Some(done) = tasks.join_next() => {
                return match done {
                    Ok(result) => result,
                    Err(e) => Err(e.into()),
                };
            }
        }
    }
}

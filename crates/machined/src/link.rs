//! The one WebSocket to the control plane: `hello` first, then records, replies and usage up;
//! commands and drains down. Reconnects with capped, jittered backoff.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use machined_proto::{Command, EnrollResponse, LINK_PATH, ServerMessage};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use tracing::{debug, info, warn};

use crate::agent::Agent;
use crate::config::{Config, backoff};
use crate::enroll::base_url;
use crate::runtime::Runtime;

/// Frames and messages from the control plane are bounded by this.
pub const MAX_MESSAGE: usize = 1 << 20;
const PING_EVERY: Duration = Duration::from_secs(20);
/// A link that has said nothing (not even a pong) for this long is dead.
const SILENT_FOR: Duration = Duration::from_secs(60);
/// A link that lasted this long resets the backoff.
const STABLE_AFTER: Duration = Duration::from_secs(30);
/// Messages waiting for the socket; more means the link is stuck, and it's restarted.
const OUTBOX: usize = 1024;

pub async fn run<R: Runtime>(
    config: Config,
    host: EnrollResponse,
    agent: Arc<Agent<R>>,
    commands: mpsc::Sender<Command>,
) -> anyhow::Result<()> {
    let mut url = base_url(&config.control_plane)?.join(LINK_PATH)?;
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme)
        .map_err(|()| anyhow::anyhow!("can't make a WebSocket URL"))?;
    let mut attempt = 0;
    loop {
        let started = Instant::now();
        match connect(url.as_str(), &host, &agent, &commands).await {
            Ok(()) => info!("link closed"),
            Err(e) => warn!(error = %e, "link failed"),
        }
        agent.disconnect();
        if started.elapsed() >= STABLE_AFTER {
            attempt = 0;
        }
        let wait = backoff(config.backoff_base, config.backoff_cap, attempt);
        debug!(?wait, "reconnecting");
        tokio::time::sleep(wait).await;
        attempt = attempt.saturating_add(1);
    }
}

async fn connect<R: Runtime>(
    url: &str,
    host: &EnrollResponse,
    agent: &Agent<R>,
    commands: &mpsc::Sender<Command>,
) -> anyhow::Result<()> {
    let mut request = url.into_client_request()?;
    let mut auth = HeaderValue::from_str(&format!("Bearer {}", host.host_token))
        .context("the host token isn't a valid header")?;
    auth.set_sensitive(true);
    request.headers_mut().insert("authorization", auth);
    let ws_config = WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE));
    let (ws, _) = tokio_tungstenite::connect_async_with_config(request, Some(ws_config), false)
        .await
        .context("connecting")?;
    let (mut sink, mut stream) = ws.split();
    let (tx, mut outbox) = mpsc::channel(OUTBOX);
    agent.connect(tx).await?;
    info!("link up");

    let mut ping = tokio::time::interval(PING_EVERY);
    let mut heard = Instant::now();
    loop {
        tokio::select! {
            message = outbox.recv() => {
                let Some(message) = message else {
                    return Ok(()); // The agent dropped this link.
                };
                let json = serde_json::to_string(&message)?;
                sink.send(Message::Text(Utf8Bytes::from(json))).await?;
            }
            frame = stream.next() => {
                let Some(frame) = frame else { return Ok(()) };
                heard = Instant::now();
                match frame? {
                    Message::Text(text) => receive(&text, agent, commands).await?,
                    Message::Close(_) => return Ok(()),
                    Message::Binary(_) => warn!("ignoring a binary frame"),
                    _ => {}
                }
            }
            _ = ping.tick() => {
                if heard.elapsed() > SILENT_FOR {
                    anyhow::bail!("the control plane went silent");
                }
                sink.send(Message::Ping(Default::default())).await?;
            }
        }
    }
}

async fn receive<R: Runtime>(
    text: &str,
    agent: &Agent<R>,
    commands: &mpsc::Sender<Command>,
) -> anyhow::Result<()> {
    match serde_json::from_str::<ServerMessage>(text) {
        Ok(ServerMessage::Command(command)) => commands.send(command).await?,
        Ok(ServerMessage::Drain { drain }) => agent.set_draining(drain),
        Ok(ServerMessage::Keys { keys }) => agent.receive_keys(keys),
        Ok(ServerMessage::ReplicaUrl { object, url }) => agent.replica_url(object, url),
        Ok(ServerMessage::Routes(update)) => {
            warn!(id = %update.id, "ignoring routes: this host isn't a gateway")
        }
        Ok(ServerMessage::Peers { .. }) => warn!("ignoring WireGuard peers: no WireGuard here"),
        // serde's message can quote the input, which may hold env values: log only where.
        Err(e) => warn!(
            category = ?e.classify(),
            line = e.line(),
            column = e.column(),
            "ignoring a message machined can't read"
        ),
    }
    Ok(())
}

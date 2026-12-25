//! The one WebSocket to the control plane: `hello` first, then records, replies and usage up;
//! commands and drains down (a gateway's: routes and acks). Reconnects with capped, jittered
//! backoff. What's on either end of it is a [`Peer`]: a host's [`Machines`], or a gateway.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use machined_proto::{Command, EnrollResponse, HostMessage, LINK_PATH, ServerMessage};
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
use crate::storage::BoxFuture;

/// What keeps the link: says `hello` when it's up, takes what comes down.
pub trait Peer: Send + Sync + 'static {
    /// The link is up: queue `hello` (first) on `tx`, and keep `tx` for what goes up later.
    fn connect(&self, tx: mpsc::Sender<HostMessage>) -> BoxFuture<'_, anyhow::Result<()>>;
    /// The link went down: nothing goes up until the next `connect`.
    fn disconnect(&self);
    /// One message from the control plane, in order. An error ends the link.
    fn receive(&self, message: ServerMessage) -> BoxFuture<'_, anyhow::Result<()>>;
}

/// A host that runs machines: commands go to the agent's command loop, the rest to the agent.
pub struct Machines<R: Runtime> {
    pub agent: Arc<Agent<R>>,
    pub commands: mpsc::Sender<Command>,
}

impl<R: Runtime> Peer for Machines<R> {
    fn connect(&self, tx: mpsc::Sender<HostMessage>) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(self.agent.connect(tx))
    }

    fn disconnect(&self) {
        self.agent.disconnect();
    }

    fn receive(&self, message: ServerMessage) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            match message {
                ServerMessage::Command(command) => self.commands.send(command).await?,
                ServerMessage::Drain { drain } => self.agent.set_draining(drain),
                ServerMessage::Keys { keys } => {
                    self.agent.receive_keys(keys);
                    // Off the link: opening volumes can ask the control plane for URLs.
                    let agent = self.agent.clone();
                    tokio::spawn(async move { agent.reopen().await });
                }
                ServerMessage::PackUrl { machine, pack, url } => {
                    self.agent.pack_url(machine, pack, url)
                }
                ServerMessage::PackUrls {
                    machine,
                    urls,
                    missing,
                } => self.agent.pack_urls(machine, urls, missing),
                ServerMessage::SnapshotAck(ack) => self.agent.snapshot_ack(ack),
                ServerMessage::CacheLimits {
                    high_percent,
                    low_percent,
                } => self.agent.cache_limits(high_percent, low_percent).await,
                ServerMessage::Peers { peers } => self.agent.set_peers(peers).await,
                ServerMessage::Warm { images, vm_images } => {
                    self.agent.receive_warm(images, vm_images)
                }
                ServerMessage::Update(update) => {
                    // Off the link: the download takes a while, and waits for a quiet host.
                    tokio::spawn(self.agent.clone().update(update));
                }
                ServerMessage::Routes(update) => {
                    warn!(id = %update.id, "ignoring routes: this host isn't a gateway")
                }
            }
            Ok(())
        })
    }
}

/// Frames and messages from the control plane are bounded by this.
pub const MAX_MESSAGE: usize = 1 << 20;
const PING_EVERY: Duration = Duration::from_secs(20);
/// A link that has said nothing (not even a pong) for this long is dead.
const SILENT_FOR: Duration = Duration::from_secs(60);
/// A link that lasted this long resets the backoff.
const STABLE_AFTER: Duration = Duration::from_secs(30);
/// Each step of connecting, and each message handed to the socket, takes less than this or the
/// link starts over: a peer that stops answering half way never holds it for good.
const STEP: Duration = Duration::from_secs(30);
/// Messages from the control plane waiting for the peer to take them.
const INBOX: usize = 256;
/// Messages waiting for the socket; more means the link is stuck, and it's restarted.
const OUTBOX: usize = 1024;

pub async fn run<P: Peer>(
    config: Config,
    host: EnrollResponse,
    peer: Arc<P>,
) -> anyhow::Result<()> {
    let mut url = base_url(&config.control_plane)?.join(LINK_PATH)?;
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme)
        .map_err(|()| anyhow::anyhow!("can't make a WebSocket URL"))?;
    let mut attempt = 0;
    loop {
        let started = Instant::now();
        match connect(url.as_str(), &host, &peer).await {
            Ok(()) => info!("link closed"),
            Err(e) => warn!(error = %e, "link failed"),
        }
        peer.disconnect();
        if started.elapsed() >= STABLE_AFTER {
            attempt = 0;
        }
        let wait = backoff(config.backoff_base, config.backoff_cap, attempt);
        debug!(?wait, "reconnecting");
        tokio::time::sleep(wait).await;
        attempt = attempt.saturating_add(1);
    }
}

async fn connect<P: Peer>(url: &str, host: &EnrollResponse, peer: &Arc<P>) -> anyhow::Result<()> {
    let mut request = url.into_client_request()?;
    let mut auth = HeaderValue::from_str(&format!("Bearer {}", host.host_token))
        .context("the host token isn't a valid header")?;
    auth.set_sensitive(true);
    request.headers_mut().insert("authorization", auth);
    let ws_config = WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE));
    let connecting = tokio_tungstenite::connect_async_with_config(request, Some(ws_config), false);
    let (ws, _) = within("connecting", connecting)
        .await?
        .context("connecting")?;
    let (mut sink, mut stream) = ws.split();
    let (tx, mut outbox) = mpsc::channel(OUTBOX);
    within("preparing hello", peer.connect(tx)).await??;
    // The peer takes messages in order on a task of its own: however long one takes it, what
    // goes up and the pings go on.
    let (inbox, mut messages) = mpsc::channel::<ServerMessage>(INBOX);
    let taker = peer.clone();
    let mut taking = tokio::task::JoinSet::new();
    taking.spawn(async move {
        while let Some(message) = messages.recv().await {
            taker.receive(message).await?;
        }
        anyhow::Ok(())
    });
    // One the inbox had no room for: nothing more is read until it has.
    let mut waiting: Option<ServerMessage> = None;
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
                within("sending", sink.send(Message::Text(Utf8Bytes::from(json)))).await??;
            }
            room = inbox.reserve(), if waiting.is_some() => {
                if let (Ok(room), Some(message)) = (room, waiting.take()) {
                    room.send(message);
                }
            }
            Some(ended) = taking.join_next() => {
                ended??;
                return Ok(());
            }
            frame = stream.next(), if waiting.is_none() => {
                let Some(frame) = frame else { return Ok(()) };
                heard = Instant::now();
                match frame? {
                    Message::Text(text) => {
                        if let Some(message) = read(&text)
                            && let Err(full) = inbox.try_send(message)
                        {
                            waiting = Some(full.into_inner());
                        }
                    }
                    Message::Close(_) => return Ok(()),
                    Message::Binary(_) => warn!("ignoring a binary frame"),
                    _ => {}
                }
            }
            _ = ping.tick() => {
                if heard.elapsed() > SILENT_FOR {
                    anyhow::bail!("the control plane went silent");
                }
                within("pinging", sink.send(Message::Ping(Default::default()))).await??;
            }
        }
    }
}

async fn within<F: Future>(what: &str, step: F) -> anyhow::Result<F::Output> {
    tokio::time::timeout(STEP, step)
        .await
        .map_err(|_| anyhow::anyhow!("{what} took over {} seconds", STEP.as_secs()))
}

fn read(text: &str) -> Option<ServerMessage> {
    match serde_json::from_str::<ServerMessage>(text) {
        Ok(message) => return Some(message),
        // serde's message can quote the input, which may hold env values: log only where.
        Err(e) => warn!(
            category = ?e.classify(),
            line = e.line(),
            column = e.column(),
            "ignoring a message machined can't read"
        ),
    }
    None
}

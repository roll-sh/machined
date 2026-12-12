//! The egress gateway role (`machined gateway run`; docs/moves.md §1): a small server, one of a
//! pair per site, that every fleet machine's traffic leaves through, so a machine keeps its
//! public address and its connections when it moves.
//!
//! - It enrolls and keeps the same link as a host, as role `gateway` (no machines, no runtime).
//! - The control plane sends it the whole route table after every `hello`, then deltas: each
//!   machine's fleet address's `/32` → the private address of the host that holds it, with
//!   the machine's generation ([`table`]). It applies them to the kernel (`ip route`) and only
//!   then acknowledges ([`machined_proto::RoutesApplied`]): a move's handover waits for that
//!   from every gateway of the site.
//! - One nftables table ([`render::ruleset`]) source-NATs the fleet to the pair's public
//!   address, forwards public ports to machines, and drops traffic between fleet addresses.
//! - Hosts on AWS reach it over WireGuard: their peers come over the link too, and a machine
//!   routed to one of them is added to that peer's allowed IPs.
//! - `keepalived` moves the public address and the private VIP between the pair and
//!   `conntrackd` syncs connection state ([`render::keepalived`], [`render::conntrackd`],
//!   written by `machined gateway config`).
//!
//! The table is kept in `<state>/gateway.json`, so a gateway that restarts (or reboots) routes
//! as it did before its link is back.

pub mod render;
pub mod table;

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use machined_proto::{
    EnrollResponse, ErrorCode, GatewayFacts, Hello, HostError, HostFacts, HostMessage, HostRole,
    Outcome, PROTOCOL_VERSION, Reply, RouteAck, RouteUpdate, RoutesApplied, RuntimeKind,
    ServerMessage, WireguardFacts, WireguardPeer,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::config::Config;
use crate::link::Peer;
use crate::moves::Net;
use crate::storage::BoxFuture;
use crate::wireguard::{PeerConf, Wireguard};
use render::{Interfaces, Step};
use table::Table;

/// How often the gateway puts the kernel back in line with its table on its own (a route the
/// kernel refused, a route someone removed).
pub const RECONCILE_EVERY: Duration = Duration::from_secs(30);

/// Where a machine's address goes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Hop {
    /// A host on the private network.
    Via(Ipv4Addr),
    /// A host at the end of a WireGuard tunnel: routed into the interface, and the peer's
    /// allowed IPs say which tunnel.
    Tunnel,
}

/// The kernel, as the gateway changes it.
pub trait System: Send + Sync + 'static {
    fn run(&self, step: &Step) -> BoxFuture<'_, anyhow::Result<()>>;
    /// Replaces the gateway's nftables table.
    fn firewall(&self, ruleset: String) -> BoxFuture<'_, anyhow::Result<()>>;
    /// The fleet addresses' routes the kernel holds now.
    fn routes(&self) -> BoxFuture<'_, anyhow::Result<BTreeMap<Ipv4Addr, Hop>>>;
    fn route(&self, address: Ipv4Addr, hop: Hop) -> BoxFuture<'_, anyhow::Result<()>>;
    fn unroute(&self, address: Ipv4Addr) -> BoxFuture<'_, anyhow::Result<()>>;
}

/// What a gateway is, from its flags.
#[derive(Clone, Debug)]
pub struct GatewayConfig {
    /// The link's settings (control plane, state dir, enrollment, backoff).
    pub link: Config,
    pub site: String,
    pub interfaces: Interfaces,
    /// The pair's private address: hosts' `--gateway`.
    pub vip: Ipv4Addr,
    /// This gateway's own private address.
    pub private_addr: Ipv4Addr,
}

/// What the gateway keeps across restarts.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Saved {
    table: Table,
    #[serde(default)]
    peers: Vec<WireguardPeer>,
}

#[derive(Default)]
struct State {
    saved: Saved,
    /// What the kernel holds, as far as the gateway knows.
    applied: BTreeMap<Ipv4Addr, Hop>,
    /// Addresses whose route the kernel refused, and why.
    failed: BTreeMap<Ipv4Addr, String>,
    /// The ruleset last applied.
    ruleset: Option<String>,
    /// The peers last set.
    peers: Option<Vec<PeerConf>>,
}

pub struct Gateway {
    config: GatewayConfig,
    system: Arc<dyn System>,
    wireguard: Option<Arc<dyn Wireguard>>,
    host_id: Mutex<String>,
    incarnation: String,
    state: tokio::sync::Mutex<State>,
    outbox: Mutex<Option<mpsc::Sender<HostMessage>>>,
}

fn saved_file(config: &GatewayConfig) -> PathBuf {
    config.link.state_dir.join("gateway.json")
}

/// The gateway's incarnation: made once with its state dir.
fn incarnation(config: &GatewayConfig) -> anyhow::Result<String> {
    let path = config.link.state_dir.join("incarnation");
    if let Ok(id) = std::fs::read_to_string(&path) {
        let id = id.trim().to_string();
        if id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(id);
        }
    }
    let id = format!("{:016x}{:016x}", fastrand::u64(..), fastrand::u64(..));
    crate::files::write_private(&path, id.as_bytes())?;
    Ok(id)
}

impl Gateway {
    pub fn new(
        config: GatewayConfig,
        system: Arc<dyn System>,
        wireguard: Option<Arc<dyn Wireguard>>,
    ) -> anyhow::Result<Gateway> {
        crate::files::private_dir(&config.link.state_dir)?;
        let saved = match std::fs::read(saved_file(&config)) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("the saved route table")?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Saved::default(),
            Err(e) => return Err(e).context("reading the saved route table"),
        };
        Ok(Gateway {
            incarnation: incarnation(&config)?,
            config,
            system,
            wireguard,
            host_id: Mutex::default(),
            state: tokio::sync::Mutex::new(State {
                saved,
                ..State::default()
            }),
            outbox: Mutex::default(),
        })
    }

    pub async fn facts(&self) -> anyhow::Result<HostFacts> {
        let wireguard = match &self.wireguard {
            Some(wg) => Some(WireguardFacts {
                public_key: wg.public_key().await?,
                endpoint: Some(format!(
                    "{}:{}",
                    self.config.interfaces.public_addr, self.config.interfaces.wireguard_port
                )),
            }),
            None => None,
        };
        Ok(HostFacts {
            cpus: crate::usage::cpus(),
            memory_bytes: memory_bytes(),
            disk_bytes: 0,
            arch: std::env::consts::ARCH.to_string(),
            kernel: nix::sys::utsname::uname()
                .map(|u| u.release().to_string_lossy().into_owned())
                .unwrap_or_default(),
            runtime: RuntimeKind::None,
            tiers: vec![],
            machined_version: crate::VERSION.to_string(),
            disk_quota_enforced: false,
            private_addr: None,
            move_port: None,
            move_cert_sha256: None,
            replication: false,
            role: HostRole::Gateway,
            warm_images: None,
            features: Default::default(),
            gateway: Some(GatewayFacts {
                site: self.config.site.clone(),
                public_addr: self.config.interfaces.public_addr.to_string(),
                vip: self.config.vip.to_string(),
                private_addr: self.config.private_addr.to_string(),
            }),
            wireguard,
        })
    }

    /// At start: the server's setup, then the kernel brought in line with the saved table.
    pub async fn start(&self) -> anyhow::Result<()> {
        for step in render::setup(&self.config.interfaces) {
            match self.system.run(&step).await {
                Ok(()) => {}
                Err(_) if step.may_fail => {}
                Err(e) => return Err(e),
            }
        }
        let mut state = self.state.lock().await;
        state.applied = self.system.routes().await?;
        self.reconcile(&mut state).await;
        info!(
            routes = state.applied.len(),
            "gateway: routing the saved table"
        );
        Ok(())
    }

    /// Takes an update from the control plane and answers it once the kernel has it.
    pub async fn update(&self, update: &RouteUpdate) -> RoutesApplied {
        let mut state = self.state.lock().await;
        let taken = state.saved.table.update(update);
        self.save(&state);
        self.reconcile(&mut state).await;
        let routes = taken
            .into_iter()
            .map(|t| {
                let entry = state.saved.table.entries.get(&t.machine);
                let failed = entry
                    .filter(|e| e.via.is_some())
                    .and_then(|e| state.failed.get(&e.address));
                RouteAck {
                    error: t.refused.or_else(|| failed.cloned()),
                    machine: t.machine,
                    generation: t.generation,
                }
            })
            .collect();
        info!(
            id = %update.id,
            full = update.full,
            routes = update.routes.len(),
            "gateway: routes applied"
        );
        RoutesApplied {
            id: update.id.clone(),
            routes,
        }
    }

    /// Takes the WireGuard peers from the control plane.
    pub async fn set_peers(&self, peers: Vec<WireguardPeer>) {
        let mut state = self.state.lock().await;
        state.saved.peers = peers;
        self.save(&state);
        self.reconcile(&mut state).await;
    }

    /// Every [`RECONCILE_EVERY`]: the kernel's routes read afresh and put back in line.
    pub async fn reconcile_loop(self: Arc<Self>) -> anyhow::Result<()> {
        loop {
            tokio::time::sleep(RECONCILE_EVERY).await;
            let mut state = self.state.lock().await;
            match self.system.routes().await {
                Ok(routes) => state.applied = routes,
                Err(e) => warn!(error = %e, "gateway: reading the kernel's routes"),
            }
            state.ruleset = None;
            self.reconcile(&mut state).await;
        }
    }

    fn save(&self, state: &State) {
        let result = serde_json::to_vec(&state.saved)
            .map_err(anyhow::Error::from)
            .and_then(|json| {
                Ok(crate::files::write_private(
                    &saved_file(&self.config),
                    &json,
                )?)
            });
        if let Err(e) = result {
            warn!(error = %e, "gateway: saving the route table");
        }
    }

    /// WireGuard peers first (a machine routed into a tunnel must be in its peer's allowed
    /// IPs), then the routes, then the ruleset.
    async fn reconcile(&self, state: &mut State) {
        let peers: Vec<PeerConf> = state
            .saved
            .peers
            .iter()
            .filter_map(|p| match PeerConf::from_wire(p) {
                Ok(p) => Some(p),
                Err(e) => {
                    warn!("gateway: skipping a WireGuard peer: {e}");
                    None
                }
            })
            .collect();
        let tunnel_of = |via: Ipv4Addr| {
            peers
                .iter()
                .position(|p| p.allowed_ips.contains(&Net(via, 32)))
        };
        let mut want: BTreeMap<Ipv4Addr, Hop> = BTreeMap::new();
        let mut peers_now = peers.clone();
        for (address, (via, _)) in state.saved.table.routes() {
            match tunnel_of(via) {
                Some(i) if self.wireguard.is_some() => {
                    peers_now[i].allowed_ips.push(Net(address, 32));
                    want.insert(address, Hop::Tunnel);
                }
                _ => {
                    want.insert(address, Hop::Via(via));
                }
            }
        }
        if let Some(wg) = &self.wireguard
            && state.peers.as_ref() != Some(&peers_now)
        {
            match wg.set_peers(peers_now.clone()).await {
                Ok(()) => state.peers = Some(peers_now),
                Err(e) => warn!(error = %e, "gateway: setting WireGuard peers"),
            }
        }
        for (address, hop) in &want {
            if state.applied.get(address) == Some(hop) {
                state.failed.remove(address);
                continue;
            }
            match self.system.route(*address, hop.clone()).await {
                Ok(()) => {
                    state.applied.insert(*address, hop.clone());
                    state.failed.remove(address);
                }
                Err(e) => {
                    warn!(%address, error = %e, "gateway: the kernel refused a route");
                    state.failed.insert(*address, format!("{e:#}"));
                }
            }
        }
        let gone: Vec<Ipv4Addr> = state
            .applied
            .keys()
            .filter(|a| !want.contains_key(a))
            .copied()
            .collect();
        for address in gone {
            match self.system.unroute(address).await {
                Ok(()) => {
                    state.applied.remove(&address);
                }
                Err(e) => warn!(%address, error = %e, "gateway: removing a route"),
            }
            state.failed.remove(&address);
        }
        let rules = render::ruleset(&self.config.interfaces, &state.saved.table.forwards());
        if state.ruleset.as_ref() != Some(&rules) {
            match self.system.firewall(rules.clone()).await {
                Ok(()) => state.ruleset = Some(rules),
                Err(e) => warn!(error = %e, "gateway: applying the ruleset"),
            }
        }
    }

    fn send(&self, message: HostMessage) {
        if let Some(tx) = self
            .outbox
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            && tx.try_send(message).is_err()
        {
            warn!("gateway: the link's outbox is full");
        }
    }
}

fn memory_bytes() -> u64 {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|m| {
            m.lines().find_map(|l| {
                l.strip_prefix("MemTotal:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        })
        .map_or(0, |kib| kib * 1024)
}

impl Peer for Gateway {
    fn connect(&self, tx: mpsc::Sender<HostMessage>) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            let facts = self.facts().await?;
            let host_id = self
                .host_id
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            tx.try_send(HostMessage::Hello(Hello {
                protocol: PROTOCOL_VERSION,
                host_id,
                incarnation: self.incarnation.clone(),
                draining: false,
                facts,
                machines: vec![],
            }))
            .context("queueing hello")?;
            *self.outbox.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
            Ok(())
        })
    }

    fn disconnect(&self) {
        *self.outbox.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn receive(&self, message: ServerMessage) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            match message {
                ServerMessage::Routes(update) => {
                    let applied = self.update(&update).await;
                    self.send(HostMessage::RoutesApplied(applied));
                }
                ServerMessage::Peers { peers } => self.set_peers(peers).await,
                ServerMessage::Command(command) => self.send(HostMessage::Reply(Reply {
                    command: command.id,
                    outcome: Outcome::Error {
                        error: HostError {
                            code: ErrorCode::InvalidState,
                            message: "a gateway runs no machines".into(),
                        },
                    },
                    moved: None,
                    fetched: None,
                })),
                ServerMessage::Drain { .. }
                | ServerMessage::Keys { .. }
                | ServerMessage::PackUrl { .. }
                | ServerMessage::PackUrls { .. }
                | ServerMessage::SnapshotAck(_)
                | ServerMessage::CacheLimits { .. }
                | ServerMessage::Warm { .. }
                | ServerMessage::Update(_) => {
                    warn!("gateway: ignoring a message meant for a host that runs machines")
                }
            }
            Ok(())
        })
    }
}

/// Enrolls as a gateway if needed, applies the saved table, then keeps the link and the
/// table in line until an error.
pub async fn run(
    config: GatewayConfig,
    system: Arc<dyn System>,
    wireguard: Option<Arc<dyn Wireguard>>,
) -> anyhow::Result<()> {
    crate::install_crypto();
    let gateway = Arc::new(Gateway::new(config.clone(), system, wireguard)?);
    gateway.start().await?;
    let facts = gateway.facts().await?;
    let host: EnrollResponse = crate::enroll::ensure(&config.link, facts).await?;
    *gateway.host_id.lock().unwrap_or_else(|e| e.into_inner()) = host.host_id.clone();
    info!(host_id = %host.host_id, site = %config.site, "gateway: starting");
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(crate::link::run(config.link.clone(), host, gateway.clone()));
    tasks.spawn(gateway.clone().reconcile_loop());
    match tasks.join_next().await {
        Some(Ok(result)) => result,
        Some(Err(e)) => Err(e.into()),
        None => Ok(()),
    }
}

/// The kernel through `ip` and `nft`.
#[cfg(target_os = "linux")]
pub struct Kernel {
    pub wireguard_iface: Option<String>,
}

#[cfg(target_os = "linux")]
impl Kernel {
    async fn cmd(argv: &[String]) -> anyhow::Result<String> {
        let (program, args) = argv.split_first().context("an empty command")?;
        let out = tokio::process::Command::new(program)
            .args(args)
            .output()
            .await
            .with_context(|| format!("running {program}"))?;
        if !out.status.success() {
            anyhow::bail!(
                "{}: {}",
                argv.join(" "),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }
}

#[cfg(target_os = "linux")]
impl System for Kernel {
    fn run(&self, step: &Step) -> BoxFuture<'_, anyhow::Result<()>> {
        let argv = step.argv.clone();
        Box::pin(async move { Self::cmd(&argv).await.map(drop) })
    }

    fn firewall(&self, ruleset: String) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move { crate::network::setup::apply(&ruleset).await })
    }

    fn routes(&self) -> BoxFuture<'_, anyhow::Result<BTreeMap<Ipv4Addr, Hop>>> {
        Box::pin(async move {
            let fleet = format!(
                "{}/{}",
                machined_proto::FLEET_NETWORK,
                machined_proto::FLEET_PREFIX
            );
            let json = Self::cmd(&[
                "ip".into(),
                "-j".into(),
                "-4".into(),
                "route".into(),
                "show".into(),
                "table".into(),
                "main".into(),
                "root".into(),
                fleet,
            ])
            .await?;
            let routes: Vec<serde_json::Value> =
                serde_json::from_str(json.trim()).unwrap_or_default();
            let mut out = BTreeMap::new();
            for r in routes {
                let Some(dst) = r["dst"]
                    .as_str()
                    .and_then(|d| d.trim_end_matches("/32").parse().ok())
                else {
                    continue;
                };
                if let Some(gw) = r["gateway"].as_str().and_then(|g| g.parse().ok()) {
                    out.insert(dst, Hop::Via(gw));
                } else if r["dev"].as_str() == self.wireguard_iface.as_deref() {
                    out.insert(dst, Hop::Tunnel);
                }
            }
            Ok(out)
        })
    }

    fn route(&self, address: Ipv4Addr, hop: Hop) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            let to = format!("{address}/32");
            let mut argv: Vec<String> = ["ip", "route", "replace", &to]
                .iter()
                .map(|s| s.to_string())
                .collect();
            match hop {
                Hop::Via(via) => argv.extend(["via".to_string(), via.to_string()]),
                Hop::Tunnel => {
                    let wg = self
                        .wireguard_iface
                        .clone()
                        .context("a tunnel route, but no WireGuard interface")?;
                    argv.extend(["dev".to_string(), wg]);
                }
            }
            Self::cmd(&argv).await.map(drop)
        })
    }

    fn unroute(&self, address: Ipv4Addr) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            let to = format!("{address}/32");
            let argv: Vec<String> = ["ip", "route", "del", &to]
                .iter()
                .map(|s| s.to_string())
                .collect();
            Self::cmd(&argv).await.map(drop)
        })
    }
}

/// For tests: a kernel in memory. Routes via an address in `unreachable` are refused, as the
/// kernel refuses a next hop it can't reach.
#[derive(Default)]
pub struct FakeSystem {
    pub routes: Mutex<BTreeMap<Ipv4Addr, Hop>>,
    pub ruleset: Mutex<String>,
    pub steps: Mutex<Vec<String>>,
    pub unreachable: Mutex<Vec<Ipv4Addr>>,
}

impl FakeSystem {
    pub fn routes(&self) -> BTreeMap<Ipv4Addr, Hop> {
        self.routes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn ruleset(&self) -> String {
        self.ruleset
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

impl System for FakeSystem {
    fn run(&self, step: &Step) -> BoxFuture<'_, anyhow::Result<()>> {
        let line = step.argv.join(" ");
        Box::pin(async move {
            self.steps
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(line);
            Ok(())
        })
    }

    fn firewall(&self, ruleset: String) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            *self.ruleset.lock().unwrap_or_else(|e| e.into_inner()) = ruleset;
            Ok(())
        })
    }

    fn routes(&self) -> BoxFuture<'_, anyhow::Result<BTreeMap<Ipv4Addr, Hop>>> {
        Box::pin(async move { Ok(FakeSystem::routes(self)) })
    }

    fn route(&self, address: Ipv4Addr, hop: Hop) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            if let Hop::Via(via) = hop
                && self
                    .unreachable
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains(&via)
            {
                anyhow::bail!(
                    "ip route replace {address}/32 via {via}: Nexthop has invalid gateway"
                );
            }
            self.routes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(address, hop);
            Ok(())
        })
    }

    fn unroute(&self, address: Ipv4Addr) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            self.routes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&address);
            Ok(())
        })
    }
}

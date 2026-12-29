//! The host's truth: runs commands against the runtime, stores every record change, and sends
//! it up the link (when there is one).

mod commands;
mod moves;
mod pressure;
pub use pressure::GROWTH_WINDOW;
mod target;
mod update;
mod warm;
pub use warm::Wanted;
mod writeback;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Context;
use machined_proto::{
    Cause, Command, CommandKind, ErrorCode, FetchReport, Hello, HostError, HostFacts, HostMessage,
    HostUsage, MachineKey, MachineRecord, MachineState, MachineUsage, MemoryHealth, MoveReport,
    Outcome, PROTOCOL_VERSION, PackUrl, Reply, Secret, SnapshotAck, Usage,
};
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

use crate::config::Config;
use crate::keys::Keys;
use crate::quiet::{self, Probe};
use crate::runtime::{Machine, Observed, Runtime};
use crate::storage::{Plain, Storage};
use crate::store::{Store, Stored};
use crate::usage::{self, MoveFacts};

const DRAINING: &str = "draining";
/// How often running machines are sampled for `quiet`.
const QUIET_SAMPLE: Duration = Duration::from_secs(5);

/// What the agent runs with besides the runtime.
pub struct Parts {
    /// Where machines' disks live: lazy volumes in the chunk store, or the runtimes' own files.
    pub storage: Arc<dyn Storage>,
    /// Where flows are seen (conntrack), for `quiet` and a move's gaps.
    pub probe: Arc<dyn Probe>,
    /// The host's part in moves, as its facts say.
    pub moves: MoveFacts,
    /// The WireGuard interface to the gateways (AWS hosts): its peers come from the control
    /// plane.
    pub wireguard: Option<Arc<dyn crate::wireguard::Wireguard>>,
    /// Object storage as the control plane signs it, for the chunk store.
    pub hub: Option<Arc<crate::packs::Hub>>,
    /// What this machined's parts show they're alive on.
    pub pulse: Arc<crate::pulse::Pulse>,
}

impl Parts {
    /// No lazy volumes and no moves: disks stay on the host.
    pub fn plain() -> Parts {
        Parts {
            storage: Arc::new(Plain),
            probe: default_probe(),
            moves: MoveFacts::default(),
            wireguard: None,
            hub: None,
            pulse: Arc::default(),
        }
    }
}

#[cfg(target_os = "linux")]
pub fn default_probe() -> Arc<dyn Probe> {
    Arc::new(quiet::Conntrack)
}

#[cfg(not(target_os = "linux"))]
pub fn default_probe() -> Arc<dyn Probe> {
    Arc::new(quiet::FakeFlows::default())
}

pub struct Agent<R> {
    config: Config,
    runtime: Arc<R>,
    storage: Arc<dyn Storage>,
    probe: Arc<dyn Probe>,
    move_facts: MoveFacts,
    wireguard: Option<Arc<dyn crate::wireguard::Wireguard>>,
    host_id: String,
    incarnation: String,
    shared: Mutex<Shared>,
    draining: AtomicBool,
    /// One command at a time per machine; a repeated command id waits here for the first.
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    cpu_seen: Mutex<HashMap<String, u64>>,
    /// Each running machine's `memory.high` count at its last report, for `throttled`.
    high_seen: Mutex<HashMap<String, u64>>,
    /// CPU counters at the last report, for what each interval says.
    cpu: Mutex<crate::cpu::Tracker>,
    /// Since when each machine has been stalled on memory, for `thrashing`.
    stalled_since: Mutex<HashMap<String, Instant>>,
    /// Each running machine's recent memory use, for who grew under pressure.
    memory_history: Mutex<pressure::History>,
    /// When usage last carried disk use (`disk_every`).
    disk_sampled: Mutex<Option<Instant>>,
    /// The chunk cache's watermarks as the control plane set them (percentages of the pool),
    /// and the pool's size as last read: the cache gets what everything else leaves under them.
    cache_percent: Mutex<(u8, u8)>,
    pool_total: Mutex<Option<u64>>,
    /// Disk keys, in memory only.
    keys: Keys,
    /// CPU and flow samples per machine, for `quiet`.
    watch: Mutex<quiet::Watch>,
    /// The chunk store's requests to the control plane.
    hub: Option<Arc<crate::packs::Hub>>,
    /// One write-back at a time per machine; a release waits for the one in flight.
    writing: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Moves this host expects: machine → SHA-256 of the source's one-use token.
    incoming: Mutex<HashMap<String, String>>,
    /// Moves in flight on either side, so `abort` reaches them past the machine's lock.
    cancels: Mutex<HashMap<String, watch::Sender<bool>>>,
    /// Wakes the write-back loop early (a machine came to rest, the host is leaving).
    writeback_now: tokio::sync::Notify,
    leaving: AtomicBool,
    /// An update waits for the host to go quiet: no write-back starts until it's in or gave up
    /// (unless the host is leaving). With enough busy machines one always runs otherwise.
    hold_writebacks: AtomicBool,
    http: reqwest::Client,
    /// The images the control plane asked to keep warm (`warm_loop` follows it).
    warm: watch::Sender<Wanted>,
    /// Every command holds this shared while it runs; an update takes it alone, so it never
    /// replaces machined mid-command (`agent/update.rs`).
    gate: Arc<tokio::sync::RwLock<()>>,
    /// An update is under way.
    updating: AtomicBool,
    /// A new machined is in place: `run_with` returns, for systemd to start it.
    restart: tokio::sync::Notify,
    /// Shows that this machined still moves ([`crate::pulse`]).
    pub pulse: Arc<crate::pulse::Pulse>,
}

/// The store and the link's outbox sit under one lock, so records reach the link in the order
/// they were stored, and a `hello` holds every record stored before it.
struct Shared {
    store: Store,
    outbox: Option<mpsc::Sender<HostMessage>>,
}

impl Shared {
    fn send(&mut self, message: HostMessage) {
        if let Some(tx) = &self.outbox
            && tx.try_send(message).is_err()
        {
            // A full or closed link: dropping the sender ends it, and the next one starts with
            // a hello that holds every record.
            warn!("the link fell behind or closed; it will reconnect");
            self.outbox = None;
        }
    }
}

/// What a command did to its machine.
enum Change {
    /// Nothing to store; the reply carries the current record, if any.
    Unchanged(Option<MachineRecord>),
    Put(Box<Stored>),
    Removed(String),
    /// Released, its copy kept here as this snapshot holds it.
    Parked(String, machined_proto::SnapshotRef),
}

fn host_error(code: ErrorCode, message: impl Into<String>) -> HostError {
    HostError {
        code,
        message: message.into(),
    }
}

impl<R: Runtime> Agent<R> {
    pub fn new(
        config: Config,
        runtime: Arc<R>,
        store: Store,
        host_id: String,
        parts: Parts,
    ) -> anyhow::Result<Agent<R>> {
        let draining = store.flag(DRAINING)?;
        let incarnation = store.incarnation()?;
        // Object storage over HTTPS; presigned URLs never redirect.
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Agent {
            config,
            runtime,
            storage: parts.storage,
            probe: parts.probe,
            move_facts: parts.moves,
            wireguard: parts.wireguard,
            host_id,
            incarnation,
            shared: Mutex::new(Shared {
                store,
                outbox: None,
            }),
            draining: AtomicBool::new(draining),
            locks: Mutex::default(),
            cpu_seen: Mutex::default(),
            high_seen: Mutex::default(),
            stalled_since: Mutex::default(),
            cpu: Mutex::default(),
            memory_history: Mutex::default(),
            disk_sampled: Mutex::default(),
            cache_percent: Mutex::new((70, 65)),
            pool_total: Mutex::default(),
            keys: Keys::default(),
            watch: Mutex::default(),
            hub: parts.hub,
            writing: Mutex::default(),
            incoming: Mutex::default(),
            cancels: Mutex::default(),
            writeback_now: tokio::sync::Notify::new(),
            leaving: AtomicBool::new(false),
            hold_writebacks: AtomicBool::new(false),
            http,
            warm: watch::Sender::new(Wanted::default()),
            gate: Arc::default(),
            updating: AtomicBool::new(false),
            restart: tokio::sync::Notify::new(),
            pulse: parts.pulse,
        })
    }

    /// Keys from the control plane. A key for an older generation than one held is ignored.
    pub fn receive_keys(&self, keys: Vec<MachineKey>) {
        for key in keys {
            if let Err(e) = self.keys.put(&key) {
                warn!(machine = %key.machine, error = %e, "a disk key machined can't use");
            }
        }
    }

    /// Whether the machine has volumes here that nobody serves: machined restarted, and hasn't
    /// opened them again yet. The kernel holds the machine's reads and writes until then, so
    /// whatever needs its disk (a checkpoint, a stop) waits as long: open them first.
    async fn unserved(&self, id: &str) -> bool {
        self.storage.replication()
            && self.storage.disks(id).is_none()
            && self.storage.exists(id).await
    }

    /// Serves the volumes of every machine that has them here but isn't served (after
    /// machined restarted: the kernel held their I/O since), once its key came. Keys are in
    /// memory only, so nothing here can open before they do. All at once: one machine that
    /// something holds up never keeps the others' disks from them.
    pub async fn reopen(&self) {
        if !self.storage.replication() {
            return;
        }
        let machines = self.shared().store.machines().unwrap_or_default();
        futures_util::future::join_all(machines.iter().map(|m| self.reopen_one(&m.spec.id))).await;
    }

    async fn reopen_one(&self, id: &str) {
        if !self.unserved(id).await {
            return;
        }
        let lock = self.machine_lock(id);
        let _guard = lock.lock().await;
        // Read under the lock: a command before may have changed, opened or deleted it.
        let Ok(Some(m)) = self.shared().store.machine(id) else {
            return;
        };
        if matches!(m.record.state, MachineState::Moved)
            || self.keys.get(id, m.spec.generation).is_none()
            || self.shared().store.releasing(id).ok().flatten().is_some()
            || !self.unserved(id).await
        {
            return;
        }
        match self.open_disks(&m).await {
            Ok(()) => info!(machine = id, "volumes served again"),
            Err(e) => warn!(machine = id, error = %e.message, "serving the volumes again"),
        }
    }

    /// The WireGuard peers from the control plane (the site's gateway pair), when this host
    /// reaches the fleet over WireGuard.
    pub async fn set_peers(&self, peers: Vec<machined_proto::WireguardPeer>) {
        let Some(wg) = &self.wireguard else {
            warn!("ignoring WireGuard peers: this host has no WireGuard interface");
            return;
        };
        let peers = peers
            .iter()
            .filter_map(|p| match crate::wireguard::PeerConf::from_wire(p) {
                Ok(p) => Some(p),
                Err(e) => {
                    warn!("skipping a WireGuard peer: {e}");
                    None
                }
            })
            .collect();
        match wg.set_peers(peers).await {
            Ok(()) => info!("WireGuard peers set"),
            Err(e) => warn!(error = %e, "setting WireGuard peers"),
        }
    }

    /// [`ServerMessage::PackUrl`](machined_proto::ServerMessage::PackUrl).
    pub fn pack_url(&self, machine: String, pack: String, url: Secret) {
        if let Some(hub) = &self.hub {
            hub.pack_url(machine, pack, url);
        }
    }

    /// [`ServerMessage::PackUrls`](machined_proto::ServerMessage::PackUrls).
    pub fn pack_urls(&self, machine: String, urls: Vec<PackUrl>, missing: Vec<String>) {
        if let Some(hub) = &self.hub {
            hub.pack_urls(machine, urls, missing);
        }
    }

    /// [`ServerMessage::SnapshotAck`](machined_proto::ServerMessage::SnapshotAck).
    pub fn snapshot_ack(&self, ack: SnapshotAck) {
        if let Some(hub) = &self.hub {
            hub.snapshot_ack(ack);
        }
    }

    /// The chunk cache's watermarks, as percentages of the host's pool (what machines' disks
    /// can use). The cache gets what the rest of the pool leaves under them, re-read with every
    /// usage report, so cached chunks give way to machines' own data.
    pub async fn cache_limits(&self, high_percent: u8, low_percent: u8) {
        let high = high_percent.min(95);
        *self.cache_percent.lock().unwrap_or_else(|e| e.into_inner()) =
            (high, low_percent.min(high));
        let host = self.runtime.host().await;
        let total = match self.storage.pool_bytes().await {
            Some(t) => t,
            None => host.disk_total_bytes,
        };
        *self.pool_total.lock().unwrap_or_else(|e| e.into_inner()) = Some(total);
        let (high, low) = self.fit_cache(total, host.disk_free_bytes);
        info!(
            high_percent,
            low_percent,
            high_mib = high >> 20,
            low_mib = low >> 20,
            "chunk cache limits"
        );
    }

    /// Sets the cache's watermarks from the pool's size and what's free on it now; answers them.
    fn fit_cache(&self, total: u64, free: u64) -> (u64, u64) {
        let Some(cache) = self.storage.cache() else {
            return (0, 0);
        };
        let (high_percent, low_percent) =
            *self.cache_percent.lock().unwrap_or_else(|e| e.into_inner());
        let (high, low) = cache_watermarks(total, free, cache.bytes, high_percent, low_percent);
        self.storage.cache_limits(high, low);
        (high, low)
    }

    fn send(&self, message: HostMessage) {
        self.shared().send(message);
    }

    /// What `abort` signals: a move in flight for the machine stops.
    fn cancel_handle(&self, id: &str) -> watch::Receiver<bool> {
        let (tx, rx) = watch::channel(false);
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.to_string(), tx);
        rx
    }

    fn cancel_done(&self, id: &str) {
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }

    fn cancel(&self, id: &str) {
        if let Some(tx) = self
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
        {
            let _ = tx.send(true);
        }
    }

    /// Bytes the machine's home disk uses.
    /// How full the machine's home is against its `disk_gb` (`Storage::fill`).
    async fn disk_used(&self, m: &Stored) -> u64 {
        if self.storage.replication() {
            match self.storage.fill(m.machine()).await {
                Some(bytes) => bytes,
                None => self.storage.used(&m.spec.id).await,
            }
        } else {
            self.runtime.disk_used(m.machine()).await
        }
    }

    fn shared(&self) -> MutexGuard<'_, Shared> {
        use std::sync::TryLockError;
        match self.shared.try_lock() {
            Ok(shared) => shared,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            // Whoever has it may be waiting for the disk.
            Err(TryLockError::WouldBlock) => {
                crate::blocking(|| self.shared.lock().unwrap_or_else(|e| e.into_inner()))
            }
        }
    }

    pub async fn facts(&self) -> HostFacts {
        HostFacts {
            // Says this host takes `warm`.
            warm_images: Some(self.runtime.warm_images()),
            // Says it boots the image a start names, and (when set up to) updates itself.
            features: machined_proto::Features {
                start_image: true,
                update: self.config.update.is_some(),
                own_users: true,
                copies: true,
                resize_disk: self.storage.replication(),
                root: true,
                guest_bridge: self.runtime.guest_bridge(),
                spare: true,
            },
            ..usage::facts(
                &self.runtime.host().await,
                self.runtime.kind(),
                self.runtime.tiers(),
                &self.move_facts,
            )
        }
    }

    /// A new link: queues `hello` with every record, then routes changes to it.
    pub async fn connect(&self, tx: mpsc::Sender<HostMessage>) -> anyhow::Result<()> {
        let facts = self.facts().await;
        let mut shared = self.shared();
        let machines = shared
            .store
            .machines()?
            .into_iter()
            .map(|m| m.record)
            .collect();
        tx.try_send(HostMessage::Hello(Hello {
            protocol: PROTOCOL_VERSION,
            host_id: self.host_id.clone(),
            incarnation: self.incarnation.clone(),
            draining: self.draining(),
            facts,
            machines,
        }))
        .context("queueing hello")?;
        if let Some(hub) = &self.hub {
            hub.connect(tx.clone());
        }
        shared.outbox = Some(tx);
        Ok(())
    }

    pub fn disconnect(&self) {
        if let Some(hub) = &self.hub {
            hub.disconnect();
        }
        self.shared().outbox = None;
    }

    pub fn set_draining(&self, drain: bool) {
        self.draining.store(drain, Ordering::SeqCst);
        if let Err(e) = self.shared().store.set_flag(DRAINING, drain) {
            warn!(error = %e, "storing the drain flag");
        }
        info!(drain, "drain");
    }

    fn draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Erases the copies the chunk cache dropped (least recently kept first, as its room
    /// needs), each under its machine's lock: one taken back or kept again meanwhile stays.
    pub async fn parked_loop(self: Arc<Self>) -> anyhow::Result<()> {
        loop {
            self.storage.dropped().await;
            for id in self.storage.take_dropped() {
                let lock = self.machine_lock(&id);
                let _guard = lock.lock().await;
                if self.storage.is_parked(&id) {
                    continue;
                }
                let parked = self.shared().store.parked_one(&id)?;
                let Some((p, _)) = parked else {
                    continue;
                };
                if let (Change::Removed(id), Ok(())) =
                    self.drop_parked(&p, "the cache needed its room").await
                {
                    let mut shared = self.shared();
                    let tx = shared.store.transaction()?;
                    tx.remove(&id)?;
                    tx.commit()?;
                }
            }
        }
    }

    /// Brings stored records in line with what the runtime has. At startup this covers a host
    /// reboot (running machines are gone; checkpoints on disk stay) and a crash mid-command.
    ///
    /// Copies kept of released machines go first: their keys went with the restart, so their
    /// volumes can't be served again, and a copy is only ever taken back as it was left.
    pub async fn reconcile(&self) -> anyhow::Result<()> {
        let parked = self.shared().store.parked()?;
        for (p, _) in parked {
            let id = p.spec.id.as_str();
            info!(
                machine = id,
                "machined restarted: erasing a released machine's kept copy"
            );
            self.storage.abandon(id).await?;
            self.runtime.delete(p.machine()).await?;
            let mut shared = self.shared();
            let tx = shared.store.transaction()?;
            tx.remove(id)?;
            tx.commit()?;
        }
        let stored = self.shared().store.machines()?;
        let machines: Vec<Machine<'_>> = stored.iter().map(Stored::machine).collect();
        // A machine moved away keeps forwarding to its target until its copy here is deleted:
        // routed here, a client's packets sent before the fleet's routes switch would be lost.
        let forwards = self.shared().store.forwards()?;
        self.runtime
            .adopt(&machines, &forwards)
            .await
            .context("setting up the host")?;
        let observed = self.runtime.list().await?;
        for mut m in stored {
            let seen = observed.iter().find(|o| o.id == m.spec.id);
            // A machine is never running in two places: a moved one stays stopped here.
            if m.record.state == MachineState::Moved && seen.is_some_and(|o| o.running) {
                warn!(machine = %m.spec.id, "a moved machine was running here; stopping it");
                if let Err(e) = self.runtime.stop(m.machine()).await {
                    warn!(machine = %m.spec.id, error = %e, "stopping a moved machine");
                }
                continue;
            }
            if settle(&mut m.record, seen, "the host or machined restarted") {
                info!(machine = %m.spec.id, state = ?m.record.state, "reconciled");
                self.store_record(&mut m, Cause::HostRestart)?;
            }
        }
        for o in observed {
            if self.shared().store.machine(&o.id)?.is_none() {
                warn!(machine = %o.id, "the runtime holds a machine with no record");
            }
        }
        Ok(())
    }

    fn writeback_lock(&self, id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.writing.lock().unwrap_or_else(|e| e.into_inner());
        locks.retain(|_, l| Arc::strong_count(l) > 1);
        locks.entry(id.to_string()).or_default().clone()
    }

    fn machine_lock(&self, id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        locks.retain(|_, l| Arc::strong_count(l) > 1);
        locks.entry(id.to_string()).or_default().clone()
    }

    /// Runs one command, at most once per id, and replies after its record is stored.
    pub async fn handle(&self, command: Command) {
        // Never while an update replaces machined (a command that waits here runs again after
        // the restart: the control plane resends what has no reply).
        let _open = self.gate.read().await;
        // An abort reaches a move in flight, which holds the machine's lock until it ends.
        if let CommandKind::Abort { machine } = &command.kind {
            self.cancel(machine);
        }
        let lock = self.machine_lock(command.kind.machine());
        let _guard = lock.lock().await;
        let stored_reply = self.shared().store.reply(&command.id);
        match stored_reply {
            Ok(Some(reply)) => {
                info!(command = %command.id, "repeated command; sending its stored reply");
                self.shared().send(HostMessage::Reply(reply));
                return;
            }
            Ok(None) => {}
            Err(e) => {
                warn!(command = %command.id, error = %e, "reading the stored reply");
                return;
            }
        }
        let op = commands::op_name(&command.kind);
        let machine = command.kind.machine().to_string();
        info!(command = %command.id, %machine, op, "command");
        let commands::Ran {
            done: (change, result),
            moved,
            fetched,
        } = match self.execute(&command.id, command.kind).await {
            Ok(ran) => ran,
            Err(e) => {
                // The store failed: reply nothing, so the control plane asks again.
                warn!(command = %command.id, error = %e, "command failed on the host");
                return;
            }
        };
        if let Err(e) = &result {
            warn!(command = %command.id, %machine, op, code = ?e.code, error = %e.message, "command failed");
        }
        if let Some(m) = &moved {
            info!(
                command = %command.id, %machine, base = ?m.base, catch_up_rounds = m.catch_up_rounds,
                catch_up_bytes = m.catch_up_bytes, catch_up_ms = m.catch_up_ms, base_bytes = m.base_bytes,
                gap_wait_ms = m.gap_wait_ms, in_gap = m.in_gap, pause_ms = m.pause_ms,
                pause_bytes = m.pause_bytes, total_ms = m.total_ms, "move"
            );
        }
        if let Some(f) = &fetched {
            info!(
                command = %command.id, %machine, objects = f.objects, bytes = f.bytes,
                stored_bytes = f.stored_bytes, first_chunks = f.first_chunks,
                first_cached = f.first_cached, fetch_ms = f.fetch_ms, total_ms = f.total_ms,
                "adopted a snapshot from object storage"
            );
        }
        if let Err(e) = self.finish(&command.id, change, result, moved, fetched) {
            warn!(command = %command.id, error = %e, "storing the reply");
        }
    }

    /// Stores the change and the reply in one transaction, then sends the record and the reply.
    fn finish(
        &self,
        command: &str,
        change: Change,
        result: Result<(), HostError>,
        moved: Option<MoveReport>,
        fetched: Option<FetchReport>,
    ) -> anyhow::Result<()> {
        let mut shared = self.shared();
        let tx = shared.store.transaction()?;
        let (record, put) = match change {
            Change::Unchanged(record) => (record, false),
            Change::Put(mut m) => {
                m.record.last_cause = Some(Cause::Command {
                    command: command.to_string(),
                });
                tx.put(&mut m)?;
                (Some(m.record), true)
            }
            Change::Removed(id) => {
                tx.remove(&id)?;
                (None, false)
            }
            Change::Parked(id, at) => {
                tx.park(&id, &at)?;
                (None, false)
            }
        };
        let reply = Reply {
            command: command.to_string(),
            outcome: match result {
                Ok(()) => Outcome::Ok {
                    record: record.clone(),
                },
                Err(error) => Outcome::Error { error },
            },
            moved,
            fetched,
        };
        tx.save_reply(&reply)?;
        tx.commit()?;
        if let (Some(record), true) = (record, put) {
            shared.send(HostMessage::Record {
                record,
                cause: Cause::Command {
                    command: command.to_string(),
                },
            });
        }
        shared.send(HostMessage::Reply(reply));
        Ok(())
    }

    /// Gives a new machine the lowest free slot and stores it, under one lock so concurrent
    /// creates never pick the same slot. False when every slot is taken.
    fn store_new(&self, machine: &mut Stored, command: &str) -> anyhow::Result<bool> {
        let mut shared = self.shared();
        let Some(slot) = shared.store.free_slot()? else {
            return Ok(false);
        };
        machine.slot = slot;
        machine.record.last_cause = Some(Cause::Command {
            command: command.to_string(),
        });
        let tx = shared.store.transaction()?;
        tx.put(machine)?;
        tx.commit()?;
        shared.send(HostMessage::Record {
            record: machine.record.clone(),
            cause: Cause::Command {
                command: command.to_string(),
            },
        });
        Ok(true)
    }

    /// Stores a record change outside a command, with its cause, and sends it.
    fn store_record(&self, machine: &mut Stored, cause: Cause) -> anyhow::Result<()> {
        machine.record.last_cause = Some(cause.clone());
        let mut shared = self.shared();
        let tx = shared.store.transaction()?;
        tx.put(machine)?;
        tx.commit()?;
        shared.send(HostMessage::Record {
            record: machine.record.clone(),
            cause,
        });
        Ok(())
    }

    /// Every `usage_interval`: report usage. Nothing else: the control plane takes a host it
    /// hears no usage from for lost, so nothing that may take minutes comes before it.
    pub async fn usage_loop(self: Arc<Self>) -> anyhow::Result<()> {
        let mut tick = tokio::time::interval(self.config.usage_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let usage = self.usage().await;
            self.shared().send(HostMessage::Usage(usage));
            self.pulse.beat(crate::pulse::Part::Usage);
        }
    }

    /// Every `usage_interval`: relieve memory pressure (sleeping a machine takes as long as
    /// writing its memory out does) and notice machines that exited.
    pub async fn care_loop(self: Arc<Self>) -> anyhow::Result<()> {
        let mut tick = tokio::time::interval(self.config.usage_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Err(e) = self.relieve_pressure().await {
                warn!(error = %e, "relieving memory pressure");
            }
            if let Err(e) = self.notice_exits().await {
                warn!(error = %e, "checking machines");
            }
        }
    }

    /// Every few seconds: each running machine's CPU and flows, for `quiet`.
    pub async fn quiet_loop(self: Arc<Self>) -> anyhow::Result<()> {
        let mut tick = tokio::time::interval(QUIET_SAMPLE);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let running: Vec<Stored> = self
                .shared()
                .store
                .machines()?
                .into_iter()
                .filter(|m| m.record.state == MachineState::Running)
                .collect();
            let flows = self.probe.flows();
            let now = Instant::now();
            let mut samples = Vec::new();
            for m in &running {
                if let Some(cpu) = self.runtime.cpu_ms(m.machine()).await {
                    let addr = crate::network::address(m.machine());
                    samples.push((
                        m.spec.id.clone(),
                        quiet::Sample::take(now, cpu, addr, &flows),
                    ));
                }
            }
            let mut watch = self.watch.lock().unwrap_or_else(|e| e.into_inner());
            watch.retain(|id| samples.iter().any(|(s, _)| s == id));
            for (id, sample) in samples {
                watch.record(&id, sample);
            }
        }
    }

    async fn usage(&self) -> Usage {
        let host = self.runtime.host().await;
        let sandboxes = self.runtime.usage().await;
        // About once a minute: each running machine's disk, and the host's disk size.
        let sample_disk = {
            let mut last = self.disk_sampled.lock().unwrap_or_else(|e| e.into_inner());
            let due = last.is_none_or(|at| at.elapsed() >= self.config.disk_every);
            if due {
                *last = Some(Instant::now());
            }
            due
        };
        let mut disk_used: HashMap<String, u64> = HashMap::new();
        let mut disk_total = None;
        // One that runs low is in every report, so it's given more before it's full. (Reading a
        // lazy volume's use is one call; a plain directory's is a walk.)
        if sample_disk || self.storage.replication() {
            let stored = self.shared().store.machines().unwrap_or_default();
            for m in stored
                .iter()
                .filter(|m| sandboxes.iter().any(|s| s.id == m.spec.id))
            {
                let used = self.disk_used(m).await;
                if sample_disk || machined_proto::disk_runs_low(used, m.spec.size.disk_gb) {
                    disk_used.insert(m.spec.id.clone(), used);
                }
            }
        }
        if sample_disk {
            let asked = tokio::time::timeout(Duration::from_secs(10), self.storage.pool_bytes());
            disk_total = Some(asked.await.ok().flatten().unwrap_or(host.disk_total_bytes));
            *self.pool_total.lock().unwrap_or_else(|e| e.into_inner()) = disk_total;
        }
        let pool = *self.pool_total.lock().unwrap_or_else(|e| e.into_inner());
        self.fit_cache(pool.unwrap_or(host.disk_total_bytes), host.disk_free_bytes);
        let mut kept_seqs: HashMap<String, u64> = HashMap::new();
        let mut dirty: HashMap<String, u64> = HashMap::new();
        {
            let shared = self.shared();
            for m in shared.store.machines().unwrap_or_default() {
                if let Ok(kept) = shared.store.kept(&m.spec.id)
                    && let Some(seq) = kept.newest
                    && kept.generation == m.spec.generation
                {
                    kept_seqs.insert(m.spec.id.clone(), seq);
                }
                if let Some(d) = self.storage.disks(&m.spec.id) {
                    dirty.insert(m.spec.id.clone(), d.dirty_bytes());
                }
            }
        }
        let watch = self.watch.lock().unwrap_or_else(|e| e.into_inner());
        let mut seen = self.cpu_seen.lock().unwrap_or_else(|e| e.into_inner());
        let mut high_seen = self.high_seen.lock().unwrap_or_else(|e| e.into_inner());
        let mut stalled = self.stalled_since.lock().unwrap_or_else(|e| e.into_inner());
        let mut cpu = self.cpu.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let host_cpu = host.cpu.and_then(|c| cpu.host(now, c));
        let machines = sandboxes
            .into_iter()
            .map(|s| {
                let before = seen.insert(s.id.clone(), s.cpu_total_ms).unwrap_or(0);
                let memory = s.memory.map(|m| {
                    let high_before = high_seen.insert(s.id.clone(), m.high_events).unwrap_or(0);
                    let thrashing = if m.full_avg10 >= crate::memory::THRASH_PERCENT {
                        let since = *stalled.entry(s.id.clone()).or_insert(now);
                        now.duration_since(since) >= self.config.thrash_after
                    } else {
                        stalled.remove(&s.id);
                        false
                    };
                    if thrashing {
                        warn!(machine = %s.id, stall_percent = m.full_avg10, "the machine is thrashing: stalled on memory");
                    }
                    MemoryHealth {
                        oom_kills: m.oom_kills,
                        swap_bytes: m.swap_bytes,
                        // A restarted sandbox counts from zero again.
                        throttled: m.high_events > high_before
                            || (m.high_events > 0 && m.high_events < high_before),
                        thrashing,
                        killed: m.killed,
                        from_guest: m.from_guest,
                        split: m.split,
                    }
                });
                let cpu_health = s
                    .cpu
                    .and_then(|c| cpu.machine(&s.id, now, c, self.config.starve_after));
                if cpu_health.is_some_and(|c| c.starved) {
                    warn!(machine = %s.id, wait = cpu_health.map(|c| c.wait), "the machine is starved of CPU by its neighbours");
                }
                MachineUsage {
                    cpu: cpu_health,
                    // A restarted sandbox counts from zero again.
                    cpu_ms: s.cpu_total_ms.checked_sub(before).unwrap_or(s.cpu_total_ms),
                    memory_bytes: s.memory_bytes,
                    quiet: watch.quiet(&s.id),
                    snapshot_seq: kept_seqs.get(&s.id).copied(),
                    dirty_bytes: dirty.get(&s.id).copied().unwrap_or(0),
                    memory,
                    disk_used_bytes: disk_used.get(&s.id).copied(),
                    id: s.id,
                }
            })
            .collect::<Vec<_>>();
        seen.retain(|id, _| machines.iter().any(|m| &m.id == id));
        high_seen.retain(|id, _| machines.iter().any(|m| &m.id == id));
        stalled.retain(|id, _| machines.iter().any(|m| &m.id == id));
        cpu.retain(&machines.iter().map(|m| m.id.as_str()).collect::<Vec<_>>());
        self.memory_history
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .note(
                now,
                self.config.growth_window,
                machines.iter().map(|m| (m.id.clone(), m.memory_bytes)),
            );
        Usage {
            at: humantime::format_rfc3339_seconds(SystemTime::now()).to_string(),
            host: HostUsage {
                memory_used_bytes: host
                    .memory_total_bytes
                    .saturating_sub(host.memory_available_bytes),
                memory_available_bytes: host.memory_available_bytes,
                cpu_load: host.load_one / f64::from(host.cpus.max(1)),
                disk_free_bytes: host.disk_free_bytes,
                disk_total_bytes: disk_total,
                cache: self.storage.cache(),
                draining: self.draining(),
                cpu: host_cpu,
                swap: host.swap,
            },
            machines,
            warm_images: Some(self.runtime.warm_images()),
        }
    }

    /// Records machines whose sandbox ended on its own.
    async fn notice_exits(&self) -> anyhow::Result<()> {
        let observed = self.runtime.list().await?;
        let running: Vec<Stored> = self
            .shared()
            .store
            .machines()?
            .into_iter()
            .filter(|m| m.record.state == MachineState::Running)
            .collect();
        for m in running {
            if observed.iter().any(|o| o.id == m.spec.id && o.running) {
                continue;
            }
            let lock = self.machine_lock(&m.spec.id);
            let Ok(_guard) = lock.try_lock() else {
                continue; // A command is working on it.
            };
            // Read again under the lock: the command before may have changed it.
            let Some(mut m) = self.shared().store.machine(&m.spec.id)? else {
                continue;
            };
            let seen = self.runtime.list().await?;
            let seen = seen.iter().find(|o| o.id == m.spec.id);
            if m.record.state == MachineState::Running
                && settle(&mut m.record, seen, "the machine's processes exited")
            {
                m.record.disk_used_bytes = self.disk_used(&m).await;
                let cause = match self.runtime.out_of_memory(m.machine()).await {
                    Some(why) if m.record.state == MachineState::Stopped => {
                        warn!(machine = %m.spec.id, "the machine ran out of memory");
                        m.record.error = Some(host_error(ErrorCode::OutOfMemory, why));
                        Cause::Oom
                    }
                    _ => {
                        info!(machine = %m.spec.id, "the machine exited");
                        Cause::Exited
                    }
                };
                self.store_record(&mut m, cause)?;
            }
        }
        Ok(())
    }
}

/// Sets the record's state from what the runtime shows. True when it changed.
fn settle(record: &mut MachineRecord, seen: Option<&Observed>, why: &str) -> bool {
    let running = seen.is_some_and(|o| o.running);
    let checkpoint = seen.is_some_and(|o| o.checkpoint);
    let (state, error) = match (record.state, running, checkpoint) {
        // What a move left here: nothing runs, whatever the runtime holds.
        (MachineState::Moved | MachineState::Incoming, _, _) => return false,
        (_, true, _) => (MachineState::Running, None),
        (MachineState::Running, false, _) => (
            MachineState::Stopped,
            Some(host_error(ErrorCode::Internal, why)),
        ),
        (MachineState::Sleeping, false, true) => return false,
        (MachineState::Sleeping, false, false) => (
            MachineState::Stopped,
            Some(host_error(ErrorCode::Internal, "the checkpoint is gone")),
        ),
        (MachineState::Creating, false, _) => (
            MachineState::Failed,
            Some(host_error(
                ErrorCode::Internal,
                "machined restarted while creating the machine",
            )),
        ),
        (MachineState::Stopped | MachineState::Failed, false, _) => return false,
    };
    if record.state == state {
        return false;
    }
    record.state = state;
    record.error = error;
    true
}

/// The chunk cache's watermarks in bytes: `high_percent` and `low_percent` of the pool, less
/// what the rest of it (machines' own data, anything else) uses now. Cached chunks are all in
/// object storage, so they're what gives way when the pool fills.
fn cache_watermarks(
    total: u64,
    free: u64,
    cache: u64,
    high_percent: u8,
    low_percent: u8,
) -> (u64, u64) {
    let other = total.saturating_sub(free).saturating_sub(cache);
    let share = |percent: u8| (total / 100 * u64::from(percent)).saturating_sub(other);
    let high = share(high_percent);
    (high, share(low_percent).min(high))
}

#[cfg(test)]
mod tests {
    use super::cache_watermarks;

    const GB: u64 = 1 << 30;

    #[test]
    fn the_cache_gives_way_to_what_else_fills_the_pool() {
        // 1000 GB, 100 GB of it machines' data, 200 GB cached: the cache may hold up to 70 %
        // of the pool less the 100 GB, and trims to 65 % less it.
        let total = 1000 * GB;
        let (high, low) = cache_watermarks(total, total - 300 * GB, 200 * GB, 70, 65);
        assert_eq!(high, total / 100 * 70 - 100 * GB);
        assert_eq!(low, total / 100 * 65 - 100 * GB);
        // Machines' data past the watermarks leaves the cache nothing.
        let (high, low) = cache_watermarks(total, total - 750 * GB, 0, 70, 65);
        assert_eq!((high, low), (0, 0));
    }
}

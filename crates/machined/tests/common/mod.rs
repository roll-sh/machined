//! A fake control plane (axum, in process) and a harness that runs machined against it with the
//! fake runtime.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use machined::Config;
use machined::quiet::FakeFlows;
use machined::runtime::fake::Fake;
use machined::storage::fake::Fake as FakeDisks;
use machined_proto::{
    Cause, Command, CommandKind, EnrollRequest, EnrollResponse, Env, Hello, HostMessage,
    MachineRecord, MachineSpec, NetworkPolicy, Outcome, PackUrl, Reply, Secret, ServerMessage,
    Size, Snapshot, SnapshotAck, SnapshotRef,
};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;

pub const ENROLL_TOKEN: &str = "me_once";
pub const HOST_TOKEN: &str = "mh_secret_host_token";
pub const SECRET: &str = "s3cr3t-env-value";
const WAIT: Duration = Duration::from_secs(10);

pub struct ControlPlane {
    pub url: String,
    links: mpsc::UnboundedReceiver<Link>,
    /// The facts of the last enrollment.
    pub enrolled: Arc<std::sync::Mutex<Option<machined_proto::HostFacts>>>,
    /// Object storage and the snapshots hosts stored in it.
    pub bucket: Arc<Bucket>,
}

#[derive(Clone)]
struct Shared {
    links: mpsc::UnboundedSender<Link>,
    enrolled: Arc<Mutex<bool>>,
    facts: Arc<std::sync::Mutex<Option<machined_proto::HostFacts>>>,
    bucket: Arc<Bucket>,
}

/// The control plane's part in the chunk store, answered on every link as it comes: a URL for
/// each pack a host uploads or reads, and an ack for each snapshot (kept when every pack it
/// reads is stored, unless `refuse_next` says otherwise).
pub struct Bucket {
    pub objects: Objects,
    /// Every snapshot kept, in order.
    pub snapshots: std::sync::Mutex<Vec<Snapshot>>,
    /// The next snapshot isn't kept, for this reason.
    pub refuse_next: std::sync::Mutex<Option<String>>,
}

impl Bucket {
    fn url(&self, pack: &str) -> Secret {
        Secret(format!("{}/o/{pack}", self.objects.url))
    }

    /// What a link's message asks of object storage, answered; `None` for anything else.
    fn answer(&self, message: &HostMessage) -> Option<ServerMessage> {
        match message {
            HostMessage::PackUpload { machine, pack, .. } => Some(ServerMessage::PackUrl {
                machine: machine.clone(),
                pack: pack.pack.clone(),
                url: self.url(&pack.pack),
            }),
            HostMessage::PackUrls { machine, packs } => {
                let stored = self.objects.stored.lock().unwrap();
                let (held, missing): (Vec<&String>, Vec<&String>) =
                    packs.iter().partition(|p| stored.contains_key(*p));
                Some(ServerMessage::PackUrls {
                    machine: machine.clone(),
                    urls: held
                        .into_iter()
                        .map(|p| PackUrl {
                            pack: p.clone(),
                            url: self.url(p),
                        })
                        .collect(),
                    missing: missing.into_iter().cloned().collect(),
                })
            }
            HostMessage::SnapshotStored(snapshot) => {
                let missing: Vec<String> = {
                    let stored = self.objects.stored.lock().unwrap();
                    snapshot
                        .packs
                        .iter()
                        .filter(|p| !stored.contains_key(*p))
                        .cloned()
                        .collect()
                };
                let refused = self.refuse_next.lock().unwrap().take();
                let reason = refused.or_else(|| {
                    (!missing.is_empty()).then(|| format!("packs missing: {missing:?}"))
                });
                if reason.is_none() {
                    self.snapshots.lock().unwrap().push(snapshot.clone());
                }
                Some(ServerMessage::SnapshotAck(SnapshotAck {
                    machine: snapshot.machine.clone(),
                    seq: snapshot.seq,
                    kept: reason.is_none(),
                    gone: missing,
                    reason,
                }))
            }
            _ => None,
        }
    }

    /// The machine's newest kept snapshot.
    pub fn newest(&self, machine: &str) -> Option<Snapshot> {
        self.snapshots
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.machine == machine)
            .max_by_key(|s| s.seq)
            .cloned()
    }

    /// Waits for a kept snapshot of the machine that `ok` likes.
    pub async fn until(&self, machine: &str, ok: impl Fn(&Snapshot) -> bool) -> Snapshot {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            if let Some(s) = self
                .snapshots
                .lock()
                .unwrap()
                .iter()
                .rev()
                .find(|s| s.machine == machine && ok(s))
            {
                return s.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no such snapshot of {machine}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits for a snapshot holding the machine at rest as its record `seq` is now.
    pub async fn resting(&self, machine: &str, record_seq: u64) -> Snapshot {
        self.until(machine, |s| s.resting_seq == Some(record_seq))
            .await
    }
}

/// Where to wake from.
pub fn from(snapshot: &Snapshot) -> SnapshotRef {
    SnapshotRef {
        seq: snapshot.seq,
        root: snapshot.root.clone(),
        machine: None,
    }
}

/// One link as the control plane sees it.
pub struct Link {
    up: mpsc::UnboundedReceiver<HostMessage>,
    down: mpsc::UnboundedSender<Down>,
}

enum Down {
    Message(ServerMessage),
    Raw(String),
    Close,
}

impl ControlPlane {
    pub async fn start() -> ControlPlane {
        let (tx, links) = mpsc::unbounded_channel();
        let enrolled: Arc<std::sync::Mutex<Option<machined_proto::HostFacts>>> = Arc::default();
        let bucket = Arc::new(Bucket {
            objects: Objects::start().await,
            snapshots: Default::default(),
            refuse_next: Default::default(),
        });
        let shared = Shared {
            links: tx,
            enrolled: Arc::default(),
            facts: enrolled.clone(),
            bucket: bucket.clone(),
        };
        let app = Router::new()
            .route(machined_proto::ENROLL_PATH, post(enroll))
            .route(machined_proto::LINK_PATH, get(link))
            .with_state(shared);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        ControlPlane {
            url,
            links,
            enrolled,
            bucket,
        }
    }

    pub async fn next_link(&mut self) -> Link {
        tokio::time::timeout(WAIT, self.links.recv())
            .await
            .expect("machined didn't link")
            .unwrap()
    }
}

async fn enroll(State(shared): State<Shared>, Json(req): Json<EnrollRequest>) -> Response {
    let mut enrolled = shared.enrolled.lock().await;
    if req.enroll_token != ENROLL_TOKEN || *enrolled {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    *enrolled = true;
    *shared.facts.lock().unwrap() = Some(req.facts);
    Json(EnrollResponse {
        host_id: "h_1".into(),
        host_token: HOST_TOKEN.into(),
    })
    .into_response()
}

async fn link(State(shared): State<Shared>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok());
    if auth != Some(&format!("Bearer {HOST_TOKEN}")) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.on_upgrade(move |socket| bridge(socket, shared))
}

async fn bridge(mut socket: WebSocket, shared: Shared) {
    let (up_tx, up) = mpsc::unbounded_channel();
    let (down, mut down_rx) = mpsc::unbounded_channel::<Down>();
    let _ = shared.links.send(Link { up, down });
    loop {
        tokio::select! {
            message = down_rx.recv() => {
                let text = match message {
                    Some(Down::Message(m)) => serde_json::to_string(&m).unwrap(),
                    Some(Down::Raw(text)) => text,
                    // Closed, or the test dropped the link.
                    Some(Down::Close) | None => return,
                };
                if socket.send(Message::Text(text.into())).await.is_err() {
                    return;
                }
            }
            frame = socket.recv() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let message: HostMessage = serde_json::from_str(&text).unwrap();
                    if let Some(answer) = shared.bucket.answer(&message) {
                        let text = serde_json::to_string(&answer).unwrap();
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            return;
                        }
                    }
                    let _ = up_tx.send(message);
                }
                Some(Ok(_)) => {}
                _ => return,
            },
        }
    }
}

impl Link {
    /// The next message that isn't usage, nor object storage's (the bucket answers those).
    pub async fn recv(&mut self) -> HostMessage {
        loop {
            match self.recv_any().await {
                HostMessage::Usage(_)
                | HostMessage::PackUpload { .. }
                | HostMessage::PackUrls { .. }
                | HostMessage::SnapshotStored(_) => continue,
                m => return m,
            }
        }
    }

    pub async fn recv_any(&mut self) -> HostMessage {
        tokio::time::timeout(WAIT, self.up.recv())
            .await
            .expect("machined sent nothing")
            .expect("the link closed")
    }

    pub async fn hello(&mut self) -> Vec<MachineRecord> {
        self.hello_full().await.machines
    }

    pub async fn hello_full(&mut self) -> Hello {
        match self.recv().await {
            HostMessage::Hello(hello) => hello,
            m => panic!("expected hello, got {m:?}"),
        }
    }

    pub async fn record(&mut self) -> (MachineRecord, Cause) {
        match self.recv().await {
            HostMessage::Record { record, cause } => (record, cause),
            m => panic!("expected a record, got {m:?}"),
        }
    }

    pub async fn reply(&mut self) -> Reply {
        match self.recv().await {
            HostMessage::Reply(reply) => reply,
            m => panic!("expected a reply, got {m:?}"),
        }
    }

    pub fn send(&self, message: ServerMessage) {
        self.down.send(Down::Message(message)).unwrap();
    }

    pub fn send_raw(&self, text: &str) {
        self.down.send(Down::Raw(text.into())).unwrap();
    }

    pub fn command(&self, id: &str, kind: CommandKind) {
        self.send(ServerMessage::Command(Command {
            id: id.into(),
            kind,
        }));
    }

    /// Sends the command and skips records until its reply.
    pub async fn run(&mut self, id: &str, kind: CommandKind) -> Reply {
        self.command(id, kind);
        loop {
            match self.recv().await {
                HostMessage::Reply(reply) if reply.command == id => return reply,
                HostMessage::Record { .. } => {}
                m => panic!("expected the reply to {id}, got {m:?}"),
            }
        }
    }

    pub fn close(self) {
        let _ = self.down.send(Down::Close);
    }
}

pub fn ok_record(reply: &Reply) -> &MachineRecord {
    match &reply.outcome {
        Outcome::Ok {
            record: Some(record),
        } => record,
        o => panic!("expected an ok with a record, got {o:?}"),
    }
}

pub fn spec(id: &str) -> MachineSpec {
    MachineSpec {
        id: id.into(),
        image: "ghcr.io/roll-sh/agent@sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        size: Size {
            vcpus: 1,
            memory_mb: 512,
            disk_gb: 4,
        },
        tier: machined_proto::Tier::Shared,
        env: Env(BTreeMap::from([("ROLL_AGENT_TOKEN".into(), SECRET.into())])),
        command: vec![],
        home: "/home/roll".into(),
        metadata: BTreeMap::new(),
        network: NetworkPolicy::Public,
        own_users: None,
        root: false,
        spare: false,
        address: None,
        generation: 1,
    }
}

pub fn create(id: &str) -> CommandKind {
    CommandKind::Create {
        spec: Box::new(spec(id)),
    }
}

/// machined, running in process against a control plane.
pub struct Host {
    pub dir: tempfile::TempDir,
    pub runtime: Arc<Fake>,
    pub config: Config,
    /// Set: disks are lazy volumes (served nowhere), so the host writes back and moves
    /// machines.
    pub disks: Option<Arc<FakeDisks>>,
    pub hub: Option<Arc<machined::packs::Hub>>,
    pub flows: Arc<FakeFlows>,
    /// Set: the host reaches the fleet over (fake) WireGuard.
    pub wireguard: Option<Arc<machined::wireguard::Fake>>,
    task: Option<JoinHandle<anyhow::Result<()>>>,
}

impl Host {
    /// Already enrolled, so tests start at the link.
    pub fn new(cp: &ControlPlane) -> Host {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::new(
            cp.url.clone(),
            dir.path().join("state"),
            dir.path().join("data"),
        );
        config.backoff_base = Duration::from_millis(20);
        config.backoff_cap = Duration::from_millis(100);
        config.usage_interval = Duration::from_secs(3600);
        machined::files::private_dir(&config.state_dir).unwrap();
        let enrollment = EnrollResponse {
            host_id: "h_1".into(),
            host_token: HOST_TOKEN.into(),
        };
        machined::files::write_private(
            &machined::enroll::host_file(&config.state_dir),
            &serde_json::to_vec(&enrollment).unwrap(),
        )
        .unwrap();
        Host {
            dir,
            runtime: Arc::new(Fake::new()),
            config,
            disks: None,
            hub: None,
            flows: Arc::default(),
            wireguard: None,
            task: None,
        }
    }

    /// A host whose disks are lazy volumes, with a move listener on 127.0.0.1.
    pub fn replicating(cp: &ControlPlane) -> Host {
        let mut host = Host::new(cp);
        machined::install_crypto();
        host.hub = Some(Arc::default());
        host.unserve();
        host.config.private_addr = Some(std::net::Ipv4Addr::LOCALHOST);
        host.config.move_port = 0;
        host.config.fleet_networks = vec!["127.0.0.0/8".parse().unwrap()];
        host.config.move_dir = host.dir.path().join("moves");
        host
    }

    /// No volume is served: how a machined that starts finds them, whoever served them before.
    pub fn unserve(&mut self) {
        let objects = Arc::new(machined_lazy::objects::Http::new(
            reqwest::Client::new(),
            self.hub.clone().expect("a host with lazy volumes"),
            None,
        ));
        self.disks = Some(Arc::new(FakeDisks::for_tests(
            &self.dir.path().join("lazy"),
            objects,
        )));
    }

    pub fn disks(&self) -> &FakeDisks {
        self.disks.as_deref().expect("a host with lazy volumes")
    }

    pub fn state_dir(&self) -> PathBuf {
        self.config.state_dir.clone()
    }

    pub fn start(&mut self) {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_env("TEST_LOG"))
            .with_test_writer()
            .try_init();
        let config = self.config.clone();
        let runtime = self.runtime.clone();
        if let Some(disks) = &self.disks {
            runtime.keep_checkpoints_on(disks.clone());
        }
        let parts = machined::Parts {
            storage: match &self.disks {
                Some(disks) => disks.clone(),
                None => Arc::new(machined::storage::Plain),
            },
            hub: self.hub.clone(),
            probe: self.flows.clone(),
            moves: Default::default(),
            wireguard: self
                .wireguard
                .clone()
                .map(|w| w as Arc<dyn machined::wireguard::Wireguard>),
            pulse: Default::default(),
        };
        self.task = Some(tokio::spawn(machined::run_with(config, runtime, parts)));
    }

    /// What `run_with` returned, once it does (an update's restart).
    pub async fn exited(&mut self) -> anyhow::Result<()> {
        let task = self.task.take().expect("machined running");
        tokio::time::timeout(WAIT, task)
            .await
            .expect("machined didn't exit")
            .expect("machined panicked")
    }

    /// Kills machined, as a crash or a host restart would.
    pub async fn kill(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// A control plane and an enrolled machined linked to it, past `hello`.
pub async fn linked() -> (ControlPlane, Host, Link) {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.start();
    let mut link = cp.next_link().await;
    assert!(link.hello().await.is_empty());
    (cp, host, link)
}

/// A disk key for the machine at `generation`.
pub fn key(machine: &str, generation: u64) -> machined_proto::MachineKey {
    use base64::Engine;
    let bytes: Vec<u8> = machine.bytes().cycle().take(32).collect();
    machined_proto::MachineKey {
        machine: machine.into(),
        generation,
        key: machined_proto::Secret(base64::engine::general_purpose::STANDARD.encode(bytes)),
        // Every test machine is one account's: moves read each other's chunks.
        chunks: machined_proto::ChunkKey {
            domain: "acct_1".into(),
            key: machined_proto::Secret(
                base64::engine::general_purpose::STANDARD.encode([7u8; 32]),
            ),
        },
    }
}

/// Object storage for packs: PUT and GET under `/o/<key>`, bodies kept in memory. A PUT must
/// carry its SHA-256 (`x-amz-checksum-sha256`, base64) and is refused when the body isn't
/// that, as S3 and R2 refuse it; GETs take a `Range` (`a-b`, or `-n` for the last n bytes).
#[derive(Clone, Default)]
pub struct Objects {
    pub url: String,
    pub stored: Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>,
    /// Answer ranged GETs with 206 (else the whole object, as a store without ranges would).
    pub ranges: Arc<std::sync::atomic::AtomicBool>,
    /// Ranged GETs answered with 206.
    pub ranged_gets: Arc<std::sync::atomic::AtomicUsize>,
}

impl Objects {
    pub async fn start() -> Objects {
        use axum::body::Bytes;
        use axum::extract::Path;
        use base64::Engine;
        use sha2::Digest;
        use std::sync::atomic::Ordering;
        let stored: Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>> = Arc::default();
        let ranges = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let ranged_gets: Arc<std::sync::atomic::AtomicUsize> = Arc::default();
        let (put_to, get_from) = (stored.clone(), stored.clone());
        let (takes_ranges, counted) = (ranges.clone(), ranged_gets.clone());
        let app = Router::new()
            .route(
                "/o/{key}",
                axum::routing::put(
                    move |Path(key): Path<String>, headers: HeaderMap, body: Bytes| {
                        let stored = put_to.clone();
                        async move {
                            // Object storage needs the length up front: never a chunked upload.
                            if headers.get("content-length").is_none() {
                                return StatusCode::LENGTH_REQUIRED;
                            }
                            let sha = base64::engine::general_purpose::STANDARD
                                .encode(sha2::Sha256::digest(&body));
                            if headers
                                .get("x-amz-checksum-sha256")
                                .is_none_or(|h| h.as_bytes() != sha.as_bytes())
                            {
                                return StatusCode::BAD_REQUEST;
                            }
                            stored.lock().unwrap().insert(key, body.to_vec());
                            StatusCode::OK
                        }
                    },
                )
                .get(move |Path(key): Path<String>, headers: HeaderMap| {
                    let stored = get_from.clone();
                    let (takes_ranges, counted) = (takes_ranges.clone(), counted.clone());
                    async move {
                        let Some(body) = stored.lock().unwrap().get(&key).cloned() else {
                            return StatusCode::NOT_FOUND.into_response();
                        };
                        let range = headers
                            .get("range")
                            .and_then(|r| r.to_str().ok())
                            .and_then(|r| r.strip_prefix("bytes="))
                            .and_then(|r| r.split_once('-'))
                            .and_then(|(a, b)| match a {
                                "" => {
                                    let n = b.parse::<usize>().ok()?.min(body.len());
                                    Some((body.len() - n, body.len().checked_sub(1)?))
                                }
                                _ => Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?)),
                            });
                        match range {
                            Some((a, b))
                                if takes_ranges.load(Ordering::SeqCst)
                                    && a <= b
                                    && b < body.len() =>
                            {
                                counted.fetch_add(1, Ordering::SeqCst);
                                (StatusCode::PARTIAL_CONTENT, body[a..=b].to_vec()).into_response()
                            }
                            _ => (StatusCode::OK, body).into_response(),
                        }
                    }
                }),
            )
            .layer(axum::extract::DefaultBodyLimit::max(256 << 20));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Objects {
            url,
            stored,
            ranges,
            ranged_gets,
        }
    }
}

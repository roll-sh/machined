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
use machined::runtime::fake::Fake;
use machined_proto::{
    Cause, Command, CommandKind, EnrollRequest, EnrollResponse, Env, Hello, HostMessage,
    MachineRecord, MachineSpec, NetworkPolicy, Outcome, Reply, ServerMessage, Size,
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
}

#[derive(Clone)]
struct Shared {
    links: mpsc::UnboundedSender<Link>,
    enrolled: Arc<Mutex<bool>>,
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
        let shared = Shared {
            links: tx,
            enrolled: Arc::default(),
        };
        let app = Router::new()
            .route(machined_proto::ENROLL_PATH, post(enroll))
            .route(machined_proto::LINK_PATH, get(link))
            .with_state(shared);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        ControlPlane { url, links }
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
                    let _ = up_tx.send(message);
                }
                Some(Ok(_)) => {}
                _ => return,
            },
        }
    }
}

impl Link {
    /// The next message that isn't usage.
    pub async fn recv(&mut self) -> HostMessage {
        loop {
            match self.recv_any().await {
                HostMessage::Usage(_) => continue,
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
            task: None,
        }
    }

    pub fn state_dir(&self) -> PathBuf {
        self.config.state_dir.clone()
    }

    pub fn start(&mut self) {
        let config = self.config.clone();
        let runtime = self.runtime.clone();
        self.task = Some(tokio::spawn(machined::run(config, runtime)));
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

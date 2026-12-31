//! The pieces `scripts/e2e-gateway.sh` runs in its network namespaces:
//!
//! - `control-plane <port> <netns>...`: enrolls gateways and keeps their links, listening on
//!   127.0.0.1:<port> in each named netns (machined speaks plain HTTP only to loopback) and in
//!   its own. It sends the whole table on every `hello`, and `POST /route` (a `GatewayRoute`)
//!   sends one delta to every linked gateway and answers only once each acknowledged it.
//! - `host <private addr> <vip>`: machined's own network code for one host with `--gateway`
//!   (the bridge, the ruleset, the policy routing, each machine's netns and route), driven by
//!   lines on stdin: `attach <id> <addr> <slot>`, `track <id> <addr> <slot>`, `untrack <id>`.
//! - `stream-server <addr>` and `stream-client <addr> <stop file>`: one long TCP stream of
//!   numbered lines, each acknowledged; the server fails on a second connection, a gap or a
//!   reset, and says who it saw.
//! - `echo-server <addr> <name>` (answers `<name> <peer>`) and `probe <addr> <ms>`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use machined_proto::*;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, broadcast, mpsc};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let code = match args.first().map(String::as_str) {
        Some("control-plane") => {
            let listeners = bind_in_namespaces(&args[1], &args[2..]);
            rt.block_on(control_plane(listeners))
        }
        Some("host") => rt.block_on(host(&args[1], &args[2])),
        Some("stream-server") => rt.block_on(stream_server(&args[1])),
        Some("stream-client") => rt.block_on(stream_client(&args[1], &args[2])),
        Some("echo-server") => rt.block_on(echo_server(&args[1], &args[2])),
        Some("probe") => rt.block_on(probe(&args[1], args[2].parse().unwrap())),
        _ => {
            eprintln!("usage: see the module doc");
            2
        }
    };
    std::process::exit(code);
}

// --- the control plane ------------------------------------------------------------------------

/// 127.0.0.1:<port> here and in each netns: a socket keeps the namespace it was made in.
#[cfg(target_os = "linux")]
fn bind_in_namespaces(port: &str, namespaces: &[String]) -> Vec<std::net::TcpListener> {
    use std::os::fd::AsRawFd;
    let addr = format!("127.0.0.1:{port}");
    let home = std::fs::File::open("/proc/self/ns/net").unwrap();
    let mut out = vec![std::net::TcpListener::bind(&addr).unwrap()];
    for ns in namespaces {
        let f = std::fs::File::open(format!("/run/netns/{ns}")).unwrap();
        assert_eq!(unsafe { libc::setns(f.as_raw_fd(), libc::CLONE_NEWNET) }, 0);
        out.push(std::net::TcpListener::bind(&addr).unwrap());
        assert_eq!(
            unsafe { libc::setns(home.as_raw_fd(), libc::CLONE_NEWNET) },
            0
        );
    }
    out
}

#[cfg(not(target_os = "linux"))]
fn bind_in_namespaces(port: &str, _: &[String]) -> Vec<std::net::TcpListener> {
    vec![std::net::TcpListener::bind(format!("127.0.0.1:{port}")).unwrap()]
}

struct Gw {
    host: String,
    tx: mpsc::UnboundedSender<ServerMessage>,
}

#[derive(Clone)]
struct Cp {
    gateways: Arc<Mutex<Vec<Gw>>>,
    table: Arc<Mutex<BTreeMap<String, GatewayRoute>>>,
    acks: broadcast::Sender<(String, RoutesApplied)>,
    next: Arc<AtomicU64>,
}

async fn control_plane(listeners: Vec<std::net::TcpListener>) -> i32 {
    let cp = Cp {
        gateways: Arc::default(),
        table: Arc::default(),
        acks: broadcast::channel(1024).0,
        next: Arc::new(AtomicU64::new(1)),
    };
    let app = Router::new()
        .route(ENROLL_PATH, post(enroll))
        .route(LINK_PATH, get(link))
        .route("/route", post(push_route))
        .route("/linked", get(linked))
        .with_state(cp);
    for l in listeners {
        l.set_nonblocking(true).unwrap();
        let l = tokio::net::TcpListener::from_std(l).unwrap();
        tokio::spawn(axum::serve(l, app.clone()).into_future());
    }
    println!("control plane: up");
    std::future::pending::<()>().await;
    0
}

async fn enroll(State(cp): State<Cp>, Json(req): Json<EnrollRequest>) -> Response {
    if req.facts.role != HostRole::Gateway || req.facts.runtime != RuntimeKind::None {
        println!("control plane: FAIL: enrolled as {:?}", req.facts.role);
        return StatusCode::BAD_REQUEST.into_response();
    }
    let n = cp.next.fetch_add(1, Ordering::SeqCst);
    let g = req.facts.gateway.clone().unwrap();
    println!(
        "control plane: gateway g_{n} enrolled (site {}, public {}, vip {}, private {})",
        g.site, g.public_addr, g.vip, g.private_addr
    );
    Json(EnrollResponse {
        host_id: format!("g_{n}"),
        host_token: format!("mh_e2e_{n}"),
    })
    .into_response()
}

async fn link(State(cp): State<Cp>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok());
    if !auth.is_some_and(|a| a.starts_with("Bearer mh_e2e_")) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.on_upgrade(move |socket| gateway_link(socket, cp))
}

fn update_id(cp: &Cp) -> String {
    format!("r_{}", cp.next.fetch_add(1, Ordering::SeqCst))
}

async fn gateway_link(mut socket: WebSocket, cp: Cp) {
    let Some(Ok(Message::Text(text))) = socket.recv().await else {
        return;
    };
    let Ok(HostMessage::Hello(hello)) = serde_json::from_str::<HostMessage>(&text) else {
        println!("control plane: FAIL: the first frame wasn't hello");
        return;
    };
    let host = hello.host_id.clone();
    println!(
        "control plane: {host} linked (machines in hello: {})",
        hello.machines.len()
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    {
        // The whole table first, under the lock deltas are sent under.
        let mut gateways = cp.gateways.lock().await;
        let table = cp.table.lock().await;
        let _ = tx.send(ServerMessage::Routes(RouteUpdate {
            id: update_id(&cp),
            full: true,
            routes: table.values().cloned().collect(),
        }));
        gateways.retain(|g| g.host != host);
        gateways.push(Gw {
            host: host.clone(),
            tx,
        });
    }
    loop {
        tokio::select! {
            m = rx.recv() => {
                let Some(m) = m else { return };
                let text = serde_json::to_string(&m).unwrap();
                if socket.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
            frame = socket.recv() => match frame {
                Some(Ok(Message::Text(text))) => match serde_json::from_str::<HostMessage>(&text) {
                    Ok(HostMessage::RoutesApplied(applied)) => {
                        let _ = cp.acks.send((host.clone(), applied));
                    }
                    Ok(other) => println!("control plane: {host}: {other:?}"),
                    Err(e) => println!("control plane: FAIL: {host} sent something unreadable: {e}"),
                },
                Some(Ok(_)) => {}
                _ => break,
            },
        }
    }
    println!("control plane: {host}'s link closed");
    cp.gateways.lock().await.retain(|g| g.host != host);
}

/// One delta to every linked gateway; answers once all took it (a handover waits for this).
async fn push_route(State(cp): State<Cp>, Json(route): Json<GatewayRoute>) -> Response {
    let started = Instant::now();
    let mut acks = cp.acks.subscribe();
    let id = update_id(&cp);
    let waiting: Vec<String> = {
        let gateways = cp.gateways.lock().await;
        cp.table
            .lock()
            .await
            .insert(route.machine.clone(), route.clone());
        for g in gateways.iter() {
            let _ = g.tx.send(ServerMessage::Routes(RouteUpdate {
                id: id.clone(),
                full: false,
                routes: vec![route.clone()],
            }));
        }
        gateways.iter().map(|g| g.host.clone()).collect()
    };
    let mut left: std::collections::BTreeSet<String> = waiting.iter().cloned().collect();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !left.is_empty() {
        match tokio::time::timeout_at(deadline, acks.recv()).await {
            Ok(Ok((host, applied))) if applied.id == id => {
                if applied.took(&route.machine, route.generation) {
                    left.remove(&host);
                } else {
                    return (
                        StatusCode::CONFLICT,
                        format!("{host} didn't take the route: {:?}\n", applied.routes),
                    )
                        .into_response();
                }
            }
            Ok(_) => {}
            Err(_) => {
                return (
                    StatusCode::GATEWAY_TIMEOUT,
                    format!("no ack from {left:?}\n"),
                )
                    .into_response();
            }
        }
    }
    format!(
        "taken by {} gateway(s) in {} ms\n",
        waiting.len(),
        started.elapsed().as_millis()
    )
    .into_response()
}

async fn linked(State(cp): State<Cp>) -> String {
    format!("{}\n", cp.gateways.lock().await.len())
}

// --- a host -----------------------------------------------------------------------------------

#[cfg(target_os = "linux")]
async fn host(private_addr: &str, vip: &str) -> i32 {
    use machined::network::fabric::Fabric;
    use machined::network::gateway::Egress;
    use machined::runtime::Machine;

    let iface = machined::network::setup::iface_of(private_addr.parse().unwrap())
        .await
        .unwrap();
    let fabric = Fabric::new(
        vec!["1.1.1.1".parse().unwrap()],
        Some(iface.clone()),
        Some(Egress {
            vip: vip.parse().unwrap(),
            iface,
            wireguard: false,
            via: vec![],
        }),
        false,
    );
    if let Err(e) = fabric.adopt(&[], &Default::default()).await {
        println!("err: {e}");
        return 1;
    }
    println!("ok");
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let words: Vec<&str> = line.split_whitespace().collect();
        let spec = |id: &str, addr: &str| MachineSpec {
            id: id.into(),
            image: "e2e@sha256:0000000000000000000000000000000000000000000000000000000000000000"
                .into(),
            size: Size {
                vcpus: 1,
                memory_mb: 64,
                disk_gb: 1,
            },
            tier: Tier::Shared,
            env: Env::default(),
            command: vec![],
            home: "/home/roll".into(),
            metadata: Default::default(),
            network: NetworkPolicy::Public,
            own_users: None,
            root: false,
            spare: false,
            address: Some(addr.into()),
            generation: 1,
        };
        let result: anyhow::Result<()> = async {
            match words[..] {
                ["attach", id, addr, slot] => {
                    let spec = spec(id, addr);
                    let m = Machine {
                        spec: &spec,
                        slot: slot.parse()?,
                    };
                    machined::network::setup::attach(id, m.slot, &machined::network::port_net(m))
                        .await?;
                    fabric.track(m).await?;
                }
                ["track", id, addr, slot] => {
                    let spec = spec(id, addr);
                    fabric
                        .track(Machine {
                            spec: &spec,
                            slot: slot.parse()?,
                        })
                        .await?;
                }
                ["untrack", id] => fabric.untrack(id).await?,
                _ => anyhow::bail!("what's {line:?}?"),
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => println!("ok"),
            Err(e) => println!("err: {e:#}"),
        }
    }
    0
}

#[cfg(not(target_os = "linux"))]
async fn host(_: &str, _: &str) -> i32 {
    eprintln!("hosts run on Linux");
    2
}

// --- traffic ----------------------------------------------------------------------------------

async fn stream_server(listen: &str) -> i32 {
    let listener = tokio::net::TcpListener::bind(listen).await.unwrap();
    println!("stream-server: listening on {listen}");
    let (stream, peer) = listener.accept().await.unwrap();
    println!("stream-server: connection from {peer}");
    // Anyone else connecting means the stream broke and came back as a new connection.
    tokio::spawn(async move {
        if let Ok((_, other)) = listener.accept().await {
            println!("stream-server: FAIL: a second connection, from {other}");
            std::process::exit(1);
        }
    });
    let (rd, mut wr) = stream.into_split();
    let mut lines = BufReader::new(rd).lines();
    let (mut want, mut last, mut max_gap) = (0u64, Instant::now(), Duration::ZERO);
    loop {
        match lines.next_line().await {
            Ok(Some(line)) if line == "end" => break,
            Ok(Some(line)) => {
                let n: u64 = line.parse().unwrap_or(u64::MAX);
                if n != want {
                    println!("stream-server: FAIL: line {n}, expected {want}");
                    return 1;
                }
                max_gap = max_gap.max(last.elapsed());
                last = Instant::now();
                want += 1;
                if let Err(e) = wr.write_all(format!("ack {n}\n").as_bytes()).await {
                    println!("stream-server: FAIL: writing: {e}");
                    return 1;
                }
            }
            Ok(None) => {
                println!("stream-server: FAIL: the stream ended at line {want} without `end`");
                return 1;
            }
            Err(e) => {
                println!("stream-server: FAIL: at line {want}: {e}");
                return 1;
            }
        }
    }
    let _ = wr.shutdown().await;
    println!(
        "stream-server: PASS: {want} lines on one connection from {peer}, longest gap {} ms",
        max_gap.as_millis()
    );
    0
}

async fn stream_client(server: &str, stop: &str) -> i32 {
    let stream = match tokio::net::TcpStream::connect(server).await {
        Ok(s) => s,
        Err(e) => {
            println!("stream-client: FAIL: connecting: {e}");
            return 1;
        }
    };
    let local = stream.local_addr().unwrap();
    println!("stream-client: connected from {local}");
    let (rd, mut wr) = stream.into_split();
    let acked = Arc::new(AtomicU64::new(0));
    let reader = {
        let acked = acked.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(rd).lines();
            loop {
                match lines.next_line().await {
                    Ok(Some(l)) if l.starts_with("ack ") => {
                        acked.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok(Some(l)) => return Err(format!("unexpected {l:?}")),
                    Ok(None) => return Ok(()),
                    Err(e) => return Err(e.to_string()),
                }
            }
        })
    };
    let mut sent = 0u64;
    while !std::path::Path::new(stop).exists() {
        if let Err(e) = wr.write_all(format!("{sent}\n").as_bytes()).await {
            println!("stream-client: FAIL: writing line {sent}: {e}");
            return 1;
        }
        sent += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if let Err(e) = wr.write_all(b"end\n").await {
        println!("stream-client: FAIL: writing end: {e}");
        return 1;
    }
    match tokio::time::timeout(Duration::from_secs(30), reader).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(e))) => {
            println!("stream-client: FAIL: reading acks: {e}");
            return 1;
        }
        _ => {
            println!("stream-client: FAIL: the server never closed");
            return 1;
        }
    }
    let acked = acked.load(Ordering::SeqCst);
    if acked != sent {
        println!("stream-client: FAIL: sent {sent}, acked {acked}");
        return 1;
    }
    println!("stream-client: PASS: {sent} lines sent and acked from {local}");
    0
}

async fn echo_server(listen: &str, name: &str) -> i32 {
    let listener = tokio::net::TcpListener::bind(listen).await.unwrap();
    loop {
        let (mut s, peer) = listener.accept().await.unwrap();
        let _ = s.write_all(format!("{name} {peer}\n").as_bytes()).await;
    }
}

async fn probe(addr: &str, ms: u64) -> i32 {
    let addr: SocketAddr = addr.parse().unwrap();
    match tokio::time::timeout(
        Duration::from_millis(ms),
        tokio::net::TcpStream::connect(addr),
    )
    .await
    {
        Ok(Ok(s)) => {
            let mut line = String::new();
            let _ = tokio::time::timeout(
                Duration::from_millis(ms),
                BufReader::new(s).read_line(&mut line),
            )
            .await;
            println!("reached {addr}: {}", line.trim());
            0
        }
        Ok(Err(e)) => {
            println!("unreachable {addr}: {e}");
            1
        }
        Err(_) => {
            println!("unreachable {addr}: timed out");
            1
        }
    }
}

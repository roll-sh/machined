//! The control plane `scripts/e2e.sh` runs machined against: it enrolls the host, then drives
//! one real machine through create → sleep → wake → delete over the link, checking each record
//! and what's on the host's disk. Exits 0 when every step held.
//!
//! `e2e_control_plane <listen addr> <image> <data dir>`

use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use machined_proto::*;
use tokio::sync::mpsc;

const TOKEN: &str = "mh_e2e";
const SECRET: &str = "e2e-secret-value";
const ID: &str = "m_e2e0000000000000000000000";

#[derive(Clone)]
struct App {
    links: mpsc::UnboundedSender<WebSocket>,
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let [_, listen, image, data] = &args[..] else {
        panic!("usage: e2e_control_plane <listen addr> <image> <data dir>");
    };
    let (tx, mut links) = mpsc::unbounded_channel();
    let app = Router::new()
        .route(ENROLL_PATH, post(enroll))
        .route(LINK_PATH, get(link))
        .with_state(App { links: tx });
    let listener = tokio::net::TcpListener::bind(listen.as_str())
        .await
        .unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    println!("control plane: listening on {listen}");

    let socket = tokio::time::timeout(Duration::from_secs(300), links.recv())
        .await
        .expect("machined never linked")
        .unwrap();
    let mut run = Run {
        socket,
        seen: String::new(),
    };
    let result = run.scenario(image, Path::new(data)).await;
    if run.seen.contains(SECRET) {
        fail("an env value came up the link");
    }
    match result {
        Ok(()) => println!("control plane: PASS"),
        Err(e) => fail(&e),
    }
}

fn fail(why: &str) -> ! {
    println!("control plane: FAIL: {why}");
    std::process::exit(1)
}

async fn enroll(Json(req): Json<EnrollRequest>) -> impl IntoResponse {
    println!("control plane: enroll from {:?}", req.facts);
    Json(EnrollResponse {
        host_id: "h_e2e".into(),
        host_token: TOKEN.into(),
    })
}

async fn link(State(app): State<App>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(move |socket| async move {
        let _ = app.links.send(socket);
    })
}

struct Run {
    socket: WebSocket,
    /// Every message machined sent, to check for env values.
    seen: String,
}

impl Run {
    async fn recv(&mut self) -> Result<HostMessage, String> {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(600), self.socket.recv())
                .await
                .map_err(|_| "machined went quiet".to_string())?
                .ok_or("the link closed")?
                .map_err(|e| e.to_string())?;
            if let Message::Text(text) = frame {
                self.seen.push_str(&text);
                return serde_json::from_str(&text).map_err(|e| e.to_string());
            }
        }
    }

    /// Sends a command and returns its reply's record, printing every record on the way.
    async fn command(
        &mut self,
        id: &str,
        kind: CommandKind,
    ) -> Result<Option<MachineRecord>, String> {
        let json = serde_json::to_string(&ServerMessage::Command(Command {
            id: id.into(),
            kind,
        }))
        .unwrap();
        self.socket
            .send(Message::Text(json.into()))
            .await
            .map_err(|e| e.to_string())?;
        loop {
            match self.recv().await? {
                HostMessage::Record { record, cause } => {
                    println!(
                        "control plane: record {} {:?} seq {} ({cause:?})",
                        record.id, record.state, record.seq
                    )
                }
                HostMessage::Reply(reply) if reply.command == id => {
                    return match reply.outcome {
                        Outcome::Ok { record } => Ok(record),
                        Outcome::Error { error } => {
                            Err(format!("{id}: {:?}: {}", error.code, error.message))
                        }
                    };
                }
                HostMessage::Usage(u) => println!("control plane: usage {:?}", u.machines),
                m => return Err(format!("unexpected {m:?}")),
            }
        }
    }

    async fn scenario(&mut self, image: &str, data: &Path) -> Result<(), String> {
        let HostMessage::Hello(hello) = self.recv().await? else {
            return Err("the first message wasn't hello".into());
        };
        println!(
            "control plane: hello {:?} (incarnation {})",
            hello.facts, hello.incarnation
        );
        let home: PathBuf = data.join("machines").join(ID).join("home");

        let spec = MachineSpec {
            id: ID.into(),
            image: image.into(),
            size: Size { vcpus: 1, memory_mb: 256, disk_gb: 1 },
            tier: machined_proto::Tier::Shared,
            env: Env([("E2E_SECRET".to_string(), SECRET.to_string())].into()),
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                "echo boot >> \"$HOME/boots\"; i=0; while true; do i=$((i+1)); echo $i > \"$HOME/counter\"; sleep 1; done".into(),
            ],
            home: "/home/roll".into(),
            metadata: Default::default(),
            network: NetworkPolicy::Public,
        };
        let record = self
            .command(
                "c_create",
                CommandKind::Create {
                    spec: Box::new(spec),
                },
            )
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Running, "create: running")?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let boots =
            std::fs::read_to_string(home.join("boots")).map_err(|e| format!("home/boots: {e}"))?;
        expect(
            boots.lines().count() == 1,
            "create: the machine wrote to its home disk",
        )?;

        let record = self
            .command("c_sleep", CommandKind::Sleep { machine: ID.into() })
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Sleeping, "sleep: sleeping")?;
        let counter_at_sleep = read_counter(&home)?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        expect(
            read_counter(&home)? == counter_at_sleep,
            "sleep: nothing runs while asleep",
        )?;
        expect(
            data.join("checkpoints").join(ID).join("complete").exists(),
            "sleep: the checkpoint is on disk",
        )?;

        let record = self
            .command("c_wake", CommandKind::Wake { machine: ID.into() })
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Running, "wake: running")?;
        println!("control plane: woke with {:?}", record.last_wake);
        expect(
            record.last_wake == Some(WakeKind::Restored),
            "wake: restored from the checkpoint",
        )?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let counter = read_counter(&home)?;
        expect(counter > counter_at_sleep, "wake: the loop carries on")?;
        let boots = std::fs::read_to_string(home.join("boots")).map_err(|e| e.to_string())?;
        expect(
            boots.lines().count() == 1,
            "wake: restored, not booted again",
        )?;

        // A checkpoint that can't be restored: the machine boots fresh on the same disk.
        self.command("c_sleep2", CommandKind::Sleep { machine: ID.into() })
            .await?;
        let checkpoint = data.join("checkpoints").join(ID);
        for entry in std::fs::read_dir(&checkpoint).map_err(|e| e.to_string())? {
            let path = entry.map_err(|e| e.to_string())?.path();
            if path.file_name().is_some_and(|n| n != "complete") && path.is_file() {
                std::fs::write(&path, b"corrupt").map_err(|e| e.to_string())?;
            }
        }
        let record = self
            .command("c_wake2", CommandKind::Wake { machine: ID.into() })
            .await?
            .ok_or("no record")?;
        expect(
            record.state == MachineState::Running,
            "broken checkpoint: running",
        )?;
        expect(
            record.last_wake == Some(WakeKind::ColdBoot),
            "broken checkpoint: cold-booted",
        )?;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let boots = std::fs::read_to_string(home.join("boots")).map_err(|e| e.to_string())?;
        expect(
            boots.lines().count() == 2,
            "broken checkpoint: booted on the same disk",
        )?;

        let record = self
            .command("c_delete", CommandKind::Delete { machine: ID.into() })
            .await?;
        expect(record.is_none(), "delete: no record")?;
        expect(!home.exists(), "delete: the home disk is erased")?;

        self.network(image).await
    }

    /// Three machines with each egress policy, probed from inside with `runsc exec`.
    async fn network(&mut self, image: &str) -> Result<(), String> {
        let policies = [
            ("m_e2epublic00000000000000000", NetworkPolicy::Public),
            ("m_e2enone0000000000000000000", NetworkPolicy::None),
            (
                "m_e2eallow000000000000000000",
                NetworkPolicy::Allow {
                    domains: vec!["example.com".into()],
                },
            ),
        ];
        for (i, (id, network)) in policies.iter().enumerate() {
            let spec = MachineSpec {
                id: (*id).into(),
                image: image.into(),
                size: Size {
                    vcpus: 1,
                    memory_mb: 256,
                    disk_gb: 1,
                },
                tier: machined_proto::Tier::Shared,
                env: Env::default(),
                // A server on 8080, to see whether other machines reach it.
                command: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    "exec nc -lk -p 8080 -e echo hi".into(),
                ],
                home: "/home/roll".into(),
                metadata: Default::default(),
                network: network.clone(),
            };
            let record = self
                .command(
                    &format!("c_net{i}"),
                    CommandKind::Create {
                        spec: Box::new(spec),
                    },
                )
                .await?
                .ok_or("no record")?;
            expect(
                record.state == MachineState::Running,
                &format!("network: {id} running"),
            )?;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        let [public, none, allow] = policies.map(|(id, _)| id);
        // Slots are handed out lowest first, from 2: the first machine's was freed.
        let none_ip = "10.200.0.3";
        expect(
            exec(none, &["nc", "-z", "-w", "3", "127.0.0.1", "8080"]).await,
            "network: the server is up",
        )?;
        expect(
            exec(
                none,
                &["sh", "-c", &format!("ip -4 addr | grep -q {none_ip}/")],
            )
            .await,
            "network: slots give addresses",
        )?;

        expect(
            exec(
                public,
                &[
                    "wget",
                    "-q",
                    "-T",
                    "10",
                    "-O",
                    "/dev/null",
                    "http://example.com",
                ],
            )
            .await,
            "public: reaches the internet (DNS too)",
        )?;
        expect(
            !exec(public, &["nc", "-z", "-w", "3", none_ip, "8080"]).await,
            "public: can't reach another machine",
        )?;
        expect(
            !exec(public, &["nc", "-z", "-w", "3", "10.200.0.1", "15443"]).await,
            "public: can't reach the host",
        )?;
        expect(
            !exec(public, &["nc", "-z", "-w", "3", "169.254.169.254", "80"]).await,
            "public: can't reach metadata",
        )?;
        expect(
            !exec(public, &["nc", "-z", "-w", "3", "172.17.0.1", "53"]).await,
            "public: can't reach private ranges",
        )?;

        expect(
            !exec(none, &["nc", "-z", "-w", "3", "1.1.1.1", "443"]).await,
            "none: no egress",
        )?;

        expect(
            exec(
                allow,
                &[
                    "wget",
                    "-q",
                    "-T",
                    "10",
                    "-O",
                    "/dev/null",
                    "https://example.com",
                ],
            )
            .await,
            "allow: HTTPS to an allowed name",
        )?;
        expect(
            !exec(
                allow,
                &[
                    "wget",
                    "-q",
                    "-T",
                    "10",
                    "-O",
                    "/dev/null",
                    "https://www.iana.org",
                ],
            )
            .await,
            "allow: not to other names",
        )?;
        expect(
            !exec(
                allow,
                &[
                    "wget",
                    "-q",
                    "-T",
                    "5",
                    "-O",
                    "/dev/null",
                    "http://example.com",
                ],
            )
            .await,
            "allow: HTTPS only",
        )?;

        for (i, id) in [public, none, allow].into_iter().enumerate() {
            self.command(
                &format!("c_netdel{i}"),
                CommandKind::Delete { machine: id.into() },
            )
            .await?;
        }
        Ok(())
    }
}

/// Runs a command inside a machine; true when it exits 0.
async fn exec(id: &str, args: &[&str]) -> bool {
    let out = tokio::process::Command::new("runsc")
        .arg("--root=/var/lib/machined/runsc")
        .arg("exec")
        .arg(id)
        .args(args)
        .output()
        .await;
    match out {
        Ok(out) => {
            if !out.status.success() {
                println!(
                    "control plane:      ({} {}: {})",
                    id,
                    args.join(" "),
                    String::from_utf8_lossy(&out.stderr).trim()
                );
            }
            out.status.success()
        }
        Err(e) => {
            println!("control plane: runsc exec: {e}");
            false
        }
    }
}

fn read_counter(home: &Path) -> Result<u64, String> {
    std::fs::read_to_string(home.join("counter"))
        .map_err(|e| format!("home/counter: {e}"))?
        .trim()
        .parse()
        .map_err(|e| format!("home/counter: {e}"))
}

fn expect(ok: bool, what: &str) -> Result<(), String> {
    println!("control plane: {} {what}", if ok { "ok  " } else { "FAIL" });
    if ok { Ok(()) } else { Err(what.into()) }
}

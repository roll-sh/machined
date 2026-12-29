//! The control plane `scripts/e2e.sh` and `scripts/e2e-vm.sh` run machined against: it enrolls
//! the host, then drives one real machine through create → sleep → wake → a broken checkpoint →
//! delete over the link, checking each record and what's on the host, then three machines with
//! each egress policy. Exits 0 when every step held.
//!
//! `e2e_control_plane <listen addr> <image> <data dir> [shared|vm]`
//!
//! A `shared` machine is probed with `runsc exec` and its home directory read from the host. A
//! `vm` machine's home is an ext4 image, so the VM runs a shell on TCP 7000 (busybox `nc -e`)
//! that the host reaches on the bridge (machines can't reach each other, but the host can open
//! connections to them), and checks run through it.

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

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

/// Starts as root, says what it holds, and drops to its own user, who writes to the home disk.
const OWN_USERS_COMMAND: &str = r#"echo 'roll:x:10001:10001::/home/roll:/bin/sh' >> /etc/passwd
was="$(id -u) $(sed -n 's/^CapBnd:[^0-9a-f]*0*//p' /proc/self/status)"
exec su roll -c "echo \"$was \$(id -u)\" >> /home/roll/who; i=0; while true; do i=\$((i+1)); echo \$i > /home/roll/counter; sleep 1; done""#;
/// Root, `CAP_KILL | CAP_SETGID | CAP_SETUID`, then the image's user.
const OWN_USERS_SAID: &str = "0 e0 10001";

#[derive(Clone)]
struct App {
    links: mpsc::UnboundedSender<WebSocket>,
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (listen, image, data, tier) = match &args[..] {
        [_, listen, image, data] => (listen, image, data, Tier::Shared),
        [_, listen, image, data, tier] if tier == "vm" => (listen, image, data, Tier::Vm),
        [_, listen, image, data, tier] if tier == "shared" => (listen, image, data, Tier::Shared),
        _ => panic!("usage: e2e_control_plane <listen addr> <image> <data dir> [shared|vm]"),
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
    let result = match tier {
        Tier::Shared => run.scenario(image, Path::new(data)).await,
        Tier::Vm => run.scenario_vm(image, Path::new(data)).await,
    };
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
        if std::env::var_os("E2E_THRASH_ONLY").is_some() {
            return self.ends_while_thrashing(image).await;
        }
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
            own_users: None,
            root: false,
            spare: false,
            address: None,
            generation: 0,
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

        self.own_users(image, data).await?;
        self.network(image).await?;
        self.out_of_memory(image).await?;
        self.resize(image).await?;
        self.ends_while_thrashing(image).await
    }

    /// An image that switches users itself: it starts as root with only what that takes, its user
    /// owns the home disk, and a restart finds both as they were.
    async fn own_users(&mut self, image: &str, data: &Path) -> Result<(), String> {
        const OWN: &str = "m_e2eown00000000000000000000";
        self.command(
            "c_create_own",
            CommandKind::Create {
                spec: Box::new(MachineSpec {
                    id: OWN.into(),
                    image: image.into(),
                    size: Size {
                        vcpus: 1,
                        memory_mb: 128,
                        disk_gb: 1,
                    },
                    tier: Tier::Shared,
                    env: Env::default(),
                    command: vec!["/bin/sh".into(), "-c".into(), OWN_USERS_COMMAND.into()],
                    home: "/home/roll".into(),
                    metadata: Default::default(),
                    network: NetworkPolicy::None,
                    own_users: Some(10_001),
                    root: false,
                    spare: false,
                    address: None,
                    generation: 0,
                }),
            },
        )
        .await?;
        let home = data.join("machines").join(OWN).join("home");
        let who = home.join("who");
        for boot in 1..=2 {
            tokio::time::sleep(Duration::from_secs(3)).await;
            let said = std::fs::read_to_string(&who).map_err(|e| format!("home/who: {e}"))?;
            println!("control plane: own users said {said:?}");
            expect(
                said.lines().count() == boot && said.lines().all(|l| l == OWN_USERS_SAID),
                "own users: root with three capabilities, then the image's user",
            )?;
            if boot == 1 {
                self.command(
                    "c_stop_own",
                    CommandKind::Stop {
                        machine: OWN.into(),
                    },
                )
                .await?;
                self.command(
                    "c_start_own",
                    CommandKind::Start {
                        machine: OWN.into(),
                        env: None,
                        image: None,
                    },
                )
                .await?;
            }
        }
        self.command(
            "c_sleep_own",
            CommandKind::Sleep {
                machine: OWN.into(),
            },
        )
        .await?;
        let asleep = read_counter(&home)?;
        let record = self
            .command(
                "c_wake_own",
                CommandKind::Wake {
                    machine: OWN.into(),
                },
            )
            .await?
            .ok_or("no record")?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        expect(
            record.last_wake == Some(WakeKind::Restored) && read_counter(&home)? > asleep,
            "own users: a wake carries on as the image's user",
        )?;
        self.command(
            "c_delete_own",
            CommandKind::Delete {
                machine: OWN.into(),
            },
        )
        .await?;
        Ok(())
    }

    /// A process that allocates twice its machine's memory: the machine is throttled at
    /// `memory.high` and swaps (when the host has swap) before the host's OOM killer ends its
    /// sandbox, which the host records as `oom`.
    async fn out_of_memory(&mut self, image: &str) -> Result<(), String> {
        const OOM: &str = "m_e2eoom00000000000000000000";
        const LIMIT: u64 = 128 << 20;
        let spec = MachineSpec {
            id: OOM.into(),
            image: image.into(),
            size: Size {
                vcpus: 1,
                memory_mb: 128,
                disk_gb: 1,
            },
            tier: machined_proto::Tier::Shared,
            env: Env::default(),
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "sleep 3; x=$(head -c {} /dev/zero | tr '\\000' a); echo ${{#x}}; sleep 1000",
                    2 * LIMIT
                ),
            ],
            home: "/home/roll".into(),
            metadata: Default::default(),
            network: NetworkPolicy::None,
            own_users: None,
            root: false,
            spare: false,
            address: None,
            generation: 0,
        };
        let record = self
            .command(
                "c_oom_create",
                CommandKind::Create {
                    spec: Box::new(spec),
                },
            )
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Running, "oom: running")?;
        let cgroup = Path::new("/sys/fs/cgroup/machined").join(OOM);
        let read = |f: &str| {
            std::fs::read_to_string(cgroup.join(f))
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|e| format!("({e})"))
        };
        let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let host_swap = machined::memory::host_swap(&meminfo);
        println!(
            "control plane: oom: memory.max {} memory.high {} memory.swap.max {} cpu.weight {} \
             cpu.max {} (host swap: {host_swap})",
            read("memory.max"),
            read("memory.high"),
            read("memory.swap.max"),
            read("cpu.weight"),
            read("cpu.max"),
        );
        expect(
            read("memory.max") == LIMIT.to_string(),
            "oom: memory.max is its size",
        )?;
        expect(
            read("memory.high")
                == if host_swap {
                    (LIMIT / 100 * 90 / 4096 * 4096).to_string()
                } else {
                    "max".to_string()
                },
            "oom: memory.high is 90% of it with host swap, none without",
        )?;
        let swap = if host_swap { LIMIT } else { 0 };
        expect(
            read("memory.swap.max") == swap.to_string(),
            "oom: swap up to its size when the host has swap",
        )?;
        expect(read("cpu.weight") == "100", "oom: a shared vCPU's weight")?;

        let started = std::time::Instant::now();
        let (mut throttled, mut swapped, mut thrashing) = (false, 0u64, false);
        let stopped = loop {
            if started.elapsed() > Duration::from_secs(600) {
                return Err("oom: the machine neither stopped nor survived in 10 minutes".into());
            }
            match self.recv().await? {
                HostMessage::Usage(u) => {
                    if let Some(m) = u.machines.iter().find(|m| m.id == OOM) {
                        println!(
                            "control plane: oom: {:>4}s memory {} MiB, stalled {:?} % {:?}",
                            started.elapsed().as_secs(),
                            m.memory_bytes >> 20,
                            machined::memory::full_avg10(&read("memory.pressure")),
                            m.memory
                        );
                        if let Some(h) = &m.memory {
                            throttled |= h.throttled;
                            thrashing |= h.thrashing;
                            swapped = swapped.max(h.swap_bytes);
                        }
                    }
                }
                HostMessage::Record { record, cause } if record.id == OOM => {
                    println!(
                        "control plane: oom: record {:?} ({cause:?}) after {}s: {:?}",
                        record.state,
                        started.elapsed().as_secs(),
                        record.error
                    );
                    if record.state != MachineState::Running {
                        break (record, cause);
                    }
                }
                m => println!("control plane: oom: {m:?}"),
            }
        };
        println!(
            "control plane: oom: throttled {throttled}, thrashing {thrashing}, swapped up to {} MiB",
            swapped >> 20
        );
        if host_swap {
            expect(throttled, "oom: throttled at memory.high before the limit")?;
            expect(swapped > 0, "oom: swapped before the limit")?;
        }
        let (record, cause) = stopped;
        expect(
            record.state == MachineState::Stopped && cause == Cause::Oom,
            "oom: stopped with the cause oom",
        )?;
        expect(
            record
                .error
                .as_ref()
                .is_some_and(|e| e.code == ErrorCode::OutOfMemory),
            "oom: the error is out_of_memory",
        )?;
        let record = self
            .command(
                "c_oom_start",
                CommandKind::Start {
                    machine: OOM.into(),
                    env: None,
                    image: None,
                },
            )
            .await?
            .ok_or("no record")?;
        expect(
            record.state == MachineState::Running,
            "oom: it starts again",
        )?;
        self.command(
            "c_oom_delete",
            CommandKind::Delete {
                machine: OOM.into(),
            },
        )
        .await?;
        Ok(())
    }

    /// A machine that keeps using more memory than it has: a stop and a sleep that say they're done
    /// leave none of its processes. On 26 December 2026 one was reported stopped, its disk
    /// released, and it still ran two minutes later.
    async fn ends_while_thrashing(&mut self, image: &str) -> Result<(), String> {
        const HOG: &str = "m_e2ehog00000000000000000000";
        const RUNSC_HANGS: &str = "/tmp/runsc-hangs";
        let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        if !machined::memory::host_swap(&meminfo) {
            println!("control plane: thrashing: SKIPPED: the host has no swap");
            return Ok(());
        }
        let limit: u64 = std::env::var("E2E_THRASH_MB").map_or(512, |v| v.parse().unwrap());
        // Twelve processes with text that hardly compresses, three quarters of what it has in
        // all, each reading its own over and over. A shell that gathered its text keeps twice as
        // much, so together they need 1.5 times what there is.
        let hog = format!(
            "i=0; while [ $i -lt 12 ]; do i=$((i+1)); (x=$(head -c {} /dev/urandom | base64 -w 0); \
             while :; do : ${{#x}}; done) & sleep 3; done; wait",
            (limit << 20) * 3 / 4 / 12 * 3 / 4
        );
        let spec = MachineSpec {
            id: HOG.into(),
            image: image.into(),
            size: Size {
                vcpus: 4,
                memory_mb: limit,
                disk_gb: 1,
            },
            tier: machined_proto::Tier::Shared,
            env: Env::default(),
            command: vec!["/bin/sh".into(), "-c".into(), hog],
            home: "/home/roll".into(),
            metadata: Default::default(),
            network: NetworkPolicy::None,
            own_users: None,
            root: false,
            spare: false,
            address: None,
            generation: 0,
        };
        let machine = || HOG.to_string();
        let cgroup = Path::new("/sys/fs/cgroup/machined").join(HOG);
        self.command(
            "c_hog_create",
            CommandKind::Create {
                spec: Box::new(spec),
            },
        )
        .await?
        .ok_or("no record")?;
        for (op, start) in [("stop", true), ("sleep", false)] {
            let since = std::time::Instant::now();
            let mut stalled = 0;
            while stalled < 2 {
                if since.elapsed() > Duration::from_secs(400) {
                    return Err(format!("thrashing: it never did, before its {op}"));
                }
                if let HostMessage::Usage(u) = self.recv().await?
                    && let Some(m) = u.machines.iter().find(|m| m.id == HOG)
                {
                    let memory = m.memory.as_ref();
                    println!("control plane: thrashing: {:?}", memory);
                    stalled = if memory.is_some_and(|h| h.thrashing) {
                        stalled + 1
                    } else {
                        0
                    };
                }
            }
            let kind = match op {
                "stop" => CommandKind::Stop { machine: machine() },
                _ => CommandKind::Sleep { machine: machine() },
            };
            // A sandbox that answers runsc nothing any more (e2e.sh's runsc sees to it).
            if op == "stop" {
                std::fs::write(RUNSC_HANGS, "").map_err(|e| e.to_string())?;
            }
            let asked = std::time::Instant::now();
            let record = self.command(&format!("c_hog_{op}"), kind).await?;
            let _ = std::fs::remove_file(RUNSC_HANGS);
            let procs = std::fs::read_to_string(cgroup.join("cgroup.procs")).unwrap_or_default();
            println!(
                "control plane: thrashing: {op} answered {:?} after {:.1} s, {} processes left",
                record.map(|r| r.state),
                asked.elapsed().as_secs_f64(),
                procs.lines().count()
            );
            expect(
                procs.trim().is_empty(),
                &format!("thrashing: no process is left after its {op}"),
            )?;
            if start {
                let start = CommandKind::Start {
                    machine: machine(),
                    env: None,
                    image: None,
                };
                self.command("c_hog_start", start).await?;
            }
        }
        self.command("c_hog_delete", CommandKind::Delete { machine: machine() })
            .await?;
        Ok(())
    }

    /// A 128 MiB machine grown to 512 MiB while it runs, then allocating 256 MiB: it keeps
    /// running (at 128 MiB it would have been ended, as `out_of_memory` shows).
    async fn resize(&mut self, image: &str) -> Result<(), String> {
        const ID: &str = "m_e2eresize0000000000000000";
        let spec = MachineSpec {
            id: ID.into(),
            image: image.into(),
            size: Size {
                vcpus: 1,
                memory_mb: 128,
                disk_gb: 1,
            },
            tier: machined_proto::Tier::Shared,
            env: Env::default(),
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                "while [ ! -f \"$HOME/go\" ]; do sleep 1; done; \
                 x=$(head -c 268435456 /dev/zero | tr '\\000' a); echo ${#x} > \"$HOME/allocated\"; \
                 sleep 1000"
                    .into(),
            ],
            home: "/home/roll".into(),
            metadata: Default::default(),
            network: NetworkPolicy::None,
            own_users: None,
            root: false,
            spare: false,
            address: None,
            generation: 0,
        };
        let record = self
            .command(
                "c_resize_create",
                CommandKind::Create {
                    spec: Box::new(spec),
                },
            )
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Running, "resize: running")?;
        let record = self
            .command(
                "c_resize",
                CommandKind::Resize {
                    machine: ID.into(),
                    memory_mb: 512,
                    disk_gb: None,
                },
            )
            .await?
            .ok_or("no record")?;
        expect(
            record.size.memory_mb == 512,
            "resize: the record says 512 MiB",
        )?;
        let cgroup = Path::new("/sys/fs/cgroup/machined").join(ID);
        let max = std::fs::read_to_string(cgroup.join("memory.max")).unwrap_or_default();
        println!("control plane: resize: memory.max {}", max.trim());
        expect(
            max.trim() == (512u64 << 20).to_string(),
            "resize: memory.max is 512 MiB",
        )?;
        expect(exec(ID, &["touch", "/home/roll/go"]).await, "resize: go")?;
        let started = std::time::Instant::now();
        loop {
            if exec(ID, &["test", "-s", "/home/roll/allocated"]).await {
                break;
            }
            if started.elapsed() > Duration::from_secs(120) {
                return Err("resize: the 256 MiB allocation never finished".into());
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        println!(
            "control plane: resize: allocated 256 MiB after {}s",
            started.elapsed().as_secs()
        );
        // Still running: no record saying otherwise came, and the sandbox answers.
        expect(
            exec(ID, &["true"]).await,
            "resize: still running after 256 MiB",
        )?;
        // Its disk, in usage (machined runs with `--disk-every-secs 5` here).
        expect(
            exec(
                ID,
                &["sh", "-c", "head -c 20971520 /dev/zero > /home/roll/disk"],
            )
            .await,
            "disk: wrote 20 MiB to its home",
        )?;
        let started = std::time::Instant::now();
        loop {
            if started.elapsed() > Duration::from_secs(60) {
                return Err("disk: usage never carried the machine's 20 MiB".into());
            }
            if let HostMessage::Usage(u) = self.recv().await?
                && let Some(used) = u
                    .machines
                    .iter()
                    .find(|m| m.id == ID)
                    .and_then(|m| m.disk_used_bytes)
                && used >= 20 << 20
            {
                println!(
                    "control plane: disk: the machine uses {} MiB, the host's disk is {:?} GiB \
                     ({} GiB free)",
                    used >> 20,
                    u.host.disk_total_bytes.map(|b| b >> 30),
                    u.host.disk_free_bytes >> 30
                );
                expect(
                    u.host.disk_total_bytes.is_some(),
                    "disk: usage carries the host's disk size with it",
                )?;
                break;
            }
        }
        self.command(
            "c_resize_delete",
            CommandKind::Delete { machine: ID.into() },
        )
        .await?;
        Ok(())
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
                own_users: None,
                root: false,
                spare: false,
                address: None,
                generation: 0,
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

/// The VM's command: a boot counter and a ticking counter on its home disk, and a shell on TCP
/// 7000 for the checks.
const VM_COMMAND: &str = "echo boot >> \"$HOME/boots\"; \
    (i=0; while true; do i=$((i+1)); echo $i > \"$HOME/counter\"; sleep 1; done) & \
    exec nc -lk -p 7000 -e /bin/sh";
const SHELL_PORT: u16 = 7000;
/// `docker:29-dind`.
const DOCKER_IMAGE: &str = "docker.io/library/docker@sha256:2e5afaf0dca61bfd7da2939d4d446772b9fdcd2f9da0d18a4613d4a454dfb30c";

fn vm_ip(slot: u32) -> String {
    format!("10.200.{}.{}", slot >> 8, slot & 0xff)
}

/// Runs `script` in the VM at `ip` through its shell; its output, or `None` when the VM didn't
/// answer.
async fn vm_sh(ip: &str, script: &str) -> Option<String> {
    let run = async {
        let mut stream = tokio::net::TcpStream::connect((ip, SHELL_PORT))
            .await
            .ok()?;
        stream
            .write_all(format!("{script}\nexit\n").as_bytes())
            .await
            .ok()?;
        let mut out = Vec::new();
        stream.read_to_end(&mut out).await.ok()?;
        Some(String::from_utf8_lossy(&out).into_owned())
    };
    tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .ok()
        .flatten()
}

/// Waits for the VM's shell (a cold boot takes a moment after the VMM is up).
async fn vm_ready(ip: &str) -> bool {
    for _ in 0..120 {
        if vm_sh(ip, "true").await.is_some() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    false
}

/// True when `check` exits 0 in the VM.
async fn vm_ok(ip: &str, check: &str) -> bool {
    let out = vm_sh(
        ip,
        &format!("{check} >/dev/null 2>&1 && echo E2E-YES || echo E2E-NO"),
    )
    .await
    .unwrap_or_default();
    if !out.contains("E2E-YES") {
        println!("control plane:      ({ip}: {check}: {})", out.trim());
    }
    out.contains("E2E-YES")
}

async fn vm_number(ip: &str, file: &str) -> Result<u64, String> {
    let out = vm_sh(ip, &format!("cat \"$HOME/{file}\""))
        .await
        .ok_or(format!("the VM didn't answer reading {file}"))?;
    out.trim()
        .parse()
        .map_err(|e| format!("{file}: {e}: {out:?}"))
}

async fn vm_boots(ip: &str) -> Result<usize, String> {
    let out = vm_sh(ip, "cat \"$HOME/boots\"")
        .await
        .ok_or("the VM didn't answer reading boots")?;
    Ok(out.lines().filter(|l| *l == "boot").count())
}

fn vm_spec(id: &str, image: &str, network: NetworkPolicy, env: Env) -> MachineSpec {
    MachineSpec {
        id: id.into(),
        image: image.into(),
        size: Size {
            vcpus: 1,
            memory_mb: 256,
            disk_gb: 1,
        },
        tier: Tier::Vm,
        env,
        command: vec!["/bin/sh".into(), "-c".into(), VM_COMMAND.into()],
        home: "/home/roll".into(),
        metadata: Default::default(),
        network,
        own_users: None,
        root: false,
        spare: false,
        address: None,
        generation: 0,
    }
}

impl Run {
    async fn scenario_vm(&mut self, image: &str, data: &Path) -> Result<(), String> {
        let HostMessage::Hello(hello) = self.recv().await? else {
            return Err("the first message wasn't hello".into());
        };
        println!("control plane: hello {:?}", hello.facts);
        expect(
            hello.facts.tiers.contains(&Tier::Vm),
            "hello: the host runs vm machines",
        )?;
        expect(
            hello.facts.features.guest_bridge == std::env::var("E2E_OWN_KERNEL").is_ok(),
            "hello: it says whether its guests' kernel is roll's own",
        )?;
        let only = std::env::var("E2E_VM_ONLY").unwrap_or_default();
        if only == "spare" {
            self.spare_vm(image).await?;
            return self.docker_vm_if_able().await;
        }
        if only != "none" {
            self.idle_vm(image).await?;
        }
        if only == "idle" {
            return Ok(());
        }
        let ip = vm_ip(2);
        let home = data.join("machines").join(ID).join("home.ext4");
        let snapshot = data.join("checkpoints").join(ID);

        let spec = vm_spec(
            ID,
            image,
            NetworkPolicy::Public,
            Env([("E2E_SECRET".to_string(), SECRET.to_string())].into()),
        );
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
        expect(record.tier == Tier::Vm, "create: a vm")?;
        expect(vm_ready(&ip).await, "create: the VM booted and answers")?;
        expect(
            vm_ok(
                &ip,
                "test \"$(id -u)\" = 1000 && test \"$E2E_SECRET\" = e2e-secret-value",
            )
            .await,
            "create: the command runs as uid 1000 with its env",
        )?;
        expect(
            vm_boots(&ip).await? == 1,
            "create: it wrote to its home disk",
        )?;
        let memory_max =
            std::fs::read_to_string(format!("/sys/fs/cgroup/machined/{ID}/memory.max"))
                .map_err(|e| format!("the VMM's cgroup: {e}"))?;
        expect(
            memory_max.trim() == ((256u64 + 160) << 20).to_string(),
            "create: the VMM's cgroup caps memory + 160 MiB",
        )?;
        let quota = std::fs::metadata(&home).map_err(|e| e.to_string())?.len();
        expect(quota == 1 << 30, "create: the home disk is disk_gb")?;

        let counter_at_sleep = vm_number(&ip, "counter").await?;
        let record = self
            .command("c_sleep", CommandKind::Sleep { machine: ID.into() })
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Sleeping, "sleep: sleeping")?;
        expect(
            snapshot.join("complete").exists(),
            "sleep: the snapshot is on disk",
        )?;
        expect(
            vm_sh(&ip, "true").await.is_none(),
            "sleep: nothing answers while asleep",
        )?;
        tokio::time::sleep(Duration::from_secs(4)).await;

        let record = self
            .command("c_wake", CommandKind::Wake { machine: ID.into() })
            .await?
            .ok_or("no record")?;
        println!("control plane: woke with {:?}", record.last_wake);
        expect(record.state == MachineState::Running, "wake: running")?;
        expect(
            record.last_wake == Some(WakeKind::Restored),
            "wake: restored from the snapshot",
        )?;
        let counter = vm_number(&ip, "counter").await?;
        expect(
            counter < counter_at_sleep + 4,
            "wake: nothing ran while asleep",
        )?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        expect(
            vm_number(&ip, "counter").await? > counter,
            "wake: the loop carries on",
        )?;
        expect(
            vm_boots(&ip).await? == 1,
            "wake: restored, not booted again",
        )?;
        expect(!snapshot.exists(), "wake: the restored snapshot is dropped")?;

        // A snapshot that can't be restored: the VM boots fresh on the same disks.
        // (What its guest hadn't written to them yet is lost, as when a computer loses power.)
        vm_sh(&ip, "sync").await;
        self.command("c_sleep2", CommandKind::Sleep { machine: ID.into() })
            .await?;
        for entry in std::fs::read_dir(&snapshot).map_err(|e| e.to_string())? {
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
            "broken snapshot: running",
        )?;
        expect(
            record.last_wake == Some(WakeKind::ColdBoot),
            "broken snapshot: cold-booted",
        )?;
        expect(vm_ready(&ip).await, "broken snapshot: the VM answers")?;
        expect(
            vm_boots(&ip).await? == 2,
            "broken snapshot: booted on the same home disk",
        )?;

        let record = self
            .command("c_stop", CommandKind::Stop { machine: ID.into() })
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Stopped, "stop: stopped")?;
        let record = self
            .command("c_delete", CommandKind::Delete { machine: ID.into() })
            .await?;
        expect(record.is_none(), "delete: no record")?;
        expect(!home.exists(), "delete: the home disk is erased")?;
        expect(!snapshot.exists(), "delete: no snapshot")?;

        self.network_vm(image).await?;
        self.spare_vm(image).await?;
        self.docker_vm_if_able().await?;
        self.out_of_memory_vm(image).await
    }

    /// A VM that runs on what others leave, as root (a CI job's): last in line for a CPU, and held
    /// to its rate on its disks, after a wake too. An ordinary VM does the same first. Both sleep
    /// with their memory full of files.
    async fn spare_vm(&mut self, image: &str) -> Result<(), String> {
        const PLAIN: &str = "m_e2evmplain0000000000000000";
        const SPARE: &str = "m_e2evmspare0000000000000000";
        const WRITE: &str = "dd if=/dev/zero of=\"$HOME/big\" bs=1M count=1000 conv=fsync \
            >/dev/null 2>&1 && echo E2E-YES";
        // 100 MiB a second for its 2 vCPUs, past the first 100.
        let slowest = Duration::from_secs(8);
        let ip = vm_ip(2);
        // The ordinary VM's best: a busy disk can slow one of its writes to a spare one's rate.
        let mut plain = Duration::MAX;
        for (id, spare) in [(PLAIN, false), (SPARE, true)] {
            let what = if spare { "spare" } else { "ordinary" };
            let mut spec = vm_spec(id, image, NetworkPolicy::None, Env::default());
            spec.size = Size {
                vcpus: 2,
                memory_mb: 1024,
                disk_gb: 4,
            };
            spec.root = spare;
            spec.spare = spare;
            let create = CommandKind::Create {
                spec: Box::new(spec),
            };
            let record = self
                .command(&format!("c_{what}"), create)
                .await?
                .ok_or("no record")?;
            expect(
                record.state == MachineState::Running,
                &format!("{what}: running"),
            )?;
            expect(vm_ready(&ip).await, &format!("{what}: it answers"))?;
            for round in ["after a boot", "after a wake"] {
                let begun = std::time::Instant::now();
                expect(
                    vm_ok(&ip, WRITE).await,
                    &format!("{what}, {round}: it writes"),
                )?;
                let took = begun.elapsed();
                println!("control plane: {what}, {round}: wrote 1000 MiB in {took:?}");
                if !spare {
                    plain = plain.min(took);
                } else {
                    expect(
                        took >= slowest && took > plain,
                        &format!("spare, {round}: its disks are held to their rate"),
                    )?;
                }
                if round == "after a wake" {
                    break;
                }
                self.command(
                    &format!("c_{what}_sleep"),
                    CommandKind::Sleep { machine: id.into() },
                )
                .await?;
                let record = self
                    .command(
                        &format!("c_{what}_wake"),
                        CommandKind::Wake { machine: id.into() },
                    )
                    .await?
                    .ok_or("no record")?;
                expect(
                    record.last_wake == Some(WakeKind::Restored),
                    &format!("{what}: woke from its snapshot"),
                )?;
            }
            if spare {
                let weight =
                    std::fs::read_to_string(format!("/sys/fs/cgroup/machined/{id}/cpu.weight"))
                        .map_err(|e| format!("the VMM's cgroup: {e}"))?;
                expect(weight.trim() == "20", "spare: last in line for a CPU")?;
                expect(
                    vm_ok(
                        &ip,
                        "test \"$(id -u)\" = 0 && mkdir -p /mnt/t && mount -t tmpfs none /mnt/t",
                    )
                    .await,
                    "root: it's root in its own guest, and may mount",
                )?;
            }
            self.command(
                &format!("c_{what}_delete"),
                CommandKind::Delete { machine: id.into() },
            )
            .await?;
        }
        Ok(())
    }

    /// Docker has its networks only on roll's own guest kernel.
    async fn docker_vm_if_able(&mut self) -> Result<(), String> {
        match std::env::var("E2E_OWN_KERNEL") {
            Ok(_) => self.docker_vm(DOCKER_IMAGE).await,
            Err(_) => Ok(()),
        }
    }

    /// A CI job with Docker: root in a spare VM whose image has `dockerd`. Two containers find each
    /// other by name on a network of their own, one stays behind when the job ends, and the VM
    /// ends with the job.
    async fn docker_vm(&mut self, image: &str) -> Result<(), String> {
        const JOB: &str = "m_e2evmjob000000000000000000";
        const STEPS: &str = "set -e; i=0; \
            until docker info >/dev/null 2>&1; do i=$((i+1)); test $i -lt 60; sleep 1; done; \
            tar -C / -c bin sbin lib etc usr/bin usr/lib | docker import - guest >/dev/null; \
            docker network create apart >/dev/null; \
            docker run -d --name web --network apart guest nc -lk -p 80 -e echo hello >/dev/null; \
            sleep 3; \
            test \"$(docker run --rm --network apart guest nc -w 20 web 80 </dev/null)\" = hello";
        let mut spec = vm_spec(JOB, image, NetworkPolicy::Public, Env::default());
        spec.size = Size {
            vcpus: 2,
            memory_mb: 2048,
            disk_gb: 8,
        };
        spec.root = true;
        spec.spare = true;
        // Without the exit's status in its record, a job that failed never ends.
        spec.command = vec![
            "/bin/sh".into(),
            "-c".into(),
            format!("({STEPS}) && exit 0; tail -n 40 /var/log/dockerd.log; sleep 1000"),
        ];
        let create = CommandKind::Create {
            spec: Box::new(spec),
        };
        let record = self
            .command("c_job_create", create)
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Running, "docker: running")?;
        let started = std::time::Instant::now();
        let state = loop {
            if started.elapsed() > Duration::from_secs(180) {
                return Err("docker: its job didn't end in 3 minutes".into());
            }
            if let HostMessage::Record { record, cause } = self.recv().await?
                && record.id == JOB
            {
                println!(
                    "control plane: docker: {:?} ({cause:?}) after {:?}",
                    record.state,
                    started.elapsed()
                );
                break record.state;
            }
        };
        expect(
            state == MachineState::Stopped,
            "docker: containers reach each other, and the VM ends with its job",
        )?;
        let delete = CommandKind::Delete {
            machine: JOB.into(),
        };
        self.command("c_job_delete", delete).await?;
        Ok(())
    }

    /// A VM whose work is over gives the host back what the work took: the memory its processes
    /// had and the file cache they left. Before and after a sleep.
    async fn idle_vm(&mut self, image: &str) -> Result<(), String> {
        const IDLE: &str = "m_e2evmidle00000000000000000";
        // Files read again and again (the kernel counts them as in use) and memory of its own.
        const WORK: &str = "cd \"$HOME\"; dd if=/dev/urandom of=big bs=1M count=1100 2>/dev/null; \
            cat big > /dev/null; cat big > /dev/null; cat big > /dev/null; \
            x=$(head -c 300000000 /dev/zero | tr '\\000' a); echo ${#x}; echo E2E-YES";
        let ip = vm_ip(2);
        let mut spec = vm_spec(IDLE, image, NetworkPolicy::None, Env::default());
        spec.size = Size {
            vcpus: 2,
            memory_mb: 2048,
            disk_gb: 4,
        };
        let record = self
            .command(
                "c_idle_create",
                CommandKind::Create {
                    spec: Box::new(spec),
                },
            )
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Running, "vm idle: running")?;
        expect(vm_ready(&ip).await, "vm idle: it answers")?;
        for round in ["after a boot", "after a wake"] {
            let begun = std::time::Instant::now();
            let done = vm_sh(&ip, WORK).await;
            println!(
                "control plane: vm idle {round}: worked for {} s: {done:?}",
                begun.elapsed().as_secs()
            );
            expect(
                done.is_some_and(|d| d.contains("E2E-YES")),
                "vm idle: it worked",
            )?;
            let started = std::time::Instant::now();
            let mut most = 0;
            loop {
                let HostMessage::Usage(u) = self.recv().await? else {
                    continue;
                };
                let Some(m) = u.machines.iter().find(|m| m.id == IDLE) else {
                    continue;
                };
                let held = m.memory_bytes >> 20;
                most = most.max(held);
                let secs = started.elapsed().as_secs();
                let stat =
                    std::fs::read_to_string(format!("/sys/fs/cgroup/machined/{IDLE}/memory.stat"))
                        .unwrap_or_default();
                let of = |name: &str| {
                    stat.lines()
                        .find_map(|l| l.strip_prefix(name)?.trim().parse::<u64>().ok())
                        .unwrap_or(0)
                        >> 20
                };
                println!(
                    "control plane: vm idle {round}: {secs:>4}s holds {held} MiB (its own {}, files {}, shared {}, kernel {})",
                    of("anon "),
                    of("file "),
                    of("shmem "),
                    of("kernel ")
                );
                if held < 400 && most > 1200 {
                    println!(
                        "control plane: vm idle {round}: gave back {} MiB in {secs} s",
                        most - held
                    );
                    break;
                }
                if secs > 480 {
                    let inside = vm_sh(&ip, "cat /proc/meminfo; cat /sys/kernel/debug/page_reporting/* ; grep -i balloon /proc/vmstat; uptime").await;
                    println!("{}", inside.unwrap_or_default());
                    return Err(format!("vm idle {round}: still holds {held} MiB of {most}"));
                }
            }
            if round == "after a boot" {
                self.command(
                    "c_idle_sleep",
                    CommandKind::Sleep {
                        machine: IDLE.into(),
                    },
                )
                .await?;
                let record = self
                    .command(
                        "c_idle_wake",
                        CommandKind::Wake {
                            machine: IDLE.into(),
                        },
                    )
                    .await?
                    .ok_or("no record")?;
                expect(
                    record.last_wake == Some(WakeKind::Restored),
                    "vm idle: woke from its snapshot",
                )?;
            }
        }
        self.command(
            "c_idle_delete",
            CommandKind::Delete {
                machine: IDLE.into(),
            },
        )
        .await?;
        Ok(())
    }

    /// A VM whose command allocates 1.2 GB with 256 MiB of memory (a piece at a time: the kernel
    /// refuses more than all it has at once): its guest swaps (zram, then
    /// the host's swap disk) and then its OOM killer ends the command, which the guest reports
    /// over vsock. The record says `oom`, naming the process.
    async fn out_of_memory_vm(&mut self, image: &str) -> Result<(), String> {
        const OOM: &str = "m_e2evmoom000000000000000000";
        let mut spec = vm_spec(OOM, image, NetworkPolicy::None, Env::default());
        spec.command = vec![
            "/bin/sh".into(),
            "-c".into(),
            "sleep 15; i=0; while [ $i -lt 60 ]; do i=$((i+1)); \
                eval \"x$i=\\$(head -c 20000000 /dev/zero | tr '\\\\000' a)\"; sleep 0.5; done; \
                sleep 1000"
                .into(),
        ];
        let record = self
            .command(
                "c_vmoom_create",
                CommandKind::Create {
                    spec: Box::new(spec),
                },
            )
            .await?
            .ok_or("no record")?;
        expect(record.state == MachineState::Running, "vm oom: running")?;
        let started = std::time::Instant::now();
        let (mut reported, mut swapped) = (false, 0u64);
        let (record, cause) = loop {
            if started.elapsed() > Duration::from_secs(300) {
                return Err("vm oom: the machine neither stopped nor survived in 5 minutes".into());
            }
            match self.recv().await? {
                HostMessage::Usage(u) => {
                    if let Some(m) = u.machines.iter().find(|m| m.id == OOM) {
                        println!(
                            "control plane: vm oom: {:>4}s memory {} MiB {:?}",
                            started.elapsed().as_secs(),
                            m.memory_bytes >> 20,
                            m.memory
                        );
                        if let Some(h) = &m.memory {
                            reported |= h.from_guest;
                            swapped = swapped.max(h.swap_bytes);
                        }
                    }
                }
                HostMessage::Record { record, cause } if record.id == OOM => {
                    println!(
                        "control plane: vm oom: record {:?} ({cause:?}) after {}s: {:?}",
                        record.state,
                        started.elapsed().as_secs(),
                        record.error
                    );
                    if record.state != MachineState::Running {
                        break (record, cause);
                    }
                }
                m => println!("control plane: vm oom: {m:?}"),
            }
        };
        expect(reported, "vm oom: the guest reported its memory over vsock")?;
        expect(
            swapped > 0,
            "vm oom: the guest swapped before its OOM killer acted",
        )?;
        expect(
            record.state == MachineState::Stopped && cause == Cause::Oom,
            "vm oom: stopped with the cause oom",
        )?;
        expect(
            record
                .error
                .as_ref()
                .is_some_and(|e| e.code == ErrorCode::OutOfMemory && e.message.contains("(pid ")),
            "vm oom: the error is out_of_memory and names the process",
        )?;
        let record = self
            .command(
                "c_vmoom_start",
                CommandKind::Start {
                    machine: OOM.into(),
                    env: None,
                    image: None,
                },
            )
            .await?
            .ok_or("no record")?;
        expect(
            record.state == MachineState::Running,
            "vm oom: it starts again",
        )?;
        self.command(
            "c_vmoom_delete",
            CommandKind::Delete {
                machine: OOM.into(),
            },
        )
        .await?;
        Ok(())
    }

    /// Three VMs with each egress policy, probed from inside through their shells.
    async fn network_vm(&mut self, image: &str) -> Result<(), String> {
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
            let spec = vm_spec(id, image, network.clone(), Env::default());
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
        // Slots are handed out lowest first, from 2: the first machine's was freed.
        let [public, none, allow] = [vm_ip(2), vm_ip(3), vm_ip(4)];
        for ip in [&public, &none, &allow] {
            expect(vm_ready(ip).await, &format!("network: {ip} answers"))?;
        }
        expect(
            vm_ok(&none, &format!("ip -4 addr | grep -q {none}/")).await,
            "network: slots give addresses",
        )?;

        expect(
            vm_ok(&public, "wget -q -T 10 -O /dev/null http://example.com").await,
            "public: reaches the internet (DNS too)",
        )?;
        expect(
            !vm_ok(&public, &format!("nc -z -w 3 {none} {SHELL_PORT}")).await,
            "public: can't reach another machine",
        )?;
        expect(
            !vm_ok(&public, "nc -z -w 3 10.200.0.1 15443").await,
            "public: can't reach the host",
        )?;
        expect(
            !vm_ok(&public, "nc -z -w 3 169.254.169.254 80").await,
            "public: can't reach metadata",
        )?;
        expect(
            !vm_ok(&public, "nc -z -w 3 172.17.0.1 53").await,
            "public: can't reach private ranges",
        )?;

        expect(
            !vm_ok(&none, "nc -z -w 3 1.1.1.1 443").await,
            "none: no egress",
        )?;

        expect(
            vm_ok(&allow, "wget -q -T 10 -O /dev/null https://example.com").await,
            "allow: HTTPS to an allowed name",
        )?;
        expect(
            !vm_ok(&allow, "wget -q -T 10 -O /dev/null https://www.iana.org").await,
            "allow: not to other names",
        )?;
        expect(
            !vm_ok(&allow, "wget -q -T 5 -O /dev/null http://example.com").await,
            "allow: HTTPS only",
        )?;

        for (i, (id, _)) in policies.iter().enumerate() {
            self.command(
                &format!("c_netdel{i}"),
                CommandKind::Delete {
                    machine: (*id).into(),
                },
            )
            .await?;
        }
        Ok(())
    }
}

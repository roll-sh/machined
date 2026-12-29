//! The wire shape is pinned by fixtures in `fixtures/`. Regenerate with
//! `MACHINED_FIXTURES=write cargo test -p machined-proto` after a deliberate change, and update
//! the control plane in the same change.

use super::*;

const IMAGE: &str =
    "ghcr.io/roll-sh/agent@sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
const NEW_IMAGE: &str =
    "ghcr.io/roll-sh/agent@sha256:60303ae22b998861bce3b28f33eec1be758a213c86c93c076dbe9f558c11c752";

fn spec() -> MachineSpec {
    MachineSpec {
        id: "m_0123456789abcdefghijklmnop".into(),
        image: IMAGE.into(),
        size: Size {
            vcpus: 2,
            memory_mb: 4096,
            disk_gb: 8,
        },
        tier: Tier::Shared,
        address: Some("10.64.0.7".into()),
        generation: 3,
        env: Env(BTreeMap::from([(
            "ROLL_AGENT_TOKEN".into(),
            "rlm_secret".into(),
        )])),
        command: vec![],
        home: "/home/roll".into(),
        metadata: BTreeMap::from([("roll_sandbox".into(), "sbx_1".into())]),
        network: NetworkPolicy::Public,
        own_users: None,
        root: false,
        spare: false,
    }
}

fn record() -> MachineRecord {
    MachineRecord {
        id: "m_0123456789abcdefghijklmnop".into(),
        seq: 7,
        state: MachineState::Sleeping,
        image: IMAGE.into(),
        size: Size {
            vcpus: 2,
            memory_mb: 4096,
            disk_gb: 8,
        },
        tier: Tier::Shared,
        last_wake: Some(WakeKind::Restored),
        disk_used_bytes: 1_048_576,
        error: None,
        last_cause: Some(Cause::Idle),
        generation: 3,
        updated_at: "2026-12-05T10:00:00Z".into(),
    }
}

fn facts() -> HostFacts {
    HostFacts {
        cpus: 32,
        memory_bytes: 256 << 30,
        disk_bytes: 1_000 << 30,
        arch: "x86_64".into(),
        kernel: "6.8.0".into(),
        runtime: RuntimeKind::Gvisor,
        tiers: vec![Tier::Shared, Tier::Vm],
        private_addr: Some("10.0.3.7".into()),
        move_port: Some(7443),
        move_cert_sha256: Some("ab".repeat(32)),
        replication: true,
        machined_version: "0.1.0".into(),
        disk_quota_enforced: true,
        role: HostRole::Machines,
        gateway: None,
        wireguard: None,
        warm_images: None,
        features: Features::default(),
    }
}

/// A gateway's facts: no machines, its addresses, and its pair's WireGuard end.
fn gateway_facts() -> HostFacts {
    HostFacts {
        cpus: 4,
        memory_bytes: 8 << 30,
        disk_bytes: 0,
        arch: "x86_64".into(),
        kernel: "6.8.0".into(),
        runtime: RuntimeKind::None,
        tiers: vec![],
        machined_version: "0.1.0".into(),
        disk_quota_enforced: false,
        private_addr: None,
        move_port: None,
        move_cert_sha256: None,
        replication: false,
        role: HostRole::Gateway,
        gateway: Some(GatewayFacts {
            site: "gra".into(),
            public_addr: "203.0.113.10".into(),
            vip: "10.0.255.1".into(),
            private_addr: "10.0.255.2".into(),
        }),
        wireguard: Some(WireguardFacts {
            public_key: "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=".into(),
            endpoint: Some("203.0.113.10:51820".into()),
        }),
        warm_images: None,
        features: Features::default(),
    }
}

fn check<T: Serialize + for<'de> Deserialize<'de> + PartialEq + fmt::Debug>(name: &str, value: T) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join(format!("{name}.json"));
    let json = serde_json::to_string_pretty(&value).unwrap() + "\n";
    if std::env::var("MACHINED_FIXTURES").as_deref() == Ok("write") {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &json).unwrap();
    }
    let stored = std::fs::read_to_string(&path).unwrap_or_else(|_| {
        panic!(
            "{} is missing; run with MACHINED_FIXTURES=write",
            path.display()
        )
    });
    assert_eq!(
        stored, json,
        "{name} changed shape; regenerate the fixtures deliberately"
    );
    assert_eq!(serde_json::from_str::<T>(&stored).unwrap(), value);
}

#[test]
fn the_wire_matches_the_fixtures() {
    check(
        "enroll_request",
        EnrollRequest {
            enroll_token: "me_once".into(),
            facts: facts(),
        },
    );
    check(
        "enroll_response",
        EnrollResponse {
            host_id: "h_1".into(),
            host_token: "mh_secret".into(),
        },
    );
    check(
        "hello",
        HostMessage::Hello(Hello {
            protocol: PROTOCOL_VERSION,
            host_id: "h_1".into(),
            incarnation: "5f0e3c8a9b7d4e21a6c3f08d2b9e7a14".into(),
            draining: false,
            facts: facts(),
            machines: vec![record()],
        }),
    );
    check(
        "record",
        HostMessage::Record {
            record: record(),
            cause: Cause::Command {
                command: "c_2".into(),
            },
        },
    );
    check(
        "record_memory_pressure",
        HostMessage::Record {
            record: record(),
            cause: Cause::MemoryPressure,
        },
    );
    check(
        "record_oom",
        HostMessage::Record {
            record: MachineRecord {
                state: MachineState::Stopped,
                error: Some(HostError {
                    code: ErrorCode::OutOfMemory,
                    message: "the machine ran out of memory".into(),
                }),
                last_cause: Some(Cause::Oom),
                ..record()
            },
            cause: Cause::Oom,
        },
    );
    check(
        "reply_ok",
        HostMessage::Reply(Reply {
            command: "c_1".into(),
            outcome: Outcome::Ok {
                record: Some(record()),
            },
            moved: None,
            fetched: None,
        }),
    );
    check(
        "reply_moved",
        HostMessage::Reply(Reply {
            command: "c_8".into(),
            outcome: Outcome::Ok {
                record: Some(MachineRecord {
                    state: MachineState::Moved,
                    ..record()
                }),
            },
            moved: Some(MoveReport {
                base: MoveBase::LeaveRunning,
                catch_up_rounds: 2,
                catch_up_bytes: 300 << 20,
                catch_up_ms: 4100,
                base_bytes: 900 << 20,
                gap_wait_ms: 2300,
                in_gap: true,
                pause_ms: 640,
                pause_bytes: 48 << 20,
                total_ms: 9800,
            }),
            fetched: None,
        }),
    );
    check(
        "reply_error",
        HostMessage::Reply(Reply {
            command: "c_2".into(),
            outcome: Outcome::Error {
                error: HostError {
                    code: ErrorCode::NoCapacity,
                    message: "4096 MB won't fit".into(),
                },
            },
            moved: None,
            fetched: None,
        }),
    );
    check(
        "usage",
        HostMessage::Usage(Usage {
            at: "2026-12-05T10:00:00Z".into(),
            host: HostUsage {
                memory_used_bytes: 100 << 30,
                memory_available_bytes: 150 << 30,
                cpu_load: 0.25,
                disk_free_bytes: 800 << 30,
                disk_total_bytes: Some(1800 << 30),
                cache: Some(CacheUsage {
                    bytes: 600 << 30,
                    chunks: 614_400,
                    fetched_bytes: 90 << 30,
                    hits: 1_200_000,
                    misses: 92_160,
                }),
                draining: false,
                cpu: Some(HostCpu {
                    interval_ms: 10_000,
                    cores: 48.0,
                    busy: 0.83,
                    wait: 0.31,
                    runnable: 52,
                }),
                swap: Some(HostSwap {
                    total_bytes: 62 << 30,
                    free_bytes: 60 << 30,
                    swappiness: 60,
                }),
            },
            machines: vec![MachineUsage {
                id: "m_0123456789abcdefghijklmnop".into(),
                memory_bytes: 900 << 20,
                cpu_ms: 1200,
                quiet: true,
                snapshot_seq: Some(42),
                dirty_bytes: 3 << 20,
                memory: Some(MemoryHealth {
                    oom_kills: 1,
                    swap_bytes: 64 << 20,
                    throttled: true,
                    thrashing: true,
                    killed: None,
                    from_guest: false,
                    split: Some(MemorySplit {
                        data_bytes: 700 << 20,
                        file_bytes: 190 << 20,
                        locked_bytes: 0,
                        swap_limit_bytes: 1 << 30,
                    }),
                }),
                disk_used_bytes: Some(9 << 30),
                cpu: Some(CpuHealth {
                    wait: 0.27,
                    throttled: 0.05,
                    starved: true,
                }),
            }],
            warm_images: None,
        }),
    );
    check(
        "command_create",
        ServerMessage::Command(Command {
            id: "c_1".into(),
            kind: CommandKind::Create {
                spec: Box::new(spec()),
            },
        }),
    );
    check(
        "command_create_vm",
        ServerMessage::Command(Command {
            id: "c_2".into(),
            kind: CommandKind::Create {
                spec: Box::new(MachineSpec {
                    tier: Tier::Vm,
                    ..spec()
                }),
            },
        }),
    );
    check(
        "command_create_own_users",
        ServerMessage::Command(Command {
            id: "c_3".into(),
            kind: CommandKind::Create {
                spec: Box::new(MachineSpec {
                    own_users: Some(10_001),
                    ..spec()
                }),
            },
        }),
    );
    check(
        "command_create_root",
        ServerMessage::Command(Command {
            id: "c_4".into(),
            kind: CommandKind::Create {
                spec: Box::new(MachineSpec {
                    tier: Tier::Vm,
                    root: true,
                    spare: true,
                    ..spec()
                }),
            },
        }),
    );
    let root = BlobAt {
        pack: "0f".repeat(16),
        offset: 268_435_400,
        len: 1840,
        id: "a1".repeat(32),
    };
    let snapshot = Snapshot {
        machine: "m_0123456789abcdefghijklmnop".into(),
        generation: 3,
        seq: 43,
        root: root.clone(),
        packs: vec!["0e".repeat(16), "0f".repeat(16)],
        new_packs: vec![PackObject {
            pack: "0f".repeat(16),
            bytes: 268_437_292,
            sha256: "cd".repeat(32),
        }],
        stored_bytes: 6 << 30,
        resting_seq: None,
    };
    check(
        "command_prepare",
        ServerMessage::Command(Command {
            id: "c_7".into(),
            kind: CommandKind::Prepare {
                spec: Box::new(MachineSpec {
                    generation: 4,
                    ..spec()
                }),
                from: None,
                incoming_move: Some(IncomingMove {
                    from_host: "h_1".into(),
                    token_sha256: "ef".repeat(32),
                }),
                arrive: Arrival::Incoming,
                run: false,
            },
        }),
    );
    check(
        "command_prepare_resting",
        ServerMessage::Command(Command {
            id: "c_9".into(),
            kind: CommandKind::Prepare {
                spec: Box::new(MachineSpec {
                    generation: 3,
                    ..spec()
                }),
                from: Some(SnapshotRef {
                    seq: 43,
                    root: root.clone(),
                    machine: None,
                }),
                incoming_move: None,
                arrive: Arrival::Sleeping,
                run: false,
            },
        }),
    );
    check(
        "command_prepare_run",
        ServerMessage::Command(Command {
            id: "c_11".into(),
            kind: CommandKind::Prepare {
                spec: Box::new(MachineSpec {
                    generation: 3,
                    ..spec()
                }),
                from: Some(SnapshotRef {
                    seq: 43,
                    root: root.clone(),
                    machine: None,
                }),
                incoming_move: None,
                arrive: Arrival::Sleeping,
                run: true,
            },
        }),
    );
    check(
        "command_prepare_copy",
        ServerMessage::Command(Command {
            id: "c_13".into(),
            kind: CommandKind::Prepare {
                spec: Box::new(spec()),
                from: Some(SnapshotRef {
                    seq: 43,
                    root: root.clone(),
                    machine: Some("m_abcdefghijklmnop0123456789".into()),
                }),
                incoming_move: None,
                arrive: Arrival::Stopped,
                run: true,
            },
        }),
    );
    check(
        "command_forget",
        ServerMessage::Command(Command {
            id: "c_12".into(),
            kind: CommandKind::Forget {
                machine: "m_0123456789abcdefghijklmnop".into(),
                seq: 43,
            },
        }),
    );
    check(
        "command_release",
        ServerMessage::Command(Command {
            id: "c_10".into(),
            kind: CommandKind::Release {
                machine: "m_0123456789abcdefghijklmnop".into(),
                seq: 44,
            },
        }),
    );
    check(
        "reply_fetched",
        HostMessage::Reply(Reply {
            command: "c_9".into(),
            outcome: Outcome::Ok {
                record: Some(MachineRecord {
                    state: MachineState::Sleeping,
                    ..record()
                }),
            },
            moved: None,
            fetched: Some(FetchReport {
                objects: 3,
                bytes: 96 << 10,
                stored_bytes: 6 << 30,
                first_chunks: 410,
                first_cached: 388,
                fetch_ms: 140,
                total_ms: 610,
                kept: false,
            }),
        }),
    );
    check(
        "reply_fetched_kept",
        HostMessage::Reply(Reply {
            command: "c_11".into(),
            outcome: Outcome::Ok {
                record: Some(MachineRecord {
                    state: MachineState::Running,
                    last_wake: Some(WakeKind::Restored),
                    ..record()
                }),
            },
            moved: None,
            fetched: Some(FetchReport {
                objects: 0,
                bytes: 0,
                stored_bytes: 6 << 30,
                first_chunks: 410,
                first_cached: 410,
                fetch_ms: 0,
                total_ms: 64,
                kept: true,
            }),
        }),
    );
    check(
        "command_send_to",
        ServerMessage::Command(Command {
            id: "c_8".into(),
            kind: CommandKind::SendTo {
                machine: "m_0123456789abcdefghijklmnop".into(),
                target: MoveTarget {
                    host_id: "h_2".into(),
                    addr: "10.0.3.8:7443".into(),
                    cert_sha256: "ab".repeat(32),
                    token: Secret("mv_once".into()),
                },
                deadline_secs: 600,
            },
        }),
    );
    check(
        "command_abort",
        ServerMessage::Command(Command {
            id: "c_9".into(),
            kind: CommandKind::Abort {
                machine: "m_0123456789abcdefghijklmnop".into(),
            },
        }),
    );
    check(
        "command_resize",
        ServerMessage::Command(Command {
            id: "c_10".into(),
            kind: CommandKind::Resize {
                machine: "m_0123456789abcdefghijklmnop".into(),
                memory_mb: 8192,
                disk_gb: None,
            },
        }),
    );
    check(
        "command_resize_disk",
        ServerMessage::Command(Command {
            id: "c_11".into(),
            kind: CommandKind::Resize {
                machine: "m_0123456789abcdefghijklmnop".into(),
                memory_mb: 8192,
                disk_gb: Some(64),
            },
        }),
    );
    check(
        "keys",
        ServerMessage::Keys {
            keys: vec![MachineKey {
                machine: "m_0123456789abcdefghijklmnop".into(),
                generation: 3,
                key: Secret("c2VjcmV0LWtleS1ieXRlcy0zMi1ieXRlcy1sb25nISE=".into()),
                chunks: ChunkKey {
                    domain: "acct_0123456789".into(),
                    key: Secret("YWNjb3VudC1jaHVuay1rZXktYnl0ZXMtMzItbG9uZyE=".into()),
                },
            }],
        },
    );
    check(
        "pack_upload",
        HostMessage::PackUpload {
            machine: "m_0123456789abcdefghijklmnop".into(),
            generation: 3,
            pack: snapshot.new_packs[0].clone(),
        },
    );
    check(
        "pack_url",
        ServerMessage::PackUrl {
            machine: "m_0123456789abcdefghijklmnop".into(),
            pack: "0f".repeat(16),
            url: Secret("https://r2.example/put?sig=z".into()),
        },
    );
    check(
        "pack_urls_request",
        HostMessage::PackUrls {
            machine: "m_0123456789abcdefghijklmnop".into(),
            packs: vec!["0e".repeat(16)],
        },
    );
    check(
        "pack_urls",
        ServerMessage::PackUrls {
            machine: "m_0123456789abcdefghijklmnop".into(),
            urls: vec![PackUrl {
                pack: "0e".repeat(16),
                url: Secret("https://r2.example/get?sig=w".into()),
            }],
            missing: vec!["0f".repeat(16)],
        },
    );
    check(
        "snapshot_stored",
        HostMessage::SnapshotStored(snapshot.clone()),
    );
    check(
        "snapshot_stored_resting",
        HostMessage::SnapshotStored(Snapshot {
            resting_seq: Some(17),
            seq: 44,
            ..snapshot.clone()
        }),
    );
    check(
        "snapshot_ack",
        ServerMessage::SnapshotAck(SnapshotAck {
            machine: "m_0123456789abcdefghijklmnop".into(),
            seq: 43,
            kept: true,
            gone: vec![],
            reason: None,
        }),
    );
    check(
        "snapshot_refused",
        ServerMessage::SnapshotAck(SnapshotAck {
            machine: "m_0123456789abcdefghijklmnop".into(),
            seq: 44,
            kept: false,
            gone: vec!["0e".repeat(16)],
            reason: Some("a pack it reads was deleted".into()),
        }),
    );
    check(
        "cache_limits",
        ServerMessage::CacheLimits {
            high_percent: 70,
            low_percent: 65,
        },
    );
    check(
        "leaving",
        HostMessage::Leaving {
            at: "2026-12-05T10:02:00Z".into(),
        },
    );
    check(
        "record_moved_in",
        HostMessage::Record {
            record: MachineRecord {
                state: MachineState::Running,
                generation: 4,
                last_cause: Some(Cause::MovedIn),
                ..record()
            },
            cause: Cause::MovedIn,
        },
    );
    check(
        "command_start",
        ServerMessage::Command(Command {
            id: "c_3".into(),
            kind: CommandKind::Start {
                machine: "m_0123456789abcdefghijklmnop".into(),
                env: None,
                image: None,
            },
        }),
    );
    check(
        "command_start_image",
        ServerMessage::Command(Command {
            id: "c_5".into(),
            kind: CommandKind::Start {
                machine: "m_0123456789abcdefghijklmnop".into(),
                env: None,
                image: Some(NEW_IMAGE.into()),
            },
        }),
    );
    check(
        "facts_features",
        HostFacts {
            machined_version: "718e771a40a4".into(),
            features: Features::all(),
            ..facts()
        },
    );
    check(
        "update",
        ServerMessage::Update(Update {
            id: "u_1".into(),
            url: Secret("https://bucket.example/installer/machined-718e771a40a4-x86_64.tar.gz?X-Amz-Signature=…".into()),
            sha256: "5e".repeat(32),
            version: "718e771a40a4".into(),
        }),
    );
    check(
        "update_failed",
        HostMessage::UpdateFailed {
            id: "u_1".into(),
            error: "the bundle's SHA-256 is 00…, not 5e…".into(),
        },
    );
    check(
        "command_wake",
        ServerMessage::Command(Command {
            id: "c_4".into(),
            kind: CommandKind::Wake {
                machine: "m_0123456789abcdefghijklmnop".into(),
            },
        }),
    );
    check("drain", ServerMessage::Drain { drain: true });
    check(
        "enroll_request_gateway",
        EnrollRequest {
            enroll_token: "me_once".into(),
            facts: gateway_facts(),
        },
    );
    check(
        "facts_aws_host",
        HostFacts {
            private_addr: Some("10.63.0.5".into()),
            wireguard: Some(WireguardFacts {
                public_key: "HIgo9xNzJMWLKASShiTqIybxZ0U3wGLiUeJ1PKf8ykw=".into(),
                endpoint: None,
            }),
            ..facts()
        },
    );
    check(
        "facts_warm",
        HostFacts {
            warm_images: Some(vec![image_digest(IMAGE).unwrap().into()]),
            ..facts()
        },
    );
    check(
        "warm",
        ServerMessage::Warm {
            images: vec![IMAGE.into()],
            vm_images: vec![IMAGE.into()],
        },
    );
    check(
        "routes_full",
        ServerMessage::Routes(RouteUpdate {
            id: "r_1".into(),
            full: true,
            routes: vec![
                GatewayRoute {
                    machine: "m_0123456789abcdefghijklmnop".into(),
                    address: "10.64.0.7".into(),
                    generation: 3,
                    via: Some("10.0.3.7".into()),
                    forwards: vec![PortForward {
                        protocol: Protocol::Tcp,
                        public_port: 20007,
                        port: 8080,
                    }],
                },
                GatewayRoute {
                    machine: "m_1123456789abcdefghijklmnop".into(),
                    address: "10.64.0.8".into(),
                    generation: 1,
                    via: Some("10.63.0.5".into()),
                    forwards: vec![],
                },
            ],
        }),
    );
    check(
        "routes_delta",
        ServerMessage::Routes(RouteUpdate {
            id: "r_2".into(),
            full: false,
            routes: vec![
                GatewayRoute {
                    machine: "m_0123456789abcdefghijklmnop".into(),
                    address: "10.64.0.7".into(),
                    generation: 4,
                    via: Some("10.0.3.8".into()),
                    forwards: vec![],
                },
                GatewayRoute {
                    machine: "m_1123456789abcdefghijklmnop".into(),
                    address: "10.64.0.8".into(),
                    generation: 2,
                    via: None,
                    forwards: vec![],
                },
            ],
        }),
    );
    check(
        "routes_applied",
        HostMessage::RoutesApplied(RoutesApplied {
            id: "r_2".into(),
            routes: vec![
                RouteAck {
                    machine: "m_0123456789abcdefghijklmnop".into(),
                    generation: 4,
                    error: None,
                },
                RouteAck {
                    machine: "m_1123456789abcdefghijklmnop".into(),
                    generation: 2,
                    error: Some("ip route: Nexthop has invalid gateway".into()),
                },
            ],
        }),
    );
    check(
        "peers",
        ServerMessage::Peers {
            peers: vec![WireguardPeer {
                name: "h_aws_1".into(),
                public_key: "HIgo9xNzJMWLKASShiTqIybxZ0U3wGLiUeJ1PKf8ykw=".into(),
                endpoint: None,
                allowed_ips: vec!["10.63.0.5/32".into()],
            }],
        },
    );
    check(
        "peers_host",
        ServerMessage::Peers {
            peers: vec![WireguardPeer {
                name: "gra".into(),
                public_key: "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=".into(),
                endpoint: Some("203.0.113.10:51820".into()),
                allowed_ips: vec!["0.0.0.0/0".into()],
            }],
        },
    );
    check(
        "network_allow",
        NetworkPolicy::Allow {
            domains: vec!["api.anthropic.com".into(), "*.github.com".into()],
        },
    );
}

#[test]
fn older_peers_parse_with_defaults() {
    // A spec and facts from before tiers, and a record from before `last_cause`.
    let mut v = serde_json::to_value(spec()).unwrap();
    v.as_object_mut().unwrap().remove("tier");
    assert_eq!(
        serde_json::from_value::<MachineSpec>(v).unwrap().tier,
        Tier::Shared
    );
    let mut v = serde_json::to_value(facts()).unwrap();
    v.as_object_mut().unwrap().remove("tiers");
    assert_eq!(
        serde_json::from_value::<HostFacts>(v).unwrap().tiers,
        vec![Tier::Shared]
    );
    let mut v = serde_json::to_value(record()).unwrap();
    v.as_object_mut().unwrap().remove("tier");
    v.as_object_mut().unwrap().remove("last_cause");
    let r = serde_json::from_value::<MachineRecord>(v).unwrap();
    assert_eq!((r.tier, r.last_cause), (Tier::Shared, None));
    // From before moves: no address, generation 0, no replication.
    let mut v = serde_json::to_value(spec()).unwrap();
    for k in ["address", "generation"] {
        v.as_object_mut().unwrap().remove(k);
    }
    let s = serde_json::from_value::<MachineSpec>(v).unwrap();
    assert_eq!((s.address, s.generation), (None, 0));
    let mut v = serde_json::to_value(facts()).unwrap();
    for k in ["private_addr", "move_cert_sha256", "replication"] {
        v.as_object_mut().unwrap().remove(k);
    }
    let f = serde_json::from_value::<HostFacts>(v).unwrap();
    assert_eq!((f.private_addr, f.replication), (None, false));
    // From before gateways: a host that runs machines, with no WireGuard.
    let f = serde_json::from_value::<HostFacts>(serde_json::to_value(facts()).unwrap()).unwrap();
    assert_eq!(
        (f.role, f.gateway, f.wireguard),
        (HostRole::Machines, None, None)
    );
    let json = serde_json::to_string(&facts()).unwrap();
    assert!(
        !json.contains("role") && !json.contains("wireguard"),
        "a machines host's facts are as before: {json}"
    );
}

#[test]
fn warm_images_pass_between_old_and_new_peers() {
    // An older host's facts and usage say nothing: it doesn't take `warm`.
    let old: HostFacts = serde_json::from_str(include_str!("../fixtures/hello.json"))
        .map(|h: HostMessage| match h {
            HostMessage::Hello(h) => h.facts,
            _ => unreachable!(),
        })
        .unwrap();
    assert_eq!(old.warm_images, None);
    let usage: HostMessage = serde_json::from_str(include_str!("../fixtures/usage.json")).unwrap();
    let HostMessage::Usage(usage) = usage else {
        unreachable!()
    };
    assert_eq!(usage.warm_images, None);
    // A host that doesn't keep images warm sends facts exactly as before.
    let json = serde_json::to_string(&facts()).unwrap();
    assert!(!json.contains("warm_images"), "{json}");
    // An older control plane reads a newer host's facts and usage: the field is one it
    // ignores, as serde ignores every field it doesn't know.
    let mut v = serde_json::to_value(HostFacts {
        warm_images: Some(vec![image_digest(IMAGE).unwrap().into()]),
        ..facts()
    })
    .unwrap();
    v.as_object_mut()
        .unwrap()
        .insert("a_field_from_the_future".into(), serde_json::json!([1, 2]));
    let f: HostFacts = serde_json::from_value(v).unwrap();
    assert_eq!(f.warm_images.as_deref().map(<[String]>::len), Some(1));
    // An older host reads `warm` as a message it doesn't know: it ignores it (the link stays
    // up), which is why it's only sent to hosts that say they take it.
    let warm = serde_json::to_string(&ServerMessage::Warm {
        images: vec![IMAGE.into()],
        vm_images: vec![],
    })
    .unwrap();
    assert!(warm.contains(r#""type":"warm""#), "{warm}");
}

#[test]
fn image_changes_and_updates_pass_between_old_and_new_peers() {
    // An older host's facts say no features: it's never sent `update` or a start with an image.
    let old: HostFacts = serde_json::from_str(include_str!("../fixtures/facts_warm.json")).unwrap();
    assert!(old.features.is_empty());
    let json = serde_json::to_string(&facts()).unwrap();
    assert!(!json.contains("features"), "{json}");
    // An older host reads a start with an image as a start (serde ignores the field it doesn't
    // know): why it's only sent to hosts that say they take it.
    let start = serde_json::to_value(ServerMessage::Command(Command {
        id: "c_5".into(),
        kind: CommandKind::Start {
            machine: "m_1".into(),
            env: None,
            image: Some(NEW_IMAGE.into()),
        },
    }))
    .unwrap();
    assert_eq!(start["image"], NEW_IMAGE);
    // A start from an older control plane has no image.
    let start: Command =
        serde_json::from_str(r#"{"id":"c_1","op":"start","machine":"m_1"}"#).unwrap();
    assert!(matches!(start.kind, CommandKind::Start { image: None, .. }));
    // `update` and `update_failed` are new message types: an older peer logs and ignores them.
    let update = include_str!("../fixtures/update.json");
    assert!(update.contains(r#""type": "update""#), "{update}");
    // The presigned URL never shows in a log.
    let u: ServerMessage = serde_json::from_str(update).unwrap();
    assert!(!format!("{u:?}").contains("X-Amz"));
}

#[test]
fn versions_match_by_revision_prefix() {
    assert!(same_version(
        "718e771",
        "718e771a40a43d70cf6abc2a1950756109a3185f"
    ));
    assert!(same_version("718e771a40a4", "718e771"));
    assert!(same_version("0.1.0", "0.1.0"));
    assert!(!same_version("718e771", "718e772"));
    // Too short to name a revision: only equal counts.
    assert!(!same_version("718e", "718e771"));
    assert!(!same_version("0.1.0", "718e771"));
}

#[test]
fn only_a_pinned_image_has_a_digest() {
    assert_eq!(
        image_digest(IMAGE),
        Some("sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08")
    );
    for bad in [
        "ghcr.io/roll-sh/agent:latest",
        "@sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
        "agent@sha256:9F86D081884C7D659A2FEAA0C55AD015A3BF4F1B2B0B822CD15D6C15B0F00A08",
        "agent@sha256:9f86",
        "agent@sha512:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    ] {
        assert_eq!(image_digest(bad), None, "{bad}");
    }
}

#[test]
fn a_handover_counts_only_routes_taken_at_its_generation_or_newer() {
    let applied = RoutesApplied {
        id: "r_1".into(),
        routes: vec![
            RouteAck {
                machine: "m_a".into(),
                generation: 5,
                error: None,
            },
            RouteAck {
                machine: "m_b".into(),
                generation: 2,
                error: Some("refused".into()),
            },
        ],
    };
    assert!(applied.took("m_a", 4) && applied.took("m_a", 5));
    assert!(!applied.took("m_a", 6));
    assert!(!applied.took("m_b", 2), "an error isn't taken");
    assert!(!applied.took("m_c", 1));
}

#[test]
fn debug_never_prints_secrets() {
    let printed = format!(
        "{:?} {:?} {:?}",
        spec(),
        EnrollRequest {
            enroll_token: "me_once".into(),
            facts: facts()
        },
        EnrollResponse {
            host_id: "h_1".into(),
            host_token: "mh_secret".into()
        }
    );
    let printed = format!(
        "{printed} {:?} {:?} {:?}",
        MachineKey {
            machine: "m_1".into(),
            generation: 1,
            key: Secret("disk_key_secret".into()),
            chunks: ChunkKey {
                domain: "acct_1".into(),
                key: Secret("chunk_key_secret".into()),
            },
        },
        MoveTarget {
            host_id: "h_2".into(),
            addr: "10.0.3.8:7443".into(),
            cert_sha256: "ab".into(),
            token: Secret("mv_secret".into()),
        },
        PackUrl {
            pack: "0e".repeat(16),
            url: Secret("https://r2.example/?sig=url_secret".into()),
        },
    );
    for secret in [
        "rlm_secret",
        "me_once",
        "mh_secret",
        "disk_key_secret",
        "chunk_key_secret",
        "mv_secret",
        "url_secret",
    ] {
        assert!(
            !printed.contains(secret),
            "{secret} leaked into Debug: {printed}"
        );
    }
    assert!(printed.contains("ROLL_AGENT_TOKEN"));
}

#[test]
fn a_spec_address_must_be_a_fleet_machine_address() {
    let with = |address: &str| {
        MachineSpec {
            address: Some(address.into()),
            ..spec()
        }
        .validate()
    };
    assert!(with("10.64.0.7").is_ok());
    assert!(with("10.127.255.254").is_ok());
    for bad in [
        "10.64.0.0",
        "10.64.0.1",
        "10.127.255.255",
        "10.128.0.2",
        "10.200.0.2",
        "192.168.1.2",
        "10.64.0.7/32",
        "fd00::7",
        "",
    ] {
        assert!(with(bad).is_err(), "{bad} was accepted");
    }
    assert!(
        MachineSpec {
            address: None,
            ..spec()
        }
        .validate()
        .is_ok()
    );
}

#[test]
fn an_image_switches_only_to_an_ordinary_user() {
    let with = |own_users| {
        MachineSpec {
            own_users,
            ..spec()
        }
        .validate()
    };
    for ok in [None, Some(1000), Some(10_001), Some(60_000)] {
        assert!(with(ok).is_ok(), "{ok:?} was refused");
    }
    for bad in [0, 1, 999, 60_001, 65_534, u32::MAX] {
        assert!(with(Some(bad)).is_err(), "{bad} was accepted");
    }
}

#[test]
fn only_a_vm_runs_on_what_others_leave() {
    let with = |tier| {
        MachineSpec {
            spare: true,
            tier,
            ..spec()
        }
        .validate()
    };
    assert!(with(Tier::Vm).is_ok());
    assert!(with(Tier::Shared).is_err());
}

#[test]
fn only_a_vms_process_is_root() {
    let with = |tier, own_users| {
        MachineSpec {
            root: true,
            tier,
            own_users,
            ..spec()
        }
        .validate()
    };
    assert!(with(Tier::Vm, None).is_ok());
    assert!(with(Tier::Shared, None).is_err());
    assert!(with(Tier::Vm, Some(1000)).is_err());
}

#[test]
fn a_vms_disks_count_its_swap() {
    let size = Size {
        vcpus: 2,
        memory_mb: 4096,
        disk_gb: 10,
    };
    assert_eq!(size.disk_bytes(Tier::Shared), 10 << 30);
    assert_eq!(size.disk_bytes(Tier::Vm), 14 << 30);
}

#[test]
fn a_vm_counts_for_what_it_holds_plus_a_margin_between_its_floor_and_its_size() {
    let r = 8u64 << 30;
    assert_eq!(vm_counted_bytes(r, None, false), r, "no report yet: whole");
    assert_eq!(
        vm_counted_bytes(r, Some(1 << 30), true),
        r,
        "reserved: whole"
    );
    assert_eq!(
        vm_counted_bytes(r, Some(1 << 30), false),
        r / 2,
        "never under its floor"
    );
    let holds = 5u64 << 30;
    assert_eq!(
        vm_counted_bytes(r, Some(holds), false),
        (holds as f64 + 0.15 * r as f64) as u64
    );
    assert_eq!(
        vm_counted_bytes(r, Some(r), false),
        r,
        "never over its size"
    );
}

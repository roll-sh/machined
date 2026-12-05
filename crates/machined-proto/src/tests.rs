//! The wire shape is pinned by fixtures in `fixtures/`. Regenerate with
//! `MACHINED_FIXTURES=write cargo test -p machined-proto` after a deliberate change, and update
//! the control plane in the same change.

use super::*;

const IMAGE: &str =
    "ghcr.io/roll-sh/agent@sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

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
        env: Env(BTreeMap::from([(
            "ROLL_AGENT_TOKEN".into(),
            "rlm_secret".into(),
        )])),
        command: vec![],
        home: "/home/roll".into(),
        metadata: BTreeMap::from([("roll_sandbox".into(), "sbx_1".into())]),
        network: NetworkPolicy::Public,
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
        machined_version: "0.1.0".into(),
        disk_quota_enforced: true,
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
        "reply_ok",
        HostMessage::Reply(Reply {
            command: "c_1".into(),
            outcome: Outcome::Ok {
                record: Some(record()),
            },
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
                draining: false,
            },
            machines: vec![MachineUsage {
                id: "m_0123456789abcdefghijklmnop".into(),
                memory_bytes: 900 << 20,
                cpu_ms: 1200,
            }],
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
        "command_start",
        ServerMessage::Command(Command {
            id: "c_3".into(),
            kind: CommandKind::Start {
                machine: "m_0123456789abcdefghijklmnop".into(),
                env: None,
            },
        }),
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
    for secret in ["rlm_secret", "me_once", "mh_secret"] {
        assert!(
            !printed.contains(secret),
            "{secret} leaked into Debug: {printed}"
        );
    }
    assert!(printed.contains("ROLL_AGENT_TOKEN"));
}

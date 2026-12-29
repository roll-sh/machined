//! Keys, generations, snapshots and moves between two machined hosts in one process: the fake
//! runtime, lazy volumes served nowhere, and the real move listener (TLS on 127.0.0.1).

mod common;

use std::time::Duration;

use common::*;
use machined::runtime::fake::Op;
use machined_proto::{
    Cause, CommandKind, ErrorCode, HostMessage, IncomingMove, MachineState, MoveBase, MoveTarget,
    Outcome, Secret, ServerMessage, Tier,
};
use sha2::{Digest, Sha256};

const ADDR: &str = "10.64.0.9";
const TOKEN: &str = "mv_one_use_token";

fn moving_spec(id: &str, tier: Tier, generation: u64) -> machined_proto::MachineSpec {
    machined_proto::MachineSpec {
        tier,
        own_users: None,
        root: false,
        spare: false,
        address: Some(ADDR.into()),
        generation,
        ..spec(id)
    }
}

fn error_code(reply: &machined_proto::Reply) -> ErrorCode {
    match &reply.outcome {
        Outcome::Error { error } => error.code,
        o => panic!("expected an error, got {o:?}"),
    }
}

/// A host with lazy volumes, started and linked, past `hello`; its facts' move target.
async fn replicating(cp: &mut ControlPlane) -> (Host, Link, String, String) {
    let mut host = Host::replicating(cp);
    host.start();
    let mut link = cp.next_link().await;
    let hello = link.hello_full().await;
    assert!(hello.facts.replication);
    let addr = format!(
        "{}:{}",
        hello.facts.private_addr.unwrap(),
        hello.facts.move_port.unwrap()
    );
    (host, link, addr, hello.facts.move_cert_sha256.unwrap())
}

fn prepare(id: &str, tier: Tier, generation: u64) -> CommandKind {
    CommandKind::Prepare {
        spec: Box::new(moving_spec(id, tier, generation)),
        from: None,
        incoming_move: Some(IncomingMove {
            from_host: "h_a".into(),
            token_sha256: hex::encode(Sha256::digest(TOKEN.as_bytes())),
        }),
        arrive: Default::default(),
        run: false,
    }
}

fn send_to(id: &str, addr: &str, cert: &str, token: &str) -> CommandKind {
    CommandKind::SendTo {
        machine: id.into(),
        target: MoveTarget {
            host_id: "h_b".into(),
            addr: addr.into(),
            cert_sha256: cert.into(),
            token: Secret(token.into()),
        },
        deadline_secs: 5,
    }
}

/// The target's records until one moved in.
async fn moved_in(link: &mut Link) -> machined_proto::MachineRecord {
    loop {
        match link.recv().await {
            HostMessage::Record {
                record,
                cause: Cause::MovedIn,
            } => return record,
            HostMessage::Record { .. } => {}
            m => panic!("expected the moved-in record, got {m:?}"),
        }
    }
}

#[tokio::test]
async fn disks_need_their_key_and_older_generations_are_refused() {
    let mut cp = ControlPlane::start().await;
    let (host, mut link, _, _) = replicating(&mut cp).await;
    let id = "m_keyed";
    let create = |generation| CommandKind::Create {
        spec: Box::new(moving_spec(id, Tier::Shared, generation)),
    };

    let reply = link.run("c_1", create(1)).await;
    assert_eq!(error_code(&reply), ErrorCode::NoKey);

    link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let reply = link.run("c_2", create(1)).await;
    let record = ok_record(&reply);
    assert_eq!(
        (record.state, record.generation),
        (MachineState::Running, 1)
    );
    assert!(host.disks().mounted(id));

    // A placement older than the one held.
    let reply = link.run("c_3", create(0)).await;
    assert_eq!(error_code(&reply), ErrorCode::InvalidState);
    // A key for an older generation doesn't replace the one held.
    link.send(ServerMessage::Keys {
        keys: vec![key(id, 0)],
    });
    let reply = link
        .run("c_4", CommandKind::Stop { machine: id.into() })
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Stopped);
    let reply = link
        .run(
            "c_5",
            CommandKind::Start {
                machine: id.into(),
                env: None,
                image: None,
            },
        )
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Running);
}

/// Creates `id` on `a` and prepares it on `b` at the next generation.
async fn placed(a: &mut Link, b: &mut Link, id: &str, tier: Tier) -> machined_proto::MachineRecord {
    a.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    b.send(ServerMessage::Keys {
        keys: vec![key(id, 2)],
    });
    let reply = a
        .run(
            "c_create",
            CommandKind::Create {
                spec: Box::new(moving_spec(id, tier, 1)),
            },
        )
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Running);
    let reply = b.run("c_prepare", prepare(id, tier, 2)).await;
    let record = ok_record(&reply).clone();
    assert_eq!(
        (record.state, record.generation),
        (MachineState::Incoming, 2)
    );
    record
}

#[tokio::test]
async fn a_running_shared_machine_moves_with_its_memory_and_disk() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link, _, _) = replicating(&mut cp).await;
    let (b, mut b_link, addr, cert) = replicating(&mut cp).await;
    let id = "m_moves";
    placed(&mut a_link, &mut b_link, id, Tier::Shared).await;

    a.disks().write(id, "home/notes.txt", b"written on a").await;
    a.runtime
        .dirty(id, 12_345, b"memory written before the move");

    let reply = a_link.run("c_send", send_to(id, &addr, &cert, TOKEN)).await;
    let report = reply.moved.clone().expect("a move report");
    assert_eq!(ok_record(&reply).state, MachineState::Moved, "{reply:?}");
    assert_eq!(report.base, MoveBase::LeaveRunning);
    assert!(report.in_gap, "an idle machine has a gap");
    assert!(report.catch_up_rounds >= 1 && report.catch_up_bytes > 0);
    assert!(report.base_bytes > 0);
    assert!(
        report.pause_bytes < report.base_bytes,
        "the pause sends what changed, not the base again: {report:?}"
    );

    let record = moved_in(&mut b_link).await;
    assert_eq!(
        (record.state, record.generation),
        (MachineState::Running, 2)
    );
    assert!(!a.runtime.running(id), "never running in two places");
    assert!(b.runtime.running(id));
    assert_eq!(b.runtime.memory(id), a.runtime.memory(id));
    assert_eq!(
        b.disks().read(id, "home/notes.txt").await.as_deref(),
        Some(&b"written on a"[..])
    );
    assert!(b.disks().mounted(id));

    // The token was one use.
    let reply = a_link
        .run("c_again", send_to(id, &addr, &cert, TOKEN))
        .await;
    assert_eq!(
        error_code(&reply),
        ErrorCode::InvalidState,
        "a moved machine doesn't move"
    );

    // Once the target holds it, the source forgets it.
    let reply = a_link
        .run("c_delete", CommandKind::Delete { machine: id.into() })
        .await;
    assert!(matches!(reply.outcome, Outcome::Ok { record: None }));
    assert!(a.disks().snapshot_names(id).await.is_empty());
}

#[tokio::test]
async fn a_vm_migrates_live_with_its_last_disk_increment_in_the_pause() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link, _, _) = replicating(&mut cp).await;
    let (b, mut b_link, addr, cert) = replicating(&mut cp).await;
    let id = "m_vm_moves";
    placed(&mut a_link, &mut b_link, id, Tier::Vm).await;
    a.disks().write(id, "home.ext4", b"vm disk").await;
    a.runtime.dirty(id, 4 << 10, b"guest memory");

    let reply = a_link.run("c_send", send_to(id, &addr, &cert, TOKEN)).await;
    let report = reply.moved.clone().expect("a move report");
    assert_eq!(ok_record(&reply).state, MachineState::Moved, "{reply:?}");
    assert_eq!(report.base, MoveBase::Live);
    assert!(
        report.pause_bytes > 0 && report.pause_bytes < report.base_bytes,
        "{report:?}"
    );

    let record = moved_in(&mut b_link).await;
    assert_eq!(record.state, MachineState::Running);
    assert!(!a.runtime.running(id) && b.runtime.running(id));
    assert_eq!(b.runtime.memory(id), a.runtime.memory(id));
    assert_eq!(
        b.disks().read(id, "home.ext4").await.as_deref(),
        Some(&b"vm disk"[..])
    );
}

#[tokio::test]
async fn a_failed_move_resumes_the_source_and_abort_discards_the_target() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link, _, _) = replicating(&mut cp).await;
    let (b, mut b_link, addr, cert) = replicating(&mut cp).await;
    let id = "m_fails";
    placed(&mut a_link, &mut b_link, id, Tier::Shared).await;

    // Not the announced token: refused before anything moves.
    let reply = a_link
        .run("c_wrong", send_to(id, &addr, &cert, "mv_guessed"))
        .await;
    assert_eq!(error_code(&reply), ErrorCode::MoveFailed);
    assert!(a.runtime.running(id));

    // The target's disk fails partway: the machine keeps running on the source.
    b.disks().fail_next_open();
    let reply = a_link.run("c_send", send_to(id, &addr, &cert, TOKEN)).await;
    assert_eq!(error_code(&reply), ErrorCode::MoveFailed, "{reply:?}");
    assert!(
        reply.moved.is_some(),
        "a failed move reports its phases too"
    );
    assert!(a.runtime.running(id));
    assert!(!b.runtime.running(id));

    let reply = b_link
        .run("c_abort", CommandKind::Abort { machine: id.into() })
        .await;
    assert!(matches!(reply.outcome, Outcome::Ok { record: None }));
    assert!(!b.disks().mounted(id) && b.disks().snapshot_names(id).await.is_empty());
    // Abort on the source, whose machine never left: nothing to do.
    let reply = a_link
        .run("c_abort_a", CommandKind::Abort { machine: id.into() })
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Running);
}

#[tokio::test]
async fn an_aborted_move_runs_the_machine_on_its_source_again() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link, _, _) = replicating(&mut cp).await;
    let (_b, mut b_link, addr, cert) = replicating(&mut cp).await;
    let id = "m_back";
    placed(&mut a_link, &mut b_link, id, Tier::Shared).await;
    let reply = a_link.run("c_send", send_to(id, &addr, &cert, TOKEN)).await;
    assert_eq!(ok_record(&reply).state, MachineState::Moved);
    let before = a.runtime.memory(id);

    // The control plane changed its mind before the handover.
    let reply = a_link
        .run("c_abort", CommandKind::Abort { machine: id.into() })
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Running);
    assert!(a.runtime.running(id));
    assert_eq!(
        a.runtime.memory(id),
        before,
        "resumed from the cut-over's image"
    );
}

#[tokio::test]
async fn a_restarted_machined_short_of_memory_sleeps_no_machine_before_its_disk_is_served() {
    let mut cp = ControlPlane::start().await;
    let (mut host, mut link, _, _) = replicating(&mut cp).await;
    for id in ["m_big", "m_small"] {
        link.send(ServerMessage::Keys {
            keys: vec![key(id, 1)],
        });
        let reply = link.run(&format!("c_{id}"), create(id)).await;
        assert_eq!(ok_record(&reply).state, MachineState::Running);
    }
    host.kill().await;
    link.close();

    // It starts again on a host short of memory: it looks for a machine to sleep at once, and
    // no disk is served before its key comes.
    host.unserve();
    host.config.usage_interval = Duration::from_millis(50);
    host.runtime.set_memory("m_big", 10 << 30);
    host.runtime.set_memory("m_small", 11 << 29);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(host.runtime.calls(Op::Checkpoint), 0);
    let sleep = CommandKind::Sleep {
        machine: "m_big".into(),
    };
    match link.run("c_sleep", sleep).await.outcome {
        Outcome::Error { error } => assert_eq!(error.code, ErrorCode::NoKey),
        o => panic!("slept a machine whose disk isn't served: {o:?}"),
    }

    // One disk served: that machine can sleep, though the other uses more.
    link.send(ServerMessage::Keys {
        keys: vec![key("m_small", 1)],
    });
    let (slept, cause) = link.record().await;
    assert_eq!(cause, Cause::MemoryPressure);
    assert_eq!(slept.id, "m_small");
    assert_eq!(slept.state, MachineState::Sleeping);
    assert!(host.runtime.running("m_big"));
}

#[tokio::test]
async fn a_restarted_source_forwards_a_moved_machine_to_its_target_until_its_copy_goes() {
    use machined::runtime::fake::Route;
    let mut cp = ControlPlane::start().await;
    let (mut a, mut a_link, _, _) = replicating(&mut cp).await;
    let (_b, mut b_link, addr, cert) = replicating(&mut cp).await;
    let target = std::net::Ipv4Addr::LOCALHOST;
    let id = "m_forwarded";
    let other = "m_stays";
    placed(&mut a_link, &mut b_link, id, Tier::Shared).await;
    a_link.send(ServerMessage::Keys {
        keys: vec![key(other, 1)],
    });
    let reply = a_link.run("c_other", create(other)).await;
    assert_eq!(ok_record(&reply).state, MachineState::Running);
    let reply = a_link.run("c_send", send_to(id, &addr, &cert, TOKEN)).await;
    assert_eq!(ok_record(&reply).state, MachineState::Moved);
    assert_eq!(a.runtime.route(id), Some(Route::Via(target)));

    // machined restarts before the fleet's routes switch: the address still goes to the
    // target, never back to this host, where nothing runs it. The others route here.
    a.kill().await;
    a_link.close();
    a.start();
    let mut a_link = cp.next_link().await;
    let hello = a_link.hello().await;
    let moved = hello.iter().find(|r| r.id == id).expect("the moved copy");
    assert_eq!(moved.state, MachineState::Moved);
    assert_eq!(a.runtime.route(id), Some(Route::Via(target)));
    assert_eq!(a.runtime.route(other), Some(Route::Here));
    assert!(!a.runtime.running(id), "never running in two places");

    // Once the routes switched, the copy is deleted here, and its forward with it: another
    // restart routes nothing for it.
    let reply = a_link
        .run("c_delete", CommandKind::Delete { machine: id.into() })
        .await;
    assert!(matches!(reply.outcome, Outcome::Ok { record: None }));
    assert_eq!(a.runtime.route(id), None);
    a.kill().await;
    a_link.close();
    a.start();
    let mut a_link = cp.next_link().await;
    assert!(a_link.hello().await.iter().all(|r| r.id != id));
    assert_eq!(a.runtime.route(id), None);
}

#[tokio::test]
async fn snapshots_go_up_as_the_disk_changes_and_a_prepare_restores_from_the_newest() {
    let mut cp = ControlPlane::start().await;
    let mut a = Host::replicating(&cp);
    a.config.writeback_every = Some(std::time::Duration::from_millis(100));
    a.start();
    let mut a_link = cp.next_link().await;
    a_link.hello().await;
    let id = "m_replicated";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    a_link
        .run(
            "c_create",
            CommandKind::Create {
                spec: Box::new(moving_spec(id, Tier::Shared, 1)),
            },
        )
        .await;
    // A new machine's first snapshot, then one for what it wrote.
    let first = cp.bucket.until(id, |_| true).await;
    a.disks().write(id, "home/after-first.txt", b"second").await;
    let second = cp.bucket.until(id, |s| s.seq > first.seq).await;
    assert_eq!(second.generation, 1);
    let uploaded: u64 = second.new_packs.iter().map(|p| p.bytes).sum();
    assert!(
        uploaded < 64 << 10,
        "only what changed goes up, compressed: {uploaded} bytes"
    );
    // Nothing goes up while nothing changes.
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert_eq!(cp.bucket.newest(id).map(|s| s.seq), Some(second.seq));

    // The host is lost: another restores the machine from its newest snapshot (a cold boot).
    let mut b = Host::replicating(&cp);
    b.start();
    let mut b_link = cp.next_link().await;
    b_link.hello().await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 2)],
    });
    let reply = b_link
        .run(
            "c_restore",
            CommandKind::Prepare {
                spec: Box::new(moving_spec(id, Tier::Shared, 2)),
                from: Some(from(&second)),
                incoming_move: None,
                arrive: Default::default(),
                run: false,
            },
        )
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Incoming, "{reply:?}");
    let reply = b_link
        .run(
            "c_start",
            CommandKind::Start {
                machine: id.into(),
                env: None,
                image: None,
            },
        )
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Running);
    assert_eq!(
        b.disks().read(id, "home/after-first.txt").await.as_deref(),
        Some(&b"second"[..])
    );
}

#[tokio::test]
async fn a_sleeping_machine_moves_with_its_checkpoint_on_its_disk() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link, _, _) = replicating(&mut cp).await;
    let (b, mut b_link, addr, cert) = replicating(&mut cp).await;
    let id = "m_sleeper";
    placed(&mut a_link, &mut b_link, id, Tier::Shared).await;
    let reply = a_link
        .run("c_sleep", CommandKind::Sleep { machine: id.into() })
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Sleeping);
    a.disks().write(id, "ckpt/pages", b"the checkpoint").await;

    let reply = a_link.run("c_send", send_to(id, &addr, &cert, TOKEN)).await;
    assert_eq!(ok_record(&reply).state, MachineState::Moved, "{reply:?}");
    let report = reply.moved.unwrap();
    assert_eq!((report.base, report.pause_ms), (MoveBase::Disk, 0));
    let record = moved_in(&mut b_link).await;
    assert_eq!(record.state, MachineState::Sleeping);
    assert_eq!(
        b.disks().read(id, "ckpt/pages").await.as_deref(),
        Some(&b"the checkpoint"[..])
    );
}

#[tokio::test]
async fn a_stopped_machine_moves_with_its_disk_only_and_stays_stopped() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link, _, _) = replicating(&mut cp).await;
    let (b, mut b_link, addr, cert) = replicating(&mut cp).await;
    let id = "m_stopped";
    placed(&mut a_link, &mut b_link, id, Tier::Shared).await;
    a.disks().write(id, "home/work.txt", b"kept").await;
    let reply = a_link
        .run("c_stop", CommandKind::Stop { machine: id.into() })
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Stopped);

    let reply = a_link.run("c_send", send_to(id, &addr, &cert, TOKEN)).await;
    let record = ok_record(&reply);
    assert_eq!(
        (record.state, record.generation),
        (MachineState::Moved, 1),
        "{reply:?}"
    );
    let report = reply.moved.unwrap();
    assert_eq!(
        (report.base, report.pause_ms, report.base_bytes),
        (MoveBase::Disk, 0, 0)
    );
    assert!(report.catch_up_rounds >= 1);
    // The target holds it stopped, under the move's generation; nothing ran anywhere.
    let record = moved_in(&mut b_link).await;
    assert_eq!(
        (record.state, record.generation),
        (MachineState::Stopped, 2)
    );
    assert_eq!(
        b.disks().read(id, "home/work.txt").await.as_deref(),
        Some(&b"kept"[..])
    );
    assert!(!a.runtime.running(id) && !b.runtime.running(id));

    // An abort before the handover puts it back as it was here: stopped, not started.
    let reply = a_link
        .run("c_abort", CommandKind::Abort { machine: id.into() })
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Stopped);
    assert!(!a.runtime.running(id));
}

#[tokio::test]
async fn a_spot_interruption_says_leaving_and_writes_back_every_machine_at_once() {
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::{get, put};
    use std::sync::atomic::{AtomicU32, Ordering};

    let asked = std::sync::Arc::new(AtomicU32::new(0));
    let counter = asked.clone();
    let imds = axum::Router::new()
        .route("/latest/api/token", put(|| async { "imds-session-token" }))
        .route(
            "/latest/meta-data/spot/instance-action",
            get(move |headers: HeaderMap| {
                let counter = counter.clone();
                async move {
                    if headers
                        .get("x-aws-ec2-metadata-token")
                        .map(|v| v.as_bytes())
                        != Some(b"imds-session-token")
                    {
                        return (StatusCode::UNAUTHORIZED, String::new());
                    }
                    // Nothing for the first ask; then the two-minute warning.
                    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                        return (StatusCode::NOT_FOUND, String::new());
                    }
                    (
                        StatusCode::OK,
                        r#"{"action":"terminate","time":"2026-12-05T12:02:00Z"}"#.to_string(),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let imds_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, imds).await.unwrap() });

    let mut cp = ControlPlane::start().await;
    let mut host = Host::replicating(&cp);
    host.config.writeback_every = Some(std::time::Duration::from_secs(3600));
    host.config.imds_url = Some(imds_url);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    let id = "m_on_spot";
    link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let reply = link
        .run(
            "c_create",
            CommandKind::Create {
                spec: Box::new(moving_spec(id, Tier::Shared, 1)),
            },
        )
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Running);
    host.disks()
        .write(id, "home/work.txt", b"due in an hour")
        .await;

    let (mut leaving, mut written) = (false, false);
    while !(leaving && written) {
        match link.recv_any().await {
            HostMessage::Leaving { at } => {
                assert_eq!(at, "2026-12-05T12:02:00Z");
                leaving = true;
            }
            HostMessage::SnapshotStored(snapshot) => {
                assert_eq!(snapshot.machine, id);
                written = true;
            }
            _ => {}
        }
    }
    assert!(asked.load(Ordering::SeqCst) >= 2);
}

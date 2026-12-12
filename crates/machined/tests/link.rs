//! Enrollment and the link: hello, idempotent commands, reconnects.

mod common;

use std::os::unix::fs::PermissionsExt;

use common::*;
use machined::runtime::fake::Op;
use machined_proto::{Cause, CommandKind, EnrollResponse, MachineState, Outcome};

#[tokio::test]
async fn enrolling_consumes_the_token_and_stores_the_host_token_0600() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    let host_file = machined::enroll::host_file(&host.state_dir());
    std::fs::remove_file(&host_file).unwrap();
    let token_file = host.dir.path().join("enroll-token");
    std::fs::write(&token_file, format!("{ENROLL_TOKEN}\n")).unwrap();
    host.config.enroll_token_file = Some(token_file.clone());
    host.start();

    let mut link = cp.next_link().await;
    link.hello().await;
    assert!(
        !token_file.exists(),
        "the enrollment token is still on disk"
    );
    let mode = std::fs::metadata(&host_file).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    let stored: EnrollResponse =
        serde_json::from_slice(&std::fs::read(&host_file).unwrap()).unwrap();
    assert_eq!(stored.host_token, HOST_TOKEN);
}

#[tokio::test]
async fn create_replies_after_its_record() {
    let (_cp, _host, mut link) = linked().await;
    link.command("c_1", create("m_a"));
    let (creating, _) = link.record().await;
    assert_eq!(creating.state, MachineState::Creating);
    let (running, cause) = link.record().await;
    assert_eq!(
        cause,
        Cause::Command {
            command: "c_1".into()
        }
    );
    assert_eq!(running.state, MachineState::Running);
    assert!(running.seq > creating.seq);
    let reply = link.reply().await;
    assert_eq!(reply.command, "c_1");
    assert_eq!(ok_record(&reply), &running);
}

#[tokio::test]
async fn a_repeated_command_id_runs_once_and_gets_the_same_reply() {
    let (_cp, host, mut link) = linked().await;
    let first = link.run("c_1", create("m_a")).await;
    let sleep = link
        .run(
            "c_2",
            CommandKind::Sleep {
                machine: "m_a".into(),
            },
        )
        .await;
    // The same ids again: no record changes, the stored replies.
    link.command("c_1", create("m_a"));
    assert_eq!(link.reply().await, first);
    link.command(
        "c_2",
        CommandKind::Sleep {
            machine: "m_a".into(),
        },
    );
    assert_eq!(link.reply().await, sleep);
    assert_eq!(host.runtime.calls(Op::Create), 1);
    assert_eq!(host.runtime.calls(Op::Checkpoint), 1);
}

#[tokio::test]
async fn after_a_reconnect_hello_holds_the_current_records() {
    let (mut cp, _host, mut link) = linked().await;
    link.run("c_1", create("m_a")).await;
    let reply = link
        .run(
            "c_2",
            CommandKind::Sleep {
                machine: "m_a".into(),
            },
        )
        .await;
    link.close();

    let mut link = cp.next_link().await;
    let machines = link.hello().await;
    assert_eq!(machines, vec![ok_record(&reply).clone()]);
}

#[tokio::test]
async fn a_restart_reconciles_records_with_the_runtime() {
    let (mut cp, mut host, mut link) = linked().await;
    let running = link.run("c_1", create("m_run")).await;
    link.run("c_2", create("m_sleep")).await;
    link.run(
        "c_3",
        CommandKind::Sleep {
            machine: "m_sleep".into(),
        },
    )
    .await;
    host.kill().await;
    host.runtime.reboot();
    host.start();

    let mut link = cp.next_link().await;
    let machines = link.hello().await;
    let run = machines.iter().find(|m| m.id == "m_run").unwrap();
    assert_eq!(run.state, MachineState::Stopped);
    assert!(run.seq > ok_record(&running).seq, "seq went backwards");
    let sleep = machines.iter().find(|m| m.id == "m_sleep").unwrap();
    assert_eq!(sleep.state, MachineState::Sleeping);
    // A command after the restart still answers with its stored reply.
    link.command("c_1", create("m_run"));
    assert!(matches!(link.reply().await.outcome, Outcome::Ok { .. }));
}

/// The disks' key: a `5xx` is retried, a refused token (revoked) stops at once and opens
/// nothing.
#[tokio::test]
async fn the_disk_key_is_retried_through_errors_and_never_fetched_for_a_refused_token() {
    use axum::http::{HeaderMap, StatusCode};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    machined::install_crypto();
    let calls = Arc::new(AtomicU32::new(0));
    let seen = calls.clone();
    let app = axum::Router::new().route(
        machined::luks::DISK_KEY_PATH,
        axum::routing::post(move |headers: HeaderMap| {
            let n = seen.fetch_add(1, Ordering::SeqCst);
            async move {
                let auth = headers.get("authorization").and_then(|v| v.to_str().ok());
                if auth != Some(&format!("Bearer {HOST_TOKEN}")) {
                    return (StatusCode::UNAUTHORIZED, String::new());
                }
                if n == 0 {
                    return (StatusCode::BAD_GATEWAY, String::new());
                }
                // 32 bytes of 0x2a.
                let key = "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=";
                (StatusCode::OK, format!(r#"{{"key":"{key}"}}"#))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut config = machined::Config::new(url, "/nonexistent".into(), "/nonexistent".into());
    config.backoff_base = std::time::Duration::from_millis(10);
    config.backoff_cap = std::time::Duration::from_millis(20);
    let host = |token: &str| EnrollResponse {
        host_id: "h_1".into(),
        host_token: token.into(),
    };

    let key = machined::luks::fetch_key(&config, &host(HOST_TOKEN))
        .await
        .unwrap();
    assert_eq!(key.bytes(), &[0x2a; 32]);
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the 502 was retried once");

    let refused = machined::luks::fetch_key(&config, &host("mh_revoked"))
        .await
        .err()
        .expect("a revoked token gets no key");
    assert!(
        refused.downcast_ref::<machined::luks::Refused>().is_some(),
        "{refused}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3, "a refusal isn't retried");
}

/// Polls until `ok`, for what machined does in the background.
async fn eventually(what: &str, ok: impl Fn() -> bool) {
    for _ in 0..200 {
        if ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

#[tokio::test]
async fn warm_images_are_made_ready_while_the_disk_has_room_and_go_when_it_fills() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.start();
    let mut link = cp.next_link().await;
    // The hello says this host takes `warm`.
    assert_eq!(link.hello_full().await.facts.warm_images, Some(vec![]));
    let image = |n: char| format!("ghcr.io/roll-sh/agent@sha256:{}", n.to_string().repeat(64));
    let digest = |n: char| format!("sha256:{}", n.to_string().repeat(64));
    let warmed = || host.runtime.warmed();
    link.send(machined_proto::ServerMessage::Warm {
        images: vec![image('a'), image('b'), "not-pinned:latest".into()],
        vm_images: vec![image('b')],
    });
    eventually("both images warm, b with a VM's root disk", || {
        let w = warmed();
        w.contains(&(digest('a'), Some(machined_proto::Tier::Shared)))
            && w.contains(&(digest('b'), Some(machined_proto::Tier::Vm)))
    })
    .await;
    assert_eq!(warmed().len(), 2);

    // The disk fills: nothing new is pulled, and images no machine here uses go.
    host.runtime.set_disk_free(10 << 30);
    link.send(machined_proto::ServerMessage::Warm {
        images: vec![image('c')],
        vm_images: vec![],
    });
    eventually("the cold images evicted", || warmed().is_empty()).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(warmed().is_empty());
}

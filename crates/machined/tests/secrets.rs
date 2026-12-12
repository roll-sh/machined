//! Env values go down once and never come back: not up the link, not into the logs. Its own
//! test binary, so no other test's tracing callsites are cached without its subscriber.

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex};

use common::*;
use machined_proto::{CommandKind, ErrorCode, HostMessage};

/// Collects everything machined logs.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn env_values_never_leave_the_host() {
    let logs = Captured::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("info,machined=trace")
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let (mut cp, mut host, mut link) = linked().await;
    let mut seen = Vec::new();
    link.command("c_1", create("m_a"));
    host.runtime.fail_next(
        machined::runtime::fake::Op::Start,
        ErrorCode::Internal,
        "boot failed",
    );
    let commands = [
        (
            "c_2",
            CommandKind::Stop {
                machine: "m_a".into(),
            },
        ),
        (
            "c_3",
            CommandKind::Start {
                machine: "m_a".into(),
                env: Some(spec("m_a").env),
                image: None,
            },
        ),
        (
            "c_4",
            CommandKind::Start {
                machine: "m_a".into(),
                env: Some(spec("m_a").env),
                image: None,
            },
        ),
        (
            "c_5",
            CommandKind::Sleep {
                machine: "m_a".into(),
            },
        ),
    ];
    for (id, kind) in commands {
        link.command(id, kind);
    }
    loop {
        let message = link.recv().await;
        let last = matches!(&message, HostMessage::Reply(r) if r.command == "c_5");
        seen.push(message);
        if last {
            break;
        }
    }
    // A malformed command quoting the value must not be echoed into the logs either.
    link.send_raw(&format!(
        r#"{{"type":"command","id":"c_6","op":"create","spec":"{SECRET}"}}"#
    ));
    link.run(
        "c_7",
        CommandKind::Delete {
            machine: "m_none".into(),
        },
    )
    .await;
    host.kill().await;
    host.start();
    let mut link = cp.next_link().await;
    seen.push(link.recv().await);

    let wire = serde_json::to_string(&seen).unwrap();
    assert!(wire.contains("c_5"));
    assert!(
        !wire.contains(SECRET),
        "an env value went up the link: {wire}"
    );
    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("command"), "nothing was captured");
    assert!(!logs.contains(SECRET), "an env value was logged:\n{logs}");
}

//! Machines through their lifecycle on the fake runtime.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use machined::runtime::fake::{Fake, Op};
use machined_proto::{
    Cause, CommandKind, ErrorCode, HostMessage, MachineState, MemoryHealth, Outcome, ServerMessage,
    Tier, WakeKind,
};

#[tokio::test]
async fn sleep_then_wake_restores_or_cold_boots() {
    let (_cp, host, mut link) = linked().await;
    link.run("c_1", create("m_a")).await;
    let sleep = || CommandKind::Sleep {
        machine: "m_a".into(),
    };
    let wake = || CommandKind::Wake {
        machine: "m_a".into(),
    };

    let slept = link.run("c_2", sleep()).await;
    assert_eq!(ok_record(&slept).state, MachineState::Sleeping);
    let woke = link.run("c_3", wake()).await;
    assert_eq!(ok_record(&woke).state, MachineState::Running);
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::Restored));

    link.run("c_4", sleep()).await;
    host.runtime.break_checkpoint("m_a");
    let woke = link.run("c_5", wake()).await;
    assert_eq!(ok_record(&woke).state, MachineState::Running);
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::ColdBoot));
}

#[tokio::test]
async fn deleting_an_unknown_id_succeeds() {
    let (_cp, _host, mut link) = linked().await;
    let reply = link
        .run(
            "c_1",
            CommandKind::Delete {
                machine: "m_nobody".into(),
            },
        )
        .await;
    assert_eq!(reply.outcome, Outcome::Ok { record: None });
}

#[tokio::test]
async fn a_draining_host_refuses_new_machines() {
    let (_cp, _host, mut link) = linked().await;
    link.run("c_1", create("m_old")).await;
    link.send(ServerMessage::Drain { drain: true });
    let reply = link.run("c_2", create("m_new")).await;
    match reply.outcome {
        Outcome::Error { error } => assert_eq!(error.code, ErrorCode::Draining),
        o => panic!("a draining host created a machine: {o:?}"),
    }
    // Machines already there keep working.
    let reply = link
        .run(
            "c_3",
            CommandKind::Sleep {
                machine: "m_old".into(),
            },
        )
        .await;
    assert_eq!(ok_record(&reply).state, MachineState::Sleeping);
}

#[tokio::test]
async fn memory_pressure_stops_the_heaviest_machine() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.config.usage_interval = Duration::from_millis(50);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    link.run("c_1", create("m_light")).await;
    link.run("c_2", create("m_heavy")).await;
    // 16 GiB in all, 1 GiB for the host: the heavy one leaves under the 1 GiB floor.
    host.runtime.set_memory("m_heavy", 14_800 << 20);

    let (stopped, cause) = link.record().await;
    assert_eq!(cause, Cause::MemoryPressure);
    assert_eq!(stopped.id, "m_heavy");
    assert_eq!(stopped.state, MachineState::Stopped);
    let error = stopped.error.unwrap();
    assert_eq!(error.code, ErrorCode::NoCapacity);
    assert!(error.message.contains("memory"), "{}", error.message);
    assert!(host.runtime.running("m_light"));
}

#[tokio::test]
async fn a_host_refuses_a_tier_it_doesnt_run() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.runtime = Arc::new(Fake::with_tiers(&[Tier::Shared]));
    host.start();
    let mut link = cp.next_link().await;
    assert_eq!(link.hello_full().await.facts.tiers, vec![Tier::Shared]);

    let mut vm = spec("m_vm");
    vm.tier = Tier::Vm;
    let reply = link
        .run("c_1", CommandKind::Create { spec: Box::new(vm) })
        .await;
    match reply.outcome {
        Outcome::Error { error } => {
            assert_eq!(error.code, ErrorCode::NoCapacity);
            assert_eq!(error.message, "this host doesn't run vm machines");
        }
        o => panic!("a shared-only host took a vm: {o:?}"),
    }
    assert_eq!(
        host.runtime.calls(Op::Create),
        0,
        "it ran on another runtime"
    );
    let record = ok_record(&link.run("c_2", create("m_shared")).await).clone();
    assert_eq!(
        (record.tier, record.state),
        (Tier::Shared, MachineState::Running)
    );
}

#[tokio::test]
async fn the_last_cause_is_stored_and_sent_in_hello() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.config.usage_interval = Duration::from_millis(50);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    let mut vm = spec("m_vm");
    vm.tier = Tier::Vm;
    let created = link
        .run("c_1", CommandKind::Create { spec: Box::new(vm) })
        .await;
    let command = |id: &str| Some(Cause::Command { command: id.into() });
    assert_eq!(ok_record(&created).last_cause, command("c_1"));
    assert_eq!(ok_record(&created).tier, Tier::Vm);
    link.run("c_2", create("m_heavy")).await;
    host.runtime.set_memory("m_heavy", 14_800 << 20);
    let (stopped, cause) = link.record().await;
    assert_eq!(stopped.id, "m_heavy");
    assert_eq!(stopped.last_cause, Some(cause));

    // The link drops; the stop the host made reaches the control plane in hello.
    link.close();
    let mut link = cp.next_link().await;
    let hello = link.hello().await;
    let by_id = |id: &str| hello.iter().find(|r| r.id == id).unwrap().clone();
    assert_eq!(by_id("m_heavy").last_cause, Some(Cause::MemoryPressure));
    assert_eq!(by_id("m_heavy").state, MachineState::Stopped);
    assert_eq!(by_id("m_vm").last_cause, command("c_1"));
}

#[tokio::test]
async fn a_machine_the_oom_killer_ended_stops_with_cause_oom() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.config.usage_interval = Duration::from_millis(50);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    link.run("c_1", create("m_full")).await;
    link.run("c_2", create("m_done")).await;

    host.runtime.oom("m_full");
    let (stopped, cause) = link.record().await;
    assert_eq!((stopped.id.as_str(), cause), ("m_full", Cause::Oom));
    assert_eq!(stopped.state, MachineState::Stopped);
    assert_eq!(stopped.last_cause, Some(Cause::Oom));
    let error = stopped.error.unwrap();
    assert_eq!(error.code, ErrorCode::OutOfMemory);
    assert!(error.message.contains("OOM killer"), "{}", error.message);

    // An ordinary exit is still an exit.
    host.runtime.stop_on_its_own("m_done");
    let (exited, cause) = link.record().await;
    assert_eq!((exited.id.as_str(), cause), ("m_done", Cause::Exited));

    // The next boot is a fresh start: it isn't counted as out of memory again.
    let started = link
        .run(
            "c_3",
            CommandKind::Start {
                machine: "m_full".into(),
                env: None,
            },
        )
        .await;
    assert_eq!(ok_record(&started).state, MachineState::Running);
    assert_eq!(ok_record(&started).error, None);
}

#[tokio::test]
async fn usage_says_when_a_machine_is_throttled_swapping_or_thrashing() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.config.usage_interval = Duration::from_millis(50);
    host.config.thrash_after = Duration::from_millis(300);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    link.run("c_1", create("m_a")).await;
    let signals = |high_events, full_avg10| machined::memory::Signals {
        oom_kills: 1,
        high_events,
        swap_bytes: 64 << 20,
        full_avg10,
        killed: None,
        from_guest: false,
    };
    host.runtime.set_signals("m_a", signals(5, 0.0));
    let health = loop {
        if let HostMessage::Usage(u) = link.recv_any().await
            && let Some(h) = u
                .machines
                .iter()
                .find(|m| m.id == "m_a")
                .and_then(|m| m.memory.clone())
        {
            break h;
        }
    };
    assert_eq!(
        health,
        MemoryHealth {
            oom_kills: 1,
            swap_bytes: 64 << 20,
            throttled: true,
            thrashing: false,
            killed: None,
            from_guest: false,
        }
    );
    // No new time at its soft limit since the last report: not throttled now.
    let health = loop {
        if let HostMessage::Usage(u) = link.recv_any().await
            && let Some(h) = u
                .machines
                .iter()
                .find(|m| m.id == "m_a")
                .and_then(|m| m.memory.clone())
        {
            break h;
        }
    };
    assert!(!health.throttled);

    // Stalled on memory for longer than `thrash_after`: thrashing, said in every report.
    host.runtime.set_signals("m_a", signals(5, 85.0));
    let started = std::time::Instant::now();
    loop {
        if let HostMessage::Usage(u) = link.recv_any().await
            && let Some(h) = u
                .machines
                .iter()
                .find(|m| m.id == "m_a")
                .and_then(|m| m.memory.clone())
            && h.thrashing
        {
            break;
        }
    }
    assert!(
        started.elapsed() >= Duration::from_millis(300),
        "only once it lasted"
    );
}

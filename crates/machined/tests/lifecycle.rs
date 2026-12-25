//! Machines through their lifecycle on the fake runtime.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use machined::runtime::fake::{Fake, Op};
use machined::storage::Storage as _;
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
async fn memory_pressure_sleeps_the_machine_that_grew_and_stops_it_only_if_sleeping_fails() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.config.usage_interval = Duration::from_millis(50);
    host.config.growth_window = Duration::from_millis(300);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    link.run("c_1", create("m_steady")).await;
    link.run("c_2", create("m_grew")).await;
    // m_steady has used 9 GiB all along; m_grew jumps to 5.5 GiB: 15.5 GiB of 16 with the
    // host's 1 GiB, under the 1 GiB floor. The one that grew goes, not the biggest.
    host.runtime.set_memory("m_steady", 9 << 30);
    // Steady for longer than the growth window.
    tokio::time::sleep(Duration::from_millis(600)).await;
    host.runtime.set_memory("m_grew", 11 << 29);

    let (slept, cause) = link.record().await;
    assert_eq!(cause, Cause::MemoryPressure);
    assert_eq!(slept.id, "m_grew");
    assert_eq!(slept.state, MachineState::Sleeping);
    let error = slept.error.unwrap();
    assert_eq!(error.code, ErrorCode::NoCapacity);
    assert!(error.message.starts_with("slept:"), "{}", error.message);
    assert!(host.runtime.running("m_steady"));

    // Sleeping fails: stopped instead.
    host.runtime.set_memory("m_steady", 15 << 30);
    host.runtime.fail_next(
        Op::Checkpoint,
        ErrorCode::Internal,
        "no room for the checkpoint",
    );
    let (stopped, cause) = link.record().await;
    assert_eq!(cause, Cause::MemoryPressure);
    assert_eq!(stopped.id, "m_steady");
    assert_eq!(stopped.state, MachineState::Stopped);
    assert!(stopped.error.unwrap().message.starts_with("stopped:"));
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
    let (slept, cause) = link.record().await;
    assert_eq!(slept.id, "m_heavy");
    assert_eq!(slept.last_cause, Some(cause));

    // The link drops; the sleep the host made reaches the control plane in hello.
    link.close();
    let mut link = cp.next_link().await;
    let hello = link.hello().await;
    let by_id = |id: &str| hello.iter().find(|r| r.id == id).unwrap().clone();
    assert_eq!(by_id("m_heavy").last_cause, Some(Cause::MemoryPressure));
    assert_eq!(by_id("m_heavy").state, MachineState::Sleeping);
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
                image: None,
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
        split: None,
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
            split: None,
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

#[tokio::test]
async fn usage_says_when_a_machine_is_starved_of_cpu_but_not_when_it_uses_all_it_bought() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    // Long enough that a late tick of the counters below hardly shows.
    host.config.usage_interval = Duration::from_millis(200);
    host.config.starve_after = Duration::from_millis(300);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    link.run("c_1", create("m_crowded")).await;
    link.run("c_2", create("m_own")).await;
    // The kernel's counters run with the clock: the crowded machine waits 35 % of the time
    // for its neighbours; the other is held to its own size 60 % of it (its pressure is just
    // that); the host is 90 % busy with some task waiting half the time.
    let runtime = host.runtime.clone();
    let t0 = std::time::Instant::now();
    let ticker = tokio::spawn(async move {
        loop {
            let us = t0.elapsed().as_micros() as f64;
            let at = |share: f64| (us * share) as u64;
            runtime.set_cpu(
                "m_crowded",
                machined::cpu::Counters {
                    usage_us: at(1.0),
                    throttled_us: 0,
                    some_us: at(0.35),
                },
            );
            runtime.set_cpu(
                "m_own",
                machined::cpu::Counters {
                    usage_us: at(2.0),
                    throttled_us: at(0.6),
                    some_us: at(0.6),
                },
            );
            runtime.set_host_cpu(machined::cpu::HostCounters {
                cores: 8.0,
                busy_us: at(8.0 * 0.9),
                total_us: None,
                some_us: at(0.5),
                runnable: 11,
            });
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let started = std::time::Instant::now();
    let u = loop {
        if let HostMessage::Usage(u) = link.recv_any().await
            && u.machines
                .iter()
                .any(|m| m.id == "m_crowded" && m.cpu.is_some_and(|c| c.starved))
        {
            break u;
        }
    };
    ticker.abort();
    assert!(
        started.elapsed() >= Duration::from_millis(300),
        "starved only once it lasted"
    );
    let cpu = |id: &str| u.machines.iter().find(|m| m.id == id).unwrap().cpu.unwrap();
    assert!(
        (cpu("m_crowded").wait - 0.35).abs() < 0.1,
        "{:?}",
        cpu("m_crowded")
    );
    let own = cpu("m_own");
    assert!(
        !own.starved && own.wait < 0.1,
        "its own quota isn't starving: {own:?}"
    );
    assert!((own.throttled - 0.6).abs() < 0.1, "{own:?}");
    let h = u.host.cpu.expect("the host's CPU");
    assert_eq!(h.cores, 8.0);
    assert!(
        (h.busy - 0.9).abs() < 0.1 && (h.wait - 0.5).abs() < 0.1,
        "{h:?}"
    );
    assert!(h.interval_ms > 0);
}

#[tokio::test]
async fn usage_carries_each_machines_disk_and_the_hosts_disk_size_about_once_a_minute() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.config.usage_interval = Duration::from_millis(50);
    host.config.disk_every = Duration::from_millis(400);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    link.run("c_1", create("m_a")).await;
    async fn next(link: &mut Link) -> machined_proto::Usage {
        loop {
            if let HostMessage::Usage(u) = link.recv_any().await
                && u.machines.iter().any(|m| m.id == "m_a")
            {
                return u;
            }
        }
    }
    // The first report with the machine in it after a sample is due carries both.
    let mut u = next(&mut link).await;
    while u.host.disk_total_bytes.is_none() {
        u = next(&mut link).await;
    }
    let sampled = std::time::Instant::now();
    assert_eq!(u.host.disk_total_bytes, Some(500 << 30));
    assert_eq!(u.machines[0].disk_used_bytes, Some(4096));
    // In between, neither.
    let u = next(&mut link).await;
    assert_eq!(
        (u.host.disk_total_bytes, u.machines[0].disk_used_bytes),
        (None, None)
    );
    let mut u = next(&mut link).await;
    while u.machines[0].disk_used_bytes.is_none() {
        u = next(&mut link).await;
    }
    assert!(
        sampled.elapsed() >= Duration::from_millis(300),
        "{:?}",
        sampled.elapsed()
    );
}

#[tokio::test]
async fn a_running_machine_grows_its_memory_live_and_a_stopped_one_takes_any_size() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::new(&cp);
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    link.run("c_1", create("m_a")).await;
    let mut vm = spec("m_vm");
    vm.tier = Tier::Vm;
    link.run("c_2", CommandKind::Create { spec: Box::new(vm) })
        .await;
    let resize = |m: &str, memory_mb| CommandKind::Resize {
        machine: m.into(),
        memory_mb,
        disk_gb: None,
    };
    let refused = |reply: &machined_proto::Reply| match &reply.outcome {
        Outcome::Error { error } => error.clone(),
        o => panic!("expected a refusal: {o:?}"),
    };

    // Running: it grows now, and the record says its new size.
    let grown = link.run("c_3", resize("m_a", 2048)).await;
    assert_eq!(ok_record(&grown).size.memory_mb, 2048);
    assert_eq!(host.runtime.resized("m_a"), Some(2048));
    // It only grows while it runs.
    let shrink = link.run("c_4", resize("m_a", 256)).await;
    assert_eq!(refused(&shrink).code, ErrorCode::InvalidState);
    // A VM's memory is reserved: more than the host can fit is no_capacity, nothing plugged.
    let huge = link.run("c_5", resize("m_vm", 64 << 10)).await;
    assert_eq!(refused(&huge).code, ErrorCode::NoCapacity);
    assert_eq!(host.runtime.resized("m_vm"), None);

    // Stopped: any size, for its next boot; the runtime isn't asked.
    link.run(
        "c_6",
        CommandKind::Stop {
            machine: "m_a".into(),
        },
    )
    .await;
    let calls = host.runtime.calls(Op::Resize);
    let smaller = link.run("c_7", resize("m_a", 256)).await;
    assert_eq!(ok_record(&smaller).size.memory_mb, 256);
    assert_eq!(host.runtime.calls(Op::Resize), calls);
    let started = link
        .run(
            "c_8",
            CommandKind::Start {
                machine: "m_a".into(),
                env: None,
                image: None,
            },
        )
        .await;
    assert_eq!(ok_record(&started).size.memory_mb, 256);
    assert_eq!(
        host.runtime.resized("m_a"),
        None,
        "a cold boot at its new size"
    );
}

#[tokio::test]
async fn a_disk_grows_under_its_running_machine_and_at_the_next_start_of_a_stopped_one() {
    let mut cp = ControlPlane::start().await;
    let mut host = Host::replicating(&cp);
    host.start();
    let mut link = cp.next_link().await;
    assert!(link.hello_full().await.facts.features.resize_disk);
    link.send(ServerMessage::Keys {
        keys: vec![key("m_a", 1)],
    });
    let created = link.run("c_1", create("m_a")).await;
    let size = ok_record(&created).size;
    host.disks().write("m_a", "notes", b"kept").await;
    let resize = |disk_gb| CommandKind::Resize {
        machine: "m_a".into(),
        memory_mb: size.memory_mb,
        disk_gb: Some(disk_gb),
    };
    let volume = |host: &Host| {
        host.disks()
            .disks("m_a")
            .unwrap()
            .volume("home")
            .unwrap()
            .size()
    };

    let grown = link.run("c_2", resize(size.disk_gb + 8)).await;
    assert_eq!(ok_record(&grown).size.disk_gb, size.disk_gb + 8);
    assert_eq!(volume(&host), u64::from(size.disk_gb + 8) << 30);
    assert_eq!(host.runtime.disk_grown("m_a"), Some(size.disk_gb + 8));
    let smaller = link.run("c_3", resize(size.disk_gb)).await;
    match &smaller.outcome {
        Outcome::Error { error } => assert_eq!(error.code, ErrorCode::InvalidState),
        o => panic!("a disk got smaller: {o:?}"),
    }

    link.run(
        "c_4",
        CommandKind::Stop {
            machine: "m_a".into(),
        },
    )
    .await;
    link.run("c_5", resize(size.disk_gb + 16)).await;
    link.run(
        "c_6",
        CommandKind::Start {
            machine: "m_a".into(),
            env: None,
            image: None,
        },
    )
    .await;
    assert_eq!(volume(&host), u64::from(size.disk_gb + 16) << 30);
    assert_eq!(
        host.disks().read("m_a", "notes").await.as_deref(),
        Some(&b"kept"[..])
    );
}

#[tokio::test]
async fn a_start_that_names_another_image_boots_it_cold_and_keeps_home() {
    const NEW: &str = "ghcr.io/roll-sh/agent@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    const NEWER: &str = "ghcr.io/roll-sh/agent@sha256:2222222222222222222222222222222222222222222222222222222222222222";
    let mut cp = ControlPlane::start().await;
    let mut host = Host::replicating(&cp);
    host.start();
    let mut link = cp.next_link().await;
    let facts = link.hello_full().await.facts;
    assert!(facts.features.start_image);
    assert!(!facts.features.update, "set up without update paths");
    link.send(ServerMessage::Keys {
        keys: vec![key("m_a", 1)],
    });
    link.run("c_1", create("m_a")).await;
    host.disks().write("m_a", "home/notes.txt", b"kept").await;
    let start = |image: &str| CommandKind::Start {
        machine: "m_a".into(),
        env: None,
        image: Some(image.into()),
    };
    let refused = |reply: machined_proto::Reply| match reply.outcome {
        Outcome::Error { error } => error.code,
        o => panic!("expected a refusal, got {o:?}"),
    };

    // Running: only after a stop. Unpinned: never.
    assert_eq!(
        refused(link.run("c_2", start(NEW)).await),
        ErrorCode::InvalidState
    );
    link.run(
        "c_3",
        CommandKind::Stop {
            machine: "m_a".into(),
        },
    )
    .await;
    assert_eq!(
        refused(link.run("c_4", start("ghcr.io/roll-sh/agent:latest")).await),
        ErrorCode::InvalidSpec
    );

    // Stopped: boots the new image, on the same disks.
    let started = link.run("c_5", start(NEW)).await;
    assert_eq!(ok_record(&started).image, NEW);
    assert_eq!(ok_record(&started).state, MachineState::Running);
    assert_eq!(host.runtime.booted_image("m_a").as_deref(), Some(NEW));
    assert_eq!(
        host.disks().read("m_a", "home/notes.txt").await.as_deref(),
        Some(&b"kept"[..])
    );

    // Sleeping: its memory is the old image's, so it's dropped and the machine boots cold.
    let slept = link
        .run(
            "c_6",
            CommandKind::Sleep {
                machine: "m_a".into(),
            },
        )
        .await;
    assert_eq!(ok_record(&slept).state, MachineState::Sleeping);
    let restores = host.runtime.calls(Op::Restore);
    let woke = link.run("c_7", start(NEWER)).await;
    assert_eq!(ok_record(&woke).image, NEWER);
    assert_eq!(ok_record(&woke).state, MachineState::Running);
    assert_eq!(host.runtime.calls(Op::Restore), restores, "never restored");
    assert_eq!(host.runtime.booted_image("m_a").as_deref(), Some(NEWER));
    assert!(
        host.disks()
            .read("m_a", machined::runtime::fake::CHECKPOINT_FILE)
            .await
            .is_none()
    );
    assert_eq!(
        host.disks().read("m_a", "home/notes.txt").await.as_deref(),
        Some(&b"kept"[..])
    );

    // The machine's own record says the new image after a restart of machined, too.
    host.kill().await;
    host.start();
    let mut link = cp.next_link().await;
    let records = link.hello().await;
    assert_eq!(records[0].image, NEWER);
}

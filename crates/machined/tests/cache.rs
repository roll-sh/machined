//! A resting machine is bound to no host (docs/cache.md in the machines repo): it's written
//! back whole, is released by its host only when that snapshot is current, comes back on its
//! last host or another by adopting it (nothing fetched but its root and index pages; chunks as
//! they're read, from the host's cache when it has them), and wakes with its memory. A host
//! keeps the copy it released, and takes it back in place when the machine's wake comes back to
//! it exactly as it left (docs/lazy.md, "A released machine's copy").

mod common;

use std::time::Duration;

use common::*;
use machined::storage::Storage;
use machined_proto::{
    Arrival, CommandKind, ErrorCode, HostMessage, MachineState, Outcome, Reply, ServerMessage,
    Snapshot, Tier, WakeKind,
};

const ADDR: &str = "10.64.0.9";

fn cache_spec(id: &str) -> machined_proto::MachineSpec {
    machined_proto::MachineSpec {
        tier: Tier::Shared,
        own_users: None,
        root: false,
        spare: false,
        address: Some(ADDR.into()),
        generation: 1,
        ..spec(id)
    }
}

fn error_code(reply: &Reply) -> ErrorCode {
    match &reply.outcome {
        Outcome::Error { error } => error.code,
        o => panic!("expected an error, got {o:?}"),
    }
}

/// A host with lazy volumes, writing back every 100 ms (or never), started and past `hello`.
async fn host(cp: &mut ControlPlane, write_back: bool) -> (Host, Link) {
    host_keeping(cp, write_back, machined::config::PARKED_MAX).await
}

/// The same, keeping at most `parked_max` copies of machines it released (0: none).
async fn host_keeping(cp: &mut ControlPlane, write_back: bool, parked_max: usize) -> (Host, Link) {
    let mut host = Host::replicating(cp);
    if write_back {
        host.config.writeback_every = Some(Duration::from_millis(100));
    }
    host.config.parked_max = parked_max;
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    (host, link)
}

fn release(id: &str, seq: u64) -> CommandKind {
    CommandKind::Release {
        machine: id.into(),
        seq,
    }
}

fn come_back(id: &str, at: &Snapshot, arrive: Arrival) -> CommandKind {
    CommandKind::Prepare {
        spec: Box::new(cache_spec(id)),
        from: Some(from(at)),
        incoming_move: None,
        arrive,
        run: false,
    }
}

/// A released machine's wake, in one command: back from `at`, and running.
fn wake_from(id: &str, at: &Snapshot, generation: u64) -> CommandKind {
    CommandKind::Prepare {
        spec: Box::new(machined_proto::MachineSpec {
            generation,
            ..cache_spec(id)
        }),
        from: Some(from(at)),
        incoming_move: None,
        arrive: Arrival::Sleeping,
        run: true,
    }
}

fn forget(id: &str, seq: u64) -> CommandKind {
    CommandKind::Forget {
        machine: id.into(),
        seq,
    }
}

/// Creates `id` on the host, and puts it to sleep (or stops it): the snapshot that holds it at
/// rest.
async fn resting(cp: &ControlPlane, link: &mut Link, id: &str, sleep: bool) -> Snapshot {
    link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let created = link
        .run(
            &format!("c_create_{id}"),
            CommandKind::Create {
                spec: Box::new(cache_spec(id)),
            },
        )
        .await;
    assert_eq!(ok_record(&created).state, MachineState::Running);
    let kind = if sleep {
        CommandKind::Sleep { machine: id.into() }
    } else {
        CommandKind::Stop { machine: id.into() }
    };
    let rested = link.run(&format!("c_rest_{id}"), kind).await;
    cp.bucket.resting(id, ok_record(&rested).seq).await
}

#[tokio::test]
async fn a_sleeping_machine_is_released_whole_and_wakes_here_or_elsewhere_with_its_memory() {
    let mut cp = ControlPlane::start().await;
    // Keeping no copies: a wake here adopts the snapshot like anywhere else.
    let (a, mut a_link) = host_keeping(&mut cp, true, 0).await;
    let id = "m_rest";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    a_link
        .run(
            "c_create",
            CommandKind::Create {
                spec: Box::new(cache_spec(id)),
            },
        )
        .await;
    a.disks()
        .write(id, "home/notes.txt", b"written before the sleep")
        .await;
    a.runtime.dirty(id, 4096, b"state only in memory");
    let memory = a.runtime.memory(id).unwrap();
    let slept = a_link
        .run("c_sleep", CommandKind::Sleep { machine: id.into() })
        .await;
    let slept = ok_record(&slept).clone();
    assert_eq!(slept.state, MachineState::Sleeping);
    let at = cp.bucket.resting(id, slept.seq).await;

    // A release for anything but the newest snapshot as it rests now erases nothing.
    let wrong = a_link.run("c_release_old", release(id, at.seq - 1)).await;
    assert_eq!(error_code(&wrong), ErrorCode::InvalidState);
    assert!(a.disks().read(id, "home/notes.txt").await.is_some());

    let released = a_link.run("c_release", release(id, at.seq)).await;
    assert_eq!(released.outcome, Outcome::Ok { record: None });
    assert!(
        a.disks().read(id, "home/notes.txt").await.is_none(),
        "the local copy is gone"
    );
    // Again, under a new id: nothing to release is a success.
    let again = a_link.run("c_release_again", release(id, at.seq)).await;
    assert_eq!(again.outcome, Outcome::Ok { record: None });

    // Its wake comes back to this host when it has room: the snapshot adopted again, and the
    // machine asleep with its memory. Its key went with its copy; the control plane sends it
    // again with the prepare.
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = a_link
        .run("c_back_here", come_back(id, &at, Arrival::Sleeping))
        .await;
    assert_eq!(ok_record(&back).state, MachineState::Sleeping);
    let woke = a_link
        .run("c_wake_here", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::Restored));
    assert_eq!(a.runtime.memory(id).unwrap(), memory);
    assert_eq!(
        a.disks().read(id, "home/notes.txt").await.as_deref(),
        Some(&b"written before the sleep"[..])
    );
    let slept = a_link
        .run("c_sleep_again", CommandKind::Sleep { machine: id.into() })
        .await;
    let at = cp.bucket.resting(id, ok_record(&slept).seq).await;
    let released = a_link.run("c_release_again", release(id, at.seq)).await;
    assert_eq!(released.outcome, Outcome::Ok { record: None });

    // Or on another host: only the snapshot's root and index pages come at once.
    let (b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = b_link
        .run("c_adopt", come_back(id, &at, Arrival::Sleeping))
        .await;
    let record = ok_record(&back).clone();
    assert_eq!(record.state, MachineState::Sleeping);
    let fetched = back.fetched.clone().expect("an adoption report");
    assert!(fetched.objects >= 1, "{fetched:?}");
    assert_eq!(fetched.stored_bytes, at.stored_bytes);
    assert!(
        fetched.bytes < 64 << 10,
        "nothing but metadata before the first read: {fetched:?}"
    );
    // The rest as it's read.
    assert_eq!(
        b.disks().read(id, "home/notes.txt").await.as_deref(),
        Some(&b"written before the sleep"[..])
    );

    let woke = b_link
        .run("c_wake", CommandKind::Wake { machine: id.into() })
        .await;
    let woke = ok_record(&woke);
    assert_eq!(woke.state, MachineState::Running);
    assert_eq!(
        woke.last_wake,
        Some(WakeKind::Restored),
        "its memory came back"
    );
    assert_eq!(b.runtime.memory(id).unwrap(), memory);
}

#[tokio::test]
async fn a_prefetched_machine_is_released_again_without_a_write_back() {
    let mut cp = ControlPlane::start().await;
    let (_a, mut a_link) = host(&mut cp, true).await;
    let id = "m_prefetched";
    let at = resting(&cp, &mut a_link, id, true).await;
    a_link.run("c_release", release(id, at.seq)).await;

    // A prefetch brings it back asleep and doesn't wake it; nobody wakes it, so it's let go
    // again.
    let (b, mut b_link) = host(&mut cp, true).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = b_link
        .run("c_prefetch", come_back(id, &at, Arrival::Sleeping))
        .await;
    assert_eq!(ok_record(&back).state, MachineState::Sleeping);
    assert!(!b.runtime.running(id));
    let kept = cp.bucket.snapshots.lock().unwrap().len();
    let gone = b_link.run("c_release_b", release(id, at.seq)).await;
    assert_eq!(gone.outcome, Outcome::Ok { record: None });
    assert_eq!(
        cp.bucket.snapshots.lock().unwrap().len(),
        kept,
        "nothing was written back again"
    );
}

#[tokio::test]
async fn a_stopped_machine_is_written_back_once_and_comes_back_to_a_cold_boot() {
    let mut cp = ControlPlane::start().await;
    let (_a, mut a_link) = host(&mut cp, true).await;
    let id = "m_stopped";
    let at = resting(&cp, &mut a_link, id, false).await;
    // Once: nothing more while it stays stopped.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(cp.bucket.newest(id).map(|s| s.seq), Some(at.seq));
    a_link.run("c_release", release(id, at.seq)).await;

    let (_b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = b_link
        .run("c_fetch", come_back(id, &at, Arrival::Stopped))
        .await;
    assert_eq!(ok_record(&back).state, MachineState::Stopped);
    let woke = b_link
        .run("c_wake", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::ColdBoot));
}

#[tokio::test]
async fn nothing_is_released_while_it_runs_before_its_write_back_or_with_newer_writes() {
    let mut cp = ControlPlane::start().await;
    // Write-back off: nothing ever goes up.
    let (a, mut a_link) = host(&mut cp, false).await;
    let id = "m_kept";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    a_link
        .run(
            "c_create",
            CommandKind::Create {
                spec: Box::new(cache_spec(id)),
            },
        )
        .await;
    a.disks().write(id, "home/keep.txt", b"keep").await;
    let running = a_link.run("c_release_running", release(id, 1)).await;
    assert_eq!(error_code(&running), ErrorCode::InvalidState);
    a_link
        .run("c_sleep", CommandKind::Sleep { machine: id.into() })
        .await;
    let unsent = a_link.run("c_release_unsent", release(id, 1)).await;
    assert_eq!(error_code(&unsent), ErrorCode::InvalidState);
    assert!(a.disks().read(id, "home/keep.txt").await.is_some());
    // Still wakeable, with its memory.
    let woke = a_link
        .run("c_wake", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::Restored));

    // Written back at rest, then written to again: the snapshot isn't all of it any more.
    let (b, mut b_link) = host(&mut cp, true).await;
    let id = "m_newer";
    let at = resting(&cp, &mut b_link, id, true).await;
    b.disks()
        .write(id, "home/late.txt", b"after the snapshot")
        .await;
    let refused = b_link.run("c_release_newer", release(id, at.seq)).await;
    // Refused for the bytes not up yet, or for a newer snapshot that holds them.
    assert_eq!(error_code(&refused), ErrorCode::InvalidState);
    assert!(b.disks().read(id, "home/late.txt").await.is_some());
}

#[tokio::test]
async fn a_release_cut_short_is_finished_by_the_same_release_after_a_crash() {
    let mut cp = ControlPlane::start().await;
    let (mut a, mut a_link) = host_keeping(&mut cp, true, 0).await;
    let id = "m_crash";
    let at = resting(&cp, &mut a_link, id, true).await;

    // The erase fails part way (its volumes are gone, the runtime's files aren't).
    a.runtime.fail_next(
        machined::runtime::fake::Op::Delete,
        ErrorCode::Internal,
        "the disk went away",
    );
    let cut = a_link.run("c_release", release(id, at.seq)).await;
    assert_eq!(error_code(&cut), ErrorCode::Internal);
    // Nothing but the release touches it now: it lives in object storage.
    let wake = a_link
        .run("c_wake", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(error_code(&wake), ErrorCode::InvalidState);

    // machined crashes; the control plane sends the release again, under a new id.
    a.kill().await;
    a.start();
    let mut a_link = cp.next_link().await;
    let hello = a_link.hello().await;
    assert!(
        hello.iter().any(|r| r.id == id),
        "still held until finished"
    );
    let done = a_link.run("c_release_resent", release(id, at.seq)).await;
    assert_eq!(done.outcome, Outcome::Ok { record: None });

    // And it comes back whole from its snapshot.
    let (_b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = b_link
        .run("c_fetch", come_back(id, &at, Arrival::Sleeping))
        .await;
    assert_eq!(ok_record(&back).state, MachineState::Sleeping);
    let woke = b_link
        .run("c_wake_b", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::Restored));
}

#[tokio::test]
async fn a_wake_racing_a_release_either_wakes_it_here_or_finds_it_gone() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link) = host(&mut cp, true).await;
    let id = "m_race";
    let at = resting(&cp, &mut a_link, id, true).await;

    a_link.command("c_release", release(id, at.seq));
    a_link.command("c_wake", CommandKind::Wake { machine: id.into() });
    let mut replies = std::collections::HashMap::new();
    while replies.len() < 2 {
        if let HostMessage::Reply(r) = a_link.recv().await {
            replies.insert(r.command.clone(), r);
        }
    }
    let (released, woke) = (&replies["c_release"], &replies["c_wake"]);
    match &released.outcome {
        // Released first: the wake finds no machine here (the control plane brings it back:
        // its kept copy, untouched, is taken back in place).
        Outcome::Ok { .. } => {
            assert_eq!(error_code(woke), ErrorCode::NotFound);
            assert!(!a.runtime.running(id));
            a_link.send(ServerMessage::Keys {
                keys: vec![key(id, 1)],
            });
            let back = a_link.run("c_back", wake_from(id, &at, 1)).await;
            assert_eq!(ok_record(&back).state, MachineState::Running);
            assert!(back.fetched.as_ref().is_some_and(|f| f.kept));
        }
        // Woken first: it runs here and the release erased nothing.
        Outcome::Error { error } => {
            assert_eq!(error.code, ErrorCode::InvalidState);
            assert_eq!(ok_record(woke).state, MachineState::Running);
            assert!(a.runtime.running(id));
        }
    }
}

#[tokio::test]
async fn a_snapshot_the_control_plane_refuses_stays_here_until_one_is_kept() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link) = host(&mut cp, true).await;
    let id = "m_refused";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    *cp.bucket.refuse_next.lock().unwrap() = Some("the account is over its storage".into());
    a_link
        .run(
            "c_create",
            CommandKind::Create {
                spec: Box::new(cache_spec(id)),
            },
        )
        .await;
    a.disks().write(id, "home/work.txt", b"never lost").await;
    let slept = a_link
        .run("c_sleep", CommandKind::Sleep { machine: id.into() })
        .await;
    // The refusal costs a round; the next one is kept and holds everything.
    let at = cp.bucket.resting(id, ok_record(&slept).seq).await;
    a_link.run("c_release", release(id, at.seq)).await;
    let (b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    b_link
        .run("c_back", come_back(id, &at, Arrival::Sleeping))
        .await;
    assert_eq!(
        b.disks().read(id, "home/work.txt").await.as_deref(),
        Some(&b"never lost"[..])
    );
}

#[tokio::test]
async fn a_wake_from_a_snapshot_whose_packs_are_gone_fails_and_keeps_nothing() {
    let mut cp = ControlPlane::start().await;
    let (_a, mut a_link) = host(&mut cp, true).await;
    let id = "m_gone";
    let at = resting(&cp, &mut a_link, id, true).await;
    a_link.run("c_release", release(id, at.seq)).await;
    cp.bucket.objects.stored.lock().unwrap().clear();

    let (b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let refused = b_link
        .run("c_back", come_back(id, &at, Arrival::Sleeping))
        .await;
    assert_eq!(error_code(&refused), ErrorCode::Internal);
    assert!(b.disks().read(id, "home/anything").await.is_none());
    assert!(b.disks().snapshot_names(id).await.is_empty());
}

#[tokio::test]
async fn a_released_machine_woken_on_its_host_is_taken_back_in_place_in_one_command() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link) = host(&mut cp, true).await;
    let id = "m_back";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    a_link
        .run(
            "c_create",
            CommandKind::Create {
                spec: Box::new(cache_spec(id)),
            },
        )
        .await;
    a.disks()
        .write(id, "home/notes.txt", b"before the sleep")
        .await;
    a.runtime.dirty(id, 4096, b"state only in memory");
    let memory = a.runtime.memory(id).unwrap();
    let slept = a_link
        .run("c_sleep", CommandKind::Sleep { machine: id.into() })
        .await;
    let at = cp.bucket.resting(id, ok_record(&slept).seq).await;
    let released = a_link.run("c_release", release(id, at.seq)).await;
    assert_eq!(released.outcome, Outcome::Ok { record: None });

    // Released: the copy kept here is nothing the control plane can see or command.
    let wake = a_link
        .run("c_wake", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(error_code(&wake), ErrorCode::NotFound);

    // Its wake comes back here: taken back in place and woken, in one command.
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = a_link.run("c_back", wake_from(id, &at, 1)).await;
    let record = ok_record(&back);
    assert_eq!(record.state, MachineState::Running);
    assert_eq!(record.last_wake, Some(WakeKind::Restored));
    assert_eq!(a.runtime.memory(id).unwrap(), memory);
    let fetched = back.fetched.clone().expect("a report");
    assert!(fetched.kept && fetched.objects == 0, "{fetched:?}");
    assert_eq!(
        a.disks().read(id, "home/notes.txt").await.as_deref(),
        Some(&b"before the sleep"[..])
    );
    // It's the host's machine again: it writes back and can be released again.
    let slept = a_link
        .run("c_sleep_again", CommandKind::Sleep { machine: id.into() })
        .await;
    let again = cp.bucket.resting(id, ok_record(&slept).seq).await;
    let released = a_link.run("c_release_again", release(id, again.seq)).await;
    assert_eq!(released.outcome, Outcome::Ok { record: None });
}

#[tokio::test]
async fn a_kept_copy_is_never_taken_back_once_the_machine_moved_on_elsewhere() {
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link) = host(&mut cp, true).await;
    let id = "m_moved_on";
    let at = resting(&cp, &mut a_link, id, true).await;
    a_link.run("c_release", release(id, at.seq)).await;

    // Adopted on B, woken there, written to, and released from there.
    let (b, mut b_link) = host(&mut cp, true).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let on_b = b_link.run("c_b", wake_from(id, &at, 1)).await;
    assert_eq!(ok_record(&on_b).state, MachineState::Running);
    assert!(!on_b.fetched.as_ref().unwrap().kept);
    b.disks().write(id, "home/on_b.txt", b"written on b").await;
    let slept = b_link
        .run("c_b_sleep", CommandKind::Sleep { machine: id.into() })
        .await;
    let newer = cp.bucket.resting(id, ok_record(&slept).seq).await;
    b_link.run("c_b_release", release(id, newer.seq)).await;

    // Back on A from B's snapshot: A's copy is stale, so it goes and the snapshot is adopted.
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = a_link.run("c_a_back", wake_from(id, &newer, 1)).await;
    assert_eq!(ok_record(&back).state, MachineState::Running);
    assert!(!back.fetched.as_ref().unwrap().kept, "{:?}", back.fetched);
    assert_eq!(
        a.disks().read(id, "home/on_b.txt").await.as_deref(),
        Some(&b"written on b"[..])
    );

    // A new generation (a restore elsewhere) never takes a copy back either.
    let id = "m_restored";
    let at = resting(&cp, &mut a_link, id, true).await;
    a_link.run("c_release_2", release(id, at.seq)).await;
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 2)],
    });
    let back = a_link.run("c_gen", wake_from(id, &at, 2)).await;
    assert_eq!(ok_record(&back).generation, 2);
    assert!(!back.fetched.as_ref().unwrap().kept);

    // Forget: a copy the control plane knows is dead goes, whatever order it comes in, and
    // never touches a machine the host holds.
    let id = "m_forgotten";
    let at = resting(&cp, &mut a_link, id, true).await;
    a_link.run("c_release_3", release(id, at.seq)).await;
    let older = a_link.run("c_forget_older", forget(id, at.seq - 1)).await;
    assert_eq!(older.outcome, Outcome::Ok { record: None });
    assert!(
        a.disks().disks(id).is_some(),
        "an older snapshot's forget leaves it"
    );
    let gone = a_link.run("c_forget", forget(id, at.seq)).await;
    assert_eq!(gone.outcome, Outcome::Ok { record: None });
    assert!(a.disks().disks(id).is_none(), "its volumes are erased");
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = a_link.run("c_forgotten_back", wake_from(id, &at, 1)).await;
    assert!(!back.fetched.as_ref().unwrap().kept);
    let running = a_link.run("c_forget_running", forget(id, at.seq)).await;
    assert_eq!(running.outcome, Outcome::Ok { record: None });
    assert!(a.runtime.running(id), "forget never touches a held machine");
}

#[tokio::test]
async fn a_kept_copy_goes_with_a_restart_and_when_the_cache_needs_its_room() {
    let mut cp = ControlPlane::start().await;
    let (mut a, mut a_link) = host_keeping(&mut cp, true, 1).await;
    let id = "m_restart";
    let at = resting(&cp, &mut a_link, id, true).await;
    a_link.run("c_release", release(id, at.seq)).await;
    assert!(a.disks().disks(id).is_some(), "kept");

    // machined restarts: the copy's key went with it, so the copy goes too.
    a.kill().await;
    a.start();
    let mut a_link = cp.next_link().await;
    let hello = a_link.hello().await;
    assert!(hello.iter().all(|r| r.id != id), "a kept copy isn't held");
    assert!(a.disks().disks(id).is_none(), "erased at startup");
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = a_link.run("c_back", wake_from(id, &at, 1)).await;
    assert_eq!(ok_record(&back).last_wake, Some(WakeKind::Restored));
    assert!(!back.fetched.as_ref().unwrap().kept);

    // Room for one kept copy: keeping a second drops the first, whose wake then adopts.
    let first = "m_first";
    let first_at = resting(&cp, &mut a_link, first, true).await;
    a_link
        .run("c_release_first", release(first, first_at.seq))
        .await;
    let second = "m_second";
    let second_at = resting(&cp, &mut a_link, second, true).await;
    a_link
        .run("c_release_second", release(second, second_at.seq))
        .await;
    for _ in 0..100 {
        if a.disks().disks(first).is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        a.disks().disks(first).is_none(),
        "the oldest copy is erased"
    );
    a_link.send(ServerMessage::Keys {
        keys: vec![key(first, 1), key(second, 1)],
    });
    let back = a_link.run("c_first", wake_from(first, &first_at, 1)).await;
    assert_eq!(ok_record(&back).state, MachineState::Running);
    assert!(!back.fetched.as_ref().unwrap().kept);
    let back = a_link
        .run("c_second", wake_from(second, &second_at, 1))
        .await;
    assert!(back.fetched.as_ref().unwrap().kept);
}

//! A host's NVMe as a cache (docs/cache.md in the machines repo): a resting machine goes up to
//! object storage whole, is evicted only when that copy is current, comes back on another host
//! from its chain as it rested, and wakes with its memory.

mod common;

use std::time::Duration;

use common::*;
use machined_proto::{
    Arrival, CommandKind, ErrorCode, HostMessage, MachineState, Outcome, ReplicaObject,
    ReplicaPart, Reply, Secret, ServerMessage, Tier, WakeKind,
};

const ADDR: &str = "10.64.0.9";

fn cache_spec(id: &str) -> machined_proto::MachineSpec {
    machined_proto::MachineSpec {
        tier: Tier::Shared,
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

/// A replicating host uploading every 100 ms, started and past `hello`.
async fn host(cp: &mut ControlPlane, replicate: bool) -> (Host, Link) {
    let mut host = Host::replicating(cp);
    if replicate {
        host.config.replicate_every = Some(Duration::from_millis(100));
    }
    // Small ranges, so a fake object is fetched in several.
    host.config.fetch = machined::fetch::Fetch {
        parallel: 4,
        part: 1 << 20,
    };
    host.start();
    let mut link = cp.next_link().await;
    link.hello().await;
    (host, link)
}

/// The control plane's side of uploads: answers each with a URL, keeps what was stored.
struct Uploads<'a> {
    objects: &'a Objects,
    stored: Vec<ReplicaObject>,
}

impl Uploads<'_> {
    fn take(&mut self, link: &Link, message: HostMessage) -> Option<HostMessage> {
        match message {
            HostMessage::ReplicaUpload(object) => {
                let url = self.objects.url_for(&object);
                link.send(ServerMessage::ReplicaUrl {
                    object,
                    url: Secret(url),
                });
                None
            }
            HostMessage::ReplicaStored(object) => {
                self.stored.push(object);
                None
            }
            other => Some(other),
        }
    }

    /// Runs a command, serving uploads meanwhile.
    async fn run(&mut self, link: &mut Link, id: &str, kind: CommandKind) -> Reply {
        link.command(id, kind);
        loop {
            let m = link.recv().await;
            match self.take(link, m) {
                Some(HostMessage::Reply(reply)) if reply.command == id => return reply,
                Some(HostMessage::Record { .. }) | None => {}
                Some(m) => panic!("expected the reply to {id}, got {m:?}"),
            }
        }
    }

    /// Serves uploads until one holds the machine at rest as its record `seq` is now.
    async fn until_resting(&mut self, link: &mut Link, record_seq: u64) -> ReplicaObject {
        loop {
            if let Some(o) = self
                .stored
                .iter()
                .find(|o| o.resting_seq == Some(record_seq))
            {
                return o.clone();
            }
            let m = link.recv().await;
            self.take(link, m);
        }
    }

    fn parts(&self) -> Vec<ReplicaPart> {
        // The chain: the newest full send and everything after it.
        let start = self
            .stored
            .iter()
            .rposition(|o| o.base_seq.is_none())
            .expect("a full send");
        self.stored[start..]
            .iter()
            .map(|o| ReplicaPart {
                object: o.clone(),
                url: Secret(self.objects.url_for(o)),
            })
            .collect()
    }
}

fn evict(id: &str, seq: u64) -> CommandKind {
    CommandKind::Evict {
        machine: id.into(),
        seq,
    }
}

fn come_back(id: &str, parts: Vec<ReplicaPart>, arrive: Arrival) -> CommandKind {
    CommandKind::Prepare {
        spec: Box::new(cache_spec(id)),
        replica: parts,
        incoming_move: None,
        arrive,
    }
}

#[tokio::test]
async fn a_sleeping_machine_is_evicted_whole_and_wakes_elsewhere_with_its_memory() {
    let objects = Objects::start().await;
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link) = host(&mut cp, true).await;
    let id = "m_cold";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let mut up = Uploads {
        objects: &objects,
        stored: vec![],
    };
    let created = up
        .run(
            &mut a_link,
            "c_create",
            CommandKind::Create {
                spec: Box::new(cache_spec(id)),
            },
        )
        .await;
    assert_eq!(ok_record(&created).state, MachineState::Running);
    a.zfs()
        .write(id, "home/notes.txt", b"written before the sleep");
    a.runtime.dirty(id, 4096, b"state only in memory");
    let memory = a.runtime.memory(id).unwrap();

    let slept = up
        .run(
            &mut a_link,
            "c_sleep",
            CommandKind::Sleep { machine: id.into() },
        )
        .await;
    let slept = ok_record(&slept).clone();
    assert_eq!(slept.state, MachineState::Sleeping);
    let resting = up.until_resting(&mut a_link, slept.seq).await;

    // An eviction for anything but the newest replica as it rests now erases nothing.
    let wrong = up
        .run(&mut a_link, "c_evict_old", evict(id, resting.seq - 1))
        .await;
    assert_eq!(error_code(&wrong), ErrorCode::InvalidState);
    assert!(a.zfs().read(id, "home/notes.txt").is_some());

    let evicted = up.run(&mut a_link, "c_evict", evict(id, resting.seq)).await;
    assert_eq!(evicted.outcome, Outcome::Ok { record: None });
    assert!(
        a.zfs().read(id, "home/notes.txt").is_none(),
        "the local copy is gone"
    );
    assert!(a.zfs().snapshot_names(id).is_empty());
    // Again, under a new id: nothing to evict is a success.
    let again = up
        .run(&mut a_link, "c_evict_again", evict(id, resting.seq))
        .await;
    assert_eq!(again.outcome, Outcome::Ok { record: None });

    // A cold wake on another host: the chain comes back in parallel ranges, asleep.
    let (b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let before = objects
        .ranged_gets
        .load(std::sync::atomic::Ordering::SeqCst);
    let back = b_link
        .run("c_fetch", come_back(id, up.parts(), Arrival::Sleeping))
        .await;
    let record = ok_record(&back).clone();
    assert_eq!(record.state, MachineState::Sleeping);
    let fetched = back.fetched.clone().expect("a fetch report");
    assert_eq!(fetched.objects as usize, up.parts().len());
    assert!(fetched.parallel > 1, "{fetched:?}");
    assert!(
        objects
            .ranged_gets
            .load(std::sync::atomic::Ordering::SeqCst)
            > before
    );
    assert_eq!(
        b.zfs().read(id, "home/notes.txt").as_deref(),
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
async fn a_prefetched_machine_is_evicted_again_without_an_upload() {
    let objects = Objects::start().await;
    let mut cp = ControlPlane::start().await;
    let (_a, mut a_link) = host(&mut cp, true).await;
    let id = "m_prefetched";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let mut up = Uploads {
        objects: &objects,
        stored: vec![],
    };
    up.run(
        &mut a_link,
        "c_create",
        CommandKind::Create {
            spec: Box::new(cache_spec(id)),
        },
    )
    .await;
    let slept = up
        .run(
            &mut a_link,
            "c_sleep",
            CommandKind::Sleep { machine: id.into() },
        )
        .await;
    let resting = up.until_resting(&mut a_link, ok_record(&slept).seq).await;
    up.run(&mut a_link, "c_evict", evict(id, resting.seq)).await;

    // A prefetch brings it back asleep and doesn't wake it; nobody wakes it, so it goes again.
    let (b, mut b_link) = host(&mut cp, true).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = b_link
        .run("c_prefetch", come_back(id, up.parts(), Arrival::Sleeping))
        .await;
    assert_eq!(ok_record(&back).state, MachineState::Sleeping);
    assert!(!b.runtime.running(id));
    let mut b_up = Uploads {
        objects: &objects,
        stored: vec![],
    };
    let gone = b_up
        .run(&mut b_link, "c_evict_b", evict(id, resting.seq))
        .await;
    assert_eq!(gone.outcome, Outcome::Ok { record: None });
    assert!(b_up.stored.is_empty(), "nothing went up again");
}

#[tokio::test]
async fn a_stopped_machine_goes_up_once_and_comes_back_to_a_cold_boot() {
    let objects = Objects::start().await;
    let mut cp = ControlPlane::start().await;
    let (_a, mut a_link) = host(&mut cp, true).await;
    let id = "m_stopped";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let mut up = Uploads {
        objects: &objects,
        stored: vec![],
    };
    up.run(
        &mut a_link,
        "c_create",
        CommandKind::Create {
            spec: Box::new(cache_spec(id)),
        },
    )
    .await;
    let stopped = up
        .run(
            &mut a_link,
            "c_stop",
            CommandKind::Stop { machine: id.into() },
        )
        .await;
    let resting = up.until_resting(&mut a_link, ok_record(&stopped).seq).await;
    // Once: no further upload while it stays stopped.
    tokio::time::sleep(Duration::from_millis(400)).await;
    while let Ok(m) = tokio::time::timeout(Duration::from_millis(50), a_link.recv()).await {
        up.take(&a_link, m);
    }
    assert_eq!(up.stored.last().map(|o| o.seq), Some(resting.seq));
    up.run(&mut a_link, "c_evict", evict(id, resting.seq)).await;

    let (_b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = b_link
        .run("c_fetch", come_back(id, up.parts(), Arrival::Stopped))
        .await;
    assert_eq!(ok_record(&back).state, MachineState::Stopped);
    let woke = b_link
        .run("c_wake", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::ColdBoot));
}

#[tokio::test]
async fn nothing_is_evicted_while_it_runs_or_before_its_upload() {
    let mut cp = ControlPlane::start().await;
    // Replication off: nothing ever goes up.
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
    a.zfs().write(id, "home/keep.txt", b"keep");
    let running = a_link.run("c_evict_running", evict(id, 1)).await;
    assert_eq!(error_code(&running), ErrorCode::InvalidState);
    a_link
        .run("c_sleep", CommandKind::Sleep { machine: id.into() })
        .await;
    let unsent = a_link.run("c_evict_unsent", evict(id, 1)).await;
    assert_eq!(error_code(&unsent), ErrorCode::InvalidState);
    assert!(a.zfs().read(id, "home/keep.txt").is_some());
    // Still wakeable, with its memory.
    let woke = a_link
        .run("c_wake", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::Restored));
}

#[tokio::test]
async fn an_eviction_cut_short_is_finished_by_the_same_eviction_after_a_crash() {
    let objects = Objects::start().await;
    let mut cp = ControlPlane::start().await;
    let (mut a, mut a_link) = host(&mut cp, true).await;
    let id = "m_crash";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let mut up = Uploads {
        objects: &objects,
        stored: vec![],
    };
    up.run(
        &mut a_link,
        "c_create",
        CommandKind::Create {
            spec: Box::new(cache_spec(id)),
        },
    )
    .await;
    let slept = up
        .run(
            &mut a_link,
            "c_sleep",
            CommandKind::Sleep { machine: id.into() },
        )
        .await;
    let resting = up.until_resting(&mut a_link, ok_record(&slept).seq).await;

    // The erase fails part way (its datasets are gone, the runtime's files aren't).
    a.runtime.fail_next(
        machined::runtime::fake::Op::Delete,
        ErrorCode::Internal,
        "the disk went away",
    );
    let cut = up.run(&mut a_link, "c_evict", evict(id, resting.seq)).await;
    assert_eq!(error_code(&cut), ErrorCode::Internal);
    // Nothing but the eviction touches it now: it lives in object storage.
    let wake = up
        .run(
            &mut a_link,
            "c_wake",
            CommandKind::Wake { machine: id.into() },
        )
        .await;
    assert_eq!(error_code(&wake), ErrorCode::InvalidState);

    // machined crashes; the control plane sends the eviction again, under a new id.
    a.kill().await;
    a.start();
    let mut a_link = cp.next_link().await;
    let hello = a_link.hello().await;
    assert!(
        hello.iter().any(|r| r.id == id),
        "still held until finished"
    );
    let done = up
        .run(&mut a_link, "c_evict_resent", evict(id, resting.seq))
        .await;
    assert_eq!(done.outcome, Outcome::Ok { record: None });

    // And it comes back whole from the chain.
    let (_b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let back = b_link
        .run("c_fetch", come_back(id, up.parts(), Arrival::Sleeping))
        .await;
    assert_eq!(ok_record(&back).state, MachineState::Sleeping);
    let woke = b_link
        .run("c_wake_b", CommandKind::Wake { machine: id.into() })
        .await;
    assert_eq!(ok_record(&woke).last_wake, Some(WakeKind::Restored));
}

#[tokio::test]
async fn a_wake_racing_an_eviction_either_wakes_it_here_or_finds_it_gone() {
    let objects = Objects::start().await;
    let mut cp = ControlPlane::start().await;
    let (a, mut a_link) = host(&mut cp, true).await;
    let id = "m_race";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let mut up = Uploads {
        objects: &objects,
        stored: vec![],
    };
    up.run(
        &mut a_link,
        "c_create",
        CommandKind::Create {
            spec: Box::new(cache_spec(id)),
        },
    )
    .await;
    let slept = up
        .run(
            &mut a_link,
            "c_sleep",
            CommandKind::Sleep { machine: id.into() },
        )
        .await;
    let resting = up.until_resting(&mut a_link, ok_record(&slept).seq).await;

    a_link.command("c_evict", evict(id, resting.seq));
    a_link.command("c_wake", CommandKind::Wake { machine: id.into() });
    let mut replies = std::collections::HashMap::new();
    while replies.len() < 2 {
        let m = a_link.recv().await;
        if let Some(HostMessage::Reply(r)) = up.take(&a_link, m) {
            replies.insert(r.command.clone(), r);
        }
    }
    let (evicted, woke) = (&replies["c_evict"], &replies["c_wake"]);
    match &evicted.outcome {
        // Evicted first: the wake finds no machine here (the control plane wakes it cold).
        Outcome::Ok { .. } => {
            assert_eq!(error_code(woke), ErrorCode::NotFound);
            assert!(
                a.zfs()
                    .read(id, machined::runtime::fake::CHECKPOINT_FILE)
                    .is_none()
            );
        }
        // Woken first: it runs here and the eviction erased nothing.
        Outcome::Error { error } => {
            assert_eq!(error.code, ErrorCode::InvalidState);
            assert_eq!(ok_record(woke).state, MachineState::Running);
            assert!(a.runtime.running(id));
        }
    }
}

#[tokio::test]
async fn a_cold_wake_fetches_whole_objects_from_a_store_without_ranges_and_refuses_bad_bytes() {
    let objects = Objects::start().await;
    let mut cp = ControlPlane::start().await;
    let (_a, mut a_link) = host(&mut cp, true).await;
    let id = "m_noranges";
    a_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    let mut up = Uploads {
        objects: &objects,
        stored: vec![],
    };
    up.run(
        &mut a_link,
        "c_create",
        CommandKind::Create {
            spec: Box::new(cache_spec(id)),
        },
    )
    .await;
    let slept = up
        .run(
            &mut a_link,
            "c_sleep",
            CommandKind::Sleep { machine: id.into() },
        )
        .await;
    let resting = up.until_resting(&mut a_link, ok_record(&slept).seq).await;
    up.run(&mut a_link, "c_evict", evict(id, resting.seq)).await;

    let (b, mut b_link) = host(&mut cp, false).await;
    b_link.send(ServerMessage::Keys {
        keys: vec![key(id, 1)],
    });
    // A wrong hash fails the prepare, and nothing it received stays.
    let mut tampered = up.parts();
    tampered[0].object.sha256 = Some("00".repeat(32));
    let refused = b_link
        .run("c_bad", come_back(id, tampered, Arrival::Sleeping))
        .await;
    assert_eq!(error_code(&refused), ErrorCode::Internal);
    assert!(b.zfs().snapshot_names(id).is_empty());

    objects
        .ranges
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let back = b_link
        .run("c_whole", come_back(id, up.parts(), Arrival::Sleeping))
        .await;
    assert_eq!(ok_record(&back).state, MachineState::Sleeping);
    assert_eq!(back.fetched.unwrap().parallel, 1);
}

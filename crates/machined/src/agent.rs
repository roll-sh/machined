//! The host's truth: runs commands against the runtime, stores every record change, and sends
//! it up the link (when there is one).

mod commands;
mod pressure;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::SystemTime;

use anyhow::Context;
use machined_proto::{
    Cause, Command, ErrorCode, Hello, HostError, HostFacts, HostMessage, HostUsage, MachineRecord,
    MachineState, MachineUsage, Outcome, PROTOCOL_VERSION, Reply, Usage,
};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::config::Config;
use crate::runtime::{Machine, Observed, Runtime};
use crate::store::{Store, Stored};
use crate::usage;

const DRAINING: &str = "draining";

pub struct Agent<R> {
    config: Config,
    runtime: Arc<R>,
    host_id: String,
    incarnation: String,
    shared: Mutex<Shared>,
    draining: AtomicBool,
    /// One command at a time per machine; a repeated command id waits here for the first.
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    cpu_seen: Mutex<HashMap<String, u64>>,
}

/// The store and the link's outbox sit under one lock, so records reach the link in the order
/// they were stored, and a `hello` holds every record stored before it.
struct Shared {
    store: Store,
    outbox: Option<mpsc::Sender<HostMessage>>,
}

impl Shared {
    fn send(&mut self, message: HostMessage) {
        if let Some(tx) = &self.outbox
            && tx.try_send(message).is_err()
        {
            // A full or closed link: dropping the sender ends it, and the next one starts with
            // a hello that holds every record.
            warn!("the link fell behind or closed; it will reconnect");
            self.outbox = None;
        }
    }
}

/// What a command did to its machine.
enum Change {
    /// Nothing to store; the reply carries the current record, if any.
    Unchanged(Option<MachineRecord>),
    Put(Box<Stored>),
    Removed(String),
}

fn host_error(code: ErrorCode, message: impl Into<String>) -> HostError {
    HostError {
        code,
        message: message.into(),
    }
}

impl<R: Runtime> Agent<R> {
    pub fn new(
        config: Config,
        runtime: Arc<R>,
        store: Store,
        host_id: String,
    ) -> anyhow::Result<Agent<R>> {
        let draining = store.flag(DRAINING)?;
        let incarnation = store.incarnation()?;
        Ok(Agent {
            config,
            runtime,
            host_id,
            incarnation,
            shared: Mutex::new(Shared {
                store,
                outbox: None,
            }),
            draining: AtomicBool::new(draining),
            locks: Mutex::default(),
            cpu_seen: Mutex::default(),
        })
    }

    fn shared(&self) -> MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub async fn facts(&self) -> HostFacts {
        usage::facts(
            &self.runtime.host().await,
            self.runtime.kind(),
            self.runtime.tiers(),
        )
    }

    /// A new link: queues `hello` with every record, then routes changes to it.
    pub async fn connect(&self, tx: mpsc::Sender<HostMessage>) -> anyhow::Result<()> {
        let facts = self.facts().await;
        let mut shared = self.shared();
        let machines = shared
            .store
            .machines()?
            .into_iter()
            .map(|m| m.record)
            .collect();
        tx.try_send(HostMessage::Hello(Hello {
            protocol: PROTOCOL_VERSION,
            host_id: self.host_id.clone(),
            incarnation: self.incarnation.clone(),
            draining: self.draining(),
            facts,
            machines,
        }))
        .context("queueing hello")?;
        shared.outbox = Some(tx);
        Ok(())
    }

    pub fn disconnect(&self) {
        self.shared().outbox = None;
    }

    pub fn set_draining(&self, drain: bool) {
        self.draining.store(drain, Ordering::SeqCst);
        if let Err(e) = self.shared().store.set_flag(DRAINING, drain) {
            warn!(error = %e, "storing the drain flag");
        }
        info!(drain, "drain");
    }

    fn draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Brings stored records in line with what the runtime has. At startup this covers a host
    /// reboot (running machines are gone; checkpoints on disk stay) and a crash mid-command.
    pub async fn reconcile(&self) -> anyhow::Result<()> {
        let stored = self.shared().store.machines()?;
        let machines: Vec<Machine<'_>> = stored
            .iter()
            .map(|m| Machine {
                spec: &m.spec,
                slot: m.slot,
            })
            .collect();
        self.runtime
            .adopt(&machines)
            .await
            .context("setting up the host")?;
        let observed = self.runtime.list().await?;
        for mut m in stored {
            let seen = observed.iter().find(|o| o.id == m.spec.id);
            if settle(&mut m.record, seen, "the host or machined restarted") {
                info!(machine = %m.spec.id, state = ?m.record.state, "reconciled");
                self.store_record(&mut m, Cause::HostRestart)?;
            }
        }
        for o in observed {
            if self.shared().store.machine(&o.id)?.is_none() {
                warn!(machine = %o.id, "the runtime holds a machine with no record");
            }
        }
        Ok(())
    }

    fn machine_lock(&self, id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        locks.retain(|_, l| Arc::strong_count(l) > 1);
        locks.entry(id.to_string()).or_default().clone()
    }

    /// Runs one command, at most once per id, and replies after its record is stored.
    pub async fn handle(&self, command: Command) {
        let lock = self.machine_lock(command.kind.machine());
        let _guard = lock.lock().await;
        let stored_reply = self.shared().store.reply(&command.id);
        match stored_reply {
            Ok(Some(reply)) => {
                info!(command = %command.id, "repeated command; sending its stored reply");
                self.shared().send(HostMessage::Reply(reply));
                return;
            }
            Ok(None) => {}
            Err(e) => {
                warn!(command = %command.id, error = %e, "reading the stored reply");
                return;
            }
        }
        let op = commands::op_name(&command.kind);
        let machine = command.kind.machine().to_string();
        info!(command = %command.id, %machine, op, "command");
        let (change, result) = match self.execute(&command.id, command.kind).await {
            Ok(done) => done,
            Err(e) => {
                // The store failed: reply nothing, so the control plane asks again.
                warn!(command = %command.id, error = %e, "command failed on the host");
                return;
            }
        };
        if let Err(e) = &result {
            warn!(command = %command.id, %machine, op, code = ?e.code, error = %e.message, "command failed");
        }
        if let Err(e) = self.finish(&command.id, change, result) {
            warn!(command = %command.id, error = %e, "storing the reply");
        }
    }

    /// Stores the change and the reply in one transaction, then sends the record and the reply.
    fn finish(
        &self,
        command: &str,
        change: Change,
        result: Result<(), HostError>,
    ) -> anyhow::Result<()> {
        let mut shared = self.shared();
        let tx = shared.store.transaction()?;
        let (record, put) = match change {
            Change::Unchanged(record) => (record, false),
            Change::Put(mut m) => {
                m.record.last_cause = Some(Cause::Command {
                    command: command.to_string(),
                });
                tx.put(&mut m)?;
                (Some(m.record), true)
            }
            Change::Removed(id) => {
                tx.remove(&id)?;
                (None, false)
            }
        };
        let reply = Reply {
            command: command.to_string(),
            outcome: match result {
                Ok(()) => Outcome::Ok {
                    record: record.clone(),
                },
                Err(error) => Outcome::Error { error },
            },
        };
        tx.save_reply(&reply)?;
        tx.commit()?;
        if let (Some(record), true) = (record, put) {
            shared.send(HostMessage::Record {
                record,
                cause: Cause::Command {
                    command: command.to_string(),
                },
            });
        }
        shared.send(HostMessage::Reply(reply));
        Ok(())
    }

    /// Gives a new machine the lowest free slot and stores it, under one lock so concurrent
    /// creates never pick the same slot. False when every slot is taken.
    fn store_new(&self, machine: &mut Stored, command: &str) -> anyhow::Result<bool> {
        let mut shared = self.shared();
        let Some(slot) = shared.store.free_slot()? else {
            return Ok(false);
        };
        machine.slot = slot;
        machine.record.last_cause = Some(Cause::Command {
            command: command.to_string(),
        });
        let tx = shared.store.transaction()?;
        tx.put(machine)?;
        tx.commit()?;
        shared.send(HostMessage::Record {
            record: machine.record.clone(),
            cause: Cause::Command {
                command: command.to_string(),
            },
        });
        Ok(true)
    }

    /// Stores a record change outside a command, with its cause, and sends it.
    fn store_record(&self, machine: &mut Stored, cause: Cause) -> anyhow::Result<()> {
        machine.record.last_cause = Some(cause.clone());
        let mut shared = self.shared();
        let tx = shared.store.transaction()?;
        tx.put(machine)?;
        tx.commit()?;
        shared.send(HostMessage::Record {
            record: machine.record.clone(),
            cause,
        });
        Ok(())
    }

    /// Every `usage_interval`: relieve memory pressure, notice machines that exited, and report
    /// usage.
    pub async fn usage_loop(self: Arc<Self>) -> anyhow::Result<()> {
        let mut tick = tokio::time::interval(self.config.usage_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Err(e) = self.relieve_pressure().await {
                warn!(error = %e, "relieving memory pressure");
            }
            if let Err(e) = self.notice_exits().await {
                warn!(error = %e, "checking machines");
            }
            let usage = self.usage().await;
            self.shared().send(HostMessage::Usage(usage));
        }
    }

    async fn usage(&self) -> Usage {
        let host = self.runtime.host().await;
        let sandboxes = self.runtime.usage().await;
        let mut seen = self.cpu_seen.lock().unwrap_or_else(|e| e.into_inner());
        let machines = sandboxes
            .into_iter()
            .map(|s| {
                let before = seen.insert(s.id.clone(), s.cpu_total_ms).unwrap_or(0);
                MachineUsage {
                    // A restarted sandbox counts from zero again.
                    cpu_ms: s.cpu_total_ms.checked_sub(before).unwrap_or(s.cpu_total_ms),
                    memory_bytes: s.memory_bytes,
                    id: s.id,
                }
            })
            .collect::<Vec<_>>();
        seen.retain(|id, _| machines.iter().any(|m| &m.id == id));
        Usage {
            at: humantime::format_rfc3339_seconds(SystemTime::now()).to_string(),
            host: HostUsage {
                memory_used_bytes: host
                    .memory_total_bytes
                    .saturating_sub(host.memory_available_bytes),
                memory_available_bytes: host.memory_available_bytes,
                cpu_load: host.load_one / f64::from(host.cpus.max(1)),
                disk_free_bytes: host.disk_free_bytes,
                draining: self.draining(),
            },
            machines,
        }
    }

    /// Records machines whose sandbox ended on its own.
    async fn notice_exits(&self) -> anyhow::Result<()> {
        let observed = self.runtime.list().await?;
        let running: Vec<Stored> = self
            .shared()
            .store
            .machines()?
            .into_iter()
            .filter(|m| m.record.state == MachineState::Running)
            .collect();
        for m in running {
            if observed.iter().any(|o| o.id == m.spec.id && o.running) {
                continue;
            }
            let lock = self.machine_lock(&m.spec.id);
            let Ok(_guard) = lock.try_lock() else {
                continue; // A command is working on it.
            };
            // Read again under the lock: the command before may have changed it.
            let Some(mut m) = self.shared().store.machine(&m.spec.id)? else {
                continue;
            };
            let seen = self.runtime.list().await?;
            let seen = seen.iter().find(|o| o.id == m.spec.id);
            if m.record.state == MachineState::Running
                && settle(&mut m.record, seen, "the machine's processes exited")
            {
                info!(machine = %m.spec.id, "the machine exited");
                m.record.disk_used_bytes = self.runtime.disk_used(&m.spec.id).await;
                self.store_record(&mut m, Cause::Exited)?;
            }
        }
        Ok(())
    }
}

/// Sets the record's state from what the runtime shows. True when it changed.
fn settle(record: &mut MachineRecord, seen: Option<&Observed>, why: &str) -> bool {
    let running = seen.is_some_and(|o| o.running);
    let checkpoint = seen.is_some_and(|o| o.checkpoint);
    let (state, error) = match (record.state, running, checkpoint) {
        (_, true, _) => (MachineState::Running, None),
        (MachineState::Running, false, _) => (
            MachineState::Stopped,
            Some(host_error(ErrorCode::Internal, why)),
        ),
        (MachineState::Sleeping, false, true) => return false,
        (MachineState::Sleeping, false, false) => (
            MachineState::Stopped,
            Some(host_error(ErrorCode::Internal, "the checkpoint is gone")),
        ),
        (MachineState::Creating, false, _) => (
            MachineState::Failed,
            Some(host_error(
                ErrorCode::Internal,
                "machined restarted while creating the machine",
            )),
        ),
        (MachineState::Stopped | MachineState::Failed, false, _) => return false,
    };
    if record.state == state {
        return false;
    }
    record.state = state;
    record.error = error;
    true
}

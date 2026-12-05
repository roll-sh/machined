//! One function per command: what it does to the runtime and to the machine's record.

use machined_proto::{
    CommandKind, Env, ErrorCode, HostError, MachineRecord, MachineSpec, MachineState, Tier,
    WakeKind,
};
use tracing::{info, warn};

use super::{Agent, Change, host_error, settle};
use crate::runtime::{Machine, Runtime, RuntimeError, VM_OVERHEAD_MIB};
use crate::store::Stored;

type Done = (Change, Result<(), HostError>);

pub(super) fn op_name(kind: &CommandKind) -> &'static str {
    match kind {
        CommandKind::Create { .. } => "create",
        CommandKind::Start { .. } => "start",
        CommandKind::Stop { .. } => "stop",
        CommandKind::Sleep { .. } => "sleep",
        CommandKind::Wake { .. } => "wake",
        CommandKind::Delete { .. } => "delete",
    }
}

fn machine(m: &Stored) -> Machine<'_> {
    Machine {
        spec: &m.spec,
        slot: m.slot,
    }
}

fn unchanged(m: Stored) -> Done {
    (Change::Unchanged(Some(m.record)), Ok(()))
}

fn refuse(code: ErrorCode, message: impl Into<String>) -> Done {
    (Change::Unchanged(None), Err(host_error(code, message)))
}

fn invalid(m: &Stored, op: &str) -> Done {
    let state = serde_json::to_value(m.record.state)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default();
    refuse(
        ErrorCode::InvalidState,
        format!("can't {op} a machine that is {state}"),
    )
}

impl<R: Runtime> Agent<R> {
    /// Runs the command. `Err` only when the store fails; the command's own failure is the
    /// `Result` in [`Done`].
    pub(super) async fn execute(&self, command: &str, kind: CommandKind) -> anyhow::Result<Done> {
        if let CommandKind::Create { spec } = kind {
            return self.create(command, *spec).await;
        }
        let id = kind.machine().to_string();
        let Some(m) = self.shared().store.machine(&id)? else {
            return Ok(match kind {
                CommandKind::Delete { .. } => (Change::Unchanged(None), Ok(())),
                _ => refuse(ErrorCode::NotFound, format!("no machine {id} on this host")),
            });
        };
        Ok(match kind {
            CommandKind::Create { .. } => unreachable!("handled above"),
            CommandKind::Start { env, .. } => self.start(m, env).await,
            CommandKind::Stop { .. } => self.stop(m).await,
            CommandKind::Sleep { .. } => self.sleep(m).await,
            CommandKind::Wake { .. } => self.wake(m).await,
            CommandKind::Delete { .. } => self.delete(m).await,
        })
    }

    async fn create(&self, command: &str, spec: MachineSpec) -> anyhow::Result<Done> {
        if let Some(m) = self.shared().store.machine(&spec.id)? {
            return Ok(unchanged(m));
        }
        if self.draining() {
            return Ok(refuse(
                ErrorCode::Draining,
                "the host is draining and takes no new machines",
            ));
        }
        if let Err(message) = spec.validate() {
            return Ok(refuse(ErrorCode::InvalidSpec, message));
        }
        // Never on another runtime: a tier is a promise about isolation and price.
        if !self.runtime.tiers().contains(&spec.tier) {
            return Ok(refuse(
                ErrorCode::NoCapacity,
                format!("this host doesn't run {} machines", spec.tier.as_str()),
            ));
        }
        let host = self.runtime.host().await;
        // A VM's memory is reserved: it must fit besides the floor kept for the host.
        let reserved = match spec.tier {
            Tier::Shared => 0,
            Tier::Vm => (spec.size.memory_mb + VM_OVERHEAD_MIB) << 20,
        };
        if host.memory_available_bytes < self.config.pressure_available_bytes + reserved {
            return Ok(refuse(
                ErrorCode::NoCapacity,
                format!(
                    "the host has {} MiB of memory available",
                    host.memory_available_bytes >> 20
                ),
            ));
        }
        if host.disk_free_bytes < u64::from(spec.size.disk_gb) << 30 {
            return Ok(refuse(
                ErrorCode::NoCapacity,
                format!(
                    "the host has {} GiB of disk free",
                    host.disk_free_bytes >> 30
                ),
            ));
        }
        let mut m = Stored {
            record: MachineRecord {
                id: spec.id.clone(),
                seq: 0,
                state: MachineState::Creating,
                image: spec.image.clone(),
                size: spec.size,
                tier: spec.tier,
                last_wake: None,
                disk_used_bytes: 0,
                error: None,
                last_cause: None,
                updated_at: String::new(),
            },
            spec,
            slot: 0,
        };
        if !self.store_new(&mut m, command)? {
            return Ok(refuse(ErrorCode::NoCapacity, "the host has no free slots"));
        }
        let result = self.runtime.create(machine(&m)).await;
        if result.is_err() {
            // Take down whatever was made; the failed record stays until a delete.
            if let Err(e) = self.runtime.delete(&m.spec.id, m.slot).await {
                warn!(machine = %m.spec.id, error = %e, "cleaning up a failed create");
            }
        }
        Ok(self.finish_op(m, result, MachineState::Running, None).await)
    }

    async fn start(&self, mut m: Stored, env: Option<Env>) -> Done {
        match m.record.state {
            // Already running: a new env is kept for the next boot.
            MachineState::Running => {
                return match env {
                    Some(env) if env != m.spec.env => {
                        m.spec.env = env;
                        (Change::Put(Box::new(m)), Ok(()))
                    }
                    _ => unchanged(m),
                };
            }
            MachineState::Stopped | MachineState::Failed => {}
            MachineState::Sleeping | MachineState::Creating => return invalid(&m, "start"),
        }
        if let Some(env) = env {
            m.spec.env = env;
        }
        let result = self.runtime.start(machine(&m)).await;
        self.finish_op(m, result, MachineState::Running, None).await
    }

    async fn stop(&self, m: Stored) -> Done {
        let result = match m.record.state {
            MachineState::Stopped => return unchanged(m),
            MachineState::Sleeping => self.runtime.drop_checkpoint(&m.spec.id).await,
            _ => self.runtime.stop(&m.spec.id).await,
        };
        self.finish_op(m, result, MachineState::Stopped, None).await
    }

    async fn sleep(&self, m: Stored) -> Done {
        match m.record.state {
            MachineState::Sleeping => return unchanged(m),
            MachineState::Running => {}
            _ => return invalid(&m, "sleep"),
        }
        let result = self.runtime.checkpoint(&m.spec.id).await;
        self.finish_op(m, result, MachineState::Sleeping, None)
            .await
    }

    async fn wake(&self, m: Stored) -> Done {
        match m.record.state {
            MachineState::Running => return unchanged(m),
            MachineState::Creating => return invalid(&m, "wake"),
            MachineState::Sleeping => {
                match self.runtime.restore(machine(&m)).await {
                    Ok(()) => {
                        return self
                            .finish_op(m, Ok(()), MachineState::Running, Some(WakeKind::Restored))
                            .await;
                    }
                    Err(e) => {
                        warn!(machine = %m.spec.id, error = %e, "restore failed; cold-booting");
                    }
                }
                if let Err(e) = self.runtime.drop_checkpoint(&m.spec.id).await {
                    warn!(machine = %m.spec.id, error = %e, "dropping the checkpoint");
                }
            }
            // Stopped, or failed: there's no checkpoint, so waking is a cold boot.
            MachineState::Stopped | MachineState::Failed => {}
        }
        let result = self.runtime.start(machine(&m)).await;
        self.finish_op(m, result, MachineState::Running, Some(WakeKind::ColdBoot))
            .await
    }

    async fn delete(&self, m: Stored) -> Done {
        match self.runtime.delete(&m.spec.id, m.slot).await {
            Ok(()) => {
                info!(machine = %m.spec.id, "deleted");
                (Change::Removed(m.spec.id), Ok(()))
            }
            Err(e) => self.finish_op(m, Err(e), MachineState::Stopped, None).await,
        }
    }

    /// On success, moves the record to `state`. On failure, the record follows what the
    /// runtime shows (a create that failed is `failed`), and the reply carries the error.
    async fn finish_op(
        &self,
        mut m: Stored,
        result: Result<(), RuntimeError>,
        state: MachineState,
        wake: Option<WakeKind>,
    ) -> Done {
        let result = match result {
            Ok(()) => {
                m.record.state = state;
                m.record.error = None;
                if wake.is_some() {
                    m.record.last_wake = wake;
                }
                Ok(())
            }
            Err(e) => {
                let error = HostError::from(e);
                if m.record.state == MachineState::Creating {
                    m.record.state = MachineState::Failed;
                    m.record.error = Some(error.clone());
                } else {
                    let seen = self.runtime.list().await.unwrap_or_default();
                    let seen = seen.iter().find(|o| o.id == m.spec.id);
                    settle(&mut m.record, seen, &error.message);
                }
                Err(error)
            }
        };
        m.record.disk_used_bytes = self.runtime.disk_used(&m.spec.id).await;
        (Change::Put(Box::new(m)), result)
    }
}

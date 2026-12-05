//! Memory isn't reserved per machine, so the host can run short. When it does, machined stops
//! the machine using the most memory, then checks again.

use machined_proto::{Cause, ErrorCode, MachineState};
use tracing::warn;

use super::{Agent, host_error};
use crate::runtime::Runtime;

impl<R: Runtime> Agent<R> {
    pub(super) async fn relieve_pressure(&self) -> anyhow::Result<()> {
        let floor = self.config.pressure_available_bytes;
        loop {
            let host = self.runtime.host().await;
            if host.memory_available_bytes >= floor {
                return Ok(());
            }
            let mut usage = self.runtime.usage().await;
            usage.sort_by_key(|u| std::cmp::Reverse(u.memory_bytes));
            let mut stopped = false;
            for heaviest in usage {
                let lock = self.machine_lock(&heaviest.id);
                let Ok(_guard) = lock.try_lock() else {
                    continue; // A command is working on it; take the next.
                };
                let Some(mut m) = self.shared().store.machine(&heaviest.id)? else {
                    continue;
                };
                if m.record.state != MachineState::Running {
                    continue;
                }
                let message = format!(
                    "stopped: the host was short of memory ({} MiB available, under {} MiB), \
                     and this machine used the most ({} MiB)",
                    host.memory_available_bytes >> 20,
                    floor >> 20,
                    heaviest.memory_bytes >> 20,
                );
                warn!(machine = %m.spec.id, memory_mib = heaviest.memory_bytes >> 20, "memory pressure: stopping the heaviest machine");
                if let Err(e) = self.runtime.stop(&m.spec.id).await {
                    warn!(machine = %m.spec.id, error = %e, "stopping under memory pressure");
                    continue;
                }
                m.record.state = MachineState::Stopped;
                m.record.error = Some(host_error(ErrorCode::NoCapacity, message));
                m.record.disk_used_bytes = self.runtime.disk_used(&m.spec.id).await;
                self.store_record(&mut m, Cause::MemoryPressure)?;
                stopped = true;
                break;
            }
            if !stopped {
                warn!(
                    available_mib = host.memory_available_bytes >> 20,
                    "memory pressure, but no machine could be stopped"
                );
                return Ok(());
            }
        }
    }
}

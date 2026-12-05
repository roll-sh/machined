//! An in-memory runtime for tests: nothing runs, but every state change is tracked, and any
//! operation can be made to fail.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use machined_proto::{ErrorCode, RuntimeKind, Tier};

use super::{HostStats, Machine, Observed, Result, Runtime, RuntimeError, SandboxUsage};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    Create,
    Start,
    Stop,
    Checkpoint,
    Restore,
    Delete,
}

#[derive(Clone, Debug, Default)]
struct FakeMachine {
    running: bool,
    checkpoint: bool,
    broken_checkpoint: bool,
    memory_bytes: u64,
    cpu_ms: u64,
}

#[derive(Default)]
struct State {
    machines: BTreeMap<String, FakeMachine>,
    fail_next: HashMap<Op, RuntimeError>,
    calls: HashMap<Op, usize>,
}

pub struct Fake {
    state: Mutex<State>,
    tiers: Vec<Tier>,
    memory_total: u64,
    /// What the host uses besides machines.
    base_used: u64,
}

const DEFAULT_MACHINE_MEMORY: u64 = 64 << 20;

impl Default for Fake {
    fn default() -> Fake {
        Fake::new()
    }
}

impl Fake {
    /// Runs every tier.
    pub fn new() -> Fake {
        Fake::with_tiers(&[Tier::Shared, Tier::Vm])
    }

    pub fn with_tiers(tiers: &[Tier]) -> Fake {
        Fake {
            state: Mutex::default(),
            tiers: tiers.to_vec(),
            memory_total: 16 << 30,
            base_used: 1 << 30,
        }
    }

    /// The next call of `op` fails with `code`.
    pub fn fail_next(&self, op: Op, code: ErrorCode, message: &str) {
        self.lock()
            .fail_next
            .insert(op, RuntimeError::new(code, message));
    }

    pub fn calls(&self, op: Op) -> usize {
        self.lock().calls.get(&op).copied().unwrap_or(0)
    }

    /// The machine's checkpoint exists but can't be restored.
    pub fn break_checkpoint(&self, id: &str) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            m.broken_checkpoint = true;
        }
    }

    pub fn set_memory(&self, id: &str, bytes: u64) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            m.memory_bytes = bytes;
        }
    }

    pub fn running(&self, id: &str) -> bool {
        self.lock().machines.get(id).is_some_and(|m| m.running)
    }

    /// A host reboot: sandboxes are gone, checkpoints (on disk) stay.
    pub fn reboot(&self) {
        for m in self.lock().machines.values_mut() {
            m.running = false;
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn enter(&self, op: Op) -> Result<std::sync::MutexGuard<'_, State>> {
        let mut state = self.lock();
        *state.calls.entry(op).or_default() += 1;
        match state.fail_next.remove(&op) {
            Some(e) => Err(e),
            None => Ok(state),
        }
    }

    fn boot(&self, op: Op, id: &str) -> Result<()> {
        let mut state = self.enter(op)?;
        let m = state.machines.entry(id.to_string()).or_default();
        m.running = true;
        if m.memory_bytes == 0 {
            m.memory_bytes = DEFAULT_MACHINE_MEMORY;
        }
        Ok(())
    }
}

impl Runtime for Fake {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Fake
    }

    fn tiers(&self) -> Vec<Tier> {
        self.tiers.clone()
    }

    async fn adopt(&self, _machines: &[Machine<'_>]) -> Result<()> {
        Ok(())
    }

    async fn create(&self, machine: Machine<'_>) -> Result<()> {
        self.boot(Op::Create, &machine.spec.id)
    }

    async fn start(&self, machine: Machine<'_>) -> Result<()> {
        self.boot(Op::Start, &machine.spec.id)
    }

    async fn stop(&self, machine: Machine<'_>) -> Result<()> {
        let mut state = self.enter(Op::Stop)?;
        if let Some(m) = state.machines.get_mut(&machine.spec.id) {
            m.running = false;
        }
        Ok(())
    }

    async fn checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        let mut state = self.enter(Op::Checkpoint)?;
        let m = state
            .machines
            .get_mut(&machine.spec.id)
            .filter(|m| m.running)
            .ok_or_else(|| RuntimeError::internal("no sandbox to checkpoint"))?;
        m.running = false;
        m.checkpoint = true;
        m.broken_checkpoint = false;
        Ok(())
    }

    async fn restore(&self, machine: Machine<'_>) -> Result<()> {
        let mut state = self.enter(Op::Restore)?;
        let m = state
            .machines
            .get_mut(&machine.spec.id)
            .filter(|m| m.checkpoint && !m.broken_checkpoint)
            .ok_or_else(|| RuntimeError::internal("the checkpoint can't be restored"))?;
        m.running = true;
        m.checkpoint = false;
        Ok(())
    }

    async fn drop_checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        if let Some(m) = self.lock().machines.get_mut(&machine.spec.id) {
            m.checkpoint = false;
            m.broken_checkpoint = false;
        }
        Ok(())
    }

    async fn delete(&self, machine: Machine<'_>) -> Result<()> {
        self.enter(Op::Delete)?.machines.remove(&machine.spec.id);
        Ok(())
    }

    async fn list(&self) -> Result<Vec<Observed>> {
        Ok(self
            .lock()
            .machines
            .iter()
            .map(|(id, m)| Observed {
                id: id.clone(),
                running: m.running,
                checkpoint: m.checkpoint,
            })
            .collect())
    }

    async fn usage(&self) -> Vec<SandboxUsage> {
        let mut state = self.lock();
        state
            .machines
            .iter_mut()
            .filter(|(_, m)| m.running)
            .map(|(id, m)| {
                m.cpu_ms += 10;
                SandboxUsage {
                    id: id.clone(),
                    memory_bytes: m.memory_bytes,
                    cpu_total_ms: m.cpu_ms,
                }
            })
            .collect()
    }

    async fn host(&self) -> HostStats {
        let machines: u64 = self
            .lock()
            .machines
            .values()
            .filter(|m| m.running)
            .map(|m| m.memory_bytes)
            .sum();
        HostStats {
            memory_total_bytes: self.memory_total,
            memory_available_bytes: self
                .memory_total
                .saturating_sub(self.base_used)
                .saturating_sub(machines),
            load_one: 0.5,
            cpus: 8,
            disk_total_bytes: 500 << 30,
            disk_free_bytes: 400 << 30,
            disk_quota_enforced: false,
        }
    }

    async fn disk_used(&self, _machine: Machine<'_>) -> u64 {
        4096
    }
}

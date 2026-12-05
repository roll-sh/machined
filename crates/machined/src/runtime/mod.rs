//! What runs machines. [`fake::Fake`] for tests; [`gvisor::Gvisor`] (Linux) for `shared`
//! machines and [`cloudhv`] (Linux) for `vm` ones, joined by [`tiered::Tiered`].

pub mod cloudhv;
pub mod fake;
#[cfg(target_os = "linux")]
pub mod gvisor;
pub mod tiered;

use std::future::Future;

use machined_proto::{ErrorCode, HostError, MachineSpec, RuntimeKind, Tier};

/// What a VM costs the host besides its memory (the VMM, page tables, device queues), in MiB.
/// The control plane reserves the same per VM; the VMM's cgroup caps it at memory plus this.
pub const VM_OVERHEAD_MIB: u64 = 160;

/// A machine as the runtime needs it: the spec (with env) and its slot on this host.
#[derive(Clone, Copy, Debug)]
pub struct Machine<'a> {
    pub spec: &'a MachineSpec,
    pub slot: u32,
}

/// What the runtime sees of one machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observed {
    pub id: String,
    pub running: bool,
    pub checkpoint: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SandboxUsage {
    pub id: String,
    pub memory_bytes: u64,
    /// CPU time since the sandbox started.
    pub cpu_total_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HostStats {
    pub memory_total_bytes: u64,
    pub memory_available_bytes: u64,
    pub load_one: f64,
    pub cpus: u32,
    pub disk_total_bytes: u64,
    pub disk_free_bytes: u64,
    /// Whether the data dir's filesystem enforces home disk quotas.
    pub disk_quota_enforced: bool,
}

/// A runtime failure. The message is for people and never carries an env value.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct RuntimeError {
    pub code: ErrorCode,
    pub message: String,
}

impl RuntimeError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> RuntimeError {
        RuntimeError {
            code,
            message: message.into(),
        }
    }

    pub fn internal(message: impl Into<String>) -> RuntimeError {
        RuntimeError::new(ErrorCode::Internal, message)
    }
}

impl From<RuntimeError> for HostError {
    fn from(e: RuntimeError) -> HostError {
        HostError {
            code: e.code,
            message: e.message,
        }
    }
}

pub type Result<T> = std::result::Result<T, RuntimeError>;

/// Every operation is safe to repeat: machined may run one again after a crash between the
/// operation and storing its result.
pub trait Runtime: Send + Sync + 'static {
    fn kind(&self) -> RuntimeKind;

    /// The tiers this runtime runs. A create for any other tier is refused, never run here.
    fn tiers(&self) -> Vec<Tier>;

    /// Called once at startup with every stored machine, of every tier, before any other call:
    /// sets up what the host needs (bridge, firewall) for them.
    fn adopt(&self, machines: &[Machine<'_>]) -> impl Future<Output = Result<()>> + Send;

    /// Pulls the image, makes the disk and network, and boots the machine.
    fn create(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send;
    /// Boots a machine whose sandbox is gone, on its existing disk.
    fn start(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send;
    /// Stops the machine's sandbox; disk and checkpoint stay.
    fn stop(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send;
    /// Writes a memory checkpoint and stops the sandbox.
    fn checkpoint(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send;
    /// Restores the machine from its checkpoint. Fails when the checkpoint can't be used.
    fn restore(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send;
    fn drop_checkpoint(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send;
    /// Stops the machine and erases its disk, checkpoint and network.
    fn delete(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send;
    /// Every machine the runtime knows of, running or with a checkpoint.
    fn list(&self) -> impl Future<Output = Result<Vec<Observed>>> + Send;
    fn usage(&self) -> impl Future<Output = Vec<SandboxUsage>> + Send;
    fn host(&self) -> impl Future<Output = HostStats> + Send;
    fn disk_used(&self, machine: Machine<'_>) -> impl Future<Output = u64> + Send;
}

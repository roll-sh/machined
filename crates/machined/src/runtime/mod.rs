//! What runs machines. [`fake::Fake`] for tests; [`gvisor::Gvisor`] (Linux) for `shared`
//! machines and [`cloudhv`] (Linux) for `vm` ones, joined by [`tiered::Tiered`].

pub mod cloudhv;
pub mod fake;
#[cfg(target_os = "linux")]
pub mod gvisor;
pub mod tiered;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::Ipv4Addr;
use std::path::Path;

use machined_proto::{ErrorCode, HostError, MachineSpec, RuntimeKind, Tier};

/// What a VM costs the host besides its memory (the VMM, page tables, device queues), in MiB.
/// The control plane reserves the same per VM; the VMM's cgroup caps it at memory plus this.
pub const VM_OVERHEAD_MIB: u64 = 160;

/// How long the host's stats wait for the pool before they go with what it said last.
pub const HOST_WITHIN: std::time::Duration = std::time::Duration::from_secs(5);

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
    /// How it's doing inside its own memory, when the runtime can tell.
    pub memory: Option<crate::memory::Signals>,
    /// Its cgroup's CPU counters, when the runtime can read them.
    pub cpu: Option<crate::cpu::Counters>,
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
    /// The CPU machines run on, when the host can tell.
    pub cpu: Option<crate::cpu::HostCounters>,
    /// Its swap, when the host can tell.
    pub swap: Option<machined_proto::HostSwap>,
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

    /// Whether its VMs' kernel has bridges and netfilter ([`machined_proto::Features::guest_bridge`]).
    fn guest_bridge(&self) -> bool {
        false
    }

    /// Called once at startup with every stored machine, of every tier, before any other call:
    /// sets up what the host needs (bridge, firewall) for them. A machine in `forwards` moved
    /// away: its fleet address goes on to its move's target (by id), never to this host.
    fn adopt(
        &self,
        machines: &[Machine<'_>],
        forwards: &HashMap<String, Ipv4Addr>,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Sends what reaches a moved machine's fleet address here on to `via`, its move's target,
    /// until the machine runs here again or is deleted.
    fn forward(
        &self,
        machine: Machine<'_>,
        via: Ipv4Addr,
    ) -> impl Future<Output = Result<()>> + Send;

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

    // Moves. A runtime that can't do one says so; the move fails and the machine stays.

    /// Gets a machine ready to be received, without starting it: its image pulled, its network
    /// tracked, and (a VM) its root disk and config disk written.
    fn prepare(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send {
        let _ = machine;
        async { Ok(()) }
    }

    /// Writes an uncompressed memory image of the running machine into `dir` (shared tier). It
    /// keeps running when `leave_running`; otherwise it's stopped once the image is whole.
    fn image(
        &self,
        machine: Machine<'_>,
        dir: &Path,
        leave_running: bool,
    ) -> impl Future<Output = Result<()>> + Send {
        let _ = (machine, dir, leave_running);
        async { Err(unsupported("memory images")) }
    }

    /// The memory image the machine's last sleep left (uncompressed, so a move can send it
    /// ahead as a base), and when it was written. `None` when there's none to use.
    fn last_image(
        &self,
        machine: Machine<'_>,
    ) -> impl Future<Output = Option<(std::path::PathBuf, std::time::SystemTime)>> + Send {
        let _ = machine;
        async { None }
    }

    /// Starts the machine from the memory image in `dir`, its pages loaded in the background.
    fn restore_image(
        &self,
        machine: Machine<'_>,
        dir: &Path,
    ) -> impl Future<Output = Result<()>> + Send {
        let _ = (machine, dir);
        async { Err(unsupported("memory images")) }
    }

    /// Migrates the running VM out through the UNIX socket at `socket` (its VMM connects
    /// there), returning once it's done; the VM no longer runs here then.
    fn migrate_send(
        &self,
        machine: Machine<'_>,
        socket: &Path,
    ) -> impl Future<Output = Result<()>> + Send {
        let _ = (machine, socket);
        async { Err(unsupported("live migration")) }
    }

    /// Starts a VMM that receives the VM on the UNIX socket at `socket` (it listens there),
    /// returning once the VM runs here.
    fn migrate_receive(
        &self,
        machine: Machine<'_>,
        socket: &Path,
    ) -> impl Future<Output = Result<()>> + Send {
        let _ = (machine, socket);
        async { Err(unsupported("live migration")) }
    }

    /// Whether a VM is paused (its migration's last pass). Shared machines never are.
    fn paused(&self, machine: Machine<'_>) -> impl Future<Output = bool> + Send {
        let _ = machine;
        async { false }
    }

    /// Gives a running machine `memory_mb` of memory now (only ever more). The spec still has
    /// its old size.
    fn resize(
        &self,
        machine: Machine<'_>,
        memory_mb: u64,
    ) -> impl Future<Output = Result<()>> + Send {
        let _ = (machine, memory_mb);
        async {
            Err(RuntimeError::new(
                machined_proto::ErrorCode::InvalidState,
                "this runtime can't resize a running machine",
            ))
        }
    }

    /// A running machine's home disk is as large as its spec says now: the runtime passes that
    /// on to whoever has to know.
    fn grow_disk(&self, machine: Machine<'_>) -> impl Future<Output = Result<()>> + Send {
        let _ = machine;
        async { Ok(()) }
    }

    /// Why a machine that stopped on its own did, when it was the OOM killer: a message for
    /// its owner. Asked before the machine's sandbox or VMM is cleaned up.
    fn out_of_memory(&self, machine: Machine<'_>) -> impl Future<Output = Option<String>> + Send {
        let _ = machine;
        async { None }
    }

    /// CPU time the machine used since it started (ms), read cheaply enough to sample every
    /// 100 ms.
    fn cpu_ms(&self, machine: Machine<'_>) -> impl Future<Output = Option<u64>> + Send {
        let _ = machine;
        async { None }
    }

    // Warm images: what a create needs from its image, made before the create asks.

    /// Gets `image` ready for a machine of `tier` (any tier this runtime runs when `None`): pulled
    /// and unpacked, and for a VM its root disk built. A create does the same first, so a warm
    /// image only saves it the time.
    fn warm(&self, image: &str, tier: Option<Tier>) -> impl Future<Output = Result<()>> + Send {
        let _ = (image, tier);
        async { Ok(()) }
    }

    /// The images ready here (`sha256:<hex>`), most recently used first, at most
    /// [`machined_proto::MAX_WARM`].
    fn warm_images(&self) -> Vec<String> {
        vec![]
    }

    /// Evicts images least recently used first, never one `keep` names (`sha256:<hex>`) or one
    /// just used: all others when `pressed`, else all but a few. Answers how many went.
    fn evict_images(
        &self,
        keep: HashSet<String>,
        pressed: bool,
    ) -> impl Future<Output = usize> + Send {
        let _ = (keep, pressed);
        async { 0 }
    }
}

/// Cold images kept while the disk has room, besides those machines here need.
pub const KEEP_COLD: usize = 4;

fn unsupported(what: &str) -> RuntimeError {
    RuntimeError::internal(format!("this runtime has no {what}"))
}

/// How long looking at one checkpoint may take ([`checkpoints`]).
#[cfg(target_os = "linux")]
const LOOK: std::time::Duration = std::time::Duration::from_secs(3);

/// The machines with a checkpoint in `dir` (one directory each) that `usable` accepts, but for
/// those `running`, whose own is never asked about. Each directory is a lazy volume's mountpoint:
/// looked at off the workers, and one that doesn't answer counts as there. Right after machined
/// starts nobody serves the volumes until the control plane sends their keys, so waiting for one
/// would be waiting for a link this start hasn't made yet.
#[cfg(target_os = "linux")]
pub(crate) async fn checkpoints(
    dir: &std::path::Path,
    running: &std::collections::HashSet<String>,
    usable: fn(&std::path::Path) -> bool,
) -> std::io::Result<Vec<String>> {
    let looks = std::fs::read_dir(dir)?
        .flatten()
        .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
        .filter(|(id, _)| !running.contains(id))
        .map(|(id, path)| async move {
            let look = tokio::task::spawn_blocking(move || usable(&path));
            match tokio::time::timeout(LOOK, look).await {
                Ok(found) => found.unwrap_or(false).then_some(id),
                Err(_) => {
                    tracing::warn!(machine = %id, "its checkpoint can't be read yet: taken as there");
                    Some(id)
                }
            }
        });
    let found = futures_util::future::join_all(looks).await;
    Ok(found.into_iter().flatten().collect())
}

#[cfg(target_os = "linux")]
pub(crate) fn running(
    observed: &std::collections::HashMap<String, Observed>,
) -> std::collections::HashSet<String> {
    let running = observed.values().filter(|o| o.running);
    running.map(|o| o.id.clone()).collect()
}

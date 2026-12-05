//! The wire between `machined` (one per server) and `machines` (the control plane).
//!
//! machined dials the control plane; no server has a public endpoint. The link is one WebSocket
//! at `GET /v1/hosts/link` with `Authorization: Bearer <host token>`, carrying JSON text frames:
//! [`HostMessage`] up, [`ServerMessage`] down. Enrollment is a plain HTTP call before the link
//! exists: [`EnrollRequest`] → [`EnrollResponse`].
//!
//! The rules both sides keep:
//! - **machined owns the truth for its host.** The control plane mirrors [`MachineRecord`]s
//!   (upserts keyed by id; within one [`Hello::incarnation`], the highest `seq` wins) and
//!   decides only what it *wants*.
//! - **Command ids are idempotency keys.** machined runs a command id at most once and answers a
//!   repeat with the stored [`Reply`]. A command that changes a machine replies only after the new
//!   record is stored on the host.
//! - **Env values never leave the host again.** [`MachineSpec::env`] goes down once; no record,
//!   reply, log or `Debug` carries a value.
//!
//! No I/O lives here. Bump [`PROTOCOL_VERSION`] on any change that an older peer would misread.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

/// Sent in [`Hello`]; the control plane refuses a link whose major version it doesn't speak.
pub const PROTOCOL_VERSION: u32 = 1;

/// Path machined enrolls at (`POST`), relative to the control plane's base URL.
pub const ENROLL_PATH: &str = "/v1/hosts/enroll";
/// Path machined opens its link at (`GET`, upgraded to a WebSocket).
pub const LINK_PATH: &str = "/v1/hosts/link";

/// A machine id, minted by the control plane (`m_` + 26 lowercase base32 characters).
pub type MachineId = String;
/// A command id, minted by the control plane; an idempotency key on the host.
pub type CommandId = String;

// ---------------------------------------------------------------------------------------------
// Enrollment
// ---------------------------------------------------------------------------------------------

/// `POST /v1/hosts/enroll`: a new server trades its one-use enrollment token (put on it by the
/// installer) for a host id and a long-lived host token.
#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct EnrollRequest {
    pub enroll_token: String,
    pub facts: HostFacts,
}

impl fmt::Debug for EnrollRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnrollRequest")
            .field("enroll_token", &"<redacted>")
            .field("facts", &self.facts)
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct EnrollResponse {
    pub host_id: String,
    /// `mh_…`. machined stores it 0600 and sends it on every link; it's never logged.
    pub host_token: String,
}

impl fmt::Debug for EnrollResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnrollResponse")
            .field("host_id", &self.host_id)
            .field("host_token", &"<redacted>")
            .finish()
    }
}

/// What a server is. Sent at enrollment and in every [`Hello`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HostFacts {
    /// Logical CPUs (threads).
    pub cpus: u32,
    pub memory_bytes: u64,
    /// Bytes on the filesystem that holds machines' disks and checkpoints.
    pub disk_bytes: u64,
    /// `x86_64` or `aarch64`.
    pub arch: String,
    pub kernel: String,
    pub runtime: RuntimeKind,
    /// The tiers this host runs. A host sent a create for a tier it doesn't run answers
    /// `no_capacity`. Older hosts say nothing: `shared` only.
    #[serde(default = "Tier::shared_only")]
    pub tiers: Vec<Tier>,
    pub machined_version: String,
    /// Whether the data dir's filesystem enforces each home disk's quota (XFS project quotas).
    /// When it doesn't, a machine can fill the disk past its `disk_gb`.
    pub disk_quota_enforced: bool,
}

/// How a machine is isolated, and so how it's packed and priced.
#[derive(
    Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord,
)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    /// A gVisor sandbox: the host's kernel behind gVisor's, memory not reserved (packed by what
    /// machines use), memory checkpoints on sleep.
    #[default]
    Shared,
    /// A Cloud Hypervisor microVM: its own kernel (native Docker, nested KVM), its memory
    /// reserved on the host, CPU shared; snapshots on sleep.
    Vm,
}

impl Tier {
    pub fn shared_only() -> Vec<Tier> {
        vec![Tier::Shared]
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Tier::Shared => "shared",
            Tier::Vm => "vm",
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeKind {
    /// gVisor (`runsc`): memory isn't reserved per machine; checkpoints keep process memory.
    Gvisor,
    /// Tests only: no isolation, nothing runs.
    Fake,
}

// ---------------------------------------------------------------------------------------------
// The link
// ---------------------------------------------------------------------------------------------

/// Host → control plane.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostMessage {
    /// First frame on every link: the host's facts and every machine it holds, so the control
    /// plane can reconcile after a disconnect without asking.
    Hello(Hello),
    /// A machine's record changed, and why.
    Record { record: MachineRecord, cause: Cause },
    /// The answer to one [`Command`].
    Reply(Reply),
    /// Resource use, every [`USAGE_INTERVAL_SECS`] seconds. The scheduler places by this, not by
    /// machines' nominal sizes.
    Usage(Usage),
}

/// Control plane → host.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Command(Command),
    /// The host must stop taking new machines (draining, or about to be cancelled at the
    /// provider). Running machines keep running until they're moved or deleted.
    Drain {
        drain: bool,
    },
}

pub const USAGE_INTERVAL_SECS: u64 = 10;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Hello {
    pub protocol: u32,
    pub host_id: String,
    /// The life of the host's state (128 random bits, hex), made with the state database that
    /// numbers `seq`. A host that lost its state starts `seq` again from 0 under a new
    /// incarnation, so the control plane takes its records afresh whatever their `seq`.
    pub incarnation: String,
    /// Whether the host is draining (it refuses creates), as it last heard from a
    /// [`ServerMessage::Drain`].
    pub draining: bool,
    pub facts: HostFacts,
    pub machines: Vec<MachineRecord>,
}

/// Why a [`HostMessage::Record`] was sent. Only `exited`, `memory_pressure` and `idle` are the
/// host deciding on its own; the control plane takes those as what's wanted too.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Cause {
    /// Running this command changed the machine.
    Command { command: CommandId },
    /// The machine's processes ended on their own; it's `stopped`.
    Exited,
    /// The host ran short of memory and stopped the machine using the most.
    MemoryPressure,
    /// machined or the host restarted and found the machine changed (a running machine is
    /// gone, a create was cut short). The machine didn't choose this, so what's wanted stands.
    HostRestart,
    /// The host put an idle machine to sleep.
    Idle,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Command {
    pub id: CommandId,
    #[serde(flatten)]
    pub kind: CommandKind,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CommandKind {
    /// Make the machine and start it. Creating an id the host already has is a no-op that
    /// answers its current record. A spec [`MachineSpec::validate`] refuses is `invalid_spec`.
    Create { spec: Box<MachineSpec> },
    /// Start a stopped (or failed) machine from a cold boot, its disk kept. `env`, when set,
    /// replaces the machine's env first (a rotated secret).
    ///
    /// On a running machine it's a no-op success, but a given `env` is stored and applies at
    /// the next boot, so a rotated secret isn't lost. On a sleeping machine it's
    /// `invalid_state`: use `wake`.
    Start {
        machine: MachineId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        env: Option<Env>,
    },
    /// Stop the machine's processes (a sleeping machine's checkpoint is dropped); its disk
    /// stays. On a stopped machine it's a no-op success.
    Stop { machine: MachineId },
    /// Checkpoint process memory to the host's disk and stop. Waking restores it. On a sleeping
    /// machine it's a no-op success.
    Sleep { machine: MachineId },
    /// Restore a sleeping machine from its checkpoint, or cold-boot it when the checkpoint
    /// can't be restored (the reply's record says which in `last_wake`). A stopped machine
    /// cold-boots. On a running machine it's a no-op success.
    Wake { machine: MachineId },
    /// Stop the machine and erase its disk and checkpoint. Deleting an unknown id succeeds.
    Delete { machine: MachineId },
}

impl CommandKind {
    pub fn machine(&self) -> &str {
        match self {
            CommandKind::Create { spec } => &spec.id,
            CommandKind::Start { machine, .. }
            | CommandKind::Stop { machine }
            | CommandKind::Sleep { machine }
            | CommandKind::Wake { machine }
            | CommandKind::Delete { machine } => machine,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Reply {
    pub command: CommandId,
    #[serde(flatten)]
    pub outcome: Outcome,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    /// The machine's record after the command (absent for a delete).
    Ok {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        record: Option<MachineRecord>,
    },
    Error {
        error: HostError,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HostError {
    pub code: ErrorCode,
    /// For people; never carries an env value.
    pub message: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// The host can't fit the machine right now (memory or disk). Place it elsewhere.
    NoCapacity,
    /// The host is draining.
    Draining,
    NotFound,
    /// The command doesn't apply to the machine's state (see [`CommandKind`] for which are
    /// no-op successes instead).
    InvalidState,
    /// The host refuses the spec ([`MachineSpec::validate`]).
    InvalidSpec,
    /// Pulling or unpacking the image failed.
    Image,
    /// Anything else on the host.
    Internal,
}

// ---------------------------------------------------------------------------------------------
// Machines
// ---------------------------------------------------------------------------------------------

/// What the control plane asks for.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MachineSpec {
    pub id: MachineId,
    /// An OCI image reference, pinned by digest (`registry/repo@sha256:` and 64 lowercase hex).
    pub image: String,
    pub size: Size,
    /// Older control planes say nothing: `shared`.
    #[serde(default)]
    pub tier: Tier,
    #[serde(default)]
    pub env: Env,
    /// The process to run. Empty means the image's own entrypoint and command.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command: Vec<String>,
    /// Where the machine's persistent disk is mounted (`/home/roll` for roll's sandboxes).
    pub home: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    pub network: NetworkPolicy,
}

impl MachineSpec {
    /// The rules a host holds every spec to, checked by the control plane before a spec goes
    /// down and by machined before it makes anything: an id machined can put in a path, an
    /// image pinned by a valid `sha256:` digest, sizes above zero, and an absolute home that
    /// isn't `/` and has no `..`. The error is for people.
    pub fn validate(&self) -> Result<(), String> {
        let id_ok = !self.id.is_empty()
            && self.id.len() <= 64
            && self
                .id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !id_ok {
            return Err("the machine id may hold only a-z, 0-9 and _, up to 64".into());
        }
        let pinned = self.image.split_once('@').is_some_and(|(name, digest)| {
            !name.is_empty()
                && digest.strip_prefix("sha256:").is_some_and(|hex| {
                    hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                })
        });
        if !pinned {
            return Err(format!(
                "{} isn't pinned by a sha256 digest (registry/repo@sha256:<64 hex>)",
                self.image
            ));
        }
        let Size {
            vcpus,
            memory_mb,
            disk_gb,
        } = self.size;
        if vcpus == 0 || memory_mb == 0 || disk_gb == 0 {
            return Err("vcpus, memory_mb and disk_gb must be above zero".into());
        }
        if !self.home.starts_with('/') || self.home == "/" || self.home.contains("..") {
            return Err(format!(
                "{} isn't a usable home: it must be absolute, not /, and have no ..",
                self.home
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Size {
    /// Shared vCPUs: a ceiling, not a reservation.
    pub vcpus: u32,
    /// The memory limit. The host doesn't reserve it.
    pub memory_mb: u64,
    /// The hard quota of the home disk.
    pub disk_gb: u32,
}

/// Outbound traffic. Private, link-local, metadata and the host's own addresses, and every other
/// machine, are always blocked whatever this says.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(tag = "egress", rename_all = "snake_case")]
pub enum NetworkPolicy {
    /// The public internet.
    #[default]
    Public,
    /// HTTPS (port 443) to these names only, checked on the TLS SNI. `*.example.com` matches
    /// one or more labels under `example.com`, never `example.com` itself.
    Allow {
        domains: Vec<String>,
    },
    None,
}

/// Environment values. Write-only: `Debug` prints names only, and nothing sends them back up.
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct Env(pub BTreeMap<String, String>);

impl fmt::Debug for Env {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

/// What the host holds. Never carries env values.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MachineRecord {
    pub id: MachineId,
    /// Increases on every change on this host; the control plane keeps the highest.
    pub seq: u64,
    pub state: MachineState,
    pub image: String,
    pub size: Size,
    #[serde(default)]
    pub tier: Tier,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_wake: Option<WakeKind>,
    /// Bytes the home disk uses now.
    pub disk_used_bytes: u64,
    /// Set when `state` is `failed`, and when the machine stopped without being asked (an
    /// exit, memory pressure, a host restart); the [`Cause`] of the record that reported it
    /// says which.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<HostError>,
    /// Why the machine last changed state, stored with it, so `hello` carries it: a stop the
    /// host made while the link was down (`exited`, `memory_pressure`, `idle`) moves what's
    /// wanted even though it arrives only in `hello`. `None` from older hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cause: Option<Cause>,
    /// RFC 3339.
    pub updated_at: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum MachineState {
    Creating,
    Running,
    /// Checkpoint written; no processes; costs disk only.
    Sleeping,
    /// No processes and no checkpoint; the next start is a cold boot.
    Stopped,
    Failed,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WakeKind {
    /// Process memory restored from the checkpoint.
    Restored,
    /// The checkpoint couldn't be used; the machine booted fresh on its disk.
    ColdBoot,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Usage {
    /// RFC 3339.
    pub at: String,
    pub host: HostUsage,
    pub machines: Vec<MachineUsage>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub struct HostUsage {
    pub memory_used_bytes: u64,
    pub memory_available_bytes: u64,
    /// One-minute load average divided by `cpus`.
    pub cpu_load: f64,
    pub disk_free_bytes: u64,
    pub draining: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MachineUsage {
    pub id: MachineId,
    pub memory_bytes: u64,
    /// CPU time used since the last report, in milliseconds.
    pub cpu_ms: u64,
}

#[cfg(test)]
mod tests;

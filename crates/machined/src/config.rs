use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::time::Duration;

use machined_proto::USAGE_INTERVAL_SECS;

pub const DEFAULT_MOVE_PORT: u16 = 7443;
pub const REPLICATE_EVERY: Duration = Duration::from_secs(60);
pub const DISK_EVERY: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub struct Config {
    /// The control plane's base URL (`https://machines.roll.sh`).
    pub control_plane: String,
    /// SQLite (machines' specs with their env), runsc state and logs. Small; 0700. Must be
    /// encrypted at rest.
    pub state_dir: PathBuf,
    /// The host's id and token from enrollment (0600): `<state dir>/host.json` unless set. The
    /// installer keeps it in `/etc/machined`, outside the encrypted state dir, because it's what
    /// fetches the disks' key at boot.
    pub host_file: PathBuf,
    /// Machines' disks, checkpoints and the image cache. Must be encrypted at rest.
    pub data_dir: PathBuf,
    pub enroll_token_file: Option<PathBuf>,
    pub usage_interval: Duration,
    /// Below this much available host memory, machined stops the heaviest machines.
    pub pressure_available_bytes: u64,
    /// How long a machine stays stalled on memory before usage says it's thrashing.
    pub thrash_after: Duration,
    /// How long a machine waits for a CPU (past its own quota) before usage says it's starved.
    pub starve_after: Duration,
    /// How far back a machine's memory growth is measured, for who goes first under pressure.
    pub growth_window: Duration,
    /// How often usage carries each running machine's disk use and the host's disk size.
    pub disk_every: Duration,
    pub backoff_base: Duration,
    pub backoff_cap: Duration,
    /// The host's address on the fleet's private network; the move listener binds there.
    /// `None`: the host takes no part in moves.
    pub private_addr: Option<Ipv4Addr>,
    /// The move listener's port (0: any, for tests; facts carry the one bound).
    pub move_port: u16,
    /// Where move connections may come from (the private network's ranges).
    pub fleet_networks: Vec<crate::moves::Net>,
    /// How often machines' changed volumes are written back to object storage. `None`: never.
    pub writeback_every: Option<Duration>,
    /// Memory images in flight during a move (tmpfs: they're RAM-speed and never hit disk).
    pub move_dir: PathBuf,
    /// The instance metadata service to watch for a spot interruption (AWS hosts only).
    pub imds_url: Option<String>,
    /// Copies of released machines kept here at most (each holds its volumes' NBD devices and
    /// mounts); past it the least recently kept goes. 0: none are kept.
    pub parked_max: usize,
    /// The files an update from the control plane replaces. `None`: this machined doesn't update
    /// itself (and its facts don't say it does).
    pub update: Option<crate::update::Paths>,
}

/// Copies of released machines a host keeps by default: 4 NBD devices each at most, well
/// within the installer's `nbds_max` of 4096 beside the machines it holds.
pub const PARKED_MAX: usize = 256;

impl Config {
    pub fn new(control_plane: String, state_dir: PathBuf, data_dir: PathBuf) -> Config {
        Config {
            control_plane: control_plane.trim_end_matches('/').to_string(),
            host_file: crate::enroll::host_file(&state_dir),
            state_dir,
            data_dir,
            enroll_token_file: None,
            usage_interval: Duration::from_secs(USAGE_INTERVAL_SECS),
            pressure_available_bytes: 1 << 30,
            thrash_after: crate::memory::THRASH_FOR,
            starve_after: crate::cpu::STARVED_FOR,
            growth_window: crate::agent::GROWTH_WINDOW,
            disk_every: DISK_EVERY,
            backoff_base: Duration::from_millis(500),
            backoff_cap: Duration::from_secs(30),
            private_addr: None,
            move_port: DEFAULT_MOVE_PORT,
            fleet_networks: vec![crate::moves::Net(Ipv4Addr::new(10, 0, 0, 0), 8)],
            writeback_every: None,
            move_dir: PathBuf::from("/dev/shm/machined-moves"),
            imds_url: None,
            parked_max: PARKED_MAX,
            update: None,
        }
    }
}

/// Exponential backoff with jitter: a random delay between half and all of `base * 2^attempt`,
/// capped.
pub fn backoff(base: Duration, cap: Duration, attempt: u32) -> Duration {
    let ceiling = base.saturating_mul(1u32 << attempt.min(16)).min(cap);
    let millis = ceiling.as_millis().max(1) as u64;
    Duration::from_millis(fastrand::u64(millis / 2..=millis))
}

static CGROUP_PARENT: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Puts machines' cgroups under `/<parent>` instead of `/machined` (two machineds on one host,
/// as `scripts/e2e-moves.sh` runs them). Only the first call counts.
pub fn set_cgroup_parent(parent: &str) {
    let _ = CGROUP_PARENT.set(parent.trim_matches('/').to_string());
}

/// The parent of every machine's cgroup, from the cgroup root.
pub fn cgroup_parent() -> &'static str {
    CGROUP_PARENT.get().map_or("machined", String::as_str)
}

/// A machine's cgroup, from the cgroup root (`/machined/<id>`).
pub fn cgroup(id: &str) -> String {
    format!("/{}/{id}", cgroup_parent())
}

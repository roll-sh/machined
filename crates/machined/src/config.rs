use std::path::PathBuf;
use std::time::Duration;

use machined_proto::USAGE_INTERVAL_SECS;

#[derive(Clone, Debug)]
pub struct Config {
    /// The control plane's base URL (`https://machines.roll.sh`).
    pub control_plane: String,
    /// Host token, SQLite and runsc state. Small; 0700.
    pub state_dir: PathBuf,
    /// Machines' disks, checkpoints and the image cache. Must be encrypted at rest.
    pub data_dir: PathBuf,
    pub enroll_token_file: Option<PathBuf>,
    pub usage_interval: Duration,
    /// Below this much available host memory, machined stops the heaviest machines.
    pub pressure_available_bytes: u64,
    pub backoff_base: Duration,
    pub backoff_cap: Duration,
}

impl Config {
    pub fn new(control_plane: String, state_dir: PathBuf, data_dir: PathBuf) -> Config {
        Config {
            control_plane: control_plane.trim_end_matches('/').to_string(),
            state_dir,
            data_dir,
            enroll_token_file: None,
            usage_interval: Duration::from_secs(USAGE_INTERVAL_SECS),
            pressure_available_bytes: 1 << 30,
            backoff_base: Duration::from_millis(500),
            backoff_cap: Duration::from_secs(30),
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

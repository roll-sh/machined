//! What the host is and what it uses.

use std::path::Path;

use machined_proto::{HostFacts, RuntimeKind, Tier};

use crate::runtime::HostStats;

pub fn facts(host: &HostStats, runtime: RuntimeKind) -> HostFacts {
    HostFacts {
        cpus: host.cpus,
        memory_bytes: host.memory_total_bytes,
        disk_bytes: host.disk_total_bytes,
        arch: std::env::consts::ARCH.to_string(),
        kernel: nix::sys::utsname::uname()
            .map(|u| u.release().to_string_lossy().into_owned())
            .unwrap_or_default(),
        runtime,
        // Only gVisor so far; the fake stands in for every tier in tests.
        tiers: match runtime {
            RuntimeKind::Gvisor => vec![Tier::Shared],
            RuntimeKind::Fake => vec![Tier::Shared, Tier::Vm],
        },
        machined_version: env!("CARGO_PKG_VERSION").to_string(),
        disk_quota_enforced: host.disk_quota_enforced,
    }
}

/// Total and free bytes of the filesystem holding `dir`.
pub fn disk(dir: &Path) -> (u64, u64) {
    match nix::sys::statvfs::statvfs(dir) {
        // The field types differ by platform (u32 or u64).
        #[allow(clippy::useless_conversion)]
        Ok(s) => {
            let block = u64::from(s.fragment_size());
            (
                u64::from(s.blocks()).saturating_mul(block),
                u64::from(s.blocks_available()).saturating_mul(block),
            )
        }
        Err(_) => (0, 0),
    }
}

pub fn cpus() -> u32 {
    std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1)
}

/// The host's memory, load and disk, from /proc and statvfs.
#[cfg(target_os = "linux")]
pub fn read_host(data_dir: &Path) -> HostStats {
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let loadavg = std::fs::read_to_string("/proc/loadavg").unwrap_or_default();
    let (disk_total_bytes, disk_free_bytes) = disk(data_dir);
    HostStats {
        memory_total_bytes: meminfo_kib(&meminfo, "MemTotal") * 1024,
        memory_available_bytes: meminfo_kib(&meminfo, "MemAvailable") * 1024,
        load_one: loadavg
            .split_whitespace()
            .next()
            .and_then(|l| l.parse().ok())
            .unwrap_or(0.0),
        cpus: cpus(),
        disk_total_bytes,
        disk_free_bytes,
        disk_quota_enforced: crate::disk::project_quotas(data_dir).is_some(),
    }
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn meminfo_kib(meminfo: &str, key: &str) -> u64 {
    meminfo
        .lines()
        .find_map(|line| {
            let rest = line.strip_prefix(key)?.strip_prefix(':')?;
            rest.split_whitespace().next()?.parse().ok()
        })
        .unwrap_or(0)
}

//! What the host is and what it uses.

use std::path::Path;

use machined_proto::{HostFacts, RuntimeKind, Tier};

use crate::runtime::HostStats;

/// What the host says about its part in replication and moves.
#[derive(Clone, Debug, Default)]
pub struct MoveFacts {
    pub private_addr: Option<String>,
    pub move_port: Option<u16>,
    pub move_cert_sha256: Option<String>,
    pub replication: bool,
    pub quota_enforced: bool,
    /// The public key of the host's WireGuard interface to the gateways (AWS hosts).
    pub wireguard_key: Option<String>,
}

pub fn facts(
    host: &HostStats,
    runtime: RuntimeKind,
    tiers: Vec<Tier>,
    moves: &MoveFacts,
) -> HostFacts {
    HostFacts {
        cpus: host.cpus,
        memory_bytes: host.memory_total_bytes,
        disk_bytes: host.disk_total_bytes,
        arch: std::env::consts::ARCH.to_string(),
        kernel: nix::sys::utsname::uname()
            .map(|u| u.release().to_string_lossy().into_owned())
            .unwrap_or_default(),
        runtime,
        tiers,
        machined_version: crate::VERSION.to_string(),
        disk_quota_enforced: host.disk_quota_enforced || moves.quota_enforced,
        private_addr: moves.private_addr.clone(),
        move_port: moves.move_port,
        move_cert_sha256: moves.move_cert_sha256.clone(),
        replication: moves.replication,
        role: machined_proto::HostRole::Machines,
        gateway: None,
        wireguard: moves
            .wireguard_key
            .clone()
            .map(|public_key| machined_proto::WireguardFacts {
                public_key,
                endpoint: None,
            }),
        warm_images: None,
        features: Default::default(),
    }
}

/// Facts for an enrollment made before machined first runs (the installer's, to fetch the
/// disks' key): what the host is, no runtime state yet. The first hello replaces them.
pub fn enroll_facts() -> HostFacts {
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let host = HostStats {
        memory_total_bytes: meminfo_kib(&meminfo, "MemTotal") * 1024,
        memory_available_bytes: 0,
        load_one: 0.0,
        cpus: cpus(),
        disk_total_bytes: 0,
        disk_free_bytes: 0,
        disk_quota_enforced: false,
        cpu: None,
        swap: None,
    };
    facts(&host, RuntimeKind::Gvisor, vec![], &MoveFacts::default())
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
    let (disk_total_bytes, disk_free_bytes) = disk(data_dir);
    read_host_with(
        disk_total_bytes,
        disk_free_bytes,
        crate::disk::project_quotas(data_dir).is_some(),
    )
}

/// [`read_host`] without asking the disk: what `last` says of it.
#[cfg(target_os = "linux")]
pub fn read_host_but_disk(last: HostStats) -> HostStats {
    read_host_with(
        last.disk_total_bytes,
        last.disk_free_bytes,
        last.disk_quota_enforced,
    )
}

#[cfg(target_os = "linux")]
fn read_host_with(
    disk_total_bytes: u64,
    disk_free_bytes: u64,
    disk_quota_enforced: bool,
) -> HostStats {
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let loadavg = std::fs::read_to_string("/proc/loadavg").unwrap_or_default();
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
        disk_quota_enforced,
        cpu: crate::cpu::host(cpus()),
        swap: Some(machined_proto::HostSwap {
            total_bytes: meminfo_kib(&meminfo, "SwapTotal") * 1024,
            free_bytes: meminfo_kib(&meminfo, "SwapFree") * 1024,
            swappiness: std::fs::read_to_string("/proc/sys/vm/swappiness")
                .ok()
                .and_then(|s| s.trim().parse().ok())
                .unwrap_or(0),
        }),
    }
}

/// Memory and CPU time (ms) from a cgroup v2 group's files (`cgroup` from the root, like
/// `/machined/<id>`).
#[cfg(target_os = "linux")]
pub fn cgroup_stats(cgroup: &str) -> Option<(u64, u64)> {
    let dir = Path::new("/sys/fs/cgroup").join(cgroup.trim_start_matches('/'));
    let memory = std::fs::read_to_string(dir.join("memory.current"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let cpu = std::fs::read_to_string(dir.join("cpu.stat")).ok()?;
    let usec: u64 = cpu
        .lines()
        .find_map(|l| l.strip_prefix("usage_usec ")?.trim().parse().ok())?;
    Some((memory, usec / 1000))
}

/// The memory machined itself holds, for its log (0 where there's no `/proc`).
pub fn own_memory_mb() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    meminfo_kib(&status, "VmRSS") / 1024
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

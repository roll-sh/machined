//! A machine that fills its own memory slows down before anything dies, and no machine's CPU
//! starves its neighbours: what each machine's cgroup is set to, and what it says back.
//!
//! - **Shared** (a gVisor sandbox): `memory.max` is its size (runsc sets it from the bundle).
//!   When the host has swap (the installer's zswap and encrypted swap file), machined adds
//!   `memory.swap.max` equal to its size and `memory.high` at [`HIGH_PERCENT`] of it, so the
//!   kernel reclaims (to swap) and slows the sandbox before the limit instead of ending it.
//!   Without swap there's no `memory.high`: throttling with nothing to reclaim into only stalls
//!   a machine, never ends it (other platforms' agents sit stuck that way). Past both, the
//!   host's OOM killer ends the whole sandbox (gVisor has no OOM killer of its own:
//!   `scripts/e2e.sh` shows it), which the agent records as `oom`.
//! - **Thrashing**: a machine fully stalled on memory (its cgroup's PSI, `memory.pressure`
//!   `full avg10`) at or over [`THRASH_PERCENT`] for [`THRASH_FOR`] is reported `thrashing`, so
//!   its owner hears it's stuck and can be offered more memory: never silently stuck.
//! - **VM**: its memory is its own kernel's to manage (swap inside the guest: a disk and zram,
//!   `machined-init`); the VMM's cgroup keeps `memory.max` = memory + overhead and no host swap.
//! - **CPU**: `cpu.weight` per vCPU, twice as much for a VM's ([`cpu_weight`]): under
//!   contention a VM's vCPUs win over shared ones, and shared machines share by their size. A
//!   spare machine's (`MachineSpec::spare`) count a tenth of a shared one's: it runs on what the
//!   others leave.
//!   Every machine has a `cpu.max` of its vCPUs (a VM's VMM a quarter of a CPU more), so a
//!   machine pegging its vCPUs all month never takes more than it was sold.

use std::path::Path;
use std::time::{Duration, Instant};

use machined_proto::{MemorySplit, Size, Tier};

/// `memory.high` as a share of `memory.max`, in percent.
pub const HIGH_PERCENT: u64 = 90;
/// A machine's memory stall (PSI `full avg10`, percent) that counts as thrashing once it lasts
/// [`THRASH_FOR`].
pub const THRASH_PERCENT: f64 = 20.0;
pub const THRASH_FOR: Duration = Duration::from_secs(60);
/// The CPU quota's period, in µs.
pub const CPU_PERIOD_US: u64 = 100_000;
/// What a VM's VMM may use past its vCPUs (its I/O and device threads), in µs per period.
pub const VMM_CPU_US: u64 = 25_000;
/// `cpu.weight` per vCPU: shared machines get the kernel's default per vCPU, VMs twice that.
pub const SHARED_WEIGHT: u64 = 100;
pub const VM_WEIGHT: u64 = 200;
/// A spare VM's vCPUs ([`machined_proto::MachineSpec::spare`]): it gets the idle CPUs, and next to
/// nothing of a contended one.
pub const SPARE_WEIGHT: u64 = 10;
const PAGE: u64 = 4096;

/// What machined writes to a machine's cgroup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tuning {
    /// `memory.high`, when the machine has one.
    pub memory_high: Option<u64>,
    pub swap_max: u64,
    pub cpu_weight: u64,
    /// `cpu.max`: quota per [`CPU_PERIOD_US`].
    pub cpu_quota_us: u64,
}

pub fn memory_limit(size: Size) -> u64 {
    size.memory_mb.saturating_mul(1 << 20)
}

/// `cpu.weight` for a machine of `vcpus` on its tier, or `spare` (the kernel takes 1–10000).
pub fn cpu_weight(tier: Tier, spare: bool, vcpus: u32) -> u64 {
    let per = match tier {
        _ if spare => SPARE_WEIGHT,
        Tier::Shared => SHARED_WEIGHT,
        Tier::Vm => VM_WEIGHT,
    };
    (u64::from(vcpus.max(1)) * per).clamp(1, 10_000)
}

/// A shared machine's cgroup. Swap and `memory.high` only when the host has swap: a soft
/// limit with nowhere to reclaim to stalls the machine instead.
pub fn shared(size: Size, host_swap: bool) -> Tuning {
    let limit = memory_limit(size);
    Tuning {
        // Whole pages: the kernel rounds it down to one anyway.
        memory_high: host_swap.then_some(limit / 100 * HIGH_PERCENT / PAGE * PAGE),
        swap_max: if host_swap { limit } else { 0 },
        cpu_weight: cpu_weight(Tier::Shared, false, size.vcpus),
        cpu_quota_us: u64::from(size.vcpus) * CPU_PERIOD_US,
    }
}

/// A VM's VMM cgroup: its memory limit is set apart (before the VMM allocates), and its swap is
/// the guest's own.
pub fn vm(size: Size, spare: bool) -> Tuning {
    Tuning {
        memory_high: None,
        swap_max: 0,
        cpu_weight: cpu_weight(Tier::Vm, spare, size.vcpus),
        cpu_quota_us: u64::from(size.vcpus) * CPU_PERIOD_US + VMM_CPU_US,
    }
}

/// The cgroup files and values a tuning writes.
pub fn files(t: &Tuning) -> Vec<(&'static str, String)> {
    let high = t
        .memory_high
        .map_or_else(|| "max".to_string(), |h| h.to_string());
    let mut out = vec![("memory.high", high)];
    out.push(("memory.swap.max", t.swap_max.to_string()));
    out.push(("cpu.weight", t.cpu_weight.to_string()));
    out.push(("cpu.max", format!("{} {CPU_PERIOD_US}", t.cpu_quota_us)));
    out
}

/// Writes a tuning into the cgroup at `dir`. A file the kernel doesn't offer (no swap
/// accounting, say) is skipped with the rest still written; the first error is returned.
pub fn apply(dir: &Path, t: &Tuning) -> std::io::Result<()> {
    let mut first = Ok(());
    for (file, value) in files(t) {
        if let Err(e) = std::fs::write(dir.join(file), &value)
            && first.is_ok()
        {
            first = Err(std::io::Error::new(e.kind(), format!("{file}: {e}")));
        }
    }
    first
}

/// What a machine's cgroup says about its memory: counters since the cgroup was made (a boot).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Signals {
    /// Processes the OOM killer ended in the machine (a VM: its guest's own count).
    pub oom_kills: u64,
    /// Times the machine went over `memory.high` and was throttled.
    pub high_events: u64,
    pub swap_bytes: u64,
    /// PSI `full avg10` (percent): how much of the last 10 s every task in it was stalled on
    /// memory.
    pub full_avg10: f64,
    /// What the OOM killer last ended in it, `name (pid N)`, when known (a VM's guest says).
    pub killed: Option<String>,
    /// From a VM's guest, not seen by the host: untrusted.
    pub from_guest: bool,
    /// What a shared machine's memory holds.
    pub split: Option<MemorySplit>,
}

/// A process the OOM killer ended, as a guest named it: bounded, printable text.
pub fn killed_text(raw: &str) -> String {
    machined_proto::bounded_text(raw, machined_proto::MAX_KILLED)
}

/// `full avg10` from a `memory.pressure` file.
pub fn full_avg10(text: &str) -> Option<f64> {
    let line = text.lines().find(|l| l.starts_with("full "))?;
    line.split_whitespace()
        .find_map(|f| f.strip_prefix("avg10=")?.parse().ok())
}

/// One counter from a `memory.events`-style file (`name value` lines).
pub fn counter(text: &str, name: &str) -> Option<u64> {
    text.lines().find_map(|l| {
        let (k, v) = l.split_once(' ')?;
        (k == name).then(|| v.trim().parse().ok()).flatten()
    })
}

/// The memory signals of the cgroup at `dir`; `None` when it's gone.
pub fn signals(dir: &Path) -> Option<Signals> {
    let events = std::fs::read_to_string(dir.join("memory.events")).ok()?;
    let swap = std::fs::read_to_string(dir.join("memory.swap.current"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    let pressure = std::fs::read_to_string(dir.join("memory.pressure")).unwrap_or_default();
    Some(Signals {
        oom_kills: counter(&events, "oom_kill").unwrap_or(0),
        high_events: counter(&events, "high").unwrap_or(0),
        swap_bytes: swap,
        full_avg10: full_avg10(&pressure).unwrap_or(0.0),
        killed: None,
        from_guest: false,
        split: std::fs::read_to_string(dir.join("memory.stat"))
            .ok()
            .map(|stat| split(&stat, swap_limit(dir))),
    })
}

/// What a cgroup's memory holds, from its `memory.stat`. gVisor keeps a machine's data in a
/// memfd, which the kernel counts as `shmem` inside `file`.
pub fn split(stat: &str, swap_limit_bytes: u64) -> MemorySplit {
    let of = |name| counter(stat, name).unwrap_or(0);
    MemorySplit {
        data_bytes: of("anon") + of("shmem"),
        file_bytes: of("file").saturating_sub(of("shmem")),
        locked_bytes: of("unevictable"),
        swap_limit_bytes,
    }
}

/// The most the cgroup at `dir` may swap: the least `memory.swap.max` from it to the root
/// (whose directory has none). `u64::MAX` when nothing limits it.
fn swap_limit(dir: &Path) -> u64 {
    dir.ancestors()
        .map_while(|d| std::fs::read_to_string(d.join("memory.swap.max")).ok())
        .filter_map(|v| v.trim().parse().ok())
        .min()
        .unwrap_or(u64::MAX)
}

/// Whether the host has swap (`SwapTotal` above zero).
pub fn host_swap(meminfo: &str) -> bool {
    meminfo.lines().any(|l| {
        l.strip_prefix("SwapTotal:")
            .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
            .is_some_and(|kib| kib > 0)
    })
}

/// The cgroup's directory under the cgroup v2 root.
pub fn cgroup_dir(cgroup: &str) -> std::path::PathBuf {
    Path::new("/sys/fs/cgroup").join(cgroup.trim_start_matches('/'))
}

/// Ends every process in the cgroup at `dir` (`cgroup.kill`) and waits until they're gone, for
/// `within` at most; whether they are. Asks nothing of them: a machine out of memory may answer
/// nobody.
pub async fn end(dir: &Path, within: Duration) -> bool {
    let until = Instant::now() + within;
    let gone = || match std::fs::read_to_string(dir.join("cgroup.events")) {
        Ok(events) => counter(&events, "populated") == Some(0),
        Err(_) => !dir.exists(),
    };
    loop {
        if gone() {
            return true;
        }
        // Held back at its limit, a process takes long to end.
        let _ = std::fs::write(dir.join("memory.high"), "max");
        let _ = std::fs::write(dir.join("cgroup.kill"), "1");
        if Instant::now() >= until {
            return gone();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn size(vcpus: u32, memory_mb: u64) -> Size {
        Size {
            vcpus,
            memory_mb,
            disk_gb: 10,
        }
    }

    #[test]
    fn a_shared_machine_is_throttled_before_its_limit_and_swaps_only_on_a_host_with_swap() {
        let t = shared(size(2, 4096), true);
        assert_eq!(t.memory_high, Some(3865468928), "90 %, in whole pages");
        assert_eq!(t.swap_max, 4096 << 20);
        let no_swap = shared(size(2, 4096), false);
        assert_eq!(no_swap.swap_max, 0);
        assert_eq!(
            no_swap.memory_high, None,
            "no soft limit without swap: it only stalls"
        );
        assert_eq!(files(&no_swap)[0], ("memory.high", "max".to_string()));
        assert_eq!(t.cpu_quota_us, 200_000);
        assert_eq!(
            files(&t),
            vec![
                ("memory.high", "3865468928".to_string()),
                ("memory.swap.max", "4294967296".to_string()),
                ("cpu.weight", "200".to_string()),
                ("cpu.max", "200000 100000".to_string()),
            ]
        );
    }

    #[test]
    fn a_vms_vcpus_outweigh_a_shared_machines_and_its_vmm_is_capped_too() {
        assert!(cpu_weight(Tier::Vm, false, 4) > cpu_weight(Tier::Shared, false, 4));
        assert_eq!(cpu_weight(Tier::Shared, false, 1), 100);
        assert!(
            cpu_weight(Tier::Vm, true, 8) < cpu_weight(Tier::Shared, false, 1),
            "a big spare VM yields to the smallest sandbox"
        );
        assert_eq!(
            cpu_weight(Tier::Vm, false, 64),
            10_000,
            "clamped to the kernel's range"
        );
        let t = vm(size(4, 8192), false);
        assert_eq!(t.memory_high, None);
        assert_eq!(t.swap_max, 0);
        assert_eq!(t.cpu_quota_us, 425_000);
    }

    #[test]
    fn signals_come_from_the_cgroups_files() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(signals(dir.path()), None, "a cgroup that's gone");
        std::fs::write(
            dir.path().join("memory.events"),
            "low 0\nhigh 6836\nmax 52\noom 1\noom_kill 1\noom_group_kill 0\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("memory.swap.current"), "134217728\n").unwrap();
        std::fs::write(dir.path().join("memory.swap.max"), "0\n").unwrap();
        let sandbox = dir.path().join("m_1");
        std::fs::create_dir(&sandbox).unwrap();
        std::fs::write(sandbox.join("memory.swap.max"), "1073741824\n").unwrap();
        assert_eq!(swap_limit(&sandbox), 0, "the group above it allows none");
        std::fs::write(
            dir.path().join("memory.stat"),
            "anon 10\nfile 500\nshmem 300\nfile_mapped 5\nunevictable 7\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("memory.pressure"),
            "some avg10=61.20 avg60=40.00 avg300=9.00 total=1\nfull avg10=55.35 avg60=38.10 avg300=8.40 total=1\n",
        )
        .unwrap();
        assert_eq!(
            signals(dir.path()),
            Some(Signals {
                oom_kills: 1,
                high_events: 6836,
                swap_bytes: 134217728,
                full_avg10: 55.35,
                killed: None,
                from_guest: false,
                split: Some(MemorySplit {
                    data_bytes: 310,
                    file_bytes: 200,
                    locked_bytes: 7,
                    swap_limit_bytes: 0,
                }),
            })
        );
        let t = shared(size(1, 128), true);
        apply(dir.path(), &t).unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("memory.high")).unwrap(),
            "120795136"
        );
    }

    #[test]
    fn host_swap_reads_meminfo() {
        assert!(host_swap("MemTotal: 8 kB\nSwapTotal:  1048572 kB\n"));
        assert!(!host_swap("SwapTotal:        0 kB\n"));
        assert!(!host_swap(""));
    }
}

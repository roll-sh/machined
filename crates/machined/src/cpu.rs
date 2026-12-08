//! What machines' CPUs did between two usage reports, from the kernel's counters.
//!
//! - **Each machine** (its cgroup; a VM's VMM): `cpu.stat` `usage_usec` and `throttled_usec`,
//!   and `cpu.pressure` `some total` (µs some task in it was runnable and not running). Being
//!   held to its own size by `cpu.max` shows up in both throttling and pressure (a throttled
//!   task is still runnable), so the wait its neighbours cause is pressure past throttling:
//!   [`CpuHealth::wait`]. A machine waiting [`STARVED_WAIT`] of the time or more for
//!   [`STARVED_FOR_SECS`] is `starved`: its owner hears it, and the control plane moves machines
//!   off its host. A machine at its own `cpu.max` is using what it bought; nothing acts on that.
//! - **The host**: `/proc/stat` (busy over all CPUs), `/proc/pressure/cpu` `some total` and
//!   `procs_running`. When machines' parent cgroup has a `cpu.max` (CPUs kept back for the host
//!   itself, or the e2e's small host), it's the machines' CPU: its quota, usage and pressure.
//!
//! Nothing here throttles anyone: a machine's `cpu.max` stays its vCPUs (`memory.rs`).

use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use machined_proto::{CpuHealth, HostCpu, STARVED_FOR_SECS, STARVED_WAIT};

/// A cgroup's CPU counters, µs since it was made.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub usage_us: u64,
    pub throttled_us: u64,
    /// PSI `some total`: some task in it runnable and not running.
    pub some_us: u64,
}

/// The host's CPU counters, µs.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct HostCounters {
    /// CPUs machines may use.
    pub cores: f64,
    /// Busy CPU time, summed over CPUs.
    pub busy_us: u64,
    /// All CPU time, summed over CPUs (`/proc/stat`), when known; else wall time × `cores`.
    pub total_us: Option<u64>,
    pub some_us: u64,
    pub runnable: u32,
}

/// `name value` from a `cpu.stat`-style file.
pub fn stat(text: &str, name: &str) -> Option<u64> {
    text.lines().find_map(|l| {
        let (k, v) = l.split_once(' ')?;
        (k == name).then(|| v.trim().parse().ok()).flatten()
    })
}

/// `total=` of a PSI file's `some` (or `full`) line.
pub fn psi_total(text: &str, line: &str) -> Option<u64> {
    let l = text
        .lines()
        .find(|l| l.split_whitespace().next() == Some(line))?;
    l.split_whitespace()
        .find_map(|f| f.strip_prefix("total=")?.parse().ok())
}

/// `cpu.max` as CPUs (`max` is none).
pub fn quota_cores(text: &str) -> Option<f64> {
    let mut f = text.split_whitespace();
    let quota: f64 = f.next()?.parse().ok()?;
    let period: f64 = f.next()?.parse().ok()?;
    (period > 0.0).then_some(quota / period)
}

/// A cgroup's counters (`dir` its directory); `None` when it's gone or has no CPU controller.
pub fn cgroup(dir: &Path) -> Option<Counters> {
    let s = std::fs::read_to_string(dir.join("cpu.stat")).ok()?;
    let p = std::fs::read_to_string(dir.join("cpu.pressure")).unwrap_or_default();
    Some(Counters {
        usage_us: stat(&s, "usage_usec")?,
        throttled_us: stat(&s, "throttled_usec").unwrap_or(0),
        some_us: psi_total(&p, "some").unwrap_or(0),
    })
}

/// USER_HZ: `/proc/stat`'s unit, 100 on every Linux we run.
const TICK_US: u64 = 10_000;

/// Busy and total CPU time (µs, over all CPUs) from `/proc/stat`'s first line, and
/// `procs_running`. Busy is everything but idle and iowait (steal counts as busy: those CPUs
/// weren't ours).
pub fn proc_stat(text: &str) -> Option<(u64, u64, u32)> {
    let line = text.lines().find(|l| l.starts_with("cpu "))?;
    let v: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .take(8)
        .filter_map(|f| f.parse().ok())
        .collect();
    if v.len() < 5 {
        return None;
    }
    let total: u64 = v.iter().sum();
    let idle = v[3] + v[4];
    let running = stat(text, "procs_running").unwrap_or(0);
    Some((
        (total - idle) * TICK_US,
        total * TICK_US,
        u32::try_from(running).unwrap_or(u32::MAX),
    ))
}

/// The host's counters: the machines' parent cgroup when it has a quota, else the whole host.
#[cfg(target_os = "linux")]
pub fn host(cpus: u32) -> Option<HostCounters> {
    let parent = crate::memory::cgroup_dir(crate::config::cgroup_parent());
    let stat_text = std::fs::read_to_string("/proc/stat").ok()?;
    let (busy, total, runnable) = proc_stat(&stat_text)?;
    if let Some(cores) = std::fs::read_to_string(parent.join("cpu.max"))
        .ok()
        .as_deref()
        .and_then(quota_cores)
        && let Some(c) = cgroup(&parent)
    {
        return Some(HostCounters {
            cores: cores.min(f64::from(cpus)),
            busy_us: c.usage_us,
            total_us: None,
            some_us: c.some_us,
            runnable,
        });
    }
    let pressure = std::fs::read_to_string("/proc/pressure/cpu").unwrap_or_default();
    Some(HostCounters {
        cores: f64::from(cpus),
        busy_us: busy,
        total_us: Some(total),
        some_us: psi_total(&pressure, "some").unwrap_or(0),
        runnable,
    })
}

#[cfg(not(target_os = "linux"))]
pub fn host(_cpus: u32) -> Option<HostCounters> {
    None
}

/// The share `part` is of `whole`, within 0–1.
fn share(part: u64, whole: f64) -> f64 {
    if whole <= 0.0 {
        return 0.0;
    }
    (part as f64 / whole).clamp(0.0, 1.0)
}

/// Turns counters into what each report says, against the previous report's.
#[derive(Default)]
pub struct Tracker {
    host: Option<(Instant, HostCounters)>,
    machines: HashMap<String, (Instant, Counters)>,
    /// Since when each machine has waited past [`STARVED_WAIT`].
    waiting_since: HashMap<String, Instant>,
}

impl Tracker {
    /// The host's CPU since its previous sample.
    pub fn host(&mut self, now: Instant, c: HostCounters) -> Option<HostCpu> {
        let (at, before) = self.host.replace((now, c))?;
        let wall = now.duration_since(at);
        if wall.is_zero() {
            return None;
        }
        let wall_us = wall.as_micros() as f64;
        let capacity = match (c.total_us, before.total_us) {
            (Some(t), Some(b)) => t.saturating_sub(b) as f64,
            _ => wall_us * c.cores,
        };
        Some(HostCpu {
            interval_ms: u64::try_from(wall.as_millis()).unwrap_or(u64::MAX),
            cores: c.cores,
            busy: share(c.busy_us.saturating_sub(before.busy_us), capacity),
            wait: share(c.some_us.saturating_sub(before.some_us), wall_us),
            runnable: c.runnable,
        })
    }

    /// A machine's CPU since its previous sample; `starved` once it has waited past
    /// [`STARVED_WAIT`] for `starve_after`. A counter that went down is a new boot: it starts
    /// over.
    pub fn machine(
        &mut self,
        id: &str,
        now: Instant,
        c: Counters,
        starve_after: Duration,
    ) -> Option<CpuHealth> {
        let (at, before) = self.machines.insert(id.to_string(), (now, c))?;
        let wall = now.duration_since(at);
        if wall.is_zero() || c.usage_us < before.usage_us {
            self.waiting_since.remove(id);
            return None;
        }
        let wall_us = wall.as_micros() as f64;
        let throttled = share(c.throttled_us.saturating_sub(before.throttled_us), wall_us);
        let some = share(c.some_us.saturating_sub(before.some_us), wall_us);
        let wait = (some - throttled).max(0.0);
        let starved = if wait >= STARVED_WAIT {
            let since = *self.waiting_since.entry(id.to_string()).or_insert(at);
            now.duration_since(since) >= starve_after
        } else {
            self.waiting_since.remove(id);
            false
        };
        Some(CpuHealth {
            wait,
            throttled,
            starved,
        })
    }

    /// Forgets machines not in `running`.
    pub fn retain(&mut self, running: &[&str]) {
        self.machines.retain(|id, _| running.contains(&id.as_str()));
        self.waiting_since
            .retain(|id, _| running.contains(&id.as_str()));
    }
}

/// The default time a machine waits before it's `starved`.
pub const STARVED_FOR: Duration = Duration::from_secs(STARVED_FOR_SECS);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_come_from_the_cgroups_files() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(cgroup(dir.path()), None);
        std::fs::write(
            dir.path().join("cpu.stat"),
            "usage_usec 9000000\nuser_usec 8000000\nsystem_usec 1000000\nnr_periods 90\n\
             nr_throttled 30\nthrottled_usec 1500000\nnr_bursts 0\nburst_usec 0\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("cpu.pressure"),
            "some avg10=31.00 avg60=20.00 avg300=5.00 total=4000000\n\
             full avg10=0.00 avg60=0.00 avg300=0.00 total=12\n",
        )
        .unwrap();
        assert_eq!(
            cgroup(dir.path()),
            Some(Counters {
                usage_us: 9_000_000,
                throttled_us: 1_500_000,
                some_us: 4_000_000,
            })
        );
        assert_eq!(quota_cores("200000 100000\n"), Some(2.0));
        assert_eq!(quota_cores("max 100000\n"), None);
    }

    #[test]
    fn proc_stat_counts_steal_as_busy_and_idle_and_iowait_as_not() {
        let text = "cpu  100 0 50 800 50 0 0 0 0 0\ncpu0 1 2 3 4\nprocs_running 7\n";
        assert_eq!(proc_stat(text), Some((1_500_000, 10_000_000, 7)));
        let steal = "cpu  0 0 0 0 0 0 0 40 0 0\n";
        assert_eq!(proc_stat(steal), Some((400_000, 400_000, 0)));
    }

    fn c(usage_s: f64, throttled_s: f64, some_s: f64) -> Counters {
        Counters {
            usage_us: (usage_s * 1e6) as u64,
            throttled_us: (throttled_s * 1e6) as u64,
            some_us: (some_s * 1e6) as u64,
        }
    }

    #[test]
    fn a_machine_held_to_its_own_size_isnt_starved_one_its_neighbours_crowd_out_is() {
        let mut t = Tracker::default();
        let t0 = Instant::now();
        let after = Duration::from_secs(30);
        let step = Duration::from_secs(10);
        assert_eq!(t.machine("own", t0, c(0.0, 0.0, 0.0), after), None);
        assert_eq!(t.machine("crowded", t0, c(0.0, 0.0, 0.0), after), None);
        // At its cpu.max: throttled 60 % of the time, and its pressure is just that.
        for i in 1..=6u32 {
            let s = f64::from(i) * 10.0;
            let own = t
                .machine("own", t0 + step * i, c(s * 2.0, s * 0.6, s * 0.6), after)
                .unwrap();
            assert!((own.throttled - 0.6).abs() < 1e-9);
            assert!(own.wait < 1e-9, "its own quota isn't a wait: {own:?}");
            assert!(!own.starved);
            // Never throttled, waiting 35 % of the time for its neighbours.
            let crowded = t
                .machine("crowded", t0 + step * i, c(s, 0.0, s * 0.35), after)
                .unwrap();
            assert!((crowded.wait - 0.35).abs() < 1e-9);
            assert_eq!(crowded.starved, i >= 3, "starved after 30 s, at {}", i * 10);
        }
        // It got its CPU back: no longer starved, and the clock starts over.
        let calm = t
            .machine("crowded", t0 + step * 7, c(70.0, 0.0, 21.5), after)
            .unwrap();
        assert!(!calm.starved && calm.wait < 0.1);
        let again = t
            .machine("crowded", t0 + step * 8, c(80.0, 0.0, 25.5), after)
            .unwrap();
        assert!(!again.starved, "a new wait starts its own 30 s");
        // A new boot (its counters start over) isn't read as a negative delta.
        assert_eq!(
            t.machine("crowded", t0 + step * 9, c(1.0, 0.0, 0.0), after),
            None
        );
    }

    #[test]
    fn the_hosts_busy_share_is_of_its_cores_and_its_wait_of_the_wall() {
        let mut t = Tracker::default();
        let t0 = Instant::now();
        let h = |busy_s: f64, total_s: Option<f64>, some_s: f64| HostCounters {
            cores: 4.0,
            busy_us: (busy_s * 1e6) as u64,
            total_us: total_s.map(|s| (s * 1e6) as u64),
            some_us: (some_s * 1e6) as u64,
            runnable: 9,
        };
        assert_eq!(t.host(t0, h(0.0, Some(0.0), 0.0)), None);
        let cpu = t
            .host(t0 + Duration::from_secs(10), h(34.0, Some(40.0), 4.0))
            .unwrap();
        assert_eq!(cpu.interval_ms, 10_000);
        assert!((cpu.busy - 0.85).abs() < 1e-9);
        assert!((cpu.wait - 0.4).abs() < 1e-9);
        assert_eq!(cpu.runnable, 9);
        // A cgroup's quota has no /proc/stat total: wall × cores.
        let mut q = Tracker::default();
        q.host(t0, h(0.0, None, 0.0));
        let cpu = q
            .host(t0 + Duration::from_secs(10), h(20.0, None, 0.0))
            .unwrap();
        assert!((cpu.busy - 0.5).abs() < 1e-9);
    }
}

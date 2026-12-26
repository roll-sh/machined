//! How the host's own drives are doing, in the log: every machine's disk waits for them, and
//! nothing inside a machine can tell a slow drive from a busy host.
//!
//! Once a minute a line per physical drive: what it wrote and read, how long a write, a read and
//! a flush took on average, how busy it was, its temperature; and the longest a ZFS pool's
//! transaction group took to reach the drives. A drive whose writes or flushes averaged over
//! [`SLOW_MS`] in any [`SAMPLE`] is a warning, with when it was at its worst and which machines
//! wrote the most then ([`serves`]). Another line a minute names the machines that wrote the most,
//! and another what the host's processors did: a pool that compresses and encrypts takes cores too.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tracing::{info, warn};

/// How often the counters are read: a stall of a few seconds must not drown in a minute.
pub const SAMPLE: Duration = Duration::from_secs(5);
/// Samples in one line.
const PER_LINE: u32 = 12;
/// Machines named as the ones writing the most.
const TOP: usize = 3;
/// Kinds of processes named as the ones that took the most processor time.
const TOP_CPU: usize = 8;
/// A healthy NVMe or SSD answers in well under a millisecond, and a loaded one in a few.
pub const SLOW_MS: f64 = 50.0;

/// One drive's counters since boot (`/proc/diskstats`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub reads: u64,
    pub read_sectors: u64,
    pub read_ms: u64,
    pub writes: u64,
    pub written_sectors: u64,
    pub write_ms: u64,
    pub busy_ms: u64,
    pub flushes: u64,
    pub flush_ms: u64,
}

impl Counters {
    fn since(&self, before: &Counters) -> Counters {
        let d = |now: u64, then: u64| now.saturating_sub(then);
        Counters {
            reads: d(self.reads, before.reads),
            read_sectors: d(self.read_sectors, before.read_sectors),
            read_ms: d(self.read_ms, before.read_ms),
            writes: d(self.writes, before.writes),
            written_sectors: d(self.written_sectors, before.written_sectors),
            write_ms: d(self.write_ms, before.write_ms),
            busy_ms: d(self.busy_ms, before.busy_ms),
            flushes: d(self.flushes, before.flushes),
            flush_ms: d(self.flush_ms, before.flush_ms),
        }
    }

    /// The longest of its averages that a save waits for: a write's or a flush's.
    fn slowest_ms(&self) -> f64 {
        each(self.write_ms, self.writes).max(each(self.flush_ms, self.flushes))
    }
}

fn each(ms: u64, n: u64) -> f64 {
    if n == 0 { 0.0 } else { ms as f64 / n as f64 }
}

/// `/proc/diskstats`, by device name. A kernel without flush counters answers 0 for them.
pub fn parse(diskstats: &str) -> HashMap<String, Counters> {
    diskstats
        .lines()
        .filter_map(|line| {
            let f: Vec<&str> = line.split_whitespace().collect();
            let n = |i: usize| f.get(i).and_then(|v| v.parse().ok()).unwrap_or(0);
            (f.len() >= 14).then(|| {
                (
                    f[2].to_string(),
                    Counters {
                        reads: n(3),
                        read_sectors: n(5),
                        read_ms: n(6),
                        writes: n(7),
                        written_sectors: n(9),
                        write_ms: n(10),
                        busy_ms: n(12),
                        flushes: n(18),
                        flush_ms: n(19),
                    },
                )
            })
        })
        .collect()
}

/// The machine and volume behind each NBD device served here.
static SERVED: Mutex<Option<HashMap<u32, String>>> = Mutex::new(None);

/// `/dev/nbd<index>` is `machine`'s `volume` now.
pub fn serves(index: u32, machine: &str, volume: &str) {
    let mut served = SERVED.lock().unwrap_or_else(PoisonError::into_inner);
    served
        .get_or_insert_default()
        .insert(index, format!("{machine} {volume}"));
}

/// `/dev/nbd<index>` is nobody's any more.
pub fn gone(index: u32) {
    let mut served = SERVED.lock().unwrap_or_else(PoisonError::into_inner);
    served.get_or_insert_default().remove(&index);
}

/// The `served` devices that wrote the most between two readings, the most first, in words.
fn writers(
    served: &HashMap<u32, String>,
    now: &HashMap<String, Counters>,
    before: &HashMap<String, Counters>,
    secs: f64,
) -> String {
    let mut wrote: Vec<(Counters, &String)> = served
        .iter()
        .filter_map(|(index, name)| {
            let device = format!("nbd{index}");
            Some((now.get(&device)?.since(before.get(&device)?), name))
        })
        .filter(|(c, _)| c.written_sectors > 0)
        .collect();
    wrote.sort_by(|(a, x), (b, y)| b.written_sectors.cmp(&a.written_sectors).then(x.cmp(y)));
    if wrote.is_empty() {
        return "none".into();
    }
    let said = wrote.iter().take(TOP).map(|(c, name)| {
        format!(
            "{name} {:.1} MB/s in {:.0} writes/s and {} flushes of {:.0} ms",
            c.written_sectors as f64 * 512.0 / 1e6 / secs,
            c.writes as f64 / secs,
            c.flushes,
            each(c.flush_ms, c.flushes),
        )
    });
    said.collect::<Vec<_>>().join(", ")
}

/// Each process' name, without what tells it from its like (`z_wr_iss_3`, `kworker/u48:1`), and
/// the clock ticks it has run, by its id.
fn ran(proc: &Path) -> HashMap<u32, (String, u64)> {
    std::fs::read_dir(proc)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|d| {
            let pid = d.file_name().to_str()?.parse().ok()?;
            let stat = std::fs::read_to_string(d.path().join("stat")).ok()?;
            Some((pid, ticks(&stat)?))
        })
        .collect()
}

/// [`ran`], of one `/proc/<pid>/stat`: `pid (name) state …`, and a name can hold anything.
fn ticks(stat: &str) -> Option<(String, u64)> {
    let (name, rest) = stat.split_once('(')?.1.rsplit_once(") ")?;
    let kind = name.split(['/', ':']).next().unwrap_or(name);
    let kind = kind.trim_end_matches(|c: char| c.is_ascii_digit() || c == '_' || c == '-');
    let f: Vec<&str> = rest.split(' ').collect();
    let n = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok());
    let kind = if kind.is_empty() { name } else { kind };
    Some((kind.to_string(), n(11)? + n(12)?))
}

/// The kinds of processes that ran the most between two readings, in cores, the most first.
fn runners(
    now: &HashMap<u32, (String, u64)>,
    before: &HashMap<u32, (String, u64)>,
    ticks: f64,
) -> String {
    let mut kinds: HashMap<&str, u64> = HashMap::new();
    for (pid, (kind, n)) in now {
        // Another process may have its id by now.
        let then = before.get(pid).filter(|(k, b)| k == kind && b <= n);
        *kinds.entry(kind).or_default() += n - then.map_or(0, |(_, b)| *b);
    }
    let mut kinds: Vec<_> = kinds.into_iter().filter(|(_, n)| *n > 0).collect();
    kinds.sort_by(|(x, a), (y, b)| b.cmp(a).then(x.cmp(y)));
    let said = kinds.iter().take(TOP_CPU);
    let said = said.map(|(kind, n)| format!("{kind} {:.1}", *n as f64 / ticks));
    said.collect::<Vec<_>>().join(", ")
}

/// The physical drives under `sys` (sysfs' root): block devices with hardware behind them, so no
/// loop, NBD, dm or md device.
fn physical(sys: &Path) -> Vec<String> {
    let mut found: Vec<String> = std::fs::read_dir(sys.join("block"))
        .into_iter()
        .flatten()
        .flatten()
        .filter(|d| d.path().join("device").exists())
        .map(|d| d.file_name().to_string_lossy().into_owned())
        .collect();
    found.sort();
    found
}

/// A drive's temperature in °C, where the kernel has it (NVMe's hwmon).
fn celsius(sys: &Path, name: &str) -> Option<i64> {
    let device = sys.join("block").join(name).join("device");
    std::fs::read_dir(device)
        .ok()?
        .flatten()
        .filter(|d| d.file_name().to_string_lossy().starts_with("hwmon"))
        .find_map(|d| std::fs::read_to_string(d.path().join("temp1_input")).ok())
        .and_then(|t| t.trim().parse::<i64>().ok())
        .map(|milli| milli / 1000)
        // A drive that says 0 K has no sensor.
        .filter(|c| *c > -200)
}

/// The longest a transaction group in `txgs` (a pool's kstat) took to reach the drives, in ms:
/// waiting for the one before it and written, of those born after `since` (ns since boot).
/// Answers the newest birth too.
pub fn longest_txg(txgs: &str, since: u64) -> (f64, u64) {
    let (mut longest, mut newest) = (0u64, since);
    for line in txgs.lines().skip(2) {
        let f: Vec<&str> = line.split_whitespace().collect();
        let n = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        let birth = n(1);
        // Only a finished one (`C`) says how long it took.
        if birth > since && f.get(2) == Some(&"C") {
            longest = longest.max(n(10).saturating_add(n(11)));
            newest = newest.max(birth);
        }
    }
    (longest as f64 / 1e6, newest)
}

/// Each pool's `txgs`.
fn pools(proc: &Path) -> Vec<(String, String)> {
    std::fs::read_dir(proc.join("spl/kstat/zfs"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|d| {
            let txgs = std::fs::read_to_string(d.path().join("txgs")).ok()?;
            Some((d.file_name().to_string_lossy().into_owned(), txgs))
        })
        .collect()
}

/// Watches the drives and says how they do. Never returns. Reads `/proc` and `/sys` only, which
/// wait for no drive.
pub async fn watch() {
    let (sys, proc) = (Path::new("/sys"), Path::new("/proc"));
    let read = || parse(&std::fs::read_to_string("/proc/diskstats").unwrap_or_default());
    let mut line = read();
    let mut last = line.clone();
    let mut worst: HashMap<String, (f64, String, String)> = HashMap::new();
    let served = || {
        let served = SERVED.lock().unwrap_or_else(PoisonError::into_inner);
        served.clone().unwrap_or_default()
    };
    let mut seen: HashMap<String, u64> = pools(proc)
        .into_iter()
        .map(|(pool, txgs)| (pool, longest_txg(&txgs, 0).1))
        .collect();
    // SAFETY: a constant of the kernel's.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    let mut run = ran(proc);
    let mut n = 0;
    let mut tick = tokio::time::interval(SAMPLE);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    loop {
        tick.tick().await;
        let now = read();
        let drives = physical(sys);
        for name in &drives {
            let (Some(c), Some(b)) = (now.get(name), last.get(name)) else {
                continue;
            };
            let slowest = c.since(b).slowest_ms();
            if worst.get(name).is_none_or(|(w, ..)| slowest > *w) {
                let at = humantime::format_rfc3339_seconds(std::time::SystemTime::now());
                let most = if slowest >= SLOW_MS {
                    writers(&served(), &now, &last, SAMPLE.as_secs_f64())
                } else {
                    String::new()
                };
                worst.insert(name.clone(), (slowest, at.to_string(), most));
            }
        }
        last = now;
        n += 1;
        if n < PER_LINE {
            continue;
        }
        let secs = f64::from(n) * SAMPLE.as_secs_f64();
        for name in &drives {
            let (Some(c), Some(b)) = (last.get(name), line.get(name)) else {
                continue;
            };
            let c = c.since(b);
            let (slowest, at, most) = worst.remove(name).unwrap_or_default();
            let mb = |sectors: u64| (sectors as f64 * 512.0 / 1e6 / secs).round();
            let said = format!(
                "{} MB/s written in {:.0} writes/s of {:.1} ms, {} MB/s read in {:.0} reads/s of {:.1} ms, {} flushes of {:.1} ms, busy {:.0} %{}",
                mb(c.written_sectors),
                c.writes as f64 / secs,
                each(c.write_ms, c.writes),
                mb(c.read_sectors),
                c.reads as f64 / secs,
                each(c.read_ms, c.reads),
                c.flushes,
                each(c.flush_ms, c.flushes),
                c.busy_ms as f64 / 10.0 / secs,
                celsius(sys, name).map_or(String::new(), |t| format!(", {t} °C")),
            );
            if slowest >= SLOW_MS {
                warn!(drive = %name, slowest_ms = slowest.round(), %at, writing = %most, "a drive answers slowly: {said}");
            } else {
                info!(drive = %name, "{said}");
            }
        }
        info!(writing = %writers(&served(), &last, &line, secs), "the machines that wrote the most");
        let running = ran(proc);
        info!(cores = %runners(&running, &run, secs * hz), "what the processors did");
        run = running;
        for (pool, txgs) in pools(proc) {
            let since = seen.get(&pool).copied().unwrap_or(0);
            let (longest, newest) = longest_txg(&txgs, since);
            seen.insert(pool.clone(), newest);
            info!(%pool, longest_ms = longest.round(), "the longest the pool took to write what had gathered");
        }
        line = last.clone();
        n = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stall_shows_in_the_drives_own_numbers() {
        let before = parse(
            " 259       0 nvme0n1 100 0 800 50 1000 0 16000 500 0 900 600 0 0 0 0 10 20\n\
             \x20 43       0 nbd0 1 2 3\n",
        );
        assert_eq!(before.len(), 1, "a line cut short is no drive");
        let after = parse(
            " 259       0 nvme0n1 100 0 800 50 1010 0 18048 8500 0 5900 600 0 0 0 0 12 9020\n",
        );
        let d = after["nvme0n1"].since(&before["nvme0n1"]);
        assert_eq!((d.writes, d.written_sectors, d.write_ms), (10, 2048, 8000));
        assert_eq!((d.flushes, d.flush_ms, d.busy_ms), (2, 9000, 5000));
        assert_eq!(d.slowest_ms(), 4500.0);
        // Idle: nothing to average.
        assert_eq!(Counters::default().slowest_ms(), 0.0);
        // An older kernel's shorter line.
        let old = parse(" 8 0 sda 1 0 8 1 1 0 8 1 0 1 1\n");
        assert_eq!(old["sda"].flushes, 0);
    }

    #[test]
    fn the_machines_that_wrote_the_most_are_named_first() {
        let at = |a: u64, b: u64, c: u64| {
            parse(&format!(
                "43 0 nbd0 0 0 0 0 10 0 {a} 0 0 0 0 0 0 0 0 0 0\n\
                 43 1 nbd1 0 0 0 0 10 0 {b} 0 0 0 0 0 0 0 0 2 {b}\n\
                 43 2 nbd2 0 0 0 0 10 0 {c} 0 0 0 0 0 0 0 0 0 0\n"
            ))
        };
        let served: HashMap<u32, String> = [(0, "m_a home"), (1, "m_b scratch"), (2, "m_c home")]
            .map(|(i, n)| (i, n.to_string()))
            .into();
        let said = writers(&served, &at(1_000, 20_000, 7), &at(0, 0, 7), 5.0);
        assert!(said.starts_with("m_b scratch 2.0 MB/s"), "{said}");
        assert!(
            said.contains(", m_a home 0.1 MB/s") && !said.contains("m_c"),
            "{said}"
        );
        assert_eq!(writers(&served, &at(1, 1, 1), &at(1, 1, 1), 5.0), "none");
    }

    #[test]
    fn processes_of_a_kind_count_together() {
        let of = |name: &str, n: u64| {
            ticks(&format!(
                "7 ({name}) S 2 0 0 0 -1 0 0 0 0 0 {n} 10 0 0 20 0"
            ))
            .unwrap()
        };
        assert_eq!(of("z_wr_iss_12", 5), ("z_wr_iss".into(), 15));
        assert_eq!(of("kworker/u48:1-dm", 5).0, "kworker");
        assert_eq!(of("a) S (b", 5).0, "a) S (b");
        assert_eq!(of("123", 5).0, "123");
        let before = [(1, of("z_wr_iss_1", 0)), (2, of("machined", 90))].into();
        let now = [
            (1, of("z_wr_iss_1", 300)),
            (3, of("z_wr_iss_2", 190)),
            // Another process with an id that was machined's.
            (2, of("sh", 40)),
            (4, of("idle", 0)),
        ]
        .into();
        assert_eq!(
            runners(&now, &before, 100.0),
            "z_wr_iss 5.0, sh 0.5, idle 0.1"
        );
    }

    #[test]
    fn only_new_finished_groups_count() {
        let txgs = "19 0 0x01 98 10976 1 2\n\
            txg      birth            state ndirty       nread        nwritten     reads    writes   otime        qtime        wtime        stime\n\
            4        100              C     0            0            0            0        0        5            1000000      0            2000000\n\
            5        200              C     0            0            0            0        0        5            1000000      500000000    4000000000\n\
            6        300              S     0            0            0            0        0        5            1000000      9000000000   0\n";
        assert_eq!(longest_txg(txgs, 100), (4500.0, 200));
        assert_eq!(longest_txg(txgs, 200), (0.0, 200));
    }
}

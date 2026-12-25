//! `machined guard`: a small process beside machined that notices when machined, or the server
//! under it, stands still, and does what an operator would: writes down what everything waits
//! on, starts machined again, and when that doesn't help, the server. It also sends the server's
//! own log to the control plane, so a server that hung can be understood afterwards.
//!
//! It must work while nothing else does. So it reads only `/run`, `/proc` and the root disk
//! (never the pool machines' disks are on), asks machined nothing, keeps its memory locked, and
//! sends logs from a thread of its own that may get stuck alone.
//!
//! What it never does: act on machined stopped by an operator, on a network that's down (a
//! machined that serves its machines' disks is only started again while the control plane
//! answers, since their keys come from there), or start the server again soon after it started,
//! or twice within an hour.

use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::pulse::Reading;

/// A part that hasn't moved for this long stands still. Usage has the most time: a report
/// asks every machine.
const MAIN_STILL: u64 = 60_000;
const IO_STILL: u64 = 60_000;
const DISK_STILL: u64 = 120_000;
const USAGE_STILL: u64 = 120_000;
/// The pulse itself this old: not even a plain thread of machined's runs.
const PULSE_STILL: u64 = 60_000;
/// How long a starting machined may take until it goes round.
const START_WITHIN: u64 = 15 * 60_000;
/// How long a machined that becomes a new one (an update) may take to end.
const LEAVE_WITHIN: u64 = 10 * 60_000;
/// Still for this long after it was first seen: machined is started again.
const RESTART_AFTER: u64 = 30_000;
/// machined started again and still (or again) still after this long: the server is.
const REBOOT_AFTER: u64 = 5 * 60_000;
/// One start of machined counts for this long.
const RESTART_COUNTS: u64 = 30 * 60_000;
/// Never this soon after a boot, nor twice within this long.
const REBOOT_UPTIME: u64 = 20 * 60_000;
const REBOOT_EVERY: u64 = 60 * 60_000;

/// What the guard did, kept on the root disk through its own restarts and the server's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Did {
    /// Unix milliseconds.
    pub restarted: Option<u64>,
    pub rebooted: Option<u64>,
}

/// What the guard knows at one look. Times are Unix milliseconds.
#[derive(Clone, Copy, Debug, Default)]
pub struct Look {
    pub now: u64,
    /// Since the server booted.
    pub uptime: u64,
    /// systemd has it running (not stopped by an operator, nor between two starts).
    pub active: bool,
    pub reading: Option<Reading>,
    /// Since when it has stood still, as earlier looks saw it.
    pub still_since: Option<u64>,
    pub did: Did,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Moves,
    /// Stands still, and why; nothing to do about it yet.
    Still(&'static str),
    Restart(&'static str),
    Reboot(&'static str),
}

/// What stands still, if anything does.
pub fn still(look: &Look) -> Option<&'static str> {
    if !look.active {
        return None;
    }
    let r = look.reading?;
    let over = |part: Option<u64>, limit: u64| part.is_some_and(|ms| ms > limit);
    // The parts' ages are as old as the pulse that says them.
    let age = look.uptime.saturating_sub(r.at_ms);
    if age > PULSE_STILL {
        Some("machined stands still")
    } else if r.leaving.is_some_and(|ms| ms < LEAVE_WITHIN) {
        None // Becoming a new machined: its parts end one by one.
    } else if over(r.io, IO_STILL) {
        Some("machines' disks aren't served")
    } else if over(r.main, MAIN_STILL) {
        Some("machined's commands stand still")
    } else if over(r.disk, DISK_STILL) {
        Some("the pool takes no writes")
    } else if over(r.usage, USAGE_STILL) {
        Some("machined reports nothing")
    } else if r.main.is_none() && r.up_ms > START_WITHIN {
        Some("machined doesn't finish starting")
    } else {
        None
    }
}

pub fn judge(look: &Look) -> Verdict {
    let Some(why) = still(look) else {
        return Verdict::Moves;
    };
    let Some(since) = look.still_since else {
        return Verdict::Still(why);
    };
    let ago = |at: Option<u64>| at.map_or(u64::MAX, |at| look.now.saturating_sub(at));
    let for_ms = look.now.saturating_sub(since);
    if ago(look.did.restarted) > RESTART_COUNTS {
        if for_ms >= RESTART_AFTER {
            return Verdict::Restart(why);
        }
    } else if for_ms.min(ago(look.did.restarted)) >= REBOOT_AFTER
        && look.uptime > REBOOT_UPTIME
        && ago(look.did.rebooted) > REBOOT_EVERY
    {
        return Verdict::Reboot(why);
    }
    Verdict::Still(why)
}

pub struct Options {
    pub control_plane: String,
    /// The host's enrollment, for its token.
    pub host_file: PathBuf,
    /// The guard's own directory, on the root disk.
    pub dir: PathBuf,
    /// The pulse to watch.
    pub pulse: PathBuf,
    /// Whether it may start the server again (tests: never).
    pub reboot: bool,
    pub every: Duration,
}

/// The unit the guard runs as; the installer and [`ensure`] write the same.
pub const UNIT: &str = include_str!("../../../deploy/machined-guard.service");
pub const UNIT_NAME: &str = "machined-guard.service";

#[cfg(target_os = "linux")]
pub use linux::{ensure, run};

#[cfg(target_os = "linux")]
mod linux {
    use std::io::{BufRead, Write};
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;
    use std::process::Stdio;
    use std::time::{SystemTime, UNIX_EPOCH};

    use anyhow::Context;
    use machined_proto::{HOST_LOGS_PATH, HostLogLine, HostLogs};
    use tracing::{error, info, warn};

    use super::*;
    use crate::pulse::uptime_ms;

    /// At most this many lines of evidence, and of a log batch.
    const EVIDENCE_LINES: usize = 600;
    const BATCH_LINES: usize = machined_proto::MAX_LOG_LINES;
    const SHIP_EVERY: Duration = Duration::from_secs(10);

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64)
    }

    /// Puts the guard beside a machined that systemd runs: its unit written when it's missing or
    /// another version's, and started. An update brings only machined's binary, so machined
    /// brings the guard.
    pub fn ensure() -> anyhow::Result<()> {
        let systemd = std::env::var_os("INVOCATION_ID").is_some()
            && Path::new("/run/systemd/system").exists();
        if !systemd {
            return Ok(());
        }
        let path = Path::new("/etc/systemd/system").join(UNIT_NAME);
        let systemctl = |args: &[&str]| -> anyhow::Result<()> {
            let out = crate::child::std("systemctl").args(args).output()?;
            anyhow::ensure!(
                out.status.success(),
                "systemctl {}: {}",
                args.join(" "),
                String::from_utf8_lossy(&out.stderr).trim()
            );
            Ok(())
        };
        if std::fs::read_to_string(&path).ok().as_deref() != Some(UNIT) {
            std::fs::write(&path, UNIT).with_context(|| format!("writing {}", path.display()))?;
            systemctl(&["daemon-reload"])?;
            systemctl(&["enable", "-q", UNIT_NAME])?;
            systemctl(&["restart", "--no-block", UNIT_NAME])?;
            info!("the guard is installed");
        }
        Ok(())
    }

    pub fn run(opts: Options) -> anyhow::Result<()> {
        std::fs::create_dir_all(&opts.dir)?;
        // Its pages stay in memory: what it's for is a server that can't read them back.
        // SAFETY: flags only.
        if unsafe { libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE | libc::MCL_ONFAULT) } != 0
        {
            warn!(error = %std::io::Error::last_os_error(), "locking the guard's memory");
        }
        // A kernel that panics starts again by itself instead of standing there.
        let panic = Path::new("/proc/sys/kernel/panic");
        if opts.reboot && std::fs::read_to_string(panic).is_ok_and(|s| s.trim() == "0") {
            let _ = std::fs::write(panic, "30");
        }
        let did_file = opts.dir.join("did.json");
        let mut did: Did = std::fs::read(&did_file)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        let logs = Logs::new(&opts);
        std::thread::Builder::new()
            .name("guard-logs".into())
            .spawn(move || logs.ship())?;
        let own = binary();
        info!(
            version = crate::VERSION,
            restarted = ?did.restarted, rebooted = ?did.rebooted,
            "watching machined"
        );
        let mut still_since = None;
        loop {
            std::thread::sleep(opts.every);
            // Another machined was put in place: this ends, and systemd starts that one's guard.
            if still_since.is_none() && binary() != own {
                info!("a new machined is in place: starting its guard");
                return Ok(());
            }
            let reading: Option<Reading> = std::fs::read(&opts.pulse)
                .ok()
                .and_then(|b| serde_json::from_slice(&b).ok());
            let look = Look {
                now: now_ms(),
                uptime: uptime_ms(),
                active: reading.is_some_and(|r| is_machined(r.pid)),
                reading,
                still_since,
                did,
            };
            let save = |did: &Did| {
                let bytes = serde_json::to_vec(did).unwrap_or_default();
                if let Err(e) = crate::files::write_private(&did_file, &bytes) {
                    warn!(error = %e, "noting what the guard did");
                }
            };
            match judge(&look) {
                Verdict::Moves => {
                    if let Some(since) = still_since.take() {
                        info!(ms = look.now.saturating_sub(since), "machined moves again");
                    }
                }
                Verdict::Still(why) => {
                    if still_since.is_none() {
                        still_since = Some(look.now);
                        error!(?reading, "{why}");
                        evidence(reading.map(|r| r.pid));
                    }
                }
                Verdict::Restart(why) => {
                    let Some(r) = reading else { continue };
                    // Its machines' disks need their keys again, which only the control plane
                    // has: while they're served, better a machined that reports nothing.
                    let serves = r.io.is_some_and(|ms| ms <= IO_STILL)
                        && look.uptime.saturating_sub(r.at_ms) <= PULSE_STILL;
                    if serves && !reachable(&opts.control_plane) {
                        warn!("{why}; the control plane doesn't answer either, so machined stays");
                        continue;
                    }
                    error!("{why}: starting machined again");
                    did.restarted = Some(look.now);
                    save(&did);
                    // systemd starts it (`Restart=always`); its machines go on
                    // (`KillMode=process`).
                    // SAFETY: a signal to the process whose name was just read.
                    unsafe { libc::kill(r.pid as i32, libc::SIGKILL) };
                }
                Verdict::Reboot(why) if opts.reboot => {
                    error!(
                        "{why}, also after machined was started again: starting the server again"
                    );
                    did.rebooted = Some(look.now);
                    save(&did);
                    evidence(reading.map(|r| r.pid));
                    // What was just written reaches the root disk's journal.
                    std::thread::sleep(Duration::from_secs(5));
                    let _ = std::fs::write("/proc/sysrq-trigger", "s");
                    std::thread::sleep(Duration::from_secs(5));
                    let _ = std::fs::write("/proc/sysrq-trigger", "b");
                }
                Verdict::Reboot(why) => warn!("{why}: would start the server again"),
            }
        }
    }

    /// The machined in place now (its file), to see it replaced.
    fn binary() -> Option<(u64, u64)> {
        let path = std::env::args_os().next()?;
        let meta = std::fs::metadata(path).ok()?;
        Some((meta.dev(), meta.ino()))
    }

    fn is_machined(pid: u32) -> bool {
        std::fs::read_to_string(format!("/proc/{pid}/comm"))
            .is_ok_and(|name| name.trim() == "machined")
    }

    fn reachable(control_plane: &str) -> bool {
        use std::net::{TcpStream, ToSocketAddrs};
        let Ok(url) = crate::enroll::base_url(control_plane) else {
            return false;
        };
        let (Some(host), Some(port)) = (url.host_str(), url.port_or_known_default()) else {
            return false;
        };
        let host = host.trim_matches(['[', ']']).to_string();
        // The lookup has no time limit of its own.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let ok = (host.as_str(), port)
                .to_socket_addrs()
                .into_iter()
                .flatten()
                .any(|a| TcpStream::connect_timeout(&a, Duration::from_secs(3)).is_ok());
            let _ = tx.send(ok);
        });
        rx.recv_timeout(Duration::from_secs(10)).unwrap_or(false)
    }

    /// Writes down what everything waits on, to the journal (which is on the root disk).
    fn evidence(pid: Option<u32>) {
        // The kernel's own list of blocked tasks, in its log.
        let _ = std::fs::write("/proc/sysrq-trigger", "w");
        let mut lines = Vec::new();
        for file in [
            "/proc/loadavg",
            "/proc/pressure/cpu",
            "/proc/pressure/memory",
            "/proc/pressure/io",
            "/proc/meminfo",
        ] {
            for l in std::fs::read_to_string(file).unwrap_or_default().lines() {
                lines.push(format!("{file}: {l}"));
            }
        }
        // What the pool was doing: its last transaction groups.
        for pool in std::fs::read_dir("/proc/spl/kstat/zfs")
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.path().is_dir())
        {
            let txgs = std::fs::read_to_string(pool.path().join("txgs")).unwrap_or_default();
            for l in txgs.lines().rev().take(8) {
                lines.push(format!("{} txgs: {l}", pool.file_name().to_string_lossy()));
            }
        }
        for task in pid
            .and_then(|pid| std::fs::read_dir(format!("/proc/{pid}/task")).ok())
            .into_iter()
            .flatten()
            .flatten()
        {
            let read = |f: &str| {
                std::fs::read_to_string(task.path().join(f))
                    .unwrap_or_default()
                    .trim()
                    .to_string()
            };
            let stat = read("stat");
            let state = stat.rsplit(')').next().unwrap_or("").trim();
            let state = state.chars().next().unwrap_or('?');
            let stack: Vec<String> = read("stack")
                .lines()
                .take(12)
                .map(|l| l.trim_start_matches("[<0>] ").to_string())
                .collect();
            lines.push(format!(
                "thread {} {} {state} {}: {}",
                task.file_name().to_string_lossy(),
                read("comm"),
                read("wchan"),
                stack.join(" < ")
            ));
        }
        let mut err = std::io::stderr().lock();
        for l in lines.iter().take(EVIDENCE_LINES) {
            let _ = writeln!(err, "evidence {l}");
        }
    }

    /// Sends the journal to the control plane: machined's lines, the guard's and the kernel's,
    /// from where it left off, a boot that hung included.
    struct Logs {
        control_plane: String,
        host_file: PathBuf,
        cursor_file: PathBuf,
    }

    /// One line of `journalctl -o json`. Everything is a string, or bytes when it isn't text.
    #[derive(Deserialize)]
    struct Entry {
        #[serde(rename = "__CURSOR")]
        cursor: String,
        #[serde(rename = "__REALTIME_TIMESTAMP")]
        at_us: String,
        #[serde(rename = "MESSAGE", default)]
        message: serde_json::Value,
        #[serde(rename = "PRIORITY", default)]
        priority: Option<String>,
        #[serde(rename = "_SYSTEMD_UNIT", default)]
        unit: Option<String>,
    }

    pub(super) fn line(entry: &[u8]) -> Option<(String, HostLogLine)> {
        let e: Entry = serde_json::from_slice(entry).ok()?;
        let text = match e.message {
            serde_json::Value::String(s) => s,
            serde_json::Value::Array(bytes) => {
                let bytes: Vec<u8> = bytes
                    .iter()
                    .filter_map(|b| b.as_u64().map(|b| b as u8))
                    .collect();
                String::from_utf8_lossy(&bytes).into_owned()
            }
            _ => String::new(),
        };
        let from = match e.unit.as_deref() {
            Some("machined.service") => "machined",
            Some(UNIT_NAME) => "guard",
            _ => "kernel",
        };
        Some((
            e.cursor,
            HostLogLine {
                at_ms: e.at_us.parse::<u64>().ok()? / 1000,
                from: from.into(),
                priority: e.priority.and_then(|p| p.parse().ok()).unwrap_or(6),
                text: machined_proto::bounded_text(&text, machined_proto::MAX_LOG_TEXT),
            },
        ))
    }

    impl Logs {
        fn new(opts: &Options) -> Logs {
            Logs {
                control_plane: opts.control_plane.clone(),
                host_file: opts.host_file.clone(),
                cursor_file: opts.dir.join("cursor"),
            }
        }

        fn ship(self) {
            let mut wait = SHIP_EVERY;
            loop {
                match self.once() {
                    // More where that came from.
                    Ok(sent) if sent == BATCH_LINES => wait = Duration::from_millis(200),
                    Ok(_) => wait = SHIP_EVERY,
                    Err(e) => {
                        wait = (wait.max(SHIP_EVERY) * 2).min(Duration::from_secs(300));
                        // At a level that isn't sent on: the next try says it again.
                        tracing::debug!(error = %format!("{e:#}"), "sending the log");
                    }
                }
                std::thread::sleep(wait);
            }
        }

        fn once(&self) -> anyhow::Result<usize> {
            let cursor = std::fs::read_to_string(&self.cursor_file).ok();
            let mut cmd = crate::child::std("journalctl");
            cmd.args(["-o", "json", "--no-pager", "-q"])
                .arg("--output-fields=MESSAGE,PRIORITY,_SYSTEMD_UNIT");
            match cursor.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
                Some(c) => cmd.arg(format!("--after-cursor={c}")),
                None => cmd.arg("--since=-7d"),
            };
            cmd.args([
                "_SYSTEMD_UNIT=machined.service",
                "+",
                "_SYSTEMD_UNIT=machined-guard.service",
                "+",
                "_TRANSPORT=kernel",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
            let mut child = cmd.spawn().context("running journalctl")?;
            let out = child.stdout.take().context("journalctl's output")?;
            let (mut lines, mut last) = (Vec::new(), None);
            for l in std::io::BufReader::new(out).split(b'\n') {
                let Some((cursor, line)) = line(&l?) else {
                    continue;
                };
                last = Some(cursor);
                lines.push(line);
                if lines.len() == BATCH_LINES {
                    break;
                }
            }
            let _ = child.kill();
            let _ = child.wait();
            let Some(last) = last else { return Ok(0) };
            let sent = lines.len();
            self.post(HostLogs { lines })?;
            crate::files::write_private(&self.cursor_file, last.as_bytes())?;
            Ok(sent)
        }

        fn post(&self, logs: HostLogs) -> anyhow::Result<()> {
            let host: machined_proto::EnrollResponse =
                serde_json::from_slice(&std::fs::read(&self.host_file)?)?;
            let url = crate::enroll::base_url(&self.control_plane)?.join(HOST_LOGS_PATH)?;
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async {
                let response = reqwest::Client::builder()
                    .timeout(Duration::from_secs(30))
                    .redirect(reqwest::redirect::Policy::none())
                    .build()?
                    .post(url)
                    .bearer_auth(&host.host_token)
                    .json(&logs)
                    .send()
                    .await
                    .map_err(|e| e.without_url())?;
                anyhow::ensure!(
                    response.status().is_success(),
                    "the control plane answered {}",
                    response.status()
                );
                Ok(())
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: u64 = 60_000;

    /// Every part went round just now, on a server up for a day.
    fn fine() -> Look {
        let uptime = 24 * 60 * MIN;
        Look {
            now: 1_000_000 * MIN,
            uptime,
            active: true,
            reading: Some(Reading {
                pid: 7,
                at_ms: uptime - 1000,
                up_ms: 60 * MIN,
                main: Some(500),
                io: Some(500),
                usage: Some(9_000),
                disk: Some(4_000),
                leaving: None,
            }),
            still_since: None,
            did: Did::default(),
        }
    }

    fn with(change: impl FnOnce(&mut Look, &mut Reading)) -> Look {
        let mut look = fine();
        let mut reading = look.reading.unwrap();
        change(&mut look, &mut reading);
        look.reading = Some(reading);
        look
    }

    #[test]
    fn a_machined_that_moves_is_left_alone() {
        assert_eq!(judge(&fine()), Verdict::Moves);
        // Slow isn't still.
        let slow = with(|_, r| {
            (r.main, r.io, r.usage, r.disk) =
                (Some(20_000), Some(20_000), Some(90_000), Some(60_000))
        });
        assert_eq!(judge(&slow), Verdict::Moves);
        // Stopped by an operator, or never started: nothing to watch.
        let stopped = with(|l, r| {
            l.active = false;
            r.at_ms = 0;
        });
        assert_eq!(judge(&stopped), Verdict::Moves);
        // Starting takes a while, with nothing going round yet.
        let starting = with(|_, r| {
            (r.up_ms, r.main, r.io, r.usage) = (10 * MIN, None, None, None);
        });
        assert_eq!(judge(&starting), Verdict::Moves);
        // An update: its commands have ended, and its disks are served until the last moment.
        let leaving = with(|_, r| {
            (r.leaving, r.main, r.usage) = (Some(4 * MIN), Some(4 * MIN), Some(4 * MIN));
        });
        assert_eq!(judge(&leaving), Verdict::Moves);
    }

    #[test]
    fn whichever_part_stands_still_is_seen() {
        for look in [
            with(|_, r| r.main = Some(2 * MIN)),
            with(|_, r| r.io = Some(2 * MIN)),
            with(|_, r| r.usage = Some(3 * MIN)),
            with(|_, r| r.disk = Some(3 * MIN)),
            with(|l, r| r.at_ms = l.uptime - 2 * MIN),
            with(|_, r| (r.up_ms, r.main) = (16 * MIN, None)),
        ] {
            assert!(matches!(judge(&look), Verdict::Still(_)), "{look:?}");
        }
    }

    #[test]
    fn machined_is_started_again_first_and_the_server_only_when_that_didnt_help() {
        let stuck = |still_ms: u64, did: Did, uptime: u64| {
            with(|l, r| {
                l.uptime = uptime;
                r.at_ms = uptime;
                r.io = Some(10 * MIN);
                l.still_since = Some(l.now - still_ms);
                l.did = did;
            })
        };
        let day = 24 * 60 * MIN;
        let now = fine().now;
        let restarted = |ago: u64| Did {
            restarted: Some(now - ago),
            rebooted: None,
        };
        assert!(matches!(
            judge(&stuck(10_000, Did::default(), day)),
            Verdict::Still(_)
        ));
        assert!(matches!(
            judge(&stuck(40_000, Did::default(), day)),
            Verdict::Restart(_)
        ));
        // Just started again: it gets its time.
        assert!(matches!(
            judge(&stuck(2 * MIN, restarted(MIN), day)),
            Verdict::Still(_)
        ));
        assert!(matches!(
            judge(&stuck(7 * MIN, restarted(6 * MIN), day)),
            Verdict::Reboot(_)
        ));
        // Not on a server that just booted, nor twice within the hour.
        assert!(matches!(
            judge(&stuck(7 * MIN, restarted(6 * MIN), 10 * MIN)),
            Verdict::Still(_)
        ));
        let again = Did {
            rebooted: Some(now - 30 * MIN),
            ..restarted(6 * MIN)
        };
        assert!(matches!(
            judge(&stuck(7 * MIN, again, day)),
            Verdict::Still(_)
        ));
        // A start long ago doesn't count: machined goes first again.
        assert!(matches!(
            judge(&stuck(MIN, restarted(5 * 60 * MIN), day)),
            Verdict::Restart(_)
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn journal_lines_are_read_whatever_they_hold() {
        let (cursor, l) = linux::line(
            br#"{"__CURSOR":"s=1","__REALTIME_TIMESTAMP":"1798182884123456","MESSAGE":"link up","PRIORITY":"6","_SYSTEMD_UNIT":"machined.service","_BOOT_ID":"x"}"#,
        )
        .unwrap();
        assert_eq!((cursor.as_str(), l.at_ms), ("s=1", 1_798_182_884_123));
        assert_eq!((l.from.as_str(), l.text.as_str()), ("machined", "link up"));
        let (_, l) = linux::line(
            br#"{"__CURSOR":"s=2","__REALTIME_TIMESTAMP":"1","MESSAGE":[104,105,255],"_TRANSPORT":"kernel"}"#,
        )
        .unwrap();
        assert_eq!((l.from.as_str(), l.text.as_str()), ("kernel", "hi"));
        assert!(linux::line(b"not json").is_none());
    }
}

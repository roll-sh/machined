//! `machined guard`: a small process beside machined that notices when machined, or the server
//! under it, stands still, and does what an operator would: writes down what everything waits
//! on, starts machined again, and when that doesn't help, the server. It also sends the server's
//! own log to the control plane, so a server that hung can be understood afterwards.
//!
//! It must work while nothing else does, the server's own drive included. So what decides reads
//! only `/run` and `/proc`, asks machined nothing, and keeps its memory locked. Whatever needs a
//! drive (its log, what it did, the journal it sends) is a thread's of its own, which may get
//! stuck alone; what it saw goes to the control plane from memory.
//!
//! What it never does: act on machined stopped by an operator, or on one that still serves its
//! machines' disks while the drives take writes, whatever else of it stands still (that's written
//! down: their machines work, and starting it again would stop them), or start the server again
//! soon after it started, or twice within an hour. Drives that take no writes serve no machine,
//! whatever machined says: on 26 December 2026 a server stood like that for 17 minutes, with a
//! guard that waited for the same drive.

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
/// The server's own drive took no write for this long: nothing on it goes on, and a machined
/// started again couldn't either.
const DRIVE_DEAD: u64 = 3 * 60_000;
/// The pool took none for this long: no machine's disk works, whatever machined still serves.
const POOL_DEAD: u64 = 3 * 60_000;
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
    /// Since the server's own drive last took a write; `None` before the first try.
    pub drive: Option<u64>,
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

/// Whether machined serves its machines' disks, as far as its pulse says. Its I/O going round
/// means nothing once the pool under it takes no writes.
fn serves(look: &Look) -> bool {
    look.reading.is_some_and(|r| {
        look.uptime.saturating_sub(r.at_ms) <= PULSE_STILL
            && r.io.is_some_and(|ms| ms <= IO_STILL)
            && r.disk.is_none_or(|ms| ms <= POOL_DEAD)
    })
}

/// Whether the server may be started again now: not soon after a boot, nor twice within an hour.
fn may_reboot(look: &Look) -> bool {
    let since = look
        .did
        .rebooted
        .map_or(u64::MAX, |at| look.now.saturating_sub(at));
    look.uptime > REBOOT_UPTIME && since > REBOOT_EVERY
}

pub fn judge(look: &Look) -> Verdict {
    if look.drive.is_some_and(|ms| ms > DRIVE_DEAD) {
        let why = "the server's own drive takes no writes";
        return if may_reboot(look) {
            Verdict::Reboot(why)
        } else {
            Verdict::Still(why)
        };
    }
    let Some(why) = still(look) else {
        return Verdict::Moves;
    };
    if serves(look) {
        return Verdict::Still(why);
    }
    let Some(since) = look.still_since else {
        return Verdict::Still(why);
    };
    let ago = |at: Option<u64>| at.map_or(u64::MAX, |at| look.now.saturating_sub(at));
    let for_ms = look.now.saturating_sub(since);
    if ago(look.did.restarted) > RESTART_COUNTS {
        if for_ms >= RESTART_AFTER {
            return Verdict::Restart(why);
        }
    } else if for_ms.min(ago(look.did.restarted)) >= REBOOT_AFTER && may_reboot(look) {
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
pub use linux::{Log, ensure, run};

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::BTreeMap;
    use std::io::{BufRead, Read, Write};
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    use std::path::Path;
    use std::process::Stdio;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc::{self, SyncSender};
    use std::sync::{Arc, Mutex};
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
    /// How long the guard waits for anything a stuck drive could hold up.
    const PATIENCE: Duration = Duration::from_secs(5);
    /// How long it waits for what it saw to reach the control plane, before it starts the server
    /// again.
    const LAST_WORDS: Duration = Duration::from_secs(20);
    /// How often it asks the server's own drive for a write.
    const DRIVE_EVERY: Duration = Duration::from_secs(5);
    /// Lines of the guard's log that may wait for the journal; past it they're dropped.
    const WAITING_LINES: usize = 2048;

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

    /// What `f` answers within [`PATIENCE`]: it may never, on a drive that's stuck.
    fn within<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Option<T> {
        let (tx, rx) = mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("guard-tries".into())
            .spawn(move || tx.send(f()))
            .ok()?;
        rx.recv_timeout(PATIENCE).ok()
    }

    /// The guard's log, which never waits for who reads it: a journal on a stuck drive takes no
    /// more lines, and the guard must go on. Lines past [`WAITING_LINES`] are dropped.
    #[derive(Clone)]
    pub struct Log(SyncSender<Vec<u8>>);

    impl Log {
        pub fn to_stderr() -> std::io::Result<Log> {
            let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(WAITING_LINES);
            std::thread::Builder::new()
                .name("guard-says".into())
                .spawn(move || {
                    for line in rx {
                        let _ = std::io::stderr().write_all(&line);
                    }
                })?;
            Ok(Log(tx))
        }
    }

    impl Write for Log {
        fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
            let _ = self.0.try_send(line.to_vec());
            Ok(line.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Writes and syncs a small file in the guard's directory, over and over, from a thread of
    /// its own; answers when it last did, on the clock that starts at boot.
    fn drive_beat(dir: &Path) -> std::io::Result<Arc<AtomicU64>> {
        let last = Arc::new(AtomicU64::new(uptime_ms()));
        let (beat, probe) = (last.clone(), dir.join("probe"));
        std::thread::Builder::new()
            .name("guard-drive".into())
            .spawn(move || {
                loop {
                    // Full isn't stuck: an error is an answer too.
                    let _ = std::fs::File::create(&probe).and_then(|mut f| {
                        f.write_all(b"1")?;
                        f.sync_all()
                    });
                    beat.store(uptime_ms(), Ordering::Relaxed);
                    std::thread::sleep(DRIVE_EVERY);
                }
            })?;
        Ok(last)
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
        let mail = Arc::new(Mail::new(&opts)?);
        let logs = Logs::new(&opts, mail.clone());
        std::thread::Builder::new()
            .name("guard-logs".into())
            .spawn(move || logs.ship())?;
        let drive = drive_beat(&opts.dir)?;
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
            if still_since.is_none() && within(binary).is_some_and(|now| now != own) {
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
                drive: Some(uptime_ms().saturating_sub(drive.load(Ordering::Relaxed))),
                still_since,
                did,
            };
            // On a stuck drive it isn't kept: then only [`REBOOT_UPTIME`] holds the next one back.
            let save = |did: &Did| {
                let (file, bytes) = (
                    did_file.clone(),
                    serde_json::to_vec(did).unwrap_or_default(),
                );
                match within(move || crate::files::write_private(&file, &bytes)) {
                    Some(Ok(())) => {}
                    Some(Err(e)) => warn!(error = %e, "noting what the guard did"),
                    None => warn!("the drive doesn't take what the guard did"),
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
                        error!(?reading, drive_ms = ?look.drive, "{why}");
                        let _ = tell(&mail, why, reading.map(|r| r.pid));
                    }
                }
                Verdict::Restart(why) => {
                    let Some(r) = reading else { continue };
                    error!("{why}: starting machined again");
                    did.restarted = Some(look.now);
                    save(&did);
                    // systemd starts it (`Restart=always`); its machines go on
                    // (`KillMode=process`).
                    // SAFETY: a signal to the process whose name was just read.
                    unsafe { libc::kill(r.pid as i32, libc::SIGKILL) };
                }
                Verdict::Reboot(why) if opts.reboot => {
                    error!(drive_ms = ?look.drive, restarted = ?did.restarted, "{why}: starting the server again");
                    did.rebooted = Some(look.now);
                    save(&did);
                    let told = tell(&mail, why, reading.map(|r| r.pid));
                    let _ = told.recv_timeout(LAST_WORDS);
                    // What was written reaches the drives, if they still take anything.
                    within(|| std::fs::write("/proc/sysrq-trigger", "s"));
                    std::thread::sleep(PATIENCE);
                    let _ = std::fs::write("/proc/sysrq-trigger", "b");
                }
                Verdict::Reboot(why) => {
                    if still_since.is_none() {
                        still_since = Some(look.now);
                        let _ = tell(&mail, why, reading.map(|r| r.pid));
                    }
                    warn!("{why}: would start the server again");
                }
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

    /// Writes down what everything waits on: to the journal, and to the control plane straight
    /// from memory, since the journal may be on the drive that's stuck. From a thread of its own;
    /// the answer comes once it was sent.
    fn tell(mail: &Arc<Mail>, why: &'static str, pid: Option<u32>) -> mpsc::Receiver<()> {
        let (tx, rx) = mpsc::sync_channel(1);
        let mail = mail.clone();
        let spawned = std::thread::Builder::new()
            .name("guard-tells".into())
            .spawn(move || {
                let mut lines = evidence(pid);
                lines.insert(0, why.to_string());
                for l in &lines {
                    info!("evidence {l}");
                }
                let at_ms = now_ms();
                let line = |text: &String| HostLogLine {
                    at_ms,
                    from: "guard".into(),
                    priority: 3,
                    text: machined_proto::bounded_text(text, machined_proto::MAX_LOG_TEXT),
                };
                for batch in lines.chunks(BATCH_LINES) {
                    let lines = batch.iter().map(line).collect();
                    if let Err(e) = mail.post(&HostLogs { lines }) {
                        warn!(error = %format!("{e:#}"), "sending what the guard saw");
                    }
                }
                let _ = tx.send(());
            });
        if let Err(e) = spawned {
            warn!(error = %e, "writing down what everything waits on");
        }
        rx
    }

    /// Every thread the kernel lists as waiting for a drive or a lock (state `D`), those that
    /// wait at the same place together.
    fn blocked() -> Vec<String> {
        let dirs = |path: &Path| {
            std::fs::read_dir(path)
                .into_iter()
                .flatten()
                .flatten()
                .filter(|e| e.file_name().as_encoded_bytes()[0].is_ascii_digit())
        };
        let mut at: BTreeMap<String, (usize, Vec<String>)> = BTreeMap::new();
        for process in dirs(Path::new("/proc")) {
            for task in dirs(&process.path().join("task")) {
                let read =
                    |f: &str| std::fs::read_to_string(task.path().join(f)).unwrap_or_default();
                let stat = read("stat");
                if !stat
                    .rsplit(')')
                    .next()
                    .is_some_and(|s| s.trim().starts_with('D'))
                {
                    continue;
                }
                let place = stack(&read("stack"));
                let (many, who) = at.entry(place).or_default();
                *many += 1;
                let name = read("comm").trim().to_string();
                if who.len() < 8 && !who.contains(&name) {
                    who.push(name);
                }
            }
        }
        let mut out: Vec<_> = at.into_iter().collect();
        out.sort_by_key(|(_, (many, _))| std::cmp::Reverse(*many));
        out.into_iter()
            .take(EVIDENCE_LINES / 4)
            .map(|(place, (many, who))| format!("{many} blocked ({}): {place}", who.join(", ")))
            .collect()
    }

    fn stack(raw: &str) -> String {
        let frames = raw.lines().take(14);
        let frames = frames.map(|l| {
            l.trim_start_matches("[<0>] ")
                .split('+')
                .next()
                .unwrap_or(l)
        });
        frames.collect::<Vec<_>>().join(" < ")
    }

    /// The kernel's newest messages, read from its memory.
    fn kernel_says(most: usize) -> Vec<String> {
        let opened = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open("/dev/kmsg");
        let Ok(mut kmsg) = opened else {
            return Vec::new();
        };
        let mut out = std::collections::VecDeque::new();
        let mut one = [0u8; 8192];
        // One message a read; the end is an error (EAGAIN), and so is one overwritten meanwhile
        // (EPIPE), after which it goes on.
        for _ in 0..1_000_000 {
            match kmsg.read(&mut one) {
                Ok(0) => break,
                Ok(n) => {
                    let text = String::from_utf8_lossy(&one[..n]).into_owned();
                    let line = text.lines().next().unwrap_or_default();
                    if out.len() == most {
                        out.pop_front();
                    }
                    out.push_back(format!("kernel {line}"));
                }
                Err(e) if e.raw_os_error() == Some(libc::EPIPE) => {}
                Err(_) => break,
            }
        }
        out.into()
    }

    /// What everything waits on, from the kernel's memory only.
    fn evidence(pid: Option<u32>) -> Vec<String> {
        let mut lines = Vec::new();
        let mut of = |file: &str, wanted: &dyn Fn(&str) -> bool| {
            let text = std::fs::read_to_string(file).unwrap_or_default();
            let kept = text.lines().filter(|l| wanted(l));
            lines.extend(kept.map(|l| format!("{file}: {}", l.trim())));
        };
        for file in [
            "/proc/loadavg",
            "/proc/pressure/cpu",
            "/proc/pressure/memory",
            "/proc/pressure/io",
            "/proc/meminfo",
            "/proc/swaps",
            "/proc/mdstat",
        ] {
            of(file, &|_| true);
        }
        // How many requests each drive has and doesn't answer (the ninth number after its name),
        // twice: whether the drives stand still, or what's above them.
        let drive = |l: &str| {
            let name = l.split_whitespace().nth(2).unwrap_or_default();
            ["nvme", "md", "dm-", "loop", "sd", "vd"]
                .iter()
                .any(|p| name.starts_with(p))
        };
        of("/proc/diskstats", &drive);
        std::thread::sleep(Duration::from_secs(1));
        of("/proc/diskstats", &drive);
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
        lines.extend(blocked());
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
            lines.push(format!(
                "thread {} {} {state} {}: {}",
                task.file_name().to_string_lossy(),
                read("comm"),
                read("wchan"),
                stack(&read("stack"))
            ));
        }
        lines.truncate(EVIDENCE_LINES);
        lines.extend(kernel_says(EVIDENCE_LINES / 2));
        lines
    }

    /// Sends the journal to the control plane: machined's lines, the guard's and the kernel's,
    /// from where it left off, a boot that hung included.
    struct Logs {
        mail: Arc<Mail>,
        cursor_file: PathBuf,
    }

    /// Sends lines to the control plane. What it needs stays in memory once it was read, for a
    /// drive that answers nothing any more.
    struct Mail {
        control_plane: String,
        host_file: PathBuf,
        client: reqwest::Client,
        token: Mutex<Option<String>>,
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
        fn new(opts: &Options, mail: Arc<Mail>) -> Logs {
            Logs {
                mail,
                cursor_file: opts.dir.join("cursor"),
            }
        }

        fn ship(self) {
            let mut wait = SHIP_EVERY;
            loop {
                match self.once() {
                    // More where that came from.
                    Ok(sent) if sent == BATCH_LINES => wait = Duration::from_secs(1),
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
            self.mail.post(&HostLogs { lines })?;
            crate::files::write_private(&self.cursor_file, last.as_bytes())?;
            Ok(sent)
        }
    }

    impl Mail {
        fn new(opts: &Options) -> anyhow::Result<Mail> {
            Ok(Mail {
                control_plane: opts.control_plane.clone(),
                host_file: opts.host_file.clone(),
                client: reqwest::Client::builder()
                    .timeout(Duration::from_secs(30))
                    // Each post has a runtime of its own: no connection outlives one.
                    .pool_max_idle_per_host(0)
                    .redirect(reqwest::redirect::Policy::none())
                    .build()?,
                token: Mutex::default(),
            })
        }

        /// The host's token: as its file says now, else as it last did.
        fn token(&self) -> anyhow::Result<String> {
            let file = self.host_file.clone();
            let read = within(move || -> anyhow::Result<String> {
                let host: machined_proto::EnrollResponse =
                    serde_json::from_slice(&std::fs::read(&file)?)?;
                Ok(host.host_token)
            });
            let mut kept = self.token.lock().unwrap_or_else(|e| e.into_inner());
            match read {
                Some(Ok(token)) => *kept = Some(token),
                Some(Err(e)) if kept.is_none() => return Err(e),
                _ => {}
            }
            kept.clone().context("the host's token can't be read")
        }

        fn post(&self, logs: &HostLogs) -> anyhow::Result<()> {
            let url = crate::enroll::base_url(&self.control_plane)?.join(HOST_LOGS_PATH)?;
            let token = self.token()?;
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async {
                let response = self
                    .client
                    .post(url)
                    .bearer_auth(&token)
                    .json(logs)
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
            drive: Some(4_000),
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
    fn a_machined_that_serves_disks_is_never_ended() {
        for mut look in [
            with(|_, r| r.main = Some(30 * MIN)),
            with(|_, r| r.usage = Some(30 * MIN)),
            with(|_, r| (r.up_ms, r.main) = (60 * MIN, None)),
        ] {
            look.still_since = Some(look.now - 30 * MIN);
            assert!(matches!(judge(&look), Verdict::Still(_)), "{look:?}");
            look.did.restarted = Some(look.now - 10 * MIN);
            assert!(matches!(judge(&look), Verdict::Still(_)), "{look:?}");
        }
    }

    #[test]
    fn drives_that_take_no_writes_count_whatever_machined_says_it_serves() {
        // The pool: machined first, then the server.
        let mut pool = with(|l, r| {
            r.disk = Some(4 * MIN);
            l.still_since = Some(l.now - 2 * MIN);
        });
        assert!(matches!(judge(&pool), Verdict::Restart(_)));
        pool.still_since = Some(pool.now - 8 * MIN);
        pool.did.restarted = Some(pool.now - 6 * MIN);
        assert!(matches!(judge(&pool), Verdict::Reboot(_)));

        // The server's own drive: nothing on it goes on, so the server at once, even when
        // machined seems fine or its pulse can't be read.
        let own = with(|l, _| l.drive = Some(4 * MIN));
        assert!(matches!(judge(&own), Verdict::Reboot(_)));
        let blind = Look {
            reading: None,
            active: false,
            ..own
        };
        assert!(matches!(judge(&blind), Verdict::Reboot(_)));
        // Slow isn't stuck; nor on a server that just started, nor twice within the hour.
        let slow = with(|l, _| l.drive = Some(2 * MIN));
        assert_eq!(judge(&slow), Verdict::Moves);
        let young = Look {
            uptime: 10 * MIN,
            ..blind
        };
        assert!(matches!(judge(&young), Verdict::Still(_)));
        let mut again = own;
        again.did.rebooted = Some(again.now - 30 * MIN);
        assert!(matches!(judge(&again), Verdict::Still(_)));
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

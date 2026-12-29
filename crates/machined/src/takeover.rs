//! A new machined taking over from the one that runs, under machines that run on.
//!
//! An update runs the new build's `machined --version` (`update::check_version`), and that's where
//! the new build takes over: it ends the old one, puts itself in its place, and has the service
//! start it. What the kernel had asked of a disk is sent again to the new one within seconds
//! ([`nbd::settle`]). If the new one then doesn't serve the disks, the old one is put back.
//!
//! All of it is the new build's, so an update is as good as the build it brings, not as the one
//! it replaces.

use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::parent_id;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use machined_lazy::nbd;

use crate::update::{self, Error};

/// How long a request the old machined takes with it waits once the new one serves its disk.
const SHORT: Duration = Duration::from_secs(1);
/// How long requests from a machined that let them wait for minutes have to be answered: machines
/// run on meanwhile, and the old machined gives `--version` 20 s.
const SETTLE: Duration = Duration::from_secs(10);
/// How long to look for a moment to end the old machined in (see [`Paused`]).
const LOOKS: Duration = Duration::from_secs(8);
/// How long a paused machined has to finish what it's in the kernel for.
const PAUSES: Duration = Duration::from_millis(300);
/// How long the old machined may take to end.
const ENDS: Duration = Duration::from_secs(5);
/// How long the new one has to serve a first disk before the old one is put back: machines wait
/// for their disks meanwhile, and one that starts takes a few seconds.
const STARTS: Duration = Duration::from_secs(30);

/// Does nothing unless this is a staged machined, run with `--version` by the one it replaces, and
/// then replaces it. An error is the update's: `--version` fails, and the old one goes on.
pub fn if_staged() -> Result<(), Error> {
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() != Some("--version".as_ref()) || args.next().is_some() {
        return Ok(());
    }
    let exe = std::env::current_exe().map_err(|e| format!("finding this machined: {e}"))?;
    let old = parent_id();
    let Some(binary) = update::replaces(&exe) else {
        return Ok(());
    };
    // Someone else's `--version`.
    if std::fs::read_link(format!("/proc/{old}/exe")).ok().as_ref() != Some(&binary) {
        return Ok(());
    }
    // Where it staged them: where it was told to look.
    let told = std::fs::read(format!("/proc/{old}/cmdline")).unwrap_or_default();
    let default = update::Paths::default();
    let paths = update::Paths {
        binary,
        init: path_of(&told, "--vm-init").unwrap_or(default.init),
        kernel: path_of(&told, "--vm-kernel").unwrap_or(default.kernel),
    };
    let service = std::fs::read_to_string(format!("/proc/{old}/cgroup"))
        .ok()
        .and_then(|c| service(&c).map(str::to_string));
    let replaced = nbd::settle(SHORT, SETTLE)
        .map_err(|e| format!("preparing the disks: {e}"))
        .and_then(|disks| {
            let paused = Paused::new(old)?;
            update::swap(&paths)?;
            paused.end(service.as_deref())?;
            Ok(disks)
        });
    let disks = match replaced {
        Ok(disks) => disks,
        Err(e) => {
            let _ = nbd::restore_all();
            // The one it was to replace may be a build that says only that this failed.
            kernel_log(format!("the new version doesn't take over: {e}"));
            return Err(e);
        }
    };
    if starts(&disks) {
        return Ok(());
    }
    // The old machined is gone, and nobody reads what this prints any more.
    let undone = update::undo(&paths);
    kernel_log(match &undone {
        Ok(()) => "the new version served no disk in time: the old one is put back".into(),
        Err(e) => format!("the new version served no disk, and the old one can't be put back: {e}"),
    });
    if let Some(service) = &service {
        // It may have failed too often to be started again.
        let _ = systemctl(&["reset-failed", service]);
        if let Err(e) = systemctl(&["restart", "--no-block", service]) {
            kernel_log(format!("starting machined again: {e}"));
        }
    }
    undone
}

fn kernel_log(line: String) {
    let _ = std::fs::write("/dev/kmsg", format!("<3>machined: update: {line}\n"));
}

/// The old machined, stopped with nothing of it waiting in the kernel; it goes on when dropped.
///
/// A thread that writes a machine's file system out (`syncfs`, before every write-back) waits for
/// a disk that only its own process serves. Killed then, the thread never ends, so the process
/// doesn't either, and no new one is started: the disks stay unserved until their I/O fails.
/// Stopped first, whoever waits for something else gets there and stops; whoever waits for our
/// disks doesn't, and then the old machined goes on until another moment.
struct Paused(libc::pid_t);

impl Paused {
    fn new(old: u32) -> Result<Paused, Error> {
        let until = Instant::now() + LOOKS;
        while Instant::now() < until {
            if threads(old).any(|t| writes_out(&t)) {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            }
            let paused = Paused(old as libc::pid_t);
            paused.signal(libc::SIGSTOP);
            let stopping = Instant::now() + PAUSES;
            while Instant::now() < stopping {
                if threads(old).all(|t| stopped(&t)) {
                    return Ok(paused);
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            drop(paused);
            std::thread::sleep(Duration::from_millis(200));
        }
        Err("the old machined was writing disks out all the time".into())
    }

    /// Ends it, for its service to start the new one. Its machines run on (`KillMode=process`),
    /// and so does this.
    fn end(self, service: Option<&str>) -> Result<(), Error> {
        let old = self.0 as u32;
        self.signal(libc::SIGKILL);
        let until = Instant::now() + ENDS;
        while parent_id() == old {
            if Instant::now() >= until {
                return Err("the old machined doesn't end".into());
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        if let Some(service) = service {
            // At once, not after the service's `RestartSec`, which starts it if this doesn't.
            if let Err(e) = systemctl(&["restart", "--no-block", service]) {
                kernel_log(format!("starting the new version at once: {e}"));
            }
        }
        Ok(())
    }

    fn signal(&self, signal: libc::c_int) {
        // SAFETY: a signal to our parent. It isn't reaped while we're its child, so its id is
        // nobody else's; once it is, we stop (`end`).
        unsafe { libc::kill(self.0, signal) };
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        if parent_id() == self.0 as u32 {
            self.signal(libc::SIGCONT);
        }
    }
}

/// `/proc/<pid>/task/<thread>` of each of its threads.
fn threads(pid: u32) -> impl Iterator<Item = PathBuf> {
    std::fs::read_dir(format!("/proc/{pid}/task"))
        .into_iter()
        .flatten()
        .flatten()
        .map(|t| t.path())
}

/// Whether the thread is in `syncfs`. One that ended meanwhile isn't.
fn writes_out(thread: &Path) -> bool {
    std::fs::read_to_string(thread.join("syscall"))
        .is_ok_and(|s| s.split(' ').next() == Some(&libc::SYS_syncfs.to_string()))
}

fn stopped(thread: &Path) -> bool {
    match std::fs::read_to_string(thread.join("stat")) {
        // `pid (name) state …`, and a name can hold anything.
        Ok(stat) => stat
            .rsplit(") ")
            .next()
            .is_some_and(|s| s.starts_with(['T', 'Z', 'X'])),
        Err(_) => true,
    }
}

/// Whether the new machined serves one of `disks` in time. One is enough: a machined that serves
/// some and not others is no reason to stop it again.
fn starts(disks: &[u32]) -> bool {
    let until = Instant::now() + STARTS;
    while !disks.is_empty() && !disks.iter().any(|d| nbd::served_again(*d)) {
        if Instant::now() >= until {
            return false;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    true
}

fn systemctl(args: &[&str]) -> Result<(), Error> {
    let out = crate::child::std("systemctl")
        .args(args)
        .output()
        .map_err(|e| format!("systemctl {}: {e}", args.join(" ")))?;
    if !out.status.success() {
        return Err(format!("systemctl {}: {}", args.join(" "), out.status));
    }
    Ok(())
}

/// The path `flag` gives in a machined's command line (`/proc/<pid>/cmdline`). A relative one is ours
/// too: we run where the machined that started us does.
fn path_of(cmdline: &[u8], flag: &str) -> Option<PathBuf> {
    let mut args = cmdline.split(|b| *b == 0);
    while let Some(arg) = args.next() {
        let path = match arg.strip_prefix(flag.as_bytes()) {
            Some([]) => args.next()?,
            Some([b'=', path @ ..]) => path,
            _ => continue,
        };
        return Some(PathBuf::from(std::ffi::OsStr::from_bytes(path)));
    }
    None
}

/// The systemd service whose cgroup (`/proc/<pid>/cgroup`) this is.
fn service(cgroup: &str) -> Option<&str> {
    let name = cgroup.lines().last()?.rsplit('/').next()?;
    name.ends_with(".service").then_some(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_service_is_read_from_its_cgroup() {
        assert_eq!(
            service("0::/system.slice/machined.service\n"),
            Some("machined.service")
        );
        assert_eq!(service("0::/e2e-a-daemon\n"), None);
        assert_eq!(service(""), None);
    }

    #[test]
    fn the_init_is_staged_where_the_old_machined_was_told() {
        let of = |c: &str| path_of(c.replace(' ', "\0").as_bytes(), "--vm-init");
        let there = Some(PathBuf::from("/opt/init"));
        assert_eq!(of("machined run --vm-init /opt/init --vm "), there);
        assert_eq!(of("machined run --vm-init=/opt/init "), there);
        assert_eq!(of("machined run --vm "), None);
    }

    #[test]
    fn a_stopped_process_is_told_from_a_running_one() {
        let mut child = crate::child::std("sleep").arg("60").spawn().unwrap();
        let pid = child.id();
        assert!(!threads(pid).all(|t| stopped(&t)));
        assert!(!threads(pid).any(|t| writes_out(&t)));
        // SAFETY: signals to our own child, which isn't reaped yet.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGSTOP) };
        let until = Instant::now() + Duration::from_secs(5);
        while !threads(pid).all(|t| stopped(&t)) {
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(5));
        }
        child.kill().unwrap();
        child.wait().unwrap();
    }
}

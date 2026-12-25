//! An update from a build that can't hand its disks over, under machines that run on.
//!
//! A machined from before [`machined_lazy::nbd::hand_over`] ends to be updated: what the kernel
//! asked of a disk and it hadn't answered is then sent again only after ten minutes, and it only
//! ends once no machine is being written back, which never comes while several write all the time.
//! It does run the new build's `machined --version` first. That's where this takes over: the new
//! build makes the old one's end short and safe itself, and replaces it. If it then doesn't serve
//! the disks, it puts the old one back.
//!
//! For the hosts still on such a build; it can go once there's none.

use std::os::unix::process::parent_id;
use std::time::{Duration, Instant};

use machined_lazy::nbd;

use crate::update::{self, Error, HANDS_OVER};

/// The disks' deadline while the old machined ends: how long a lost request waits, about.
const SHORT: Duration = Duration::from_secs(1);
/// How long the requests with the old deadline have to be answered: machines run on meanwhile, and
/// the old machined gives `--version` 20 s.
const SETTLE: Duration = Duration::from_secs(10);
/// How long the old machined may take to end.
const ENDS: Duration = Duration::from_secs(5);
/// How long the new one has to serve a first disk before the old one is put back: well inside the
/// time the kernel holds the disks' I/O ([`nbd::linux::DEAD_CONN_SECS`]).
const STARTS: Duration = Duration::from_secs(60);

/// Does nothing unless this is a staged machined, run with `--version` by the one it replaces, and
/// that one doesn't hand over. An error is the update's: `--version` fails, and the old one goes on.
pub fn from_an_older_build() -> Result<(), Error> {
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() != Some("--version".as_ref())
        || args.next().is_some()
        || std::env::var_os(HANDS_OVER).is_some()
    {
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
    let paths = update::Paths {
        binary,
        ..update::Paths::default()
    };
    let service = std::fs::read_to_string(format!("/proc/{old}/cgroup"))
        .ok()
        .and_then(|c| service(&c).map(str::to_string));
    let replaced = nbd::settle(SHORT, SETTLE)
        .map_err(|e| format!("shortening the disks' deadlines: {e}"))
        .and_then(|disks| {
            update::swap(&paths)?;
            end(old, service.as_deref())?;
            Ok(disks)
        });
    let disks = match replaced {
        Ok(disks) => disks,
        Err(e) => {
            let _ = nbd::restore_all();
            return Err(e);
        }
    };
    if starts(&disks) {
        return Ok(());
    }
    // The old machined is gone, and nobody reads what this prints any more.
    let undone = update::undo(&paths);
    kernel_log(match &undone {
        Ok(()) => "the new version served no disk within a minute: the old one is put back".into(),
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

/// Ends the old machined, for its service to start the new one. Its machines run on
/// (`KillMode=process`), and so does this.
fn end(old: u32, service: Option<&str>) -> Result<(), Error> {
    match service {
        // At once, not after the service's `RestartSec`.
        Some(service) => systemctl(&["restart", "--no-block", service])?,
        None => {
            // SAFETY: a signal to our parent, which can't have been replaced by another process
            // while it's our parent.
            unsafe { libc::kill(old as libc::pid_t, libc::SIGKILL) };
        }
    }
    let until = Instant::now() + ENDS;
    while parent_id() == old {
        if Instant::now() >= until {
            return Err("the old machined doesn't end".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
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
}

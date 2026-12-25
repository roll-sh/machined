//! Running `runsc` itself: global flags, timeouts, and errors from its own log (never from the
//! machine's output, which may print anything, env values included).

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use machined_proto::ErrorCode;
use serde::Deserialize;
use tokio::process::Command;

use crate::runtime::RuntimeError;

pub struct Runsc {
    /// `--root`: runsc's container state.
    pub root: PathBuf,
    logs: PathBuf,
}

/// How a machine's sandbox is set up; passed on `create` and `restore`.
pub struct Boot<'a> {
    pub overlay_dir: &'a Path,
    pub overlay_bytes: u64,
    /// The machine's own output (stdout and stderr of its process).
    pub output: &'a Path,
}

#[derive(Deserialize)]
pub struct Listed {
    pub id: String,
    pub status: String,
}

#[derive(Deserialize)]
struct Event {
    data: Option<Stats>,
}

#[derive(Deserialize)]
struct Stats {
    cpu: Option<Cpu>,
    memory: Option<Memory>,
}

#[derive(Deserialize)]
struct Cpu {
    usage: Option<CpuUsage>,
}

#[derive(Deserialize)]
struct CpuUsage {
    total: Option<u64>,
}

#[derive(Deserialize)]
struct Memory {
    usage: Option<MemUsage>,
}

#[derive(Deserialize)]
struct MemUsage {
    usage: Option<u64>,
}

impl Runsc {
    pub fn new(state_dir: &Path) -> std::io::Result<Runsc> {
        let root = state_dir.join("runsc");
        let logs = state_dir.join("runsc-logs");
        std::fs::create_dir_all(&root)?;
        std::fs::create_dir_all(&logs)?;
        Ok(Runsc { root, logs })
    }

    /// Drops the machine's runsc log.
    pub fn forget(&self, id: &str) {
        let _ = std::fs::remove_file(self.logs.join(format!("{id}.log")));
    }

    fn command(&self, id: &str, boot: Option<&Boot<'_>>) -> (Command, PathBuf) {
        let log = self.logs.join(format!("{id}.log"));
        let _ = std::fs::remove_file(&log);
        let mut cmd = crate::child::tokio("runsc");
        cmd.arg(format!("--root={}", self.root.display()))
            .arg(format!("--log={}", log.display()))
            .arg("--platform=systrap")
            .arg("--network=sandbox")
            .arg("--net-raw=false")
            // Without it a restored sandbox's established connections are aborted at its next
            // save: a machine moved twice, or woken and moved, would reset its clients'.
            .arg("--allow-connected-on-save")
            .arg("--host-uds=none");
        if let Some(boot) = boot {
            // Writes outside home go to an overlay whose upper layer is a file in the
            // machine's own directory, capped at `overlay_bytes`.
            cmd.arg(format!(
                "--overlay2=root:dir={},size={}",
                boot.overlay_dir.display(),
                boot.overlay_bytes
            ));
        }
        cmd.kill_on_drop(true).stdin(Stdio::null());
        (cmd, log)
    }

    /// Runs `runsc <args>` for machine `id`.
    pub async fn run(
        &self,
        id: &str,
        args: &[&str],
        boot: Option<&Boot<'_>>,
        timeout: Duration,
    ) -> Result<String, RuntimeError> {
        let (mut cmd, log) = self.command(id, boot);
        cmd.args(args);
        if let Some(boot) = boot {
            // The sandbox inherits these and keeps them open, so they're files, not pipes.
            let output = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(boot.output)
                .map_err(|e| {
                    RuntimeError::internal(format!("opening the machine's output: {e}"))
                })?;
            let stderr = output
                .try_clone()
                .map_err(|e| RuntimeError::internal(e.to_string()))?;
            cmd.stdout(output).stderr(stderr);
        } else {
            cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        }
        let op = args.first().copied().unwrap_or("runsc");
        let run = async {
            if boot.is_some() {
                // `output()` would swap the files for pipes.
                let status = cmd.spawn()?.wait().await?;
                Ok(std::process::Output {
                    status,
                    stdout: vec![],
                    stderr: vec![],
                })
            } else {
                cmd.output().await
            }
        };
        let out = tokio::time::timeout(timeout, run)
            .await
            .map_err(|_| RuntimeError::internal(format!("runsc {op} timed out")))?
            .map_err(|e: std::io::Error| RuntimeError::internal(format!("running runsc: {e}")))?;
        if out.status.success() {
            return Ok(String::from_utf8_lossy(&out.stdout).into_owned());
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        let why = if boot.is_some() || stderr.trim().is_empty() {
            last_error(&log)
        } else {
            tail(stderr.trim())
        };
        Err(RuntimeError::new(
            ErrorCode::Internal,
            format!("runsc {op}: {why}"),
        ))
    }

    pub async fn list(&self) -> Result<Vec<Listed>, RuntimeError> {
        let out = self
            .run(
                "list",
                &["list", "--format=json"],
                None,
                Duration::from_secs(30),
            )
            .await?;
        let listed: Option<Vec<Listed>> = serde_json::from_str(out.trim())
            .map_err(|e| RuntimeError::internal(format!("runsc list: {e}")))?;
        Ok(listed.unwrap_or_default())
    }

    /// Memory and total CPU (ms) of a running sandbox, from `runsc events --stats`.
    pub async fn stats(&self, id: &str) -> Option<(u64, u64)> {
        let out = self
            .run(
                id,
                &["events", "--stats", id],
                None,
                Duration::from_secs(10),
            )
            .await
            .ok()?;
        let event: Event = serde_json::from_str(out.trim()).ok()?;
        let stats = event.data?;
        let memory = stats.memory.and_then(|m| m.usage?.usage).unwrap_or(0);
        let cpu_ns = stats.cpu.and_then(|c| c.usage?.total).unwrap_or(0);
        Some((memory, cpu_ns / 1_000_000))
    }
}

/// The last error line runsc logged, or its last lines.
fn last_error(log: &Path) -> String {
    let text = std::fs::read_to_string(log).unwrap_or_default();
    let line = text
        .lines()
        .rev()
        .find(|l| l.contains("FATAL") || l.contains("error") || l.starts_with('W'))
        .unwrap_or_else(|| text.lines().last().unwrap_or("no log"));
    tail(line)
}

fn tail(s: &str) -> String {
    let start = s.len().saturating_sub(600);
    let start = (start..s.len())
        .find(|&i| s.is_char_boundary(i))
        .unwrap_or(0);
    s[start..].to_string()
}

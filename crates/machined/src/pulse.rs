//! What shows that machined still moves: each part beats as it goes round, and a plain thread
//! writes how long ago each last did to a file in memory (`/run/machined/pulse`), for
//! [`crate::guard`] to read. A part that never began has no beat, and nobody waits for it.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// Where the pulse is written, on a server.
pub const FILE: &str = "/run/machined/pulse";
const WRITE_EVERY: Duration = Duration::from_secs(2);
const BEAT_EVERY: Duration = Duration::from_secs(1);
const DISK_EVERY: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    /// The runtime commands run on.
    Main,
    /// The runtime that serves machines' disks to the kernel.
    Io,
    /// The usage reports the control plane knows the host by.
    Usage,
    /// The pool: a small file written and synced.
    Disk,
}

pub struct Pulse {
    began: Instant,
    /// Milliseconds since `began`, plus one; 0: not yet.
    last: [AtomicU64; 4],
    /// The same, since this machined began to end for a new one (an update).
    leaving: AtomicU64,
}

/// The pulse as it's written: milliseconds since each part's last beat.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reading {
    pub pid: u32,
    /// When it was written, on the clock that starts at boot ([`uptime_ms`]).
    pub at_ms: u64,
    /// How long this machined has run.
    pub up_ms: u64,
    pub main: Option<u64>,
    pub io: Option<u64>,
    pub usage: Option<u64>,
    pub disk: Option<u64>,
    /// Since when it's been ending, for a new machined to take its place.
    #[serde(default)]
    pub leaving: Option<u64>,
}

impl Default for Pulse {
    fn default() -> Pulse {
        Pulse {
            began: Instant::now(),
            last: Default::default(),
            leaving: AtomicU64::new(0),
        }
    }
}

impl Pulse {
    fn now(&self) -> u64 {
        self.began.elapsed().as_millis() as u64
    }

    pub fn beat(&self, part: Part) {
        self.last[part as usize].store(self.now() + 1, Ordering::Relaxed);
    }

    /// This machined ends now, for a new one: its parts stop going round.
    pub fn leave(&self) {
        self.leaving.store(self.now() + 1, Ordering::Relaxed);
    }

    /// Beats for the runtime it's spawned on, for good.
    pub async fn beat_on(self: Arc<Self>, part: Part) -> anyhow::Result<()> {
        loop {
            self.beat(part);
            tokio::time::sleep(BEAT_EVERY).await;
        }
    }

    pub fn read(&self) -> Reading {
        let now = self.now();
        let since = |at: &AtomicU64| {
            let at = at.load(Ordering::Relaxed);
            (at > 0).then(|| (now + 1).saturating_sub(at))
        };
        let ago = |part: Part| since(&self.last[part as usize]);
        Reading {
            pid: std::process::id(),
            at_ms: uptime_ms(),
            up_ms: now,
            main: ago(Part::Main),
            io: ago(Part::Io),
            usage: ago(Part::Usage),
            disk: ago(Part::Disk),
            leaving: since(&self.leaving),
        }
    }

    /// Writes the pulse to `file` from a thread of its own, and beats for the disk under `dir`
    /// from another. Neither shares anything with what it watches.
    pub fn write_to(self: &Arc<Self>, file: PathBuf, dir: &Path) -> std::io::Result<()> {
        if let Some(parent) = file.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let pulse = self.clone();
        std::thread::Builder::new()
            .name("machined-pulse".into())
            .spawn(move || {
                let tmp = file.with_extension("tmp");
                loop {
                    let text = serde_json::to_vec(&pulse.read()).unwrap_or_default();
                    let _ = std::fs::write(&tmp, text).and_then(|()| std::fs::rename(&tmp, &file));
                    std::thread::sleep(WRITE_EVERY);
                }
            })?;
        let pulse = self.clone();
        let probe = dir.join("pulse");
        // From now on, so a pool that never takes the first write is seen too.
        pulse.beat(Part::Disk);
        std::thread::Builder::new()
            .name("machined-disk".into())
            .spawn(move || {
                loop {
                    // Full isn't stuck: an error is an answer too.
                    let _ = std::fs::File::create(&probe).and_then(|mut f| {
                        std::io::Write::write_all(&mut f, b"1")?;
                        f.sync_all()
                    });
                    pulse.beat(Part::Disk);
                    std::thread::sleep(DISK_EVERY);
                }
            })?;
        Ok(())
    }
}

/// Milliseconds since the host booted: a clock two processes share, that nobody sets.
pub fn uptime_ms() -> u64 {
    std::fs::read_to_string("/proc/uptime")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse::<f64>().ok())
        .map_or(0, |secs| (secs * 1000.0) as u64)
}

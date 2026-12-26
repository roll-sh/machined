//! A log that never makes anyone wait. Under systemd, stderr is a socket to the journal: once the
//! journal takes no more lines and the socket is full, whoever writes one waits, for as long as
//! the journal does. On 26 December 2026 the journal of a server stopped, and four minutes later
//! machined stood still with it, and every machine it served.
//!
//! So lines go through a thread of their own. What can't be written waits here, up to
//! [`WAITING_LINES`]; past that lines are dropped, and the log says how many once it goes on.

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::time::{Duration, Instant};

const WAITING_LINES: usize = 4096;

#[derive(Clone)]
pub struct Log {
    lines: SyncSender<Vec<u8>>,
    state: Arc<State>,
}

struct State {
    began: Instant,
    /// Lines taken and not written yet.
    waiting: AtomicU64,
    dropped: AtomicU64,
    /// When the write under way began, in milliseconds since `began` plus one; 0 for none.
    writing: AtomicU64,
}

impl Log {
    pub fn to_stderr() -> std::io::Result<Log> {
        Log::to(std::io::stderr())
    }

    fn to(mut out: impl Write + Send + 'static) -> std::io::Result<Log> {
        let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(WAITING_LINES);
        let state = Arc::new(State {
            began: Instant::now(),
            waiting: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            writing: AtomicU64::new(0),
        });
        let of = state.clone();
        std::thread::Builder::new()
            .name("log".into())
            .spawn(move || {
                for line in rx {
                    let at = of.began.elapsed().as_millis() as u64 + 1;
                    of.writing.store(at, Ordering::Relaxed);
                    let _ = out.write_all(&line);
                    let dropped = of.dropped.swap(0, Ordering::Relaxed);
                    if dropped > 0 {
                        let _ =
                            writeln!(out, " WARN the log took no lines: {dropped} were dropped");
                    }
                    of.writing.store(0, Ordering::Relaxed);
                    of.waiting.fetch_sub(1, Ordering::Relaxed);
                }
            })?;
        Ok(Log { lines: tx, state })
    }

    /// For how long whoever reads the log has taken nothing, while a line waits for it.
    pub fn stuck(&self) -> Duration {
        match self.state.writing.load(Ordering::Relaxed) {
            0 => Duration::ZERO,
            at => {
                let now = self.state.began.elapsed().as_millis() as u64 + 1;
                Duration::from_millis(now.saturating_sub(at))
            }
        }
    }

    /// Before the process ends: waits for the last lines, for `within` at most.
    pub fn finish(&self, within: Duration) {
        let until = Instant::now() + within;
        while self.state.waiting.load(Ordering::Relaxed) > 0 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Write for Log {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        self.state.waiting.fetch_add(1, Ordering::Relaxed);
        if self.lines.try_send(line.to_vec()).is_err() {
            self.state.waiting.fetch_sub(1, Ordering::Relaxed);
            self.state.dropped.fetch_add(1, Ordering::Relaxed);
        }
        Ok(line.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::os::unix::net::UnixStream;

    use super::*;

    #[test]
    fn a_reader_that_takes_nothing_holds_nobody_up() {
        let (out, mut reader) = UnixStream::pair().unwrap();
        let mut log = Log::to(out).unwrap();
        let line = [b"x".repeat(500), b"\n".to_vec()].concat();
        let began = Instant::now();
        // Far more than the socket and the queue hold together.
        for _ in 0..3 * WAITING_LINES {
            log.write_all(&line).unwrap();
        }
        assert!(began.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(50));
        assert!(log.stuck() >= Duration::from_millis(40));

        // It goes on once somebody reads, and says what's missing.
        let read = std::thread::spawn(move || {
            let mut all = String::new();
            reader.read_to_string(&mut all).unwrap();
            all
        });
        log.finish(Duration::from_secs(10));
        assert_eq!(log.stuck(), Duration::ZERO);
        drop(log);
        assert!(read.join().unwrap().contains("were dropped"));
    }
}

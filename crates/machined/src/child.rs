//! Every process machined starts is made here, so none carries what machined's own threads are
//! marked with.
//!
//! Threads that may hold a volume's locks are I/O flushers (`machined_lazy::nbd::io_flusher`),
//! and the kernel hands that mark on to whatever a thread starts, for good: through runsc or
//! cloud-hypervisor to the machine itself. A process with it never writes its memory to swap
//! when its cgroup is full. A machine at its limit then has nothing to give back: it stands
//! still, and is killed at the end, where without the mark it swaps and goes on.
//!
//! The mark can't come off between fork and exec: a process with anything to do there is forked,
//! and a fork copies the page tables of all of machined's memory, with every other thread that
//! needs memory waiting. machined grows for hours after it starts, and with it every `ip`,
//! `mount` and `runsc` took longer: 0.5 to 1 s each after some hours, 23 s for a new machine that
//! took 0.6 s before. So [`tokio`]'s processes are started by a thread without the mark, with
//! nothing between fork and exec: std then uses `posix_spawn`, which copies nothing and takes as
//! long however big machined is.

use std::ffi::OsStr;
use std::process::{ExitStatus, Output, Stdio};
use std::time::{Duration, Instant};

/// A start that takes longer is in the log: machines wait for a dozen of them.
const SLOW: Duration = Duration::from_millis(250);

/// A command whose process carries no mark of the thread that starts it. It forks: for what
/// runs as machined starts or outside it, or has to do something of its own before exec.
pub fn std(program: impl AsRef<OsStr>) -> std::process::Command {
    #[allow(unused_mut)]
    let mut command = std::process::Command::new(program);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: one prctl with integer arguments between fork and exec. It fails without
        // CAP_SYS_RESOURCE, and then no thread here could have been marked either.
        unsafe {
            command.pre_exec(|| {
                machined_lazy::nbd::not_io_flusher();
                Ok(())
            });
        }
    }
    command
}

/// A command for tokio whose process carries no mark and is started without a fork.
pub fn tokio(program: impl AsRef<OsStr>) -> Command {
    Command(tokio::process::Command::new(program))
}

/// What machined uses of tokio's `Command`, every start of it on an unmarked thread. The inner
/// one isn't reachable: started directly, its process would carry the caller's mark.
pub struct Command(tokio::process::Command);

impl Command {
    pub fn arg(&mut self, arg: impl AsRef<OsStr>) -> &mut Self {
        self.0.arg(arg);
        self
    }

    pub fn args<A: AsRef<OsStr>>(&mut self, args: impl IntoIterator<Item = A>) -> &mut Self {
        self.0.args(args);
        self
    }

    pub fn stdin(&mut self, to: impl Into<Stdio>) -> &mut Self {
        self.0.stdin(to);
        self
    }

    pub fn stdout(&mut self, to: impl Into<Stdio>) -> &mut Self {
        self.0.stdout(to);
        self
    }

    pub fn stderr(&mut self, to: impl Into<Stdio>) -> &mut Self {
        self.0.stderr(to);
        self
    }

    pub fn kill_on_drop(&mut self, kill: bool) -> &mut Self {
        self.0.kill_on_drop(kill);
        self
    }

    /// Starts it. In a tokio runtime, as tokio's own.
    pub fn spawn(&mut self) -> std::io::Result<tokio::process::Child> {
        let started = Instant::now();
        let child = unmarked(|| self.0.spawn())?;
        let took = started.elapsed();
        if took > SLOW {
            tracing::warn!(
                program = %self.0.as_std().get_program().to_string_lossy(),
                ms = took.as_millis() as u64,
                machined_mb = crate::usage::own_memory_mb(),
                "a process was slow to start"
            );
        }
        child
    }

    /// Its output once it ended; both piped, as tokio's own.
    pub fn output(&mut self) -> impl Future<Output = std::io::Result<Output>> + use<> {
        self.0.stdout(Stdio::piped()).stderr(Stdio::piped());
        let child = self.spawn();
        async { child?.wait_with_output().await }
    }

    /// How it ended.
    pub async fn status(&mut self) -> std::io::Result<ExitStatus> {
        self.spawn()?.wait().await
    }
}

/// Runs `start` on a thread of its own that isn't marked (a new thread has the mark of the one
/// that made it), in the caller's runtime.
fn unmarked<T: Send>(start: impl FnOnce() -> T + Send) -> std::io::Result<T> {
    let runtime = tokio::runtime::Handle::try_current().map_err(std::io::Error::other)?;
    std::thread::scope(|threads| {
        std::thread::Builder::new()
            .name("machined-start".into())
            .spawn_scoped(threads, move || {
                #[cfg(target_os = "linux")]
                machined_lazy::nbd::not_io_flusher();
                let _runtime = runtime.enter();
                start()
            })?
            .join()
            .map_err(|_| std::io::Error::other("the thread that starts processes panicked"))
    })
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    #[test]
    fn every_process_is_made_here() {
        fn look(dir: &Path, found: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    look(&path, found);
                } else if path.extension().is_some_and(|e| e == "rs") && !path.ends_with("child.rs")
                {
                    let text = std::fs::read_to_string(&path).unwrap();
                    for (n, line) in text.lines().enumerate() {
                        if line.contains("Command::new(") {
                            found.push(format!("{}:{}", path.display(), n + 1));
                        }
                    }
                }
            }
        }
        let mut found = Vec::new();
        look(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut found,
        );
        assert!(
            found.is_empty(),
            "use `child::tokio` or `child::std`: {found:?}"
        );
    }

    /// Needs CAP_SYS_RESOURCE to mark the thread (`scripts/e2e-nbd.sh` has it).
    #[cfg(target_os = "linux")]
    #[test]
    fn a_process_started_by_a_marked_thread_isnt_marked() {
        const MARKS: u64 = 0x0008_0000 | 0x0010_0000; // PF_MEMALLOC_NOIO, PF_LOCAL_THROTTLE
        let flags = |stat: &str| -> u64 {
            let after = stat.rsplit(')').next().unwrap();
            after.split_whitespace().nth(6).unwrap().parse().unwrap()
        };
        std::thread::spawn(move || {
            if machined_lazy::nbd::io_flusher().is_err() {
                eprintln!("skipped: no CAP_SYS_RESOURCE");
                return;
            }
            let own = std::fs::read_to_string("/proc/thread-self/stat").unwrap();
            assert_eq!(flags(&own) & MARKS, MARKS, "this thread is marked");
            let out = super::std("cat").arg("/proc/self/stat").output().unwrap();
            assert_eq!(flags(&String::from_utf8_lossy(&out.stdout)) & MARKS, 0);
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let out = runtime
                .block_on(async { super::tokio("cat").arg("/proc/self/stat").output().await })
                .unwrap();
            assert_eq!(flags(&String::from_utf8_lossy(&out.stdout)) & MARKS, 0);
            let own = std::fs::read_to_string("/proc/thread-self/stat").unwrap();
            assert_eq!(flags(&own) & MARKS, MARKS, "this thread still is");
        })
        .join()
        .unwrap();
    }
}

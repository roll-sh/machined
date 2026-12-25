//! Every process machined starts is made here, so none carries what machined's own threads are
//! marked with.
//!
//! Threads that may hold a volume's locks are I/O flushers (`machined_lazy::nbd::io_flusher`),
//! and the kernel hands that mark on to whatever a thread starts, for good: through runsc or
//! cloud-hypervisor to the machine itself. A process with it never writes its memory to swap
//! when its cgroup is full. A machine at its limit then has nothing to give back: it stands
//! still, and is killed at the end, where without the mark it swaps and goes on.

use std::ffi::OsStr;

/// A command whose process carries no mark of the thread that starts it.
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

/// [`std`], for tokio.
pub fn tokio(program: impl AsRef<OsStr>) -> tokio::process::Command {
    std(program).into()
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
        })
        .join()
        .unwrap();
    }
}

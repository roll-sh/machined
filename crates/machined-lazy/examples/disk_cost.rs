//! What a host spends on its machines' disks beside the machines' own work: the processor time
//! and the bytes on its drives, for a fixed amount of work done in ext4s on lazy volumes
//! (`/dev/nbdN`, served by this process) that are written back all the while, as machined does.
//!
//! Run by `scripts/disk-cost.sh` (Linux, root: NBD, ext4, ZFS on LUKS as the installer lays it
//! out). Arguments: the directory that holds a directory per machine (`0`, `1`, …), the data
//! directory (the cache and the spool), the pool's drive in `/proc/diskstats`, how many machines,
//! and the shell command each runs in its disk (`$N` is its number). Object storage is a
//! directory beside the cache: what TLS would take is spent by sealing every pack once more.

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("disk_cost needs Linux (NBD, ext4): run scripts/disk-cost.sh");
}

#[cfg(target_os = "linux")]
fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start(|| {
            machined_lazy::nbd::io_flusher().expect("PR_SET_IO_FLUSHER");
        })
        .build()
        .expect("a runtime");
    rt.block_on(linux::main());
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    use aws_lc_rs::aead::{AES_128_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
    use machined_lazy::cache::{Cache, Plain};
    use machined_lazy::crypto::DomainKey;
    use machined_lazy::fetch::Fetcher;
    use machined_lazy::format::PackId;
    use machined_lazy::nbd::{self, Attached};
    use machined_lazy::objects::{BoxFuture, Objects};
    use machined_lazy::{Disks, Store, VolumeSpec};

    const GIB: u64 = 1 << 30;

    /// Object storage: a directory on the same filesystem as the spool.
    struct Dir(PathBuf);

    impl Dir {
        fn read(
            &self,
            pack: PackId,
            from: Option<u64>,
            len: u64,
        ) -> machined_lazy::Result<bytes::Bytes> {
            use std::os::unix::fs::FileExt;
            let file = std::fs::File::open(self.0.join(pack.hex()))?;
            let from = match from {
                Some(from) => from,
                None => file.metadata()?.len().saturating_sub(len),
            };
            let mut buf = vec![0u8; len as usize];
            file.read_exact_at(&mut buf, from)?;
            Ok(buf.into())
        }
    }

    impl Objects for Dir {
        fn get<'a>(
            &'a self,
            _: &'a str,
            pack: PackId,
            offset: u64,
            len: u64,
        ) -> BoxFuture<'a, machined_lazy::Result<bytes::Bytes>> {
            Box::pin(async move { self.read(pack, Some(offset), len) })
        }

        fn tail<'a>(
            &'a self,
            _: &'a str,
            pack: PackId,
            len: u64,
        ) -> BoxFuture<'a, machined_lazy::Result<bytes::Bytes>> {
            Box::pin(async move { self.read(pack, None, len) })
        }

        fn put<'a>(
            &'a self,
            _: &'a str,
            _: u64,
            pack: PackId,
            path: &'a Path,
            _: u64,
            _: [u8; 32],
        ) -> BoxFuture<'a, machined_lazy::Result<()>> {
            Box::pin(async move {
                let (from, to) = (path.to_path_buf(), self.0.join(pack.hex()));
                tokio::task::spawn_blocking(move || {
                    use std::io::Read;
                    let key = LessSafeKey::new(UnboundKey::new(&AES_128_GCM, &[7; 16]).unwrap());
                    let mut file = std::fs::File::open(&from)?;
                    let mut record = vec![0u8; 16 << 10];
                    loop {
                        let n = file.read(&mut record)?;
                        if n == 0 {
                            break;
                        }
                        let nonce = Nonce::assume_unique_for_key([0; 12]);
                        let _tag = key
                            .seal_in_place_separate_tag(nonce, Aad::empty(), &mut record[..n])
                            .unwrap();
                    }
                    std::fs::hard_link(&from, &to)?;
                    Ok(())
                })
                .await
                .unwrap()
            })
        }
    }

    fn sh(cmd: &str, args: &[&str]) {
        let status = tokio::task::block_in_place(|| Command::new(cmd).args(args).status())
            .unwrap_or_else(|e| panic!("{cmd}: {e}"));
        assert!(status.success(), "{cmd} {args:?}: {status}");
    }

    /// Seconds all processors were busy since boot.
    fn busy() -> f64 {
        let stat = std::fs::read_to_string("/proc/stat").unwrap();
        let v: Vec<f64> = stat
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .skip(1)
            .map(|v| v.parse().unwrap())
            .collect();
        (v[0] + v[1] + v[2] + v[5] + v[6]) / 100.0
    }

    /// Seconds each kind of process has taken, by its name without its number.
    fn kinds() -> HashMap<String, f64> {
        let mut kinds = HashMap::new();
        for p in std::fs::read_dir("/proc").unwrap().flatten() {
            let Ok(stat) = std::fs::read_to_string(p.path().join("stat")) else {
                continue;
            };
            let (Some(a), Some(b)) = (stat.find('('), stat.rfind(')')) else {
                continue;
            };
            let name = stat[a + 1..b].split(['/', ':']).next().unwrap_or_default();
            let name = name.trim_end_matches(|c: char| c.is_ascii_digit() || c == '_' || c == '-');
            let f: Vec<&str> = stat[b + 2..].split(' ').collect();
            let ticks: f64 = f[11].parse::<f64>().unwrap() + f[12].parse::<f64>().unwrap();
            *kinds.entry(name.to_string()).or_default() += ticks / 100.0;
        }
        kinds
    }

    fn written(drive: &str) -> u64 {
        let all = std::fs::read_to_string("/proc/diskstats").unwrap();
        all.lines()
            .map(|l| l.split_whitespace().collect::<Vec<_>>())
            .find(|f| f[2] == drive)
            .map_or(0, |f| f[9].parse::<u64>().unwrap() * 512)
    }

    /// What the commands took, themselves and everything they waited for.
    fn children() -> f64 {
        let mut u: libc::rusage = unsafe { std::mem::zeroed() };
        unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut u) };
        let s = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        s(u.ru_utime) + s(u.ru_stime)
    }

    struct Machine {
        disks: Arc<Disks>,
        attached: Attached,
        mnt: PathBuf,
        spool: PathBuf,
    }

    #[derive(Default)]
    struct Sent {
        rounds: AtomicU64,
        chunks: AtomicU64,
        deduped: AtomicU64,
        bytes: AtomicU64,
        prepare_ms: AtomicU64,
    }

    async fn write_back(m: &Machine, sent: &Sent) {
        let mnt = m.mnt.clone();
        let synced = tokio::process::Command::new("sync")
            .arg("-f")
            .arg(&mnt)
            .status()
            .await;
        assert!(synced.unwrap().success());
        let started = Instant::now();
        let Some(p) = m.disks.prepare(&m.spool, false).await.unwrap() else {
            return;
        };
        let add = |a: &AtomicU64, n: u64| a.fetch_add(n, Ordering::Relaxed);
        add(&sent.prepare_ms, started.elapsed().as_millis() as u64);
        add(&sent.rounds, 1);
        add(&sent.chunks, p.chunks);
        add(&sent.deduped, p.deduped);
        add(&sent.bytes, p.new_bytes);
        m.disks.upload(&p).await.unwrap();
        m.disks.settle(p).await.unwrap();
    }

    pub async fn main() {
        let args: Vec<String> = std::env::args().collect();
        let [_, root, data, drive, count, command] = &args[..] else {
            panic!("disk_cost <machines> <data> <drive> <how many> <command>");
        };
        let count: usize = count.parse().unwrap();
        let data = PathBuf::from(data);
        let objects = data.join("objects");
        std::fs::create_dir_all(&objects).unwrap();
        let cache = Cache::open(&data.join("cache"), u64::MAX, u64::MAX).unwrap();
        let store = Arc::new(Store {
            fetcher: Arc::new(Fetcher::new(Arc::new(Dir(objects)), cache)),
            plain: Arc::new(Plain::new(256 << 20)),
            chunk: 1 << 20,
            packs_soft: machined_lazy::disks::PACKS_SOFT,
            boot: Arc::from(machined_lazy::volume::boot_id().as_str()),
        });
        let mut machines = Vec::new();
        for n in 0..count {
            let disks = Disks::create(
                store.clone(),
                &format!("m_{n}"),
                1,
                "d_bench",
                Arc::new(DomainKey::new(&[3; 32])),
                &[VolumeSpec {
                    name: "home".into(),
                    size: 16 * GIB,
                }],
                &Path::new(root).join(n.to_string()),
            )
            .await
            .unwrap();
            let volume = disks.volume("home").unwrap().clone();
            let attached = nbd::attach(volume, &tokio::runtime::Handle::current()).unwrap();
            let device = attached.device().to_str().unwrap().to_string();
            let lazy = "lazy_itable_init=1,lazy_journal_init=1,nodiscard";
            sh("mkfs.ext4", &["-q", "-F", "-m", "0", "-E", lazy, &device]);
            let mnt = data.join(format!("mnt{n}"));
            std::fs::create_dir_all(&mnt).unwrap();
            let options = "noatime,discard,nosuid,nodev";
            sh("mount", &["-o", options, &device, mnt.to_str().unwrap()]);
            machines.push(Arc::new(Machine {
                disks: Arc::new(disks),
                attached,
                mnt,
                spool: data.join("spool").join(n.to_string()),
            }));
        }
        let sent = Arc::new(Sent::default());
        let over = Arc::new(AtomicBool::new(false));
        let (began, all, theirs) = (Instant::now(), busy(), children());
        let (kinds_then, drive_then) = (kinds(), written(drive));
        // As the agent does: one that keeps writing is written back every so often, resting for
        // some multiple of what it took.
        let every = Duration::from_secs(
            std::env::var("WRITEBACK_SECS").map_or(5, |v| v.parse().expect("WRITEBACK_SECS")),
        );
        let backs: Vec<_> = machines
            .iter()
            .cloned()
            .map(|m| {
                let (sent, over) = (sent.clone(), over.clone());
                tokio::spawn(async move {
                    while !over.load(Ordering::SeqCst) {
                        let started = Instant::now();
                        write_back(&m, &sent).await;
                        let rest = (started.elapsed() * 4)
                            .min(Duration::from_secs(60))
                            .max(every);
                        let until = Instant::now() + rest;
                        while Instant::now() < until && !over.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                })
            })
            .collect();
        let runs: Vec<_> = machines
            .iter()
            .enumerate()
            .map(|(n, m)| {
                let mut c = tokio::process::Command::new("bash");
                c.args(["-ec", command])
                    .current_dir(&m.mnt)
                    .env("N", n.to_string());
                c.spawn().unwrap()
            })
            .collect();
        for mut run in runs {
            assert!(run.wait().await.unwrap().success(), "the command failed");
        }
        let secs = began.elapsed().as_secs_f64();
        over.store(true, Ordering::SeqCst);
        for b in backs {
            b.await.unwrap();
        }
        // What's still on its way to the drives is part of it.
        sh("sync", &[]);
        let theirs = children() - theirs;
        let all = busy() - all;
        let mb = |b: u64| b / 1_000_000;
        let n = |a: &AtomicU64| a.load(Ordering::Relaxed);
        println!(
            "disk_cost: {secs:.0} s; the commands took {theirs:.1} s of processor, everything else {:.1} s ({:.2} of it for each of theirs)",
            all - theirs,
            (all - theirs) / theirs
        );
        println!(
            "disk_cost: {} MB on the drive; {} write-backs of {} chunks ({} known already), {} MB sent, {} s sealing",
            mb(written(drive) - drive_then),
            n(&sent.rounds),
            n(&sent.chunks),
            n(&sent.deduped),
            mb(n(&sent.bytes)),
            n(&sent.prepare_ms) / 1000,
        );
        let mut took: Vec<(f64, String)> = kinds()
            .into_iter()
            .map(|(k, s)| (s - kinds_then.get(&k).copied().unwrap_or(0.0), k))
            .filter(|(s, _)| *s >= 0.3)
            .collect();
        took.sort_by(|a, b| b.0.total_cmp(&a.0));
        for (s, k) in took.iter().take(16) {
            println!("disk_cost:   {s:7.1} s {k}");
        }
        for m in machines {
            let m = Arc::into_inner(m).unwrap();
            sh("umount", &[m.mnt.to_str().unwrap()]);
            nbd::linux::disconnect(m.attached.index).unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(10), m.attached.serving).await;
        }
    }
}

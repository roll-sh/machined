//! What a cold wake costs with lazy loading, for real: a gVisor sandbox running a Python agent
//! that holds 256 MiB of memory (`IDLE_MIB`) and waits for a request, its home an ext4 on a lazy volume
//! (`/dev/nbdN`, served by this process), checkpointed to a second lazy volume, written back
//! to an S3 bucket, then woken on "another host" (a fresh cache and directory) fetching through
//! a shaped link (`tc netem` on the bucket's side: bandwidth and latency like OVH to R2), and
//! asked to answer. Then released and woken again on the host it last ran on, whose chunk cache
//! still holds what it read.
//!
//! Run by `scripts/e2e-lazy.sh` (Linux, privileged: NBD, ext4, runsc). Arguments: a work dir,
//! the bucket's direct URL (populating isn't what's measured), its shaped URL, the agent's
//! rootfs, then disk sizes in GiB. `FILL_<n>` sets how many GiB of user data a disk of `n`
//! GiB holds (default 70 %); `CHUNK_KIB` the chunk size; `IDLE_MIB` the random (incompressible)
//! memory the agent holds and doesn't touch while it waits (256).

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("lazy_bench needs Linux (NBD, ext4, runsc): run scripts/e2e-lazy.sh");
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
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    use machined_lazy::cache::{Cache, Plain};
    use machined_lazy::crypto::DomainKey;
    use machined_lazy::fetch::Fetcher;
    use machined_lazy::format::PackId;
    use machined_lazy::nbd::{self, Attached};
    use machined_lazy::objects::{BoxFuture, Http, Secret, Urls};
    use machined_lazy::{Disks, RootAt, Store, VolumeSpec};

    const GIB: u64 = 1 << 30;
    const MIB: u64 = 1 << 20;
    const DOMAIN: &str = "d_bench";
    /// An agent holding 256 MiB of heap it doesn't touch while it waits, and a 16 MiB working
    /// state it does, that answers a request by reading its working set of files.
    const AGENT: &str = r#"
import os, hashlib
idle = bytearray(os.urandom(IDLE_MIB << 20))
mem = bytearray(os.urandom(16 << 20))
state = [str(i) * 10 for i in range(300000)]
ws = open('/home/roll/ws.list').read().split()
for p in ('/tmp/req', '/tmp/resp'):
    if not os.path.exists(p):
        os.mkfifo(p)
open('/home/roll/ready', 'w').write('1')
while True:
    with open('/tmp/req') as f:
        f.read()
    h = hashlib.sha256()
    for p in ws:
        with open(p, 'rb') as f:
            h.update(f.read())
    h.update(bytes(mem[::4096]))
    h.update(state[len(state) // 2].encode())
    with open('/tmp/resp', 'w') as f:
        f.write(h.hexdigest())
"#;

    /// Public bucket URLs (the bench's MinIO takes anonymous requests; machined gets presigned
    /// ones from the control plane).
    struct Public(String);

    impl Urls for Public {
        fn get<'a>(
            &'a self,
            _: &'a str,
            packs: Vec<PackId>,
        ) -> BoxFuture<'a, machined_lazy::Result<Vec<(PackId, Secret)>>> {
            Box::pin(async move {
                Ok(packs
                    .into_iter()
                    .map(|p| (p, Secret(format!("{}/packs/{DOMAIN}/{}", self.0, p.hex()))))
                    .collect())
            })
        }

        fn put<'a>(
            &'a self,
            _: &'a str,
            _: u64,
            pack: PackId,
            _: u64,
            _: [u8; 32],
        ) -> BoxFuture<'a, machined_lazy::Result<Secret>> {
            Box::pin(async move { Ok(Secret(format!("{}/packs/{DOMAIN}/{}", self.0, pack.hex()))) })
        }
    }

    /// Runs a command; the runtime's other threads keep serving NBD meanwhile.
    fn sh(cmd: &str, args: &[&str]) -> String {
        let out = tokio::task::block_in_place(|| Command::new(cmd).args(args).output())
            .unwrap_or_else(|e| panic!("{cmd}: {e}"));
        if !out.status.success() {
            panic!(
                "{cmd} {args:?}: {}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    fn runsc(args: &[&str]) -> String {
        let mut all = vec![
            "--root",
            "/run/runsc-bench",
            "--platform",
            "systrap",
            "--network",
            "none",
            "--ignore-cgroups",
            "--overlay2",
            "none",
        ];
        all.extend_from_slice(args);
        sh("runsc", &all)
    }

    /// `runsc run --detach` and `restore --detach`: the sandbox inherits the command's stdio,
    /// so waiting for its output would wait for the sandbox to end.
    fn runsc_detached(args: &[&str]) {
        let mut all = vec![
            "--root",
            "/run/runsc-bench",
            "--platform",
            "systrap",
            "--network",
            "none",
            "--ignore-cgroups",
            "--overlay2",
            "none",
        ];
        all.extend_from_slice(args);
        let status = tokio::task::block_in_place(|| {
            Command::new("runsc")
                .args(&all)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
        })
        .expect("runsc");
        assert!(status.success(), "runsc {args:?}: {status}");
    }

    struct Host {
        name: String,
        dir: PathBuf,
        store: Arc<Store>,
    }

    fn host(work: &Path, name: &str, url: &str, chunk: u32) -> Host {
        let dir = work.join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // The cache keeps everything: what's measured is the first fetch.
        let cache = Arc::new(Cache::open(&dir.join("cache"), u64::MAX, u64::MAX).unwrap());
        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(64)
            .build()
            .unwrap();
        let bucket = Arc::new(Http::new(client, Arc::new(Public(url.to_string())), None));
        let store = Arc::new(Store {
            fetcher: Arc::new(Fetcher::new(bucket, cache)),
            plain: Arc::new(Plain::new(256 * MIB)),
            chunk,
            packs_soft: machined_lazy::disks::PACKS_SOFT,
            boot: Arc::from(machined_lazy::volume::boot_id().as_str()),
        });
        Host {
            name: name.into(),
            dir,
            store,
        }
    }

    struct Mounted {
        attached: Vec<Attached>,
        mounts: Vec<PathBuf>,
    }

    impl Host {
        fn mnt(&self, vol: &str) -> PathBuf {
            self.dir.join("mnt").join(vol)
        }

        fn attach(&self, d: &Disks, mkfs: bool) -> Mounted {
            let mut attached = Vec::new();
            let mut mounts = Vec::new();
            for vol in ["home", "ckpt"] {
                let a = nbd::attach(
                    d.volume(vol).unwrap().clone(),
                    &tokio::runtime::Handle::current(),
                )
                .expect("attaching");
                let dev = a.device();
                let dev = dev.to_str().unwrap();
                if mkfs {
                    sh(
                        "mkfs.ext4",
                        &[
                            "-q",
                            "-F",
                            "-m",
                            "0",
                            "-E",
                            "lazy_itable_init=1,lazy_journal_init=1,nodiscard",
                            dev,
                        ],
                    );
                }
                let mnt = self.mnt(vol);
                std::fs::create_dir_all(&mnt).unwrap();
                sh("mount", &["-o", "noatime", dev, mnt.to_str().unwrap()]);
                attached.push(a);
                mounts.push(mnt);
            }
            Mounted { attached, mounts }
        }

        async fn detach(&self, m: Mounted) {
            for mnt in &m.mounts {
                sh("umount", &[mnt.to_str().unwrap()]);
            }
            for a in m.attached {
                nbd::linux::disconnect(a.index).expect("disconnecting");
                let _ = tokio::time::timeout(Duration::from_secs(10), a.serving).await;
            }
        }

        fn bundle(&self, id: &str, rootfs: &Path) -> PathBuf {
            let b = self.dir.join("bundle").join(id);
            std::fs::create_dir_all(&b).unwrap();
            let config = serde_json::json!({
                "ociVersion": "1.0.0",
                "process": {
                    "user": {"uid": 0, "gid": 0},
                    "args": ["python3", "/home/roll/agent.py"],
                    "env": ["PATH=/usr/local/bin:/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE=1"],
                    "cwd": "/home/roll"
                },
                "root": {"path": rootfs, "readonly": true},
                "mounts": [
                    {"destination": "/home/roll", "type": "bind", "source": self.mnt("home"), "options": ["rbind", "rw"]},
                    {"destination": "/tmp", "type": "tmpfs", "source": "tmpfs"},
                    {"destination": "/proc", "type": "proc", "source": "proc"}
                ],
                "linux": {"namespaces": [{"type": "pid"}, {"type": "ipc"}, {"type": "uts"}, {"type": "mount"}, {"type": "network"}]}
            });
            std::fs::write(
                b.join("config.json"),
                serde_json::to_vec_pretty(&config).unwrap(),
            )
            .unwrap();
            b
        }
    }

    /// Incompressible bytes, fast (xorshift64*).
    fn fill(state: &mut u64, buf: &mut [u8]) {
        for chunk in buf.as_chunks_mut::<8>().0 {
            *state ^= *state >> 12;
            *state ^= *state << 25;
            *state ^= *state >> 27;
            chunk.copy_from_slice(&state.wrapping_mul(0x2545_f491_4f6c_dd1d).to_le_bytes());
        }
    }

    /// The machine's disk: `fill` bytes of user data (incompressible), a 150 MB project of
    /// 3,000 files (half text-like), and the agent, whose working set is 600 of those files.
    fn populate_home(home: &Path, fill_bytes: u64) {
        let mut s = 0x9e37_79b9_7f4a_7c15u64;
        let data = home.join("data");
        std::fs::create_dir_all(&data).unwrap();
        let mut buf = vec![0u8; (64 * MIB) as usize];
        let mut written = 0;
        let mut n = 0;
        while written < fill_bytes {
            let len = (fill_bytes - written).min(64 * MIB) as usize;
            fill(&mut s, &mut buf[..len]);
            std::fs::write(data.join(format!("blob-{n:05}")), &buf[..len]).unwrap();
            written += len as u64;
            n += 1;
        }
        let project = home.join("project");
        let mut ws = Vec::new();
        for i in 0..3000 {
            let dir = project.join(format!("pkg{:03}", i / 30));
            std::fs::create_dir_all(&dir).unwrap();
            let mut body = vec![0u8; 50 << 10];
            fill(&mut s, &mut body[..25 << 10]);
            let text = b"export function handler(req, res) { return res.json(req.body); }\n";
            for (j, b) in body[25 << 10..].iter_mut().enumerate() {
                *b = text[j % text.len()];
            }
            let path = dir.join(format!("mod{i:04}.js"));
            std::fs::write(&path, &body).unwrap();
            if i % 5 == 0 {
                ws.push(format!("/home/roll/project/pkg{:03}/mod{i:04}.js", i / 30));
            }
        }
        std::fs::write(home.join("ws.list"), ws.join("\n")).unwrap();
        let idle_mib = std::env::var("IDLE_MIB")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(256);
        std::fs::write(
            home.join("agent.py"),
            AGENT.replace("IDLE_MIB", &idle_mib.to_string()),
        )
        .unwrap();
        sh("sync", &[]);
    }

    async fn write_back(h: &Host, d: &Disks) -> (RootAt, u64, f64) {
        let t = Instant::now();
        let p = d
            .prepare(&h.dir.join("spool"), false)
            .await
            .unwrap()
            .expect("something to write back");
        let bytes = p.new_bytes;
        d.upload(&p).await.expect("uploading");
        let at = p.root_at;
        d.settle(p).await.unwrap();
        (at, bytes, t.elapsed().as_secs_f64())
    }

    fn ask(id: &str) -> Duration {
        let t = Instant::now();
        let answer = runsc(&["exec", id, "sh", "-c", "echo go > /tmp/req; cat /tmp/resp"]);
        assert_eq!(answer.trim().len(), 64, "the agent's answer: {answer}");
        t.elapsed()
    }

    fn wait_ready(home: &Path) {
        let t = Instant::now();
        while !home.join("ready").exists() {
            assert!(
                t.elapsed() < Duration::from_secs(300),
                "the agent never got ready"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn checkpoint(h: &Host, id: &str) {
        let img = h.mnt("ckpt").join("img");
        let _ = std::fs::remove_dir_all(&img);
        std::fs::create_dir_all(&img).unwrap();
        runsc(&[
            "checkpoint",
            "--image-path",
            img.to_str().unwrap(),
            "--compression=none",
            id,
        ]);
        let _ = runsc(&["delete", "-force", id]);
        sh("sync", &[]);
    }

    struct Wake {
        adopt_ms: u64,
        first_byte_ms: u64,
        mounted_ms: u64,
        restored_ms: u64,
        answer_ms: u64,
        warm_answer_ms: u64,
        fetched_at_answer: u64,
        gets_at_answer: u64,
        memory_loaded_ms: u64,
        fetched_total: u64,
    }

    /// Wakes the machine of `at` on `h` (a fresh host, or the one it was released from): adopt,
    /// attach, mount, restore, ask. What it fetched counts from here.
    async fn cold_wake(
        h: &Host,
        at: RootAt,
        key: &Arc<DomainKey>,
        rootfs: &Path,
        id: &str,
        record: bool,
    ) -> (Wake, Disks, Mounted) {
        let before = h.store.fetcher.stats();
        let t0 = Instant::now();
        let d = Disks::adopt(
            h.store.clone(),
            id,
            2,
            DOMAIN,
            key.clone(),
            &h.dir.join("m").join(id),
            at,
        )
        .await
        .unwrap();
        let adopt_ms = t0.elapsed().as_millis() as u64;
        if record {
            d.record_hot();
        }
        // The background lane: the working set, then the memory image whole.
        let d = Arc::new(d);
        let prefetch = {
            let d = d.clone();
            tokio::spawn(async move {
                let r = d.prefetch(&["ckpt"]).await;
                (r, t0.elapsed().as_millis() as u64)
            })
        };
        let home = nbd::attach(
            d.volume("home").unwrap().clone(),
            &tokio::runtime::Handle::current(),
        )
        .unwrap();
        // The first byte a process gets: one 4 KiB direct read (no page cache) of the disk.
        tokio::task::block_in_place(|| {
            use std::os::unix::fs::OpenOptionsExt;
            let f = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECT)
                .open(home.device())
                .unwrap();
            let mut aligned = vec![0u8; 8192];
            let off = aligned.as_ptr().align_offset(4096);
            std::os::unix::fs::FileExt::read_exact_at(
                &f,
                &mut aligned[off..off + 4096],
                1024 * 4096,
            )
            .unwrap();
        });
        let first_byte_ms = t0.elapsed().as_millis() as u64;
        let ckpt = nbd::attach(
            d.volume("ckpt").unwrap().clone(),
            &tokio::runtime::Handle::current(),
        )
        .unwrap();
        let mut mounts = Vec::new();
        for (vol, a) in [("home", &home), ("ckpt", &ckpt)] {
            let mnt = h.mnt(vol);
            std::fs::create_dir_all(&mnt).unwrap();
            sh(
                "mount",
                &[
                    "-o",
                    "noatime",
                    a.device().to_str().unwrap(),
                    mnt.to_str().unwrap(),
                ],
            );
            mounts.push(mnt);
        }
        let mounted_ms = t0.elapsed().as_millis() as u64;
        let bundle = h.bundle(id, rootfs);
        let img = h.mnt("ckpt").join("img");
        runsc_detached(&[
            "restore",
            "--detach",
            "--background",
            "--image-path",
            img.to_str().unwrap(),
            "--bundle",
            bundle.to_str().unwrap(),
            id,
        ]);
        let restored_ms = t0.elapsed().as_millis() as u64;
        ask(id);
        let answer_ms = t0.elapsed().as_millis() as u64;
        let stats = h.store.fetcher.stats();
        let fetched_at_answer = stats.bytes - before.bytes;
        let gets_at_answer =
            stats.demand_gets + stats.background_gets - before.demand_gets - before.background_gets;
        let warm_answer_ms = ask(id).as_millis() as u64;
        let (_, memory_loaded_ms) = prefetch.await.unwrap();
        let fetched_total = h.store.fetcher.stats().bytes - before.bytes;
        let d = Arc::try_unwrap(d).ok().expect("the prefetch is done");
        (
            Wake {
                adopt_ms,
                first_byte_ms,
                mounted_ms,
                restored_ms,
                answer_ms,
                warm_answer_ms,
                fetched_at_answer,
                gets_at_answer,
                memory_loaded_ms,
                fetched_total,
            },
            d,
            Mounted {
                attached: vec![home, ckpt],
                mounts,
            },
        )
    }

    /// Wakes the machine on the host that kept its copy: nothing adopted, attached or mounted,
    /// only restored from the checkpoint still on its volume, and asked. `cold` drops the
    /// host's page cache first, so the image is read back through the volume's chunk cache.
    fn kept_wake(h: &Host, rootfs: &Path, id: &str, cold: bool) -> (u64, u64, u64) {
        if cold {
            sh("sync", &[]);
            std::fs::write("/proc/sys/vm/drop_caches", "3\n").expect("dropping caches");
        }
        let t0 = Instant::now();
        let bundle = h.bundle(id, rootfs);
        let img = h.mnt("ckpt").join("img");
        runsc_detached(&[
            "restore",
            "--detach",
            "--background",
            "--image-path",
            img.to_str().unwrap(),
            "--bundle",
            bundle.to_str().unwrap(),
            id,
        ]);
        let restored_ms = t0.elapsed().as_millis() as u64;
        ask(id);
        let answer_ms = t0.elapsed().as_millis() as u64;
        let warm_answer_ms = ask(id).as_millis() as u64;
        (restored_ms, answer_ms, warm_answer_ms)
    }

    fn print_wake(label: &str, gb: u64, w: &Wake) {
        println!(
            "RESULT disk={gb}GiB wake={label} adopt={}ms first_byte={}ms mounted={}ms restored={}ms answer={}ms \
             warm_answer={}ms fetched_at_answer={:.1}MiB gets_at_answer={} memory_loaded={}ms fetched_total={:.1}MiB",
            w.adopt_ms,
            w.first_byte_ms,
            w.mounted_ms,
            w.restored_ms,
            w.answer_ms,
            w.warm_answer_ms,
            w.fetched_at_answer as f64 / MIB as f64,
            w.gets_at_answer,
            w.memory_loaded_ms,
            w.fetched_total as f64 / MIB as f64
        );
    }

    pub async fn main() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let mut args = std::env::args().skip(1);
        let work = PathBuf::from(args.next().expect("a work dir"));
        let direct = args.next().expect("the bucket's URL");
        let shaped = args.next().expect("the bucket's shaped URL");
        let rootfs = PathBuf::from(args.next().expect("the agent's rootfs"));
        let sizes: Vec<u64> = args.map(|a| a.parse().expect("sizes in GiB")).collect();
        let chunk = std::env::var("CHUNK_KIB")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(1024)
            << 10;
        let key = Arc::new(DomainKey::new(&[42; 32]));
        // A run that died leaves devices the kernel holds for their dead connection timeout.
        let stale = nbd::disconnect_all().expect("disconnecting stale devices");
        if stale > 0 {
            println!("disconnected {stale} NBD devices a previous run left");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let _ = runsc(&["list"]);
        static N: AtomicU64 = AtomicU64::new(0);
        for gb in sizes {
            let fill_gb: f64 = std::env::var(format!("FILL_{gb}"))
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(gb as f64 * 0.7);
            let fill_bytes = (fill_gb * GIB as f64) as u64;
            let id = format!("m_bench{gb}_{}", N.fetch_add(1, Ordering::Relaxed));
            println!(
                "== {gb} GiB disk, {fill_gb} GiB of data, {} KiB chunks",
                chunk >> 10
            );

            // Host A: make the machine, run the agent, sleep it, write it back.
            let a = host(&work, "a", &direct, chunk);
            let d = Disks::create(
                a.store.clone(),
                &id,
                1,
                DOMAIN,
                key.clone(),
                &[
                    VolumeSpec {
                        name: "home".into(),
                        size: gb * GIB,
                    },
                    VolumeSpec {
                        name: "ckpt".into(),
                        size: 2 * GIB,
                    },
                ],
                &a.dir.join("m").join(&id),
            )
            .await
            .unwrap();
            let m = a.attach(&d, true);
            let t = Instant::now();
            tokio::task::block_in_place(|| populate_home(&a.mnt("home"), fill_bytes));
            println!("populated in {:.1} s", t.elapsed().as_secs_f64());
            let bundle = a.bundle(&id, &rootfs);
            runsc_detached(&["run", "--detach", "--bundle", bundle.to_str().unwrap(), &id]);
            tokio::task::block_in_place(|| wait_ready(&a.mnt("home")));
            let warm = ask(&id);
            let warm2 = ask(&id);
            println!(
                "RESULT disk={gb}GiB warm_answer={}ms,{}ms (never slept)",
                warm.as_millis(),
                warm2.as_millis()
            );
            let t = Instant::now();
            checkpoint(&a, &id);
            println!("checkpointed in {:.1} s", t.elapsed().as_secs_f64());
            a.detach(m).await;
            let (at, bytes, secs) = write_back(&a, &d).await;
            println!(
                "RESULT disk={gb}GiB written_back={:.1}MiB in {secs:.1}s stored={:.1}MiB",
                bytes as f64 / MIB as f64,
                d.stored_bytes() as f64 / MIB as f64
            );
            let stored = d.stored_bytes();
            drop(d);
            let _ = std::fs::remove_dir_all(&a.dir);

            // Host B: a cold wake through the shaped link, recording the working set.
            let b = host(&work, "b", &shaped, chunk);
            let (w, d, m) = cold_wake(&b, at, &key, &rootfs, &id, true).await;
            print_wake("cold", gb, &w);
            // It sleeps again; its write-back carries the working set it read.
            d.finish_hot();
            checkpoint(&b, &id);
            b.detach(m).await;
            let (at2, bytes2, _) = write_back(&b, &d).await;
            println!(
                "RESULT disk={gb}GiB second_write_back={:.1}MiB",
                bytes2 as f64 / MIB as f64
            );
            drop(d);

            // Host C: a cold wake that prefetches the working set first.
            let c = host(&work, "c", &shaped, chunk);
            let (w, d, m) = cold_wake(&c, at2, &key, &rootfs, &id, false).await;
            print_wake("cold+working_set", gb, &w);
            // It sleeps again and is released: its copy erased, its chunks left in C's cache.
            checkpoint(&c, &id);
            c.detach(m).await;
            let (at3, _, _) = write_back(&c, &d).await;
            drop(d);
            let _ = std::fs::remove_dir_all(c.dir.join("m").join(&id));

            // Host C again: its wake adopts it where it last rested.
            let (w, d, m) = cold_wake(&c, at3, &key, &rootfs, &id, false).await;
            print_wake("released+last_host", gb, &w);
            // It sleeps again and is released, but C keeps its copy (its volumes attached and
            // mounted, as a bound sleeping machine's): woken on C, it's only restored.
            for (label, cold) in [
                ("kept+last_host", false),
                ("kept+last_host+dropped_caches", true),
            ] {
                checkpoint(&c, &id);
                let _ = write_back(&c, &d).await;
                let (restored, answer, warm) =
                    tokio::task::block_in_place(|| kept_wake(&c, &rootfs, &id, cold));
                println!(
                    "RESULT disk={gb}GiB wake={label} restored={restored}ms answer={answer}ms warm_answer={warm}ms"
                );
            }
            let _ = runsc(&["kill", &id, "KILL"]);
            let _ = runsc(&["delete", "-force", &id]);
            c.detach(m).await;
            drop(d);

            // What downloading everything first would take through the same link.
            let e = host(&work, "e", &shaped, chunk);
            let t = Instant::now();
            let d = Disks::adopt(
                e.store.clone(),
                &id,
                3,
                DOMAIN,
                key.clone(),
                &e.dir.join("m").join(&id),
                at2,
            )
            .await
            .unwrap();
            let all = d.prefetch(&["home", "ckpt"]).await;
            println!(
                "RESULT disk={gb}GiB whole_fetch={:.1}s bytes={:.1}MiB ({:.0} MB/s) stored={:.1}MiB",
                t.elapsed().as_secs_f64(),
                all.bytes as f64 / MIB as f64,
                all.bytes as f64 / t.elapsed().as_secs_f64() / 1e6,
                stored as f64 / MIB as f64
            );
            drop(d);
            for h in [a, b, c, e] {
                let _ = std::fs::remove_dir_all(&h.dir);
                println!("({} cleaned)", h.name);
            }
            let _ = std::io::stdout().flush();
        }
    }
}

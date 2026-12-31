//! NBD's transmission phase, spoken by a client the way the kernel speaks it.

use std::sync::Arc;

use machined_lazy::cache::{Cache, Plain};
use machined_lazy::crypto::DomainKey;
use machined_lazy::fetch::Fetcher;
use machined_lazy::objects::Memory;
use machined_lazy::{Disks, Store, VolumeSpec};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const MIB: u64 = 1 << 20;

fn request(kind: u16, flags: u16, handle: u64, offset: u64, len: u32) -> [u8; 28] {
    let mut r = [0u8; 28];
    r[..4].copy_from_slice(&0x2560_9513u32.to_be_bytes());
    r[4..6].copy_from_slice(&flags.to_be_bytes());
    r[6..8].copy_from_slice(&kind.to_be_bytes());
    r[8..16].copy_from_slice(&handle.to_be_bytes());
    r[16..24].copy_from_slice(&offset.to_be_bytes());
    r[24..].copy_from_slice(&len.to_be_bytes());
    r
}

async fn reply(rd: &mut (impl AsyncReadExt + Unpin)) -> (u32, u64) {
    let mut head = [0u8; 16];
    rd.read_exact(&mut head).await.unwrap();
    assert_eq!(
        u32::from_be_bytes(head[..4].try_into().unwrap()),
        0x6744_6698
    );
    (
        u32::from_be_bytes(head[4..8].try_into().unwrap()),
        u64::from_be_bytes(head[8..].try_into().unwrap()),
    )
}

#[tokio::test]
async fn the_kernel_reads_writes_flushes_and_discards_through_nbd() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Cache::open(&dir.path().join("c"), u64::MAX, u64::MAX).unwrap();
    let store = Arc::new(Store {
        fetcher: Arc::new(Fetcher::new(Arc::new(Memory::new()), cache)),
        plain: Arc::new(Plain::new(MIB)),
        chunk: 64 << 10,
        packs_soft: machined_lazy::disks::PACKS_SOFT,
        boot: Arc::from("b"),
    });
    let disks = Disks::create(
        store,
        "m_1",
        1,
        "d_one",
        Arc::new(DomainKey::new(&[1; 32])),
        &[VolumeSpec {
            name: "home".into(),
            size: 64 * MIB,
        }],
        &dir.path().join("m"),
    )
    .await
    .unwrap();
    let volume = disks.volume("home").unwrap().clone();
    let (client, server) = tokio::io::duplex(1 << 20);
    let serving = tokio::spawn(machined_lazy::nbd::serve(volume.clone(), server));
    let (mut rd, mut wr) = tokio::io::split(client);

    // A write (with FUA), then a read of it across a chunk boundary.
    let data: Vec<u8> = (0..8192u32).map(|i| i as u8).collect();
    wr.write_all(&request(1, 1, 7, 60 << 10, 8192))
        .await
        .unwrap();
    wr.write_all(&data).await.unwrap();
    assert_eq!(reply(&mut rd).await, (0, 7));
    wr.write_all(&request(0, 0, 8, 60 << 10, 8192))
        .await
        .unwrap();
    assert_eq!(reply(&mut rd).await, (0, 8));
    let mut got = vec![0u8; 8192];
    rd.read_exact(&mut got).await.unwrap();
    assert_eq!(got, data);

    // A discard of a whole chunk makes it a hole; a flush is answered.
    wr.write_all(&request(4, 0, 9, 0, 64 << 10)).await.unwrap();
    assert_eq!(reply(&mut rd).await, (0, 9));
    wr.write_all(&request(3, 0, 10, 0, 0)).await.unwrap();
    assert_eq!(reply(&mut rd).await, (0, 10));
    let mut first = vec![1u8; 4096];
    volume.read(60 << 10, &mut first).await.unwrap();
    assert_eq!(first, vec![0u8; 4096]);

    // A discard larger than any read or write (the kernel sends them up to 4 GiB) is served.
    wr.write_all(&request(4, 0, 13, 8 * MIB, 48 << 20))
        .await
        .unwrap();
    assert_eq!(reply(&mut rd).await, (0, 13));

    // Past the end is EINVAL, and the connection carries on.
    wr.write_all(&request(0, 0, 11, 64 * MIB - 512, 4096))
        .await
        .unwrap();
    assert_eq!(reply(&mut rd).await, (22, 11));

    // A disconnect ends the server cleanly.
    wr.write_all(&request(2, 0, 12, 0, 0)).await.unwrap();
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_write_waiting_on_object_storage_holds_up_nothing_else() {
    let bucket = Arc::new(Memory::new());
    let key = Arc::new(DomainKey::new(&[1; 32]));
    let dir = tempfile::tempdir().unwrap();
    let store = |name: &str| {
        let cache = Cache::open(&dir.path().join(name), u64::MAX, u64::MAX).unwrap();
        Arc::new(Store {
            fetcher: Arc::new(Fetcher::new(bucket.clone(), cache)),
            plain: Arc::new(Plain::new(MIB)),
            chunk: 64 << 10,
            packs_soft: machined_lazy::disks::PACKS_SOFT,
            boot: Arc::from(name),
        })
    };
    let specs = [VolumeSpec {
        name: "home".into(),
        size: 64 * MIB,
    }];
    let there = dir.path().join("there");
    let d = Disks::create(store("a"), "m_1", 1, "d_one", key.clone(), &specs, &there)
        .await
        .unwrap();
    let home = d.volume("home").unwrap();
    home.write(0, &vec![7; MIB as usize]).await.unwrap();
    let p = d.prepare(&dir.path().join("spool"), false).await;
    let p = p.unwrap().unwrap();
    d.upload(&p).await.unwrap();
    let here = dir.path().join("here");
    let woken = Disks::adopt(store("b"), "m_1", 2, "d_one", key, &here, p.root_at)
        .await
        .unwrap();
    let volume = woken.volume("home").unwrap().clone();
    let (client, server) = tokio::io::duplex(1 << 20);
    let serving = tokio::spawn(machined_lazy::nbd::serve(volume, server));
    let (mut rd, mut wr) = tokio::io::split(client);

    // Part of a chunk that's in object storage only, which doesn't answer: this write waits.
    let forever = std::sync::atomic::Ordering::SeqCst;
    bucket.fail_gets.store(u64::MAX, forever);
    wr.write_all(&request(1, 0, 1, 4096, 4096)).await.unwrap();
    wr.write_all(&[8; 4096]).await.unwrap();
    // A snapshot of the machine begins meanwhile, and a write elsewhere, its flush and its read
    // are answered.
    let at = 32 * MIB;
    let spool = dir.path().join("spool");
    let answered = async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let p = woken.prepare(&spool, true).await.unwrap().unwrap();
        woken.abandon(p, &[]);
        wr.write_all(&request(1, 0, 2, at, 4096)).await.unwrap();
        wr.write_all(&[9; 4096]).await.unwrap();
        assert_eq!(reply(&mut rd).await, (0, 2));
        wr.write_all(&request(3, 0, 3, 0, 0)).await.unwrap();
        assert_eq!(reply(&mut rd).await, (0, 3));
        wr.write_all(&request(0, 0, 4, at, 4096)).await.unwrap();
        assert_eq!(reply(&mut rd).await, (0, 4));
        let mut got = vec![0u8; 4096];
        rd.read_exact(&mut got).await.unwrap();
        assert_eq!(got, [9; 4096]);
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), answered)
        .await
        .expect("the device stood still");
    bucket.fail_gets.store(0, forever);
    assert_eq!(reply(&mut rd).await, (0, 1));
    wr.write_all(&request(2, 0, 5, 0, 0)).await.unwrap();
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn garbage_ends_the_connection_and_nothing_huge_is_allocated() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Cache::open(&dir.path().join("c"), u64::MAX, u64::MAX).unwrap();
    let store = Arc::new(Store {
        fetcher: Arc::new(Fetcher::new(Arc::new(Memory::new()), cache)),
        plain: Arc::new(Plain::new(MIB)),
        chunk: 64 << 10,
        packs_soft: machined_lazy::disks::PACKS_SOFT,
        boot: Arc::from("b"),
    });
    let disks = Disks::create(
        store,
        "m_1",
        1,
        "d_one",
        Arc::new(DomainKey::new(&[1; 32])),
        &[VolumeSpec {
            name: "home".into(),
            size: 4 * MIB,
        }],
        &dir.path().join("m"),
    )
    .await
    .unwrap();
    let volume = disks.volume("home").unwrap().clone();
    for bad in [request(1, 0, 1, 0, u32::MAX), [0xff; 28]] {
        let (mut client, server) = tokio::io::duplex(1 << 16);
        let serving = tokio::spawn(machined_lazy::nbd::serve(volume.clone(), server));
        client.write_all(&bad).await.unwrap();
        assert!(serving.await.unwrap().is_err());
    }
}

/// Against the kernel's own NBD (root, `/dev/nbd*`): a connection it loses is replaced, and the
/// device goes on, instead of failing every request for good once it stops waiting. Run by
/// `scripts/e2e-nbd.sh`.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs root and the kernel's nbd"]
async fn a_device_outlives_its_connection() {
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::os::unix::fs::OpenOptionsExt;

    fn sockets() -> std::collections::HashSet<i32> {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|e| {
                let e = e.ok()?;
                let to = std::fs::read_link(e.path()).ok()?;
                to.to_string_lossy()
                    .starts_with("socket:")
                    .then(|| e.file_name().to_string_lossy().parse().ok())?
            })
            .collect()
    }

    let dir = tempfile::tempdir().unwrap();
    let cache = Cache::open(&dir.path().join("c"), u64::MAX, u64::MAX).unwrap();
    let store = Arc::new(Store {
        fetcher: Arc::new(Fetcher::new(Arc::new(Memory::new()), cache)),
        plain: Arc::new(Plain::new(MIB)),
        chunk: 64 << 10,
        packs_soft: machined_lazy::disks::PACKS_SOFT,
        boot: Arc::from("b"),
    });
    let disks = Disks::create(
        store,
        "m_1",
        1,
        "d_one",
        Arc::new(DomainKey::new(&[1; 32])),
        &[VolumeSpec {
            name: "home".into(),
            size: 64 * MIB,
        }],
        &dir.path().join("m"),
    )
    .await
    .unwrap();
    let volume = disks.volume("home").unwrap().clone();
    let before = sockets();
    let rt = tokio::runtime::Handle::current();
    let a = machined_lazy::nbd::attach(volume, &rt).unwrap();
    let device = a.device();
    let block = |byte: u8| {
        let device = device.clone();
        move || -> std::io::Result<()> {
            // Past the page cache: every write and read is a request.
            let layout = std::alloc::Layout::from_size_align(4096, 4096).unwrap();
            // SAFETY: a fresh aligned allocation of the size it's read as, freed below.
            let buf =
                unsafe { std::slice::from_raw_parts_mut(std::alloc::alloc_zeroed(layout), 4096) };
            buf.fill(byte);
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_DIRECT)
                .open(&device)?;
            f.write_all(buf)?;
            f.seek(SeekFrom::Start(0))?;
            buf.fill(0);
            f.read_exact(buf)?;
            assert!(buf.iter().all(|b| *b == byte));
            unsafe { std::alloc::dealloc(buf.as_mut_ptr(), layout) };
            Ok(())
        }
    };
    tokio::task::spawn_blocking(block(1))
        .await
        .unwrap()
        .unwrap();
    for round in 2..5u8 {
        for fd in sockets().difference(&before) {
            // SAFETY: a socket of this process.
            unsafe { libc::shutdown(*fd, libc::SHUT_RDWR) };
        }
        let served = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            tokio::task::spawn_blocking(block(round)),
        )
        .await;
        served.expect("the device hangs").unwrap().unwrap();
        assert!(!a.serving.is_finished());
    }
    // Taken away, it isn't served again.
    machined_lazy::nbd::linux::disconnect(a.index).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), a.serving)
        .await
        .expect("still serving a device that's gone")
        .unwrap()
        .ok();
}

/// Many machines that come at once each get a device of their own: a peak ending, or a host whose
/// machines all leave. Run by `scripts/e2e-nbd.sh`.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs root and the kernel's nbd"]
async fn volumes_served_at_once_each_get_a_device() {
    const AT_ONCE: usize = 24;
    let dir = tempfile::tempdir().unwrap();
    let cache = Cache::open(&dir.path().join("c"), u64::MAX, u64::MAX).unwrap();
    let store = Arc::new(Store {
        fetcher: Arc::new(Fetcher::new(Arc::new(Memory::new()), cache)),
        plain: Arc::new(Plain::new(MIB)),
        chunk: 64 << 10,
        packs_soft: machined_lazy::disks::PACKS_SOFT,
        boot: Arc::from("b"),
    });
    let volumes: Vec<VolumeSpec> = (0..AT_ONCE)
        .map(|n| VolumeSpec {
            name: format!("v{n}"),
            size: 16 * MIB,
        })
        .collect();
    let disks = Disks::create(
        store,
        "m_1",
        1,
        "d_one",
        Arc::new(DomainKey::new(&[1; 32])),
        &volumes,
        &dir.path().join("m"),
    )
    .await
    .unwrap();
    for _ in 0..5 {
        let start = Arc::new(std::sync::Barrier::new(AT_ONCE));
        let tasks: Vec<_> = volumes
            .iter()
            .map(|v| {
                let (volume, start) = (disks.volume(&v.name).unwrap().clone(), start.clone());
                let rt = tokio::runtime::Handle::current();
                std::thread::spawn(move || {
                    start.wait();
                    machined_lazy::nbd::attach(volume, &rt)
                })
            })
            .collect();
        let served: Vec<_> = tasks.into_iter().map(|t| t.join().unwrap()).collect();
        let (served, failed): (Vec<_>, Vec<_>) = served.into_iter().partition(|r| r.is_ok());
        let mut indices = std::collections::HashSet::new();
        for a in served.into_iter().flatten() {
            indices.insert(a.index);
            machined_lazy::nbd::linux::disconnect(a.index).unwrap();
            a.serving.await.unwrap().ok();
        }
        let failed: Vec<String> = failed
            .into_iter()
            .filter_map(|r| r.err().map(|e| e.to_string()))
            .collect();
        assert_eq!((indices.len(), failed), (AT_ONCE, vec![]));
    }
}

/// A mounted disk gets larger under a program that writes to it all along, and takes more than it
/// held before. Run by `scripts/e2e-nbd.sh`.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs root and the kernel's nbd"]
async fn a_mounted_disk_grows_under_a_program_writing_to_it() {
    use std::io::Write;
    use std::process::Command;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let run = |cmd: &str, args: &[&str]| {
        let out = Command::new(cmd).args(args).output().unwrap();
        assert!(
            out.status.success(),
            "{cmd}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    let dir = tempfile::tempdir().unwrap();
    let cache = Cache::open(&dir.path().join("c"), u64::MAX, u64::MAX).unwrap();
    let store = Arc::new(Store {
        fetcher: Arc::new(Fetcher::new(Arc::new(Memory::new()), cache)),
        plain: Arc::new(Plain::new(MIB)),
        chunk: 64 << 10,
        packs_soft: machined_lazy::disks::PACKS_SOFT,
        boot: Arc::from("b"),
    });
    let disks = Disks::create(
        store,
        "m_1",
        1,
        "d_one",
        Arc::new(DomainKey::new(&[1; 32])),
        &[VolumeSpec {
            name: "home".into(),
            size: 256 * MIB,
        }],
        &dir.path().join("m"),
    )
    .await
    .unwrap();
    let rt = tokio::runtime::Handle::current();
    let a = machined_lazy::nbd::attach(disks.volume("home").unwrap().clone(), &rt).unwrap();
    let device = a.device().to_string_lossy().into_owned();
    let mount = dir.path().join("mnt");
    std::fs::create_dir(&mount).unwrap();
    let mounted = mount.to_string_lossy().into_owned();
    tokio::task::block_in_place(|| {
        run("mkfs.ext4", &["-q", "-F", "-m", "0", &device]);
        run("mount", &["-o", "discard", &device, &mounted]);
    });

    let stop = Arc::new(AtomicBool::new(false));
    let writer = std::thread::spawn({
        let (stop, path) = (stop.clone(), mount.join("log"));
        move || {
            let mut f = std::fs::File::create(path).unwrap();
            let (mut n, mut slowest) = (0u64, Duration::ZERO);
            while !stop.load(Ordering::Relaxed) {
                let at = Instant::now();
                f.write_all(&n.to_le_bytes()).unwrap();
                f.sync_all().unwrap();
                slowest = slowest.max(at.elapsed());
                n += 1;
            }
            (n, slowest)
        }
    });
    let started = Instant::now();
    assert!(disks.grow("home", 1024 * MIB).await.unwrap());
    tokio::task::block_in_place(|| {
        machined_lazy::nbd::linux::resize(a.index, 1024 * MIB).unwrap();
        assert_eq!(
            machined_lazy::nbd::linux::size(a.index).unwrap(),
            1024 * MIB
        );
        run("resize2fs", &[&device]);
    });
    let took = started.elapsed();
    // More than it held before.
    let data = vec![7u8; 600 << 20];
    tokio::task::block_in_place(|| {
        let mut f = std::fs::File::create(mount.join("large")).unwrap();
        f.write_all(&data).unwrap();
        f.sync_all().unwrap();
    });
    stop.store(true, Ordering::Relaxed);
    let (n, slowest) = tokio::task::block_in_place(|| writer.join().unwrap());
    eprintln!("grew in {took:?}; {n} writes meanwhile, the slowest {slowest:?}");
    let log = std::fs::read(mount.join("log")).unwrap();
    assert_eq!(log.len() as u64, n * 8);
    tokio::task::block_in_place(|| {
        run("umount", &[&mounted]);
        run("e2fsck", &["-f", "-n", &device]);
    });
    machined_lazy::nbd::linux::disconnect(a.index).unwrap();
}

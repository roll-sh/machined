//! The store end to end against object storage in memory: hosts with their own caches and
//! directories sharing one bucket.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use machined_lazy::cache::{Cache, Plain};
use machined_lazy::crypto::DomainKey;
use machined_lazy::fetch::Fetcher;
use machined_lazy::objects::Memory;
use machined_lazy::{Disks, Store, VolumeSpec};

const CHUNK: u32 = 64 << 10;
const MIB: u64 = 1 << 20;

struct Host {
    dir: tempfile::TempDir,
    store: Arc<Store>,
}

fn host(bucket: &Arc<Memory>, boot: &str) -> Host {
    let dir = tempfile::tempdir().unwrap();
    host_in(dir, bucket, boot)
}

fn host_in(dir: tempfile::TempDir, bucket: &Arc<Memory>, boot: &str) -> Host {
    let cache = Cache::open(&dir.path().join("cache"), u64::MAX, u64::MAX).unwrap();
    let store = Arc::new(Store {
        fetcher: Arc::new(Fetcher::new(bucket.clone(), cache)),
        plain: Arc::new(Plain::new(4 * MIB)),
        chunk: CHUNK,
        packs_soft: machined_lazy::disks::PACKS_SOFT,
        boot: Arc::from(boot),
    });
    Host { dir, store }
}

impl Host {
    fn machine_dir(&self, id: &str) -> std::path::PathBuf {
        self.dir.path().join("m").join(id)
    }

    fn spool(&self) -> std::path::PathBuf {
        self.dir.path().join("spool")
    }

    async fn create(&self, id: &str, domain: &str, key: &Arc<DomainKey>) -> Disks {
        Disks::create(
            self.store.clone(),
            id,
            1,
            domain,
            key.clone(),
            &[
                VolumeSpec {
                    name: "home".into(),
                    size: 16 * MIB,
                },
                VolumeSpec {
                    name: "ckpt".into(),
                    size: 4 * MIB,
                },
            ],
            &self.machine_dir(id),
        )
        .await
        .unwrap()
    }

    /// A full write-back: prepare, upload, settle.
    async fn write_back(&self, d: &Disks) -> machined_lazy::RootAt {
        let p = d
            .prepare(&self.spool(), false)
            .await
            .unwrap()
            .expect("something to write back");
        d.upload(&p).await.unwrap();
        let at = p.root_at;
        d.settle(p).await.unwrap();
        at
    }
}

fn key(n: u8) -> Arc<DomainKey> {
    Arc::new(DomainKey::new(&[n; 32]))
}

fn pattern(seed: u64, len: usize) -> Vec<u8> {
    let mut rng = fastrand::Rng::with_seed(seed);
    (0..len).map(|_| rng.u8(..)).collect()
}

async fn read(d: &Disks, vol: &str, offset: u64, len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    d.volume(vol).unwrap().read(offset, &mut buf).await.unwrap();
    buf
}

#[tokio::test]
async fn a_machine_wakes_elsewhere_fetching_only_what_it_reads() {
    let bucket = Arc::new(Memory::new());
    let a = host(&bucket, "boot-a");
    let k = key(1);
    let d = a.create("m_1", "d_one", &k).await;
    let home = d.volume("home").unwrap().clone();
    // 8 MiB of incompressible data across the disk, and a little memory image.
    let data = pattern(1, 8 * MIB as usize);
    home.write(0, &data).await.unwrap();
    d.volume("ckpt")
        .unwrap()
        .write(MIB, b"memory pages")
        .await
        .unwrap();
    let at = a.write_back(&d).await;
    assert!(!d.dirty(), "every chunk settled");
    let uploaded = bucket.put_bytes.load(Ordering::Relaxed);
    assert!((8 * MIB..9 * MIB).contains(&uploaded), "{uploaded}");

    // Another host adopts the snapshot: only the root and its pages come at once.
    let b = host(&bucket, "boot-b");
    let got_before = bucket.got_bytes.load(Ordering::Relaxed);
    let e = Disks::adopt(
        b.store.clone(),
        "m_1",
        2,
        "d_one",
        k.clone(),
        &b.machine_dir("m_1"),
        at,
    )
    .await
    .unwrap();
    let opened = bucket.got_bytes.load(Ordering::Relaxed) - got_before;
    assert!(opened < 64 << 10, "opening fetched {opened} bytes");
    // A 4 KiB read fetches one chunk, not the disk.
    assert_eq!(
        read(&e, "home", 3 * MIB + 100, 4096).await,
        data[3 * MIB as usize + 100..][..4096]
    );
    let one = bucket.got_bytes.load(Ordering::Relaxed) - got_before - opened;
    assert!(one <= u64::from(CHUNK) + 1024, "a read fetched {one} bytes");
    assert_eq!(read(&e, "ckpt", MIB, 12).await, b"memory pages");
    // Holes are never fetched.
    let gets = bucket.gets.load(Ordering::Relaxed);
    assert_eq!(read(&e, "home", 12 * MIB, 4096).await, vec![0; 4096]);
    assert_eq!(bucket.gets.load(Ordering::Relaxed), gets);
    // Everything else, then: equal to what was written.
    assert_eq!(read(&e, "home", 0, data.len()).await, data);
}

#[tokio::test]
async fn blobs_are_shared_within_an_account_and_never_across_accounts() {
    let bucket = Arc::new(Memory::new());
    let h = host(&bucket, "boot");
    let data = pattern(2, 2 * MIB as usize);
    let (one, two) = (key(1), key(2));

    let a = h.create("m_a", "d_one", &one).await;
    a.volume("home").unwrap().write(0, &data).await.unwrap();
    h.write_back(&a).await;
    let after_a = bucket.put_bytes.load(Ordering::Relaxed);

    // Same account, same bytes: deduplicated against the host's cache (nothing new but the
    // index).
    let b = h.create("m_b", "d_one", &one).await;
    b.volume("home")
        .unwrap()
        .write(4 * MIB, &data)
        .await
        .unwrap();
    let p = b.prepare(&h.spool(), false).await.unwrap().unwrap();
    assert_eq!(p.deduped, p.chunks, "every chunk was already stored");
    assert!(p.new_bytes < 64 << 10, "{}", p.new_bytes);
    // m_b's snapshot names m_a's pack: garbage collection must keep it for m_b too.
    let a_packs = &a.root_at().unwrap().blob.pack;
    assert!(p.root.packs.contains(a_packs));
    b.upload(&p).await.unwrap();
    b.settle(p).await.unwrap();

    // Another account, same bytes: stored again, under other keys.
    let before = bucket.put_bytes.load(Ordering::Relaxed);
    let c = h.create("m_c", "d_two", &two).await;
    c.volume("home").unwrap().write(0, &data).await.unwrap();
    let p = c.prepare(&h.spool(), false).await.unwrap().unwrap();
    assert_eq!(p.deduped, 0);
    assert!(!p.root.packs.contains(a_packs));
    c.upload(&p).await.unwrap();
    c.settle(p).await.unwrap();
    assert!(bucket.put_bytes.load(Ordering::Relaxed) - before >= 2 * MIB);
    assert!(after_a >= 2 * MIB);
    // Nothing in the bucket is plaintext.
    for pack in bucket.packs() {
        let bytes = bucket.object(pack).unwrap();
        assert!(
            !bytes
                .windows(64)
                .any(|w| data.windows(64).next() == Some(w))
        );
    }
}

#[tokio::test]
async fn a_snapshot_is_one_instant_while_writes_go_on() {
    let bucket = Arc::new(Memory::new());
    let h = host(&bucket, "boot");
    let k = key(1);
    let d = h.create("m_1", "d_one", &k).await;
    let home = d.volume("home").unwrap().clone();
    let before = pattern(3, 4 * MIB as usize);
    home.write(0, &before).await.unwrap();
    // Freeze and seal, then write over everything before settling.
    let p = d.prepare(&h.spool(), false).await.unwrap().unwrap();
    let after = pattern(4, 4 * MIB as usize);
    home.write(0, &after).await.unwrap();
    d.upload(&p).await.unwrap();
    let at = p.root_at;
    d.settle(p).await.unwrap();
    // Here: the newest writes, still dirty (written after the freeze).
    assert_eq!(read(&d, "home", 0, after.len()).await, after);
    assert!(d.dirty());
    // The snapshot: exactly the volume at the freeze.
    let other = host(&bucket, "boot2");
    let e = Disks::adopt(
        other.store.clone(),
        "m_1",
        1,
        "d_one",
        k.clone(),
        &other.machine_dir("m_1"),
        at,
    )
    .await
    .unwrap();
    assert_eq!(read(&e, "home", 0, before.len()).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_racing_a_freeze_land_on_one_side_of_it() {
    let bucket = Arc::new(Memory::new());
    let h = host(&bucket, "boot");
    let k = key(1);
    let d = Arc::new(h.create("m_1", "d_one", &k).await);
    let home = d.volume("home").unwrap().clone();
    // Chunk-sized records, each stamped with its round: a snapshot holds every record of a
    // round up to some point and none after.
    let chunks = 32u64;
    for c in 0..chunks {
        home.write(c * u64::from(CHUNK), &vec![1u8; CHUNK as usize])
            .await
            .unwrap();
    }
    let writer = {
        let home = home.clone();
        tokio::spawn(async move {
            for round in 2u8..200 {
                for c in 0..chunks {
                    home.write(c * u64::from(CHUNK), &vec![round; CHUNK as usize])
                        .await
                        .unwrap();
                }
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        })
    };
    let mut roots = Vec::new();
    while !writer.is_finished() || roots.is_empty() {
        let Some(p) = d.prepare(&h.spool(), false).await.unwrap() else {
            continue;
        };
        d.upload(&p).await.unwrap();
        roots.push(p.root_at);
        d.settle(p).await.unwrap();
    }
    writer.await.unwrap();
    assert!(
        roots.len() >= 2,
        "snapshots taken while writing: {}",
        roots.len()
    );
    for (i, at) in roots.into_iter().enumerate() {
        let other = host(&bucket, "boot2");
        let e = Disks::adopt(
            other.store.clone(),
            "m_1",
            1,
            "d_one",
            k.clone(),
            &other.machine_dir("m_1"),
            at,
        )
        .await
        .unwrap();
        let mut rounds = Vec::new();
        for c in 0..chunks {
            let bytes = read(&e, "home", c * u64::from(CHUNK), CHUNK as usize).await;
            assert!(
                bytes.iter().all(|b| *b == bytes[0]),
                "snapshot {i}: chunk {c} is torn"
            );
            rounds.push(bytes[0]);
        }
        // Written in order 0..chunks each round: a later chunk is never in a newer round.
        assert!(
            rounds.windows(2).all(|w| w[0] >= w[1] && w[0] - w[1] <= 1),
            "snapshot {i}: {rounds:?}"
        );
    }
    // And the volume itself holds the last round.
    assert_eq!(read(&d, "home", 0, 1).await, vec![199]);
}

#[tokio::test]
async fn a_crash_at_any_write_back_step_loses_nothing_acknowledged() {
    for crash_after in ["prepare", "upload", "settle"] {
        let bucket = Arc::new(Memory::new());
        let k = key(1);
        let h = host(&bucket, "boot");
        let d = h.create("m_1", "d_one", &k).await;
        let first = pattern(5, 2 * MIB as usize);
        d.volume("home").unwrap().write(0, &first).await.unwrap();
        let settled = h.write_back(&d).await;
        let second = pattern(6, MIB as usize);
        d.volume("home").unwrap().write(MIB, &second).await.unwrap();
        d.flush().await.unwrap();
        let p = d.prepare(&h.spool(), false).await.unwrap().unwrap();
        if crash_after != "prepare" {
            d.upload(&p).await.unwrap();
        }
        if crash_after == "settle" {
            d.settle(p).await.unwrap();
        } else {
            std::mem::forget(p);
        }
        let mut expected = first.clone();
        expected[MIB as usize..2 * MIB as usize].copy_from_slice(&second);
        drop(d);

        // machined dies and comes back on the same boot: everything written is there.
        let Host { dir, .. } = h;
        let h = host_in(dir, &bucket, "boot");
        let d = Disks::open(h.store.clone(), "m_1", k.clone(), &h.machine_dir("m_1"))
            .await
            .unwrap();
        assert_eq!(
            read(&d, "home", 0, expected.len()).await,
            expected,
            "{crash_after}: restart"
        );
        assert_eq!(d.dirty(), crash_after != "settle", "{crash_after}");
        drop(d);

        // The host loses power: what was flushed is there too.
        let Host { dir, .. } = h;
        let h = host_in(dir, &bucket, "another boot");
        let d = Disks::open(h.store.clone(), "m_1", k.clone(), &h.machine_dir("m_1"))
            .await
            .unwrap();
        assert_eq!(
            read(&d, "home", 0, expected.len()).await,
            expected,
            "{crash_after}: reboot"
        );
        // The next write-back takes up whatever wasn't settled.
        if d.dirty() {
            h.write_back(&d).await;
        }
        let at = d.root_at().unwrap();
        assert!(at.seq > settled.seq);

        // The host is gone: another restores from the last settled snapshot.
        let other = host(&bucket, "boot3");
        let e = Disks::adopt(
            other.store.clone(),
            "m_1",
            2,
            "d_one",
            k.clone(),
            &other.machine_dir("m_1"),
            at,
        )
        .await
        .unwrap();
        assert_eq!(
            read(&e, "home", 0, expected.len()).await,
            expected,
            "{crash_after}: restored"
        );
    }
}

#[tokio::test]
async fn unflushed_writes_may_go_with_the_power_but_flushed_ones_never_do() {
    let bucket = Arc::new(Memory::new());
    let k = key(1);
    let h = host(&bucket, "boot");
    let d = h.create("m_1", "d_one", &k).await;
    let home = d.volume("home").unwrap().clone();
    home.write(0, &[7; 4096]).await.unwrap();
    d.flush().await.unwrap();
    home.write(MIB, &[8; 4096]).await.unwrap();
    drop(home);
    drop(d);
    let Host { dir, .. } = h;
    let h = host_in(dir, &bucket, "after power loss");
    let d = Disks::open(h.store.clone(), "m_1", k.clone(), &h.machine_dir("m_1"))
        .await
        .unwrap();
    assert_eq!(read(&d, "home", 0, 4096).await, vec![7; 4096]);
    // Never flushed: the durable map doesn't know it, so its chunk reads as it was.
    assert_eq!(read(&d, "home", MIB, 4096).await, vec![0; 4096]);
}

#[tokio::test]
async fn a_failed_upload_keeps_everything_dirty_and_out_of_the_cache() {
    let bucket = Arc::new(Memory::new());
    let k = key(1);
    let h = host(&bucket, "boot");
    let d = h.create("m_1", "d_one", &k).await;
    d.volume("home")
        .unwrap()
        .write(0, &pattern(9, MIB as usize))
        .await
        .unwrap();
    bucket.fail_puts.store(true, Ordering::SeqCst);
    let p = d.prepare(&h.spool(), false).await.unwrap().unwrap();
    assert!(d.upload(&p).await.is_err());
    d.abandon(p, &[]);
    assert!(d.dirty());
    // Nothing that isn't in object storage is ever in the cache (it could be evicted).
    assert_eq!(h.store.cache().stats().blobs, 0);
    bucket.fail_puts.store(false, Ordering::SeqCst);
    h.write_back(&d).await;
    assert!(!d.dirty());
    assert!(h.store.cache().stats().blobs > 0);
}

/// Two copies of a machine start from its snapshot, share its chunks (nothing is uploaded again),
/// and then each goes its own way: neither sees what the other, or the original, writes.
#[tokio::test]
async fn copies_of_a_machine_share_its_chunks_and_go_their_own_way() {
    let bucket = Arc::new(Memory::new());
    let k = key(1);
    let a = host(&bucket, "a");
    let d = a.create("m_1", "d_one", &k).await;
    let bytes = pattern(3, 8 * MIB as usize);
    d.volume("home").unwrap().write(0, &bytes).await.unwrap();
    let at = a.write_back(&d).await;
    let packs = bucket.packs().len();

    let copy = async |id: &str, of: &str| {
        let (k, dir) = (k.clone(), a.machine_dir(id));
        Disks::adopt_from(a.store.clone(), id, of, 1, "d_one", k, &dir, at).await
    };
    // Only by the name of the machine it's of.
    assert!(copy("m_2", "m_2").await.is_err());
    let (two, three) = (
        copy("m_2", "m_1").await.unwrap(),
        copy("m_3", "m_1").await.unwrap(),
    );
    assert_eq!(read(&two, "home", 0, bytes.len()).await, bytes);
    let own = pattern(9, MIB as usize);
    two.volume("home").unwrap().write(0, &own).await.unwrap();
    let after = a.write_back(&two).await;
    assert!(after.seq > at.seq);
    assert_eq!(bucket.packs().len(), packs + 1, "only what it wrote");
    for other in [&d, &three] {
        assert_eq!(read(other, "home", 0, bytes.len()).await, bytes);
    }

    // Its own snapshot is its own: another host wakes it from that, by its name.
    let b = host(&bucket, "b");
    let (k, dir) = (k.clone(), b.machine_dir("m_2"));
    let woken = Disks::adopt(b.store.clone(), "m_2", 2, "d_one", k, &dir, after)
        .await
        .unwrap();
    assert_eq!(read(&woken, "home", 0, own.len()).await, own);
    let rest = own.len();
    assert_eq!(
        read(&woken, "home", rest as u64, bytes.len() - rest).await,
        bytes[rest..]
    );
}

#[tokio::test]
async fn an_outage_of_object_storage_is_a_slow_disk_not_a_broken_one() {
    let bucket = Arc::new(Memory::new());
    let k = key(1);
    let a = host(&bucket, "a");
    let d = a.create("m_1", "d_one", &k).await;
    let bytes = pattern(3, MIB as usize);
    d.volume("home").unwrap().write(0, &bytes).await.unwrap();
    let at = a.write_back(&d).await;

    let b = host(&bucket, "b");
    let dir = b.machine_dir("m_1");
    let woken = Disks::adopt(b.store.clone(), "m_1", 2, "d_one", k.clone(), &dir, at)
        .await
        .unwrap();
    // Three failures in a row, then it answers: the read only took longer.
    bucket.fail_gets.store(3, Ordering::SeqCst);
    assert_eq!(read(&woken, "home", 0, 4096).await, bytes[..4096]);

    // An outage longer than a read waits is an error, and only while it lasts.
    let c = tempfile::tempdir().unwrap();
    let cache = Cache::open(&c.path().join("cache"), u64::MAX, u64::MAX).unwrap();
    let store = Arc::new(Store {
        fetcher: Arc::new(
            Fetcher::new(bucket.clone(), cache).with_patience(std::time::Duration::ZERO),
        ),
        plain: Arc::new(Plain::new(4 * MIB)),
        chunk: CHUNK,
        packs_soft: machined_lazy::disks::PACKS_SOFT,
        boot: Arc::from("c"),
    });
    let woken = Disks::adopt(store, "m_1", 3, "d_one", k, &c.path().join("m"), at)
        .await
        .unwrap();
    let home = woken.volume("home").unwrap();
    let mut buf = vec![0u8; 4096];
    bucket.fail_gets.store(u64::MAX, Ordering::SeqCst);
    assert!(home.read(0, &mut buf).await.is_err());
    bucket.fail_gets.store(0, Ordering::SeqCst);
    home.read(0, &mut buf).await.unwrap();
    assert_eq!(buf, bytes[..4096]);
}

#[tokio::test]
async fn a_read_dropped_halfway_never_answers_the_next_one() {
    let bucket = Arc::new(Memory::shaped(std::time::Duration::from_millis(50), 0));
    let k = key(1);
    let a = host(&bucket, "a");
    let d = a.create("m_1", "d_one", &k).await;
    let bytes = pattern(4, CHUNK as usize);
    d.volume("home").unwrap().write(0, &bytes).await.unwrap();
    let at = a.write_back(&d).await;
    let b = host(&bucket, "b");
    let dir = b.machine_dir("m_1");
    let woken = Disks::adopt(b.store.clone(), "m_1", 2, "d_one", k, &dir, at)
        .await
        .unwrap();
    let home = woken.volume("home").unwrap().clone();
    // The pack is gone while a read of it is under way and dropped, then back.
    let blob = home.base(0).unwrap();
    let object = bucket.object(blob.pack).unwrap();
    let mut buf = vec![0u8; 4096];
    let dropped =
        tokio::time::timeout(std::time::Duration::from_millis(10), home.read(0, &mut buf)).await;
    assert!(dropped.is_err());
    bucket.delete(blob.pack);
    let _ = home.read(0, &mut buf).await;
    bucket.restore(blob.pack, object);
    home.read(0, &mut buf).await.unwrap();
    assert_eq!(buf, bytes[..4096]);
}

#[tokio::test]
async fn a_root_names_every_pack_it_needs_so_collecting_the_rest_breaks_nothing() {
    let bucket = Arc::new(Memory::new());
    let k = key(1);
    let h = host(&bucket, "boot");
    let d = h.create("m_1", "d_one", &k).await;
    let home = d.volume("home").unwrap().clone();
    let mut expected = vec![0u8; 16 * MIB as usize];
    let mut roots = Vec::new();
    for round in 0..6u64 {
        let at = (round % 2) * 3 * MIB;
        let bytes = pattern(100 + round, MIB as usize);
        home.write(at, &bytes).await.unwrap();
        expected[at as usize..(at + MIB) as usize].copy_from_slice(&bytes);
        let p = d.prepare(&h.spool(), false).await.unwrap().unwrap();
        d.upload(&p).await.unwrap();
        roots.push((p.root_at, p.root.packs.clone()));
        d.settle(p).await.unwrap();
    }
    // Keep only the newest snapshot: delete every pack it doesn't name (the control plane's
    // collection, by reference).
    let (newest, keep) = roots.last().unwrap().clone();
    for pack in bucket.packs() {
        if !keep.contains(&pack) {
            bucket.delete(pack);
        }
    }
    assert!(bucket.packs().len() < 6, "old packs went");
    let other = host(&bucket, "b");
    let e = Disks::adopt(
        other.store.clone(),
        "m_1",
        2,
        "d_one",
        k.clone(),
        &other.machine_dir("m_1"),
        newest,
    )
    .await
    .unwrap();
    assert_eq!(read(&e, "home", 0, expected.len()).await, expected);
}

#[tokio::test]
async fn a_machine_writing_a_little_at_a_time_keeps_its_packs_few() {
    const SOFT: usize = 16;
    let bucket = Arc::new(Memory::new());
    let k = key(1);
    let mut h = host(&bucket, "boot");
    let mut store = Store {
        fetcher: h.store.fetcher.clone(),
        plain: h.store.plain.clone(),
        chunk: h.store.chunk,
        packs_soft: SOFT,
        boot: h.store.boot.clone(),
    };
    std::mem::swap(Arc::get_mut(&mut h.store).unwrap(), &mut store);
    let rounds = SOFT as u64 * 3;
    let d = Disks::create(
        h.store.clone(),
        "m_1",
        1,
        "d_one",
        k.clone(),
        &[VolumeSpec {
            name: "home".into(),
            size: rounds * u64::from(CHUNK),
        }],
        &h.machine_dir("m_1"),
    )
    .await
    .unwrap();
    let home = d.volume("home").unwrap().clone();
    // Each write-back writes one chunk no other does: without repacking, every pack stays
    // live and the root names one more each time.
    let mut newest = None;
    let mut most = 0;
    let mut repacked = 0;
    for round in 0..rounds {
        home.write(round * u64::from(CHUNK), &pattern(round, 4096))
            .await
            .unwrap();
        let p = d.prepare(&h.spool(), false).await.unwrap().unwrap();
        d.upload(&p).await.unwrap();
        most = most.max(p.root.packs.len());
        repacked += p.repacked;
        newest = Some((p.root_at, p.root.packs.clone()));
        d.settle(p).await.unwrap();
    }
    assert!(most <= SOFT + 1, "a root reached {most} packs");
    assert!(repacked > 0, "nothing was repacked");
    let (at, keep) = newest.unwrap();
    assert!(keep.len() <= SOFT, "{} packs", keep.len());
    // Collect every pack the newest root doesn't name, then wake elsewhere: every chunk reads
    // back.
    for pack in bucket.packs() {
        if !keep.contains(&pack) {
            bucket.delete(pack);
        }
    }
    let other = host(&bucket, "b");
    let e = Disks::adopt(
        other.store.clone(),
        "m_1",
        2,
        "d_one",
        k.clone(),
        &other.machine_dir("m_1"),
        at,
    )
    .await
    .unwrap();
    for round in 0..rounds {
        assert_eq!(
            read(&e, "home", round * u64::from(CHUNK), 4096).await,
            pattern(round, 4096),
            "chunk {round}"
        );
    }
    // And the host that wrote it keeps going from the copies: its next snapshot names only
    // packs that are still there.
    home.write(0, b"again").await.unwrap();
    let p = d.prepare(&h.spool(), false).await.unwrap().unwrap();
    let stored = bucket.packs();
    assert!(
        p.root
            .packs
            .iter()
            .all(|pk| stored.contains(pk) || p.packs.iter().any(|f| f.id == *pk)),
        "a snapshot after the repack names a collected pack"
    );
}

#[tokio::test]
async fn reads_racing_writes_to_a_chunk_still_being_fetched_see_one_or_the_other() {
    let bucket = Arc::new(Memory::shaped(std::time::Duration::from_millis(20), 0));
    let k = key(1);
    let a = host(&bucket, "a");
    let d = a.create("m_1", "d_one", &k).await;
    d.volume("home")
        .unwrap()
        .write(0, &vec![1u8; 4 * MIB as usize])
        .await
        .unwrap();
    let at = a.write_back(&d).await;
    let b = host(&bucket, "b");
    let e = Arc::new(
        Disks::adopt(
            b.store.clone(),
            "m_1",
            2,
            "d_one",
            k.clone(),
            &b.machine_dir("m_1"),
            at,
        )
        .await
        .unwrap(),
    );
    let home = e.volume("home").unwrap().clone();
    let mut tasks = Vec::new();
    for i in 0..64u64 {
        let home = home.clone();
        tasks.push(tokio::spawn(async move {
            let at = (i % 8) * 4096 + (i / 8) * u64::from(CHUNK);
            if i % 2 == 0 {
                home.write(at, &[2u8; 4096]).await.unwrap();
            } else {
                let mut buf = [0u8; 4096];
                home.read(at, &mut buf).await.unwrap();
                assert!(buf.iter().all(|b| *b == buf[0]) && (buf[0] == 1 || buf[0] == 2));
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    // Every write landed, and the rest of each chunk came from the snapshot.
    for i in (0..64u64).step_by(2) {
        let at = (i % 8) * 4096 + (i / 8) * u64::from(CHUNK);
        assert_eq!(read(&e, "home", at, 4096).await, vec![2u8; 4096]);
    }
    assert_eq!(read(&e, "home", 3 * MIB, 4096).await, vec![1u8; 4096]);
    // One fetch per chunk, however many readers and writers wanted it at once.
    let stats = b.store.fetcher.stats();
    assert!(stats.demand_gets <= 8 + 2, "{stats:?}");
}

#[tokio::test]
async fn a_wake_records_its_working_set_and_the_next_wake_prefetches_it_first() {
    let bucket = Arc::new(Memory::new());
    let k = key(1);
    let a = host(&bucket, "a");
    let d = a.create("m_1", "d_one", &k).await;
    d.volume("home")
        .unwrap()
        .write(0, &pattern(11, 16 * MIB as usize))
        .await
        .unwrap();
    let at = a.write_back(&d).await;

    let b = host(&bucket, "b");
    let e = Disks::adopt(
        b.store.clone(),
        "m_1",
        2,
        "d_one",
        k.clone(),
        &b.machine_dir("m_1"),
        at,
    )
    .await
    .unwrap();
    e.record_hot();
    for mb in [5u64, 1, 9] {
        read(&e, "home", mb * MIB, 4096).await;
    }
    e.finish_hot();
    let p = e
        .prepare(&b.spool(), false)
        .await
        .unwrap()
        .expect("the working set is news");
    assert_eq!(p.root.hot.len(), 3);
    assert_eq!(p.root.hot[0].chunk, (5 * MIB / u64::from(CHUNK)) as u32);
    e.upload(&p).await.unwrap();
    let at = p.root_at;
    e.settle(p).await.unwrap();

    let c = host(&bucket, "c");
    let f = Disks::adopt(
        c.store.clone(),
        "m_1",
        3,
        "d_one",
        k.clone(),
        &c.machine_dir("m_1"),
        at,
    )
    .await
    .unwrap();
    assert_eq!(
        f.first_warmth(),
        (0, 3),
        "a new host's cache holds none of it"
    );
    let got = f.prefetch(&[]).await;
    assert_eq!(got.blobs, 3);
    let gets = bucket.gets.load(Ordering::Relaxed);
    read(&f, "home", 9 * MIB, 4096).await;
    assert_eq!(
        bucket.gets.load(Ordering::Relaxed),
        gets,
        "prefetched, so no fetch"
    );
    assert_eq!(f.first_warmth(), (3, 3));

    // Back on the host it last ran on: its cache still holds what it read first.
    let again = Disks::adopt(
        b.store.clone(),
        "m_1",
        4,
        "d_one",
        k.clone(),
        &b.dir.path().join("again"),
        at,
    )
    .await
    .unwrap();
    assert_eq!(again.first_warmth(), (3, 3));
}

#[tokio::test]
async fn a_volume_grows_in_use_whatever_its_write_back_is_doing() {
    let bucket = Arc::new(Memory::new());
    let k = key(1);
    let h = host(&bucket, "boot");
    let d = h.create("m_1", "d_one", &k).await;
    let home = d.volume("home").unwrap().clone();
    let old = pattern(1, MIB as usize);
    home.write(15 * MIB, &old).await.unwrap();
    // A snapshot of the old size is on its way up as it grows, past its last index page.
    let p = d.prepare(&h.spool(), false).await.unwrap().unwrap();
    assert!(d.grow("home", 96 * MIB).await.unwrap());
    assert!(!d.grow("home", 96 * MIB).await.unwrap(), "it's that size");
    assert!(!d.grow("home", 32 * MIB).await.unwrap(), "never smaller");
    assert_eq!(home.size(), 96 * MIB);
    let new = pattern(2, MIB as usize);
    home.write(90 * MIB, &new).await.unwrap();
    d.upload(&p).await.unwrap();
    d.settle(p).await.unwrap();
    let good = async |d: &Disks, when: &str| {
        assert_eq!(d.volume("home").unwrap().size(), 96 * MIB, "{when}");
        assert_eq!(read(d, "home", 15 * MIB, old.len()).await, old, "{when}");
        assert_eq!(read(d, "home", 90 * MIB, new.len()).await, new, "{when}");
        assert_eq!(read(d, "home", 40 * MIB, 4096).await, [0; 4096], "{when}");
    };
    good(&d, "settled").await;
    assert!(home.write(96 * MIB - 1, &[1; 2]).await.is_err());
    d.flush().await.unwrap();
    drop((home, d));

    // The power goes: its newest snapshot is still the smaller one.
    let Host { dir, .. } = h;
    let h = host_in(dir, &bucket, "another boot");
    let d = Disks::open(h.store.clone(), "m_1", k.clone(), &h.machine_dir("m_1"))
        .await
        .unwrap();
    good(&d, "after a power loss").await;
    let at = h.write_back(&d).await;
    let other = host(&bucket, "boot3");
    let e = Disks::adopt(
        other.store.clone(),
        "m_1",
        2,
        "d_one",
        k.clone(),
        &other.machine_dir("m_1"),
        at,
    )
    .await
    .unwrap();
    good(&e, "elsewhere").await;
}

#[tokio::test]
async fn a_small_write_to_a_chunk_just_written_back_needs_nothing_of_the_snapshot() {
    let bucket = Arc::new(Memory::new());
    let h = host(&bucket, "boot");
    let d = h.create("m_1", "d_one", &key(1)).await;
    let home = d.volume("home").unwrap().clone();
    let mut want = pattern(9, 2 * MIB as usize);
    home.write(0, &want).await.unwrap();
    h.write_back(&d).await;
    assert!(!d.dirty(), "it's in the snapshot");
    assert_eq!(home.here_bytes(), 2 * MIB, "and still here");
    // With the snapshot's blobs out of reach, reads and small writes go on.
    std::fs::remove_dir_all(h.dir.path().join("cache")).unwrap();
    let away: Vec<_> = bucket
        .packs()
        .into_iter()
        .map(|p| (p, bucket.object(p).unwrap()))
        .collect();
    away.iter().for_each(|(p, _)| bucket.delete(*p));
    home.write(5000, b"a small write").await.unwrap();
    want[5000..5013].copy_from_slice(b"a small write");
    assert_eq!(read(&d, "home", 0, want.len()).await, want);
    assert!(d.dirty(), "what was written since isn't in the snapshot");
    for (p, object) in away {
        bucket.restore(p, object);
    }
    // Nothing keeps it for good, and then it comes from the snapshot.
    std::fs::create_dir_all(h.dir.path().join("cache")).unwrap();
    h.write_back(&d).await;
    d.drop_here(false).await.unwrap();
    assert_eq!(home.here_bytes(), 2 * MIB, "not for a while");
    d.drop_here(true).await.unwrap();
    assert_eq!(home.here_bytes(), 0);
    assert_eq!(read(&d, "home", 0, want.len()).await, want);
}

/// A filesystem discards what it deletes a few KiB at a time.
#[tokio::test]
async fn a_chunk_discarded_in_parts_costs_nothing_until_all_of_it_is_and_then_its_gone() {
    let bucket = Arc::new(Memory::new());
    let h = host(&bucket, "boot");
    let d = h.create("m_1", "d_one", &key(1)).await;
    let home = d.volume("home").unwrap().clone();
    let want = pattern(9, 2 * MIB as usize);
    home.write(0, &want).await.unwrap();
    h.write_back(&d).await;
    d.drop_here(true).await.unwrap();
    let chunk = u64::from(CHUNK);
    let half = chunk / 2;
    home.discard(0, half).await.unwrap();
    home.discard(half + 100, half - 100).await.unwrap();
    assert!(!d.dirty(), "nothing to write back");
    assert_eq!(
        read(&d, "home", half, 4096).await,
        want[half as usize..half as usize + 4096],
        "a block discarded in part is kept"
    );
    // Written again: it counts as in use until it's discarded again.
    home.write(8192, b"back").await.unwrap();
    home.discard(half, 4096).await.unwrap();
    assert_eq!(read(&d, "home", 8192, 4).await, b"back");
    h.write_back(&d).await;
    assert_eq!(read(&d, "home", 8192, 4).await, b"back");
    home.discard(8192, 4096).await.unwrap();
    assert!(d.dirty(), "all of it is gone");
    assert_eq!(
        read(&d, "home", 0, chunk as usize).await,
        vec![0; chunk as usize]
    );
    assert_eq!(
        read(&d, "home", chunk, MIB as usize).await,
        want[chunk as usize..][..MIB as usize]
    );
    h.write_back(&d).await;
    assert!(home.base(0).is_none(), "and gone from the snapshot");
    // A hole has nothing to discard.
    home.discard(0, chunk).await.unwrap();
    home.discard(4 * MIB, MIB).await.unwrap();
    assert!(!d.dirty());
}

/// Whatever order writes, discards, write-backs, drops and restarts come in, a volume reads as
/// what was written to it, here and from its snapshot on another host.
#[tokio::test]
async fn a_volume_is_what_was_written_whatever_happens_to_its_chunks() {
    const SIZE: usize = 16 * MIB as usize;
    for seed in 0..12u64 {
        let mut rng = fastrand::Rng::with_seed(seed);
        let bucket = Arc::new(Memory::new());
        let k = key(1);
        let h = host(&bucket, "boot");
        let mut d = h.create("m_1", "d_one", &k).await;
        let mut want = vec![0u8; SIZE];
        // Few chunks, so that everything meets everything.
        let span = 6 * CHUNK as usize;
        for step in 0..160 {
            let at = rng.usize(..span);
            let len = match rng.u8(..4) {
                0 => rng.usize(1..CHUNK as usize * 2),
                1 => CHUNK as usize,
                _ => rng.usize(1..8192),
            };
            let at = if rng.u8(..4) == 0 {
                at - at % CHUNK as usize
            } else {
                at
            };
            let home = d.volume("home").unwrap().clone();
            match rng.u8(..10) {
                0..=3 => {
                    let bytes = pattern(seed * 1000 + step, len);
                    home.write(at as u64, &bytes).await.unwrap();
                    want[at..at + len].copy_from_slice(&bytes);
                }
                4 | 5 => {
                    home.zero(at as u64, len as u64).await.unwrap();
                    want[at..at + len].fill(0);
                }
                6 | 7 if d.dirty() => {
                    // Written to while it's on its way.
                    let p = d.prepare(&h.spool(), false).await.unwrap().unwrap();
                    let bytes = pattern(seed * 1000 + step, 4096);
                    home.write(at as u64, &bytes).await.unwrap();
                    want[at..at + 4096].copy_from_slice(&bytes);
                    d.upload(&p).await.unwrap();
                    d.settle(p).await.unwrap();
                }
                8 => d.drop_here(rng.bool()).await.unwrap(),
                9 if rng.u8(..3) == 0 => {
                    drop(home);
                    drop(d);
                    d = Disks::open(h.store.clone(), "m_1", k.clone(), &h.machine_dir("m_1"))
                        .await
                        .unwrap();
                }
                9 => {
                    // What's discarded may be anything until it's written again.
                    home.discard(at as u64, len as u64).await.unwrap();
                    let kept = read(&d, "home", at as u64, len).await;
                    for (now, was) in kept.iter().zip(&want[at..at + len]) {
                        assert!(now == was || *now == 0, "seed {seed}, step {step}");
                    }
                    d.volume("home")
                        .unwrap()
                        .zero(at as u64, len as u64)
                        .await
                        .unwrap();
                    want[at..at + len].fill(0);
                }
                _ => {}
            }
            let got = read(&d, "home", at as u64, len).await;
            assert!(got == want[at..at + len], "seed {seed}, step {step}");
        }
        assert!(read(&d, "home", 0, SIZE).await == want, "seed {seed}");
        d.volume("home").unwrap().write(0, &[7]).await.unwrap();
        want[0] = 7;
        let at = h.write_back(&d).await;
        let other = host(&bucket, "other");
        let dir = other.machine_dir("m_1");
        let e = Disks::adopt(other.store.clone(), "m_1", 1, "d_one", k.clone(), &dir, at)
            .await
            .unwrap();
        assert!(
            read(&e, "home", 0, SIZE).await == want,
            "seed {seed}, elsewhere"
        );
    }
}

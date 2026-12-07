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
    let cache = Arc::new(Cache::open(&dir.path().join("c"), u64::MAX, u64::MAX).unwrap());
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
async fn garbage_ends_the_connection_and_nothing_huge_is_allocated() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(Cache::open(&dir.path().join("c"), u64::MAX, u64::MAX).unwrap());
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

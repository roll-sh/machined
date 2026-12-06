//! What a cold wake's fetch takes: an object of incompressible bytes (a replica's worst case:
//! raw sends are already compressed and encrypted) is uploaded to an S3 endpoint, then fetched
//! back through [`machined::fetch`] (ranged GETs in parallel, hashed in order) into a sink, as a
//! prepare streams it into `zfs receive`. `zfs receive` itself isn't measured here.
//!
//! The bucket must take anonymous PUTs and GETs (MinIO: `MINIO_DEFAULT_BUCKETS=bench:public`):
//!
//! ```text
//! cargo run --release -p machined --example cold_fetch_bench -- http://127.0.0.1:9000/bench 1 10 50
//! ```

use std::time::Instant;

use machined::fetch::{Fetch, fetch};
use machined_proto::Secret;
use sha2::{Digest, Sha256};

const MIB: u64 = 1 << 20;

/// Incompressible bytes, fast: xorshift64*.
fn fill(state: &mut u64, buf: &mut [u8]) {
    for chunk in buf.as_chunks_mut::<8>().0 {
        *state ^= *state >> 12;
        *state ^= *state << 25;
        *state ^= *state >> 27;
        chunk.copy_from_slice(&state.wrapping_mul(0x2545_f491_4f6c_dd1d).to_le_bytes());
    }
}

async fn upload(http: &reqwest::Client, url: &str, bytes: u64) {
    let chunks = futures_util::stream::unfold(
        (0u64, 0x9e37_79b9_7f4a_7c15u64),
        move |(sent, mut s)| async move {
            if sent >= bytes {
                return None;
            }
            let n = (bytes - sent).min(8 * MIB) as usize;
            let mut buf = vec![0u8; n];
            fill(&mut s, &mut buf);
            Some((Ok::<_, std::io::Error>(buf), (sent + n as u64, s)))
        },
    );
    let resp = http
        .put(url)
        .header(reqwest::header::CONTENT_LENGTH, bytes)
        .body(reqwest::Body::wrap_stream(chunks))
        .send()
        .await
        .expect("uploading");
    assert!(resp.status().is_success(), "uploading: {}", resp.status());
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let base = args.next().expect("a bucket URL");
    let sizes: Vec<u64> = args.map(|a| a.parse().expect("sizes in GiB")).collect();
    machined::install_crypto();
    let http = reqwest::Client::new();

    // What hashing alone allows on this CPU (the fetch hashes every byte, in order).
    let mut buf = vec![0u8; (64 * MIB) as usize];
    fill(&mut 1, &mut buf);
    let t = Instant::now();
    let mut h = Sha256::new();
    for _ in 0..16 {
        h.update(&buf);
    }
    let _ = h.finalize();
    let s = t.elapsed().as_secs_f64();
    println!("sha256 alone: {:.0} MB/s", (16 * 64 * MIB) as f64 / s / 1e6);

    for gb in sizes {
        let bytes = gb << 30;
        let url = format!("{base}/bench-{gb}g");
        let t = Instant::now();
        upload(&http, &url, bytes).await;
        let s = t.elapsed().as_secs_f64();
        println!(
            "{gb} GiB uploaded in {s:.1} s ({:.0} MB/s)",
            bytes as f64 / s / 1e6
        );
        let mut shas = vec![];
        for (parallel, part_mb) in [(1, 16), (4, 16), (8, 16), (16, 16), (8, 64)] {
            let how = Fetch {
                parallel,
                part: part_mb * MIB,
            };
            let mut sink = tokio::io::sink();
            let t = Instant::now();
            let got = fetch(&http, &Secret(url.clone()), bytes, how, &mut sink)
                .await
                .expect("fetching");
            let s = t.elapsed().as_secs_f64();
            println!(
                "{gb} GiB fetched, {parallel} ranges of {part_mb} MiB in flight: {s:.2} s ({:.0} MB/s)",
                bytes as f64 / s / 1e6
            );
            shas.push(got.sha256);
        }
        shas.dedup();
        assert_eq!(shas.len(), 1, "every fetch read the same bytes");
        let _ = http.delete(&url).send().await;
    }
}

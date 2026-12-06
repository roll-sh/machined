//! Fetching a replica object from object storage, fast: ranged `GET`s in parallel, written out
//! in order as they come (straight into `zfs receive`, never spooled), hashed on the way so a
//! wrong byte fails the receive's caller, and bounded by the size the object was stored with.
//!
//! One connection to object storage carries far less than a host's network, and `zfs receive`
//! takes its stream in order, so the object is cut into [`Fetch::part`]-sized ranges and up to
//! [`Fetch::parallel`] are in flight at once; each is kept whole in memory until its turn
//! (`parallel × part` at most, 128 MiB by default). A store that ignores `Range` (it answers
//! `200` to the first range) gets one streamed `GET` instead. Each range is retried a few times
//! before the fetch fails.
//!
//! The URL is presigned: a credential. It's never logged, nor in an error (`without_url`).

use std::time::Duration;

use futures_util::StreamExt;
use machined_proto::Secret;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// How an object is fetched.
#[derive(Clone, Copy, Debug)]
pub struct Fetch {
    /// Ranged `GET`s in flight at most.
    pub parallel: usize,
    /// Bytes per ranged `GET`.
    pub part: u64,
}

impl Default for Fetch {
    fn default() -> Fetch {
        Fetch {
            parallel: 8,
            part: 16 << 20,
        }
    }
}

/// Tries per range before the fetch fails.
const TRIES: u32 = 4;
const TIMEOUT: Duration = Duration::from_secs(300);

/// What one fetch did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Fetched {
    /// SHA-256 of the bytes written, lowercase hex.
    pub sha256: String,
    pub bytes: u64,
    /// Ranged `GET`s in flight at most (1 for a single `GET`).
    pub parallel: u32,
}

/// Fetches the object of `bytes` at `url` into `out`, in order. Fails when the store sends
/// more or fewer bytes than `bytes`; the caller compares the hash with the one stored.
pub async fn fetch<W: AsyncWrite + Unpin>(
    http: &reqwest::Client,
    url: &Secret,
    bytes: u64,
    how: Fetch,
    out: &mut W,
) -> Result<Fetched, String> {
    let part = how.part.max(1 << 20);
    let mut hash = Sha256::new();
    if bytes == 0 {
        return Ok(Fetched {
            sha256: hex::encode(hash.finalize()),
            bytes: 0,
            parallel: 1,
        });
    }
    if how.parallel <= 1 || bytes <= part {
        let got = whole(http, url, bytes, &mut hash, out).await?;
        return Ok(Fetched {
            sha256: hex::encode(hash.finalize()),
            bytes: got,
            parallel: 1,
        });
    }
    // The first range also says whether the store takes ranges at all.
    let first_end = part.min(bytes) - 1;
    let first = get(http, url, Some((0, first_end))).await?;
    if first.status() == reqwest::StatusCode::OK {
        let got = drain(first, bytes, &mut hash, out).await?;
        return Ok(Fetched {
            sha256: hex::encode(hash.finalize()),
            bytes: got,
            parallel: 1,
        });
    }
    let first = body(first, first_end + 1).await?;
    hash.update(&first);
    out.write_all(&first)
        .await
        .map_err(|e| format!("writing the stream: {e}"))?;
    drop(first);
    let ranges = (1..bytes.div_ceil(part)).map(|i| (i * part, ((i + 1) * part).min(bytes) - 1));
    // Each range is its own task, so ranges keep downloading while the writer waits on the
    // receive; `buffered` hands them over in order.
    let mut parts = futures_util::stream::iter(ranges)
        .map(|(start, end)| {
            let (http, url) = (http.clone(), url.clone());
            tokio::spawn(async move { range(&http, &url, start, end).await })
        })
        .buffered(how.parallel);
    let mut got = first_end + 1;
    while let Some(chunk) = parts.next().await {
        let chunk = chunk.map_err(|e| format!("fetching a range: {e}"))??;
        got += chunk.len() as u64;
        hash.update(&chunk);
        out.write_all(&chunk)
            .await
            .map_err(|e| format!("writing the stream: {e}"))?;
    }
    if got != bytes {
        return Err(format!("{got} bytes fetched of {bytes}"));
    }
    Ok(Fetched {
        sha256: hex::encode(hash.finalize()),
        bytes: got,
        parallel: u32::try_from(how.parallel).unwrap_or(u32::MAX),
    })
}

async fn get(
    http: &reqwest::Client,
    url: &Secret,
    range: Option<(u64, u64)>,
) -> Result<reqwest::Response, String> {
    let mut request = http.get(url.0.as_str()).timeout(TIMEOUT);
    if let Some((start, end)) = range {
        request = request.header(reqwest::header::RANGE, format!("bytes={start}-{end}"));
    }
    let response = request
        .send()
        .await
        .map_err(|e| format!("fetching a replica object: {}", e.without_url()))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!(
            "fetching a replica object: object storage answered {status}"
        ));
    }
    if range.is_some()
        && status != reqwest::StatusCode::PARTIAL_CONTENT
        && status != reqwest::StatusCode::OK
    {
        return Err(format!(
            "fetching a range: object storage answered {status}"
        ));
    }
    Ok(response)
}

/// One range, whole, retried.
async fn range(
    http: &reqwest::Client,
    url: &Secret,
    start: u64,
    end: u64,
) -> Result<Vec<u8>, String> {
    let mut last = String::new();
    for attempt in 0..TRIES {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(200 << attempt)).await;
        }
        let result = async {
            let response = get(http, url, Some((start, end))).await?;
            if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
                return Err("object storage stopped answering ranges".to_string());
            }
            body(response, end - start + 1).await
        }
        .await;
        match result {
            Ok(b) => return Ok(b),
            Err(e) => last = e,
        }
    }
    Err(last)
}

/// A response's body of exactly `len` bytes.
async fn body(response: reqwest::Response, len: u64) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(usize::try_from(len).unwrap_or(0).min(64 << 20));
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("fetching a replica object: {}", e.without_url()))?;
        if out.len() as u64 + chunk.len() as u64 > len {
            return Err("a range larger than asked for".into());
        }
        out.extend_from_slice(&chunk);
    }
    if out.len() as u64 != len {
        return Err(format!("a range of {} bytes, asked for {len}", out.len()));
    }
    Ok(out)
}

/// One `GET` of the whole object, streamed.
async fn whole<W: AsyncWrite + Unpin>(
    http: &reqwest::Client,
    url: &Secret,
    bytes: u64,
    hash: &mut Sha256,
    out: &mut W,
) -> Result<u64, String> {
    let response = get(http, url, None).await?;
    drain(response, bytes, hash, out).await
}

async fn drain<W: AsyncWrite + Unpin>(
    response: reqwest::Response,
    bytes: u64,
    hash: &mut Sha256,
    out: &mut W,
) -> Result<u64, String> {
    let mut got = 0u64;
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("fetching a replica object: {}", e.without_url()))?;
        got += chunk.len() as u64;
        if got > bytes {
            return Err("a replica object larger than announced".into());
        }
        hash.update(&chunk);
        out.write_all(&chunk)
            .await
            .map_err(|e| format!("writing the stream: {e}"))?;
    }
    if got != bytes {
        return Err(format!(
            "a replica object of {got} bytes, announced as {bytes}"
        ));
    }
    Ok(got)
}

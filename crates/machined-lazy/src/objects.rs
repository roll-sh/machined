//! Object storage as the store sees it: whole packs put once, and byte ranges of packs got.
//!
//! [`Http`] talks to R2 (or any S3) through presigned URLs the control plane hands out
//! ([`Urls`]): the host never holds a bucket credential, and every URL is a [`Secret`] that's
//! never printed. [`Memory`] stands in for tests and benches; its latency and bandwidth can be
//! limited to look like a far-away store.

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use bytes::Bytes;
use futures_util::StreamExt;
use tokio::io::AsyncReadExt;

use crate::format::PackId;
use crate::{Error, Result};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A value nothing may print (a presigned URL).
#[derive(Clone)]
pub struct Secret(pub String);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

pub trait Objects: Send + Sync + 'static {
    /// `len` bytes of `pack` from `offset`, for `machine` (whose domain the pack is in).
    fn get<'a>(
        &'a self,
        machine: &'a str,
        pack: PackId,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes>>;
    /// The last `len` bytes of `pack` (a footer).
    fn tail<'a>(&'a self, machine: &'a str, pack: PackId, len: u64)
    -> BoxFuture<'a, Result<Bytes>>;
    /// Puts the file at `path` (`len` bytes, SHA-256 `sha256`) as `pack`. Object storage
    /// refuses other bytes.
    fn put<'a>(
        &'a self,
        machine: &'a str,
        generation: u64,
        pack: PackId,
        path: &'a Path,
        len: u64,
        sha256: [u8; 32],
    ) -> BoxFuture<'a, Result<()>>;
}

/// Presigned URLs from the control plane.
pub trait Urls: Send + Sync + 'static {
    /// `GET` URLs for packs of the machine's domain (any order; a pack it won't sign is left
    /// out).
    fn get<'a>(
        &'a self,
        machine: &'a str,
        packs: Vec<PackId>,
    ) -> BoxFuture<'a, Result<Vec<(PackId, Secret)>>>;
    /// A `PUT` URL signing the object's length and SHA-256.
    fn put<'a>(
        &'a self,
        machine: &'a str,
        generation: u64,
        pack: PackId,
        len: u64,
        sha256: [u8; 32],
    ) -> BoxFuture<'a, Result<Secret>>;
}

/// The header a `PUT` carries its SHA-256 in (base64), signed into the URL.
pub const CHECKSUM_HEADER: &str = "x-amz-checksum-sha256";
/// How long a `GET` URL is used before a fresh one is asked for (they're signed for longer).
const URL_FRESH: Duration = Duration::from_secs(30 * 60);
const GET_TIMEOUT: Duration = Duration::from_secs(60);

/// Object storage over HTTP, through presigned URLs. With an `io` runtime every request runs
/// there (its connections too), whichever runtime asked: a volume's reads must never wait on
/// a runtime that may itself be waiting on that volume (nbd's `spawn_serving`).
pub struct Http {
    inner: Arc<HttpInner>,
    io: Option<tokio::runtime::Handle>,
}

struct HttpInner {
    client: reqwest::Client,
    urls: Arc<dyn Urls>,
    known: Mutex<HashMap<PackId, (Secret, Instant)>>,
}

impl Http {
    pub fn new(
        client: reqwest::Client,
        urls: Arc<dyn Urls>,
        io: Option<tokio::runtime::Handle>,
    ) -> Http {
        Http {
            inner: Arc::new(HttpInner {
                client,
                urls,
                known: Mutex::default(),
            }),
            io,
        }
    }

    /// URLs the control plane already sent (a prepare's), used before asking.
    pub fn learn(&self, urls: impl IntoIterator<Item = (PackId, Secret)>) {
        self.inner.learn(urls);
    }

    async fn on_io<T, F>(&self, f: impl FnOnce(Arc<HttpInner>) -> F) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let fut = f(self.inner.clone());
        match &self.io {
            Some(io) => io.spawn(fut).await.map_err(|_| Error::Closed)?,
            None => fut.await,
        }
    }
}

impl Objects for Http {
    fn get<'a>(
        &'a self,
        machine: &'a str,
        pack: PackId,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes>> {
        let machine = machine.to_string();
        Box::pin(self.on_io(move |h| async move { h.get(&machine, pack, offset, len).await }))
    }

    fn tail<'a>(
        &'a self,
        machine: &'a str,
        pack: PackId,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes>> {
        let machine = machine.to_string();
        Box::pin(self.on_io(move |h| async move { h.tail(&machine, pack, len).await }))
    }

    fn put<'a>(
        &'a self,
        machine: &'a str,
        generation: u64,
        pack: PackId,
        path: &'a Path,
        len: u64,
        sha256: [u8; 32],
    ) -> BoxFuture<'a, Result<()>> {
        let (machine, path) = (machine.to_string(), path.to_path_buf());
        Box::pin(self.on_io(move |h| async move {
            h.put(&machine, generation, pack, &path, len, sha256).await
        }))
    }
}

impl HttpInner {
    fn learn(&self, urls: impl IntoIterator<Item = (PackId, Secret)>) {
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        for (pack, url) in urls {
            known.insert(pack, (url, Instant::now()));
        }
    }

    async fn url(&self, machine: &str, pack: PackId) -> Result<Secret> {
        if let Some((url, at)) = self
            .known
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&pack)
            && at.elapsed() < URL_FRESH
        {
            return Ok(url.clone());
        }
        let got = self.urls.get(machine, vec![pack]).await?;
        let url = got
            .into_iter()
            .find(|(p, _)| *p == pack)
            .map(|(_, u)| u)
            .ok_or_else(|| Error::Missing(format!("no URL for pack {}", pack.hex())))?;
        self.learn([(pack, url.clone())]);
        Ok(url)
    }

    async fn ranged(
        &self,
        machine: &str,
        pack: PackId,
        range: String,
        want: Option<u64>,
    ) -> Result<Bytes> {
        let url = self.url(machine, pack).await?;
        let response = self
            .client
            .get(url.0.as_str())
            .header(reqwest::header::RANGE, range)
            .timeout(GET_TIMEOUT)
            .send()
            .await
            .map_err(|e| {
                Error::Remote(format!("fetching pack {}: {}", pack.hex(), e.without_url()))
            })?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(Error::Missing(format!(
                "pack {} isn't in object storage",
                pack.hex()
            )));
        }
        if status == reqwest::StatusCode::FORBIDDEN {
            // A URL past its life: forget it so the next try asks again.
            self.known
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&pack);
        }
        if status != reqwest::StatusCode::PARTIAL_CONTENT {
            return Err(Error::Remote(format!(
                "fetching pack {}: object storage answered {status}",
                pack.hex()
            )));
        }
        let limit = want.unwrap_or(16 << 20) as usize;
        let mut body = Vec::with_capacity(limit.min(32 << 20));
        let mut stream = response.bytes_stream();
        while let Some(part) = stream.next().await {
            let part = part.map_err(|e| {
                Error::Remote(format!("fetching pack {}: {}", pack.hex(), e.without_url()))
            })?;
            if body.len() + part.len() > limit {
                return Err(Error::Remote(format!(
                    "pack {} sent more than asked",
                    pack.hex()
                )));
            }
            body.extend_from_slice(&part);
        }
        if want.is_some_and(|w| body.len() as u64 != w) {
            return Err(Error::Remote(format!(
                "pack {} sent {} bytes, not {}",
                pack.hex(),
                body.len(),
                want.unwrap_or(0)
            )));
        }
        Ok(Bytes::from(body))
    }
}

impl Objects for HttpInner {
    fn get<'a>(
        &'a self,
        machine: &'a str,
        pack: PackId,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes>> {
        Box::pin(async move {
            if len == 0 {
                return Ok(Bytes::new());
            }
            let range = format!("bytes={offset}-{}", offset + len - 1);
            self.ranged(machine, pack, range, Some(len)).await
        })
    }

    fn tail<'a>(
        &'a self,
        machine: &'a str,
        pack: PackId,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes>> {
        Box::pin(async move {
            self.ranged(machine, pack, format!("bytes=-{len}"), Some(len))
                .await
        })
    }

    fn put<'a>(
        &'a self,
        machine: &'a str,
        generation: u64,
        pack: PackId,
        path: &'a Path,
        len: u64,
        sha256: [u8; 32],
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let url = self
                .urls
                .put(machine, generation, pack, len, sha256)
                .await?;
            let file = tokio::fs::File::open(path).await?;
            let chunks = futures_util::stream::unfold(Some(file), |file| async move {
                let mut file = file?;
                let mut buf = vec![0u8; 1 << 20];
                match file.read(&mut buf).await {
                    Ok(0) => None,
                    Ok(n) => {
                        buf.truncate(n);
                        Some((Ok::<_, std::io::Error>(buf), Some(file)))
                    }
                    Err(e) => Some((Err(e), None)),
                }
            });
            let checksum = base64::engine::general_purpose::STANDARD.encode(sha256);
            let response = self
                .client
                .put(url.0.as_str())
                .header(reqwest::header::CONTENT_LENGTH, len)
                .header(CHECKSUM_HEADER, checksum)
                .body(reqwest::Body::wrap_stream(chunks))
                .timeout(Duration::from_secs(3600))
                .send()
                .await
                .map_err(|e| {
                    Error::Remote(format!(
                        "uploading pack {}: {}",
                        pack.hex(),
                        e.without_url()
                    ))
                })?;
            if !response.status().is_success() {
                return Err(Error::Remote(format!(
                    "uploading pack {}: object storage answered {}",
                    pack.hex(),
                    response.status()
                )));
            }
            Ok(())
        })
    }
}

/// Packs in memory, for tests and benches. `latency` is added to every request and
/// `bytes_per_sec` (0: unlimited) shapes every transfer, all requests sharing it, as one link.
#[derive(Default)]
pub struct Memory {
    packs: Mutex<HashMap<PackId, Bytes>>,
    pub latency: Duration,
    pub bytes_per_sec: u64,
    link: tokio::sync::Mutex<()>,
    pub gets: AtomicU64,
    pub got_bytes: AtomicU64,
    pub puts: AtomicU64,
    pub put_bytes: AtomicU64,
    /// Fail every put (an outage), for tests.
    pub fail_puts: std::sync::atomic::AtomicBool,
    /// Fail this many gets, then answer (an outage that ends), for tests.
    pub fail_gets: AtomicU64,
    /// Never answer this machine's gets (a control plane that signs none for it), for tests.
    pub unanswered: Mutex<Option<String>>,
}

impl Memory {
    pub fn new() -> Memory {
        Memory::default()
    }

    pub fn shaped(latency: Duration, bytes_per_sec: u64) -> Memory {
        Memory {
            latency,
            bytes_per_sec,
            ..Memory::default()
        }
    }

    pub fn packs(&self) -> Vec<PackId> {
        self.packs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .copied()
            .collect()
    }

    pub fn delete(&self, pack: PackId) {
        self.packs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&pack);
    }

    pub fn restore(&self, pack: PackId, object: Bytes) {
        self.packs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(pack, object);
    }

    pub fn object(&self, pack: PackId) -> Option<Bytes> {
        self.packs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&pack)
            .cloned()
    }

    async fn transfer(&self, bytes: u64) {
        if !self.latency.is_zero() {
            tokio::time::sleep(self.latency).await;
        }
        if self.bytes_per_sec > 0 {
            // One link: transfers queue behind each other at its rate.
            let _link = self.link.lock().await;
            let secs = bytes as f64 / self.bytes_per_sec as f64;
            tokio::time::sleep(Duration::from_secs_f64(secs)).await;
        }
    }
}

impl Objects for Memory {
    fn get<'a>(
        &'a self,
        machine: &'a str,
        pack: PackId,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes>> {
        Box::pin(async move {
            let unanswered = self
                .unanswered
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_deref()
                == Some(machine);
            if unanswered {
                std::future::pending::<()>().await;
            }
            let object = self.object(pack).ok_or_else(|| {
                Error::Missing(format!("pack {} isn't in object storage", pack.hex()))
            })?;
            let end = offset
                .checked_add(len)
                .filter(|e| *e <= object.len() as u64)
                .ok_or_else(|| {
                    Error::Remote(format!("a range past the end of pack {}", pack.hex()))
                })?;
            self.transfer(len).await;
            let failing = self
                .fail_gets
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
            if failing.is_ok() {
                return Err(Error::Remote("object storage is down (test)".into()));
            }
            self.gets.fetch_add(1, Ordering::Relaxed);
            self.got_bytes.fetch_add(len, Ordering::Relaxed);
            Ok(object.slice(offset as usize..end as usize))
        })
    }

    fn tail<'a>(
        &'a self,
        machine: &'a str,
        pack: PackId,
        len: u64,
    ) -> BoxFuture<'a, Result<Bytes>> {
        Box::pin(async move {
            let size = self
                .object(pack)
                .ok_or_else(|| {
                    Error::Missing(format!("pack {} isn't in object storage", pack.hex()))
                })?
                .len() as u64;
            self.get(machine, pack, size.saturating_sub(len), len.min(size))
                .await
        })
    }

    fn put<'a>(
        &'a self,
        _: &'a str,
        _: u64,
        pack: PackId,
        path: &'a Path,
        len: u64,
        sha256: [u8; 32],
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.fail_puts.load(Ordering::SeqCst) {
                return Err(Error::Remote("object storage is down (test)".into()));
            }
            let body = tokio::fs::read(path).await?;
            use sha2::Digest;
            if body.len() as u64 != len || <[u8; 32]>::from(sha2::Sha256::digest(&body)) != sha256 {
                return Err(Error::Remote(
                    "object storage refused bytes that aren't the ones signed".into(),
                ));
            }
            self.transfer(len).await;
            self.puts.fetch_add(1, Ordering::Relaxed);
            self.put_bytes.fetch_add(len, Ordering::Relaxed);
            self.packs
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(pack, Bytes::from(body));
            Ok(())
        })
    }
}

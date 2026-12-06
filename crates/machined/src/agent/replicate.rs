//! Replication (docs/moves.md §2): every interval each running machine is snapshotted and the
//! increment since its last upload (a full send when there's no chain at its generation, or the
//! chain is a day old) goes to object storage, still encrypted. A sleeping or stopped machine
//! goes up once when it comes to rest (a sleeping one's checkpoint with it), marked
//! `resting_seq`: that object holds it whole, so the control plane may evict its copy here once
//! it verified the chain (docs/cache.md in the machines repo). Each `PUT` carries the object's
//! SHA-256 as `x-amz-checksum-sha256` (signed into the URL): object storage refuses other bytes
//! and keeps the checksum for the control plane's check. Uploads never hold a machine's lock:
//! only taking the snapshot does, and a busy machine waits for the next round.
//!
//! And the spot interruption watch: an AWS host told it's going away says `leaving` and pushes
//! a last increment of every machine at once.

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime};

use base64::Engine;
use futures_util::StreamExt;
use machined_proto::{HostMessage, MachineState, ReplicaObject, Secret};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, info, warn};

use super::Agent;
use super::target::SPOOL;
use crate::config::backoff;
use crate::runtime::Runtime;
use crate::storage::replica_snapshot;
use crate::store::{Chain, Stored};

/// The header a `PUT` carries its object's SHA-256 in (base64): signed into the presigned URL
/// by the control plane.
pub const CHECKSUM_HEADER: &str = "x-amz-checksum-sha256";
/// A chain restarts from a full send once a day.
const FULL_EVERY: i64 = 86_400;
/// Replica snapshots kept per machine (the newest is the next increment's base).
const KEEP: usize = 3;
/// Machines uploading at once (all at once when the host is leaving).
const AT_ONCE: usize = 4;
/// How long an upload waits for its URL.
const URL_WAIT: Duration = Duration::from_secs(60);
/// Backoff for a machine whose upload failed.
const BACKOFF_BASE: Duration = Duration::from_secs(30);
const BACKOFF_CAP: Duration = Duration::from_secs(30 * 60);
const IMDS_EVERY: Duration = Duration::from_secs(5);
const LEAVING_RESEND: Duration = Duration::from_secs(30);

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// What one upload took: its snapshot and the object it became.
struct Taken {
    name: String,
    base: Option<(u64, String)>,
    object: ReplicaObject,
    record_seq: u64,
}

impl<R: Runtime> Agent<R> {
    /// Every `every` (or sooner when woken), uploads what changed. Never returns but on a
    /// store failure.
    pub async fn replicate_loop(self: std::sync::Arc<Self>, every: Duration) -> anyhow::Result<()> {
        let failures: Mutex<HashMap<String, (u32, Instant)>> = Mutex::default();
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = self.replicate_now.notified() => {}
            }
            let leaving = self.leaving.load(Ordering::SeqCst);
            let due = self.due(&failures, leaving)?;
            let at_once = if leaving { None } else { Some(AT_ONCE) };
            let this = &*self;
            futures_util::stream::iter(due)
                .for_each_concurrent(at_once, |m| {
                    let failures = &failures;
                    async move {
                        let id = m.spec.id.clone();
                        match this.replicate(&m).await {
                            Ok(()) => {
                                failures
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&id);
                            }
                            Err(e) => {
                                let mut failures =
                                    failures.lock().unwrap_or_else(|e| e.into_inner());
                                let attempt = failures.get(&id).map_or(0, |(a, _)| *a);
                                let wait = backoff(BACKOFF_BASE, BACKOFF_CAP, attempt);
                                warn!(machine = %id, error = %e, retry_in = ?wait, "replicating");
                                failures.insert(id, (attempt + 1, Instant::now() + wait));
                            }
                        }
                    }
                })
                .await;
        }
    }

    /// Machines with something to upload: running ones, and sleeping or stopped ones not up as
    /// they rest now. Skips those backing off, unless the host is leaving, and those being
    /// evicted.
    fn due(
        &self,
        failures: &Mutex<HashMap<String, (u32, Instant)>>,
        leaving: bool,
    ) -> anyhow::Result<Vec<Stored>> {
        let failures = failures.lock().unwrap_or_else(|e| e.into_inner());
        let shared = self.shared();
        let mut due = Vec::new();
        for m in shared.store.machines()? {
            let chain = shared.store.chain(&m.spec.id)?;
            let wanted = match m.record.state {
                MachineState::Running => true,
                MachineState::Sleeping | MachineState::Stopped => {
                    chain.generation != m.spec.generation || chain.record_seq != m.record.seq
                }
                _ => false,
            } && shared.store.evicting(&m.spec.id)?.is_none();
            let waiting = failures
                .get(&m.spec.id)
                .is_some_and(|(_, until)| Instant::now() < *until);
            if wanted && (leaving || !waiting) {
                due.push(m);
            }
        }
        Ok(due)
    }

    async fn replicate(&self, m: &Stored) -> Result<(), String> {
        let id = m.spec.id.as_str();
        let Some(taken) = self.take(id).await? else {
            return Ok(());
        };
        let spool = self.config.data_dir.join(SPOOL);
        std::fs::create_dir_all(&spool).map_err(|e| format!("making the spool: {e}"))?;
        let path = spool.join(format!("{id}-{}.out", taken.object.seq));
        let result = self.upload(&taken, &path).await;
        let _ = std::fs::remove_file(&path);
        match result {
            Ok(object) => {
                debug!(
                    machine = id,
                    seq = object.seq,
                    bytes = object.bytes,
                    full = object.base_seq.is_none(),
                    "replica stored"
                );
                self.stored(id, &taken, &object)
                    .map_err(|e| e.to_string())?;
                self.send(HostMessage::ReplicaStored(object));
                self.prune(id).await;
                Ok(())
            }
            Err(e) => {
                if let Err(d) = self.storage.destroy_snapshot(id, &taken.name).await {
                    warn!(machine = id, error = %d, "dropping a snapshot whose upload failed");
                }
                Err(e)
            }
        }
    }

    /// Takes the snapshot under the machine's lock (a moment). `None` when the machine is busy
    /// or no longer wants one.
    async fn take(&self, id: &str) -> Result<Option<Taken>, String> {
        let lock = self.machine_lock(id);
        let Ok(_guard) = lock.try_lock() else {
            return Ok(None);
        };
        let store_err = |e: anyhow::Error| e.to_string();
        let Some(m) = self.shared().store.machine(id).map_err(store_err)? else {
            return Ok(None);
        };
        let resting = matches!(
            m.record.state,
            MachineState::Sleeping | MachineState::Stopped
        );
        if !(resting || m.record.state == MachineState::Running)
            || self
                .shared()
                .store
                .evicting(id)
                .map_err(store_err)?
                .is_some()
        {
            return Ok(None);
        }
        let mut chain = self.shared().store.chain(id).map_err(store_err)?;
        let snapshots = self.storage.snapshots(id).await.map_err(|e| e.message)?;
        let base = chain
            .last
            .clone()
            .filter(|_| chain.generation == m.spec.generation)
            .filter(|_| now_secs() - chain.full_at < FULL_EVERY)
            .filter(|(_, snapshot)| snapshots.contains(snapshot));
        let seq = chain.seq + 1;
        let name = replica_snapshot(seq);
        self.storage
            .snapshot(id, &name)
            .await
            .map_err(|e| e.message)?;
        // The seq is used now, whatever happens to the upload: an object is never two things.
        chain.seq = seq;
        self.shared()
            .store
            .set_chain(id, &chain)
            .map_err(store_err)?;
        Ok(Some(Taken {
            object: ReplicaObject {
                machine: id.to_string(),
                generation: m.spec.generation,
                seq,
                base_seq: base.as_ref().map(|(s, _)| *s),
                bytes: 0,
                sha256: None,
                resting_seq: resting.then_some(m.record.seq),
            },
            name,
            base,
            record_seq: m.record.seq,
        }))
    }

    /// Spools the raw send (its size and SHA-256 known before it goes), asks for a URL, and
    /// PUTs it.
    async fn upload(&self, taken: &Taken, path: &Path) -> Result<ReplicaObject, String> {
        let id = taken.object.machine.as_str();
        let mut sending = self
            .storage
            .send(
                id,
                taken.base.as_ref().map(|(_, s)| s.as_str()),
                &taken.name,
            )
            .await
            .map_err(|e| e.message)?;
        let mut file = tokio::fs::File::create(path)
            .await
            .map_err(|e| format!("writing the spool: {e}"))?;
        let mut hash = Sha256::new();
        let mut bytes = 0u64;
        let mut buf = vec![0u8; 1 << 20];
        loop {
            let n = sending
                .stream
                .read(&mut buf)
                .await
                .map_err(|e| format!("reading the send: {e}"))?;
            if n == 0 {
                break;
            }
            hash.update(&buf[..n]);
            file.write_all(&buf[..n])
                .await
                .map_err(|e| format!("writing the spool: {e}"))?;
            bytes += n as u64;
        }
        file.sync_all()
            .await
            .map_err(|e| format!("writing the spool: {e}"))?;
        sending.done.await.map_err(|e| e.message)?;
        let object = ReplicaObject {
            bytes,
            sha256: Some(hex::encode(hash.finalize())),
            ..taken.object.clone()
        };
        let url = self.upload_url(&object).await?;
        let sha = object.sha256.as_deref().unwrap_or_default();
        self.put(&url, path, bytes, sha).await?;
        Ok(object)
    }

    /// Asks the control plane where to put the object, and waits for the answer.
    async fn upload_url(&self, object: &ReplicaObject) -> Result<Secret, String> {
        if self.shared().outbox.is_none() {
            return Err("no link to the control plane".into());
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let key = (object.machine.clone(), object.generation, object.seq);
        self.uploads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.clone(), tx);
        self.send(HostMessage::ReplicaUpload(object.clone()));
        let url = tokio::time::timeout(URL_WAIT, rx).await;
        self.uploads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        match url {
            Ok(Ok(url)) => Ok(url),
            _ => Err("the control plane gave no upload URL".into()),
        }
    }

    /// Streams the spooled object to a presigned URL (never whole in memory), with its SHA-256
    /// for object storage to check.
    async fn put(&self, url: &Secret, path: &Path, bytes: u64, sha: &str) -> Result<(), String> {
        let checksum = hex::decode(sha)
            .map(|raw| base64::engine::general_purpose::STANDARD.encode(raw))
            .map_err(|_| "an object without its SHA-256".to_string())?;
        let file = tokio::fs::File::open(path)
            .await
            .map_err(|e| format!("reading the spool: {e}"))?;
        let chunks = futures_util::stream::unfold(Some(file), |file| async move {
            let mut file = file?;
            let mut buf = vec![0u8; 1 << 20];
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    Some((Ok::<_, io::Error>(buf), Some(file)))
                }
                Err(e) => Some((Err(e), None)),
            }
        });
        let response = self
            .http
            .put(url.0.as_str())
            .header(reqwest::header::CONTENT_LENGTH, bytes)
            .header(CHECKSUM_HEADER, checksum)
            .body(reqwest::Body::wrap_stream(chunks))
            .timeout(Duration::from_secs(3600))
            .send()
            .await
            .map_err(|e| format!("uploading: {}", e.without_url()))?;
        if !response.status().is_success() {
            return Err(format!(
                "uploading: object storage answered {}",
                response.status()
            ));
        }
        Ok(())
    }

    /// The chain moves on to the stored object.
    fn stored(&self, id: &str, taken: &Taken, object: &ReplicaObject) -> anyhow::Result<()> {
        let shared = self.shared();
        let mut chain: Chain = shared.store.chain(id)?;
        if chain.generation != object.generation || object.base_seq.is_none() {
            chain.full_at = now_secs();
        }
        chain.generation = object.generation;
        chain.last = Some((object.seq, taken.name.clone()));
        chain.record_seq = taken.record_seq;
        shared.store.set_chain(id, &chain)
    }

    /// Drops replica snapshots past the newest few, and a finished move's snapshots older
    /// than the newest replica. Skipped while a command holds the machine.
    async fn prune(&self, id: &str) {
        let lock = self.machine_lock(id);
        let Ok(_guard) = lock.try_lock() else {
            return;
        };
        let Ok(snapshots) = self.storage.snapshots(id).await else {
            return;
        };
        let replicas: Vec<usize> = snapshots
            .iter()
            .enumerate()
            .filter(|(_, s)| s.starts_with('r'))
            .map(|(i, _)| i)
            .collect();
        let Some(&newest) = replicas.last() else {
            return;
        };
        let keep_from = replicas[replicas.len().saturating_sub(KEEP)];
        for (i, name) in snapshots.iter().enumerate() {
            let old_replica = name.starts_with('r') && i < keep_from;
            let old_move = name.starts_with("mv") && i < newest;
            if (old_replica || old_move)
                && let Err(e) = self.storage.destroy_snapshot(id, name).await
            {
                warn!(machine = id, snapshot = %name, error = %e, "dropping an old snapshot");
            }
        }
    }

    /// Watches the instance metadata service for a spot interruption (AWS). Once one is
    /// announced: `leaving`, and a last increment of every machine, at once.
    pub async fn leaving_loop(self: std::sync::Arc<Self>, imds: String) -> anyhow::Result<()> {
        let imds = imds.trim_end_matches('/').to_string();
        let mut told: Option<Instant> = None;
        loop {
            match self.spot_action(&imds).await {
                Ok(Some(at)) => {
                    if !self.leaving.swap(true, Ordering::SeqCst) {
                        warn!(%at, "the provider takes this host away; pushing a last increment of every machine");
                        self.replicate_now.notify_one();
                    }
                    if told.is_none_or(|t| t.elapsed() >= LEAVING_RESEND) {
                        self.send(HostMessage::Leaving { at });
                        told = Some(Instant::now());
                    }
                }
                Ok(None) => {}
                Err(e) => debug!(error = %e, "asking the instance metadata service"),
            }
            tokio::time::sleep(IMDS_EVERY).await;
        }
    }

    /// IMDSv2: a session token, then `spot/instance-action` (404 until an interruption is
    /// announced). Returns when the instance goes.
    async fn spot_action(&self, imds: &str) -> Result<Option<String>, String> {
        let short = Duration::from_secs(2);
        let token = self
            .http
            .put(format!("{imds}/latest/api/token"))
            .header("X-aws-ec2-metadata-token-ttl-seconds", "300")
            .timeout(short)
            .send()
            .await
            .map_err(|e| e.without_url().to_string())?;
        if !token.status().is_success() {
            return Err(format!("the token: {}", token.status()));
        }
        let token = bounded_text(token, 4096).await?;
        let mut header = reqwest::header::HeaderValue::from_str(token.trim())
            .map_err(|_| "a token that isn't a header value".to_string())?;
        header.set_sensitive(true);
        let action = self
            .http
            .get(format!("{imds}/latest/meta-data/spot/instance-action"))
            .header("X-aws-ec2-metadata-token", header)
            .timeout(short)
            .send()
            .await
            .map_err(|e| e.without_url().to_string())?;
        if action.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !action.status().is_success() {
            return Err(format!("instance-action: {}", action.status()));
        }
        #[derive(serde::Deserialize)]
        struct Action {
            time: String,
        }
        let body = bounded_text(action, 64 << 10).await?;
        let action: Action =
            serde_json::from_str(&body).map_err(|_| "an unreadable instance-action".to_string())?;
        info!(at = %action.time, "spot interruption announced");
        Ok(Some(action.time))
    }
}

/// A small response body, refusing more than `limit` bytes.
async fn bounded_text(response: reqwest::Response, limit: usize) -> Result<String, String> {
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| e.without_url().to_string())?;
        if body.len() + chunk.len() > limit {
            return Err("a response larger than expected".into());
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|_| "a response that isn't text".into())
}

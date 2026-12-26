//! Write-back (docs/lazy.md): every few seconds each machine whose volumes changed is
//! snapshotted into the chunk store: its changed chunks sealed (deduplicated against what its
//! account already stored), packed, uploaded, and the snapshot handed to the control plane,
//! which keeps it ([`SnapshotAck::kept`]) or says why not. Only a kept snapshot becomes the base
//! here, and only then are the chunks it holds dropped from the machine's own directory: a
//! crash or a refusal at any step leaves them where they were, for the next round.
//!
//! A machine coming to rest (asleep, stopped) gets a snapshot that says so (`resting_seq`)
//! even with nothing new in it: that snapshot holds it whole, so once the control plane verified
//! it, it releases the machine from this host to rest in object storage (docs/cache.md in the
//! machines repo). Nothing holds a
//! machine's lock: freezing its volumes is instant, and whether it rested is read before and
//! after (a command that ran in between makes the claim moot).
//!
//! And the spot interruption watch: an AWS host told it's going away says `leaving` and writes
//! back every machine at once.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use machined_lazy::format::PackId;
use machined_proto::{HostMessage, MachineState, PackObject, Snapshot};
use tracing::{debug, info, warn};

use super::Agent;
use crate::config::backoff;
use crate::runtime::Runtime;
use crate::storage::lazy::snapshot_ref;
use crate::store::{Kept, Stored};

/// Machines written back at once (all at once when the host is leaving).
const AT_ONCE: usize = 8;
/// One that has gone on for longer than this doesn't count among them any more.
const LONG: Duration = Duration::from_secs(120);
/// How long a running machine rests after a write-back, in how long that took. On a full host,
/// sealing every build's files over and over took the CPUs and drives from the machines
/// themselves.
const REST: u32 = 4;
/// The shortest and the longest such a rest, in the loop's interval (5 s: a minute, and five on a
/// full host): what a host lost whole may cost a machine that keeps writing. Most of what a
/// machine writes is written again, or deleted, within the first of them, and then none of it is
/// sealed or sent.
const REST_LEAST: u32 = 12;
const REST_MOST: u32 = 60;
/// How long an update of machined waits for an upload under way before the upload is given up.
const UPDATE_GRACE: Duration = Duration::from_secs(20);
/// Backoff for a machine whose write-back failed.
const BACKOFF_BASE: Duration = Duration::from_secs(5);
const BACKOFF_CAP: Duration = Duration::from_secs(5 * 60);
const TIDY_EVERY: Duration = Duration::from_secs(60);
const IMDS_EVERY: Duration = Duration::from_secs(5);
const LEAVING_RESEND: Duration = Duration::from_secs(30);

fn resting(state: MachineState) -> bool {
    matches!(state, MachineState::Sleeping | MachineState::Stopped)
}

impl<R: Runtime> Agent<R> {
    /// Every `every` (or sooner when woken), writes back what changed. Never returns but on a
    /// store failure.
    pub async fn writeback_loop(self: std::sync::Arc<Self>, every: Duration) -> anyhow::Result<()> {
        let failures: Arc<Mutex<HashMap<String, (u32, Instant)>>> = Arc::default();
        // Each machine by itself: one that takes long (a large first snapshot, a slow upload, a
        // disk that doesn't answer) never holds up the others' snapshots.
        let mut running: tokio::task::JoinSet<String> = tokio::task::JoinSet::new();
        let mut since: HashMap<String, Instant> = HashMap::new();
        // When each last ended, and how long its machine rests from then.
        let mut ended: HashMap<String, (Instant, Duration)> = HashMap::new();
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            // A machine that keeps writing is written back every `every`, not over and over: only
            // the others take a place that comes free between two rounds.
            let mut round = true;
            tokio::select! {
                _ = tick.tick() => {}
                _ = self.writeback_now.notified() => {}
                // One ended: another machine that's due may take its place now.
                Some(done) = running.join_next(), if !running.is_empty() => match done {
                    Ok(id) => {
                        let took = since.remove(&id).map_or(Duration::ZERO, |at| at.elapsed());
                        ended.insert(id, (Instant::now(), (took * REST).clamp(every * REST_LEAST, every * REST_MOST)));
                        round = false;
                    }
                    Err(e) => return Err(e.into()),
                },
            }
            let leaving = self.leaving.load(Ordering::SeqCst);
            if self.hold_writebacks.load(Ordering::SeqCst) && !leaving {
                continue;
            }
            ended.retain(|_, (at, rest)| at.elapsed() < every.max(*rest));
            for m in self.due(&failures, leaving)? {
                let taken = since.values().filter(|at| at.elapsed() < LONG).count();
                if !leaving && taken >= AT_ONCE {
                    break;
                }
                // One that came to rest is waited for (its host lets go of it then).
                let rests = !leaving && !resting(m.record.state);
                let just = ended.get(&m.spec.id).is_some_and(|(at, rest)| {
                    (!round && at.elapsed() < every) || (rests && at.elapsed() < *rest)
                });
                if just || since.contains_key(&m.spec.id) {
                    continue;
                }
                since.insert(m.spec.id.clone(), Instant::now());
                let (this, failures) = (self.clone(), failures.clone());
                running.spawn(async move { this.write_back_one(m, &failures).await });
            }
        }
    }

    /// Every minute: drops the bytes write-backs left here for the next small write
    /// (`machined_lazy::volume::HERE_FOR`).
    pub async fn tidy_loop(self: std::sync::Arc<Self>) -> anyhow::Result<()> {
        let mut tick = tokio::time::interval(TIDY_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            self.storage.tidy().await;
        }
    }

    /// One machine's write-back, its failure noted. Answers the machine's id.
    async fn write_back_one(
        &self,
        m: Stored,
        failures: &Mutex<HashMap<String, (u32, Instant)>>,
    ) -> String {
        let id = m.spec.id.clone();
        let result = self.write_back(&m).await;
        let mut failures = failures.lock().unwrap_or_else(|e| e.into_inner());
        match result {
            Ok(()) => {
                failures.remove(&id);
            }
            Err(e) => {
                let attempt = failures.get(&id).map_or(0, |(a, _)| *a);
                let wait = backoff(BACKOFF_BASE, BACKOFF_CAP, attempt);
                warn!(machine = %id, error = %e, retry_in = ?wait, "writing back");
                failures.insert(id.clone(), (attempt + 1, Instant::now() + wait));
            }
        }
        id
    }

    /// Machines with something to write back: changed volumes, or resting without a snapshot
    /// that says so. Never one being released, nor one that isn't this host's to write (arriving
    /// in a move, or moved away). Skips those backing off, unless the host is leaving.
    fn due(
        &self,
        failures: &Mutex<HashMap<String, (u32, Instant)>>,
        leaving: bool,
    ) -> anyhow::Result<Vec<Stored>> {
        let failures = failures.lock().unwrap_or_else(|e| e.into_inner());
        let shared = self.shared();
        let mut due = Vec::new();
        for m in shared.store.machines()? {
            let Some(disks) = self.storage.disks(&m.spec.id) else {
                continue;
            };
            if matches!(m.record.state, MachineState::Incoming | MachineState::Moved)
                || shared.store.releasing(&m.spec.id)?.is_some()
            {
                continue;
            }
            // A machine never written back gets its first snapshot even with nothing in it.
            let wanted = disks.dirty()
                || disks.root_at().is_none()
                || self.needs_resting(&m, &shared.store.kept(&m.spec.id)?);
            let waiting = failures
                .get(&m.spec.id)
                .is_some_and(|(_, until)| Instant::now() < *until);
            if wanted && (leaving || !waiting) {
                due.push(m);
            }
        }
        Ok(due)
    }

    /// A resting machine whose newest kept snapshot doesn't hold it as it rests now.
    fn needs_resting(&self, m: &Stored, kept: &Kept) -> bool {
        resting(m.record.state)
            && (kept.generation != m.spec.generation
                || kept.newest.is_none()
                || kept.resting_seq != Some(m.record.seq))
    }

    /// Resolves once an update has waited [`UPDATE_GRACE`] for the write-backs under way.
    async fn update_waited(&self) {
        let mut since: Option<Instant> = None;
        loop {
            if self.hold_writebacks.load(Ordering::SeqCst) {
                if since.get_or_insert_with(Instant::now).elapsed() >= UPDATE_GRACE {
                    return;
                }
            } else {
                since = None;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn write_back(&self, m: &Stored) -> Result<(), String> {
        let id = m.spec.id.as_str();
        let lock = self.writeback_lock(id);
        let _writing = lock.lock().await;
        debug!(machine = id, "writing back");
        let Some(disks) = self.storage.disks(id) else {
            return Ok(());
        };
        if self
            .shared()
            .store
            .releasing(id)
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Ok(());
        }
        let Some(hub) = self.hub.clone() else {
            return Err("no way to object storage".into());
        };
        let store_err = |e: anyhow::Error| e.to_string();
        let before = self.shared().store.machine(id).map_err(store_err)?;
        let Some(before) = before else {
            return Ok(());
        };
        let kept = self.shared().store.kept(id).map_err(store_err)?;
        let force = self.needs_resting(&before, &kept);
        let rested = resting(before.record.state).then_some(before.record.seq);
        disks
            .seq_at_least(kept.seq)
            .map_err(|e| format!("numbering the snapshot: {e}"))?;
        let spool = self.config.data_dir.join("lazy").join("spool").join(id);
        let started = Instant::now();
        // What the host's page cache holds for the volumes goes into them first, so the
        // snapshot has everything written until now (a sleeping machine's checkpoint whole).
        self.storage
            .sync(id)
            .await
            .map_err(|e| format!("syncing its volumes: {}", e.message))?;
        let Some(p) = disks
            .prepare(&spool, force)
            .await
            .map_err(|e| format!("sealing: {e}"))?
        else {
            return Ok(());
        };
        debug!(
            machine = id,
            seq = p.seq,
            packs = p.packs.len(),
            "sealed; uploading"
        );
        // An upload can hang for as long as its connection does. An update never waits for that:
        // what's given up here is still on this host, and the new machined uploads it.
        let uploaded = tokio::select! {
            done = disks.upload(&p) => done.map_err(|e| format!("uploading: {e}")),
            _ = self.update_waited() => Err("an update of machined is waiting".into()),
        };
        if let Err(e) = uploaded {
            disks.abandon(p, &[]);
            return Err(e);
        }
        // Whether it rested all along: no command stored a new record since.
        let after = self.shared().store.machine(id).map_err(store_err)?;
        let resting_seq = rested.filter(|seq| after.as_ref().is_some_and(|a| a.record.seq == *seq));
        let snapshot = Snapshot {
            machine: id.to_string(),
            generation: p.generation,
            seq: p.seq,
            root: snapshot_ref(&p.root_at).root,
            packs: p.root.packs.iter().map(PackId::hex).collect(),
            new_packs: p
                .packs
                .iter()
                .map(|f| PackObject {
                    pack: f.id.hex(),
                    bytes: f.len,
                    sha256: hex::encode(f.sha256),
                })
                .collect(),
            stored_bytes: p.stored_bytes,
            resting_seq,
        };
        debug!(
            machine = id,
            seq = p.seq,
            "uploaded; asking the control plane to keep it"
        );
        let ack = match hub.stored(snapshot).await {
            Ok(ack) => ack,
            Err(e) => {
                disks.abandon(p, &[]);
                return Err(e);
            }
        };
        if !ack.kept {
            let gone: Vec<PackId> = ack.gone.iter().filter_map(|g| PackId::parse(g)).collect();
            disks.abandon(p, &gone);
            return Err(format!(
                "the control plane didn't keep snapshot {}: {}",
                ack.seq,
                ack.reason.as_deref().unwrap_or("no reason given")
            ));
        }
        let (seq, generation, new_bytes, chunks, deduped) =
            (p.seq, p.generation, p.new_bytes, p.chunks, p.deduped);
        // From here the snapshot is kept: settling only drops what it holds from here.
        disks
            .settle(p)
            .await
            .map_err(|e| format!("settling snapshot {seq}: {e}"))?;
        let mut kept = self.shared().store.kept(id).map_err(store_err)?;
        kept.seq = kept.seq.max(seq);
        if kept.newest.is_none_or(|n| n < seq) || kept.generation != generation {
            kept.newest = Some(seq);
            kept.generation = generation;
            kept.resting_seq = resting_seq;
        }
        self.shared().store.set_kept(id, &kept).map_err(store_err)?;
        debug!(
            machine = id,
            seq,
            new_bytes,
            chunks,
            deduped,
            resting = resting_seq.is_some(),
            ms = started.elapsed().as_millis() as u64,
            "written back"
        );
        Ok(())
    }

    /// Watches the instance metadata service for a spot interruption (AWS). Once one is
    /// announced: `leaving`, and every machine written back, at once.
    pub async fn leaving_loop(self: std::sync::Arc<Self>, imds: String) -> anyhow::Result<()> {
        let imds = imds.trim_end_matches('/').to_string();
        let mut told: Option<Instant> = None;
        loop {
            match self.spot_action(&imds).await {
                Ok(Some(at)) => {
                    if !self.leaving.swap(true, Ordering::SeqCst) {
                        warn!(%at, "the provider takes this host away; writing back every machine now");
                        self.writeback_now.notify_one();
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

//! A machine arriving here: `prepare` (the image, its newest snapshot adopted from object
//! storage, the network), then a move's source connects and sends the rest (its volumes'
//! increments, the memory image or the VM's migration), and the machine runs here under its new
//! generation.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use machined_proto::{
    Arrival, Cause, ErrorCode, FetchReport, IncomingMove, MachineSpec, MachineState, Secret,
    SnapshotRef,
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, info, warn};

use super::commands::{Done, new_machine, refuse, stale, unchanged};
use super::{Agent, Change};
use crate::moves::relay::{self, DiskSink};
use crate::moves::wire::{self, Control, Frame};
use crate::moves::{self, Sessions, Stream};
use crate::runtime::{Runtime, RuntimeError};
use crate::storage::{BoxFuture, safe_name};
use crate::store::{Kept, Stored};
use machined_lazy::disks::WAKE_FIRST;

/// What a `prepare` asks for, as [`Agent::take_back`] checks a kept copy against it.
struct Ask<'a> {
    spec: &'a MachineSpec,
    from: Option<&'a SnapshotRef>,
    incoming: Option<&'a IncomingMove>,
    arrive: Arrival,
}

enum TakeBack {
    /// It's the machine again, stored as it arrives.
    Taken(Box<Stored>, FetchReport),
    /// The prepare is refused (no key yet, no room): the copy stays kept.
    Refused(Done),
    /// It can never be taken back (why): it goes, and the snapshot is adopted.
    No(&'static str),
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Compares two hex digests without leaking where they differ.
fn same_digest(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

impl<R: Runtime> Agent<R> {
    pub(super) async fn prepare(
        &self,
        command: &str,
        spec: MachineSpec,
        from: Option<SnapshotRef>,
        incoming: Option<IncomingMove>,
        arrive: Arrival,
        run: bool,
    ) -> anyhow::Result<(Done, Option<FetchReport>)> {
        let started = Instant::now();
        // A copy kept here when it was released: taken back in place when it's exactly what's
        // asked for, else it can never be, and goes before anything is adopted over it.
        let parked = self.shared().store.parked_one(&spec.id)?;
        if let Some((p, at)) = parked {
            let asked = Ask {
                spec: &spec,
                from: from.as_ref(),
                incoming: incoming.as_ref(),
                arrive,
            };
            match self.take_back(command, &p, &at, &asked).await? {
                TakeBack::Taken(m, mut fetched) => {
                    let done = self.run_arrived(*m, run).await;
                    fetched.total_ms = started.elapsed().as_millis() as u64;
                    return Ok((done, Some(fetched)));
                }
                TakeBack::Refused(done) => return Ok((done, None)),
                TakeBack::No(why) => {
                    info!(machine = %spec.id, why, "a kept copy can't be taken back; adopting");
                    if let (Change::Unchanged(_), Err(e)) = self.drop_parked(&p, why).await {
                        return Ok(((Change::Unchanged(None), Err(e)), None));
                    }
                    let mut shared = self.shared();
                    let tx = shared.store.transaction()?;
                    tx.remove(&spec.id)?;
                    tx.commit()?;
                }
            }
        }
        let held = self.shared().store.machine(&spec.id)?;
        if let Some(m) = &held {
            if spec.generation < m.spec.generation {
                return Ok((stale(m, spec.generation), None));
            }
            if spec.generation == m.spec.generation
                && self.shared().store.releasing(&m.spec.id)?.is_some()
            {
                return Ok((
                    refuse(
                        ErrorCode::InvalidState,
                        format!("{} is being released here; finish that first", m.spec.id),
                    ),
                    None,
                ));
            }
            let cut_short = matches!(
                m.record.state,
                MachineState::Creating | MachineState::Failed
            );
            if spec.generation == m.spec.generation && !cut_short {
                if let (Some(incoming), MachineState::Incoming) = (&incoming, m.record.state) {
                    self.expect_move(&m.spec.id, incoming);
                }
                return Ok((unchanged(m.clone()), None));
            }
        }
        if (from.is_some() || incoming.is_some()) && !self.storage.replication() {
            return Ok((
                refuse(
                    ErrorCode::InvalidState,
                    "this host's disks aren't lazy volumes: it can't receive machines",
                ),
                None,
            ));
        }
        if !arrive.is_incoming() && (from.is_none() || incoming.is_some()) {
            return Ok((
                refuse(
                    ErrorCode::InvalidSpec,
                    "a resting machine comes back only from its snapshot, never in a move",
                ),
                None,
            ));
        }
        if let Some(refused) = self.admit(&spec).await {
            return Ok((refused, None));
        }
        // A newer placement (or a prepare cut short) replaces what's here.
        if let Some(m) = held {
            info!(machine = %m.spec.id, from = m.spec.generation, to = spec.generation, "replacing an older placement");
            if let Err(e) = self.erase(&m).await {
                return Ok((
                    (super::Change::Unchanged(Some(m.record)), Err(e.into())),
                    None,
                ));
            }
            let seq = self.shared().store.kept(&m.spec.id)?.seq;
            let mut shared = self.shared();
            let tx = shared.store.transaction()?;
            tx.remove(&m.spec.id)?;
            tx.commit()?;
            shared.store.seq_at_least(&m.spec.id, seq)?;
        }
        let mut m = new_machine(spec, MachineState::Creating);
        if !self.store_new(&mut m, command)? {
            return Ok((
                refuse(ErrorCode::NoCapacity, "the host has no free slots"),
                None,
            ));
        }
        let mut fetched = FetchReport::default();
        let mut result = self
            .receive_machine(&m, from.as_ref(), incoming.is_some(), &mut fetched)
            .await;
        if result.is_ok() && !arrive.is_incoming() {
            result = self.rest(&m, arrive).await;
        }
        match &result {
            Ok(()) => {
                if let Some(incoming) = &incoming {
                    self.expect_move(&m.spec.id, incoming);
                }
            }
            Err(_) => {
                if let Err(e) = self.erase(&m).await {
                    warn!(machine = %m.spec.id, error = %e, "cleaning up a failed prepare");
                }
            }
        }
        fetched.total_ms = started.elapsed().as_millis() as u64;
        let mut fetched = (fetched.objects > 0).then_some(fetched);
        let ok = result.is_ok();
        let done = self.finish_op(m, result, arrive.state(), None).await;
        if !ok || arrive.is_incoming() {
            return Ok((done, fetched));
        }
        // Back from object storage: the snapshot it came from holds it as it is now, so it can
        // be released again without a write-back.
        let (super::Change::Put(mut m), result) = done else {
            return Ok((done, fetched));
        };
        self.store_record(
            &mut m,
            Cause::Command {
                command: command.to_string(),
            },
        )?;
        let top = from.as_ref().map_or(0, |f| f.seq);
        let held = self.shared().store.kept(&m.spec.id)?;
        let kept = Kept {
            seq: held.seq.max(top),
            newest: Some(top),
            generation: m.spec.generation,
            resting_seq: Some(m.record.seq),
        };
        self.shared().store.set_kept(&m.spec.id, &kept)?;
        info!(machine = %m.spec.id, state = ?m.record.state, snapshot = top, "back from object storage");
        if !run {
            return Ok(((super::Change::Unchanged(Some(m.record)), result), fetched));
        }
        let done = self.run_arrived(*m, true).await;
        if let Some(f) = &mut fetched {
            f.total_ms = started.elapsed().as_millis() as u64;
        }
        Ok((done, fetched))
    }

    /// Takes back the copy kept here when the machine was released, when it's exactly what the
    /// prepare asks for: the same generation and snapshot, the same shape, its volumes still
    /// that snapshot with nothing written since, sealed under the account key that came for it,
    /// and still kept (the chunk cache didn't drop it first). Nothing is fetched or moved: its
    /// volumes are served and mounted as they were, and its record becomes the machine's again.
    async fn take_back(
        &self,
        command: &str,
        p: &Stored,
        at: &SnapshotRef,
        asked: &Ask<'_>,
    ) -> anyhow::Result<TakeBack> {
        let spec = asked.spec;
        let Some(from) = asked.from else {
            return Ok(TakeBack::No("not from a snapshot"));
        };
        if asked.incoming.is_some() || asked.arrive.is_incoming() {
            return Ok(TakeBack::No("a move or a restore, not a wake"));
        }
        if spec.generation != p.spec.generation {
            return Ok(TakeBack::No("another generation"));
        }
        let (Ok(want), Ok(kept)) = (
            crate::storage::lazy::root_at(from),
            crate::storage::lazy::root_at(at),
        ) else {
            return Ok(TakeBack::No("a snapshot that isn't a chunk store location"));
        };
        if want != kept {
            return Ok(TakeBack::No("another snapshot"));
        }
        if spec.size != p.spec.size || spec.tier != p.spec.tier || spec.image != p.spec.image {
            return Ok(TakeBack::No("another shape"));
        }
        // Asleep needs the memory it rested with; a copy that rested stopped has none.
        if asked.arrive == Arrival::Sleeping && p.record.state != MachineState::Sleeping {
            return Ok(TakeBack::No("it rested stopped"));
        }
        let Some(disks) = self.storage.disks(&spec.id) else {
            return Ok(TakeBack::No("its volumes aren't served"));
        };
        if disks.root_at() != Some(want) || disks.generation() != spec.generation || disks.dirty() {
            return Ok(TakeBack::No("its volumes changed since it was kept"));
        }
        let key = match self.key_for(spec) {
            Ok(Some(key)) => key,
            Ok(None) => return Ok(TakeBack::No("no lazy volumes")),
            Err(e) => return Ok(TakeBack::Refused((Change::Unchanged(None), Err(e)))),
        };
        if disks.domain() != key.domain || !disks.sealed_with(&key.chunks()) {
            return Ok(TakeBack::No("another account's key"));
        }
        if let Some(refused) = self.admit(spec).await {
            return Ok(TakeBack::Refused(refused));
        }
        // Whoever takes it from the cache owns it: dropped first, it's erased instead.
        if !self.storage.unpark(&spec.id) {
            return Ok(TakeBack::No("the cache dropped it"));
        }
        let mut m = p.clone();
        m.spec = spec.clone();
        m.record.generation = spec.generation;
        m.record.error = None;
        let result = async {
            self.open_disks(&m)
                .await
                .map_err(|e| RuntimeError::new(e.code, e.message))?;
            if asked.arrive == Arrival::Stopped && m.record.state == MachineState::Sleeping {
                self.runtime.drop_checkpoint(m.machine()).await?;
            }
            Ok::<(), RuntimeError>(())
        }
        .await;
        if let Err(e) = result {
            warn!(machine = %spec.id, error = %e, "taking back a kept copy");
            return Ok(TakeBack::No("its volumes couldn't be served"));
        }
        m.record.state = asked.arrive.state();
        m.record.last_cause = Some(Cause::Command {
            command: command.to_string(),
        });
        {
            let mut shared = self.shared();
            let tx = shared.store.transaction()?;
            tx.unpark(&spec.id)?;
            tx.put(&mut m)?;
            tx.commit()?;
        }
        let kept = Kept {
            seq: self.shared().store.kept(&spec.id)?.seq.max(from.seq),
            newest: Some(from.seq),
            generation: spec.generation,
            resting_seq: Some(m.record.seq),
        };
        self.shared().store.set_kept(&spec.id, &kept)?;
        let (first_cached, first_chunks) = disks.first_warmth();
        info!(machine = %spec.id, snapshot = from.seq, "taken back in place: its copy was kept here");
        Ok(TakeBack::Taken(
            Box::new(m),
            FetchReport {
                stored_bytes: disks.stored_bytes(),
                first_chunks,
                first_cached,
                kept: true,
                ..FetchReport::default()
            },
        ))
    }

    /// A machine back from object storage (or taken back in place), as it rested; with `run`
    /// woken (asleep) or started (stopped). Once it's here the answer is `ok` whatever running
    /// it did: its record says.
    async fn run_arrived(&self, m: Stored, run: bool) -> Done {
        if !run {
            return (Change::Put(Box::new(m)), Ok(()));
        }
        let (change, result) = match m.record.state {
            MachineState::Sleeping => self.wake(m).await,
            _ => self.start(m, None, None).await,
        };
        if let Err(e) = &result {
            warn!(code = ?e.code, error = %e.message, "a machine back here didn't run");
        }
        match change {
            Change::Put(_) | Change::Unchanged(Some(_)) => (change, Ok(())),
            _ => (change, result),
        }
    }

    /// A machine received from object storage, left as it rested: its volumes served, and a
    /// stopped one's memory checkpoint (it came with the disks) dropped, so it boots cold.
    async fn rest(&self, m: &Stored, arrive: Arrival) -> Result<(), RuntimeError> {
        self.open_disks(m)
            .await
            .map_err(|e| RuntimeError::new(e.code, e.message))?;
        if arrive == Arrival::Stopped {
            self.runtime.drop_checkpoint(m.machine()).await?;
        }
        Ok(())
    }

    fn expect_move(&self, id: &str, incoming: &IncomingMove) {
        info!(machine = id, from = %incoming.from_host, "expecting a move");
        self.incoming
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.to_string(), incoming.token_sha256.to_ascii_lowercase());
    }

    /// The machine's volumes from its snapshot (or new, empty ones for a restore of a machine
    /// that has none), and what the runtime needs to start it. Adopting fetches only the
    /// snapshot's root and index pages; its working set and memory checkpoint follow in the
    /// background, while demand reads go first.
    async fn receive_machine(
        &self,
        m: &Stored,
        from: Option<&SnapshotRef>,
        moving: bool,
        fetched: &mut FetchReport,
    ) -> Result<(), RuntimeError> {
        let id = m.spec.id.as_str();
        self.runtime.prepare(m.machine()).await?;
        if !self.storage.replication() {
            return Ok(());
        }
        let key = self
            .key_for(&m.spec)
            .map_err(|e| RuntimeError::new(e.code, e.message))?
            .ok_or_else(|| RuntimeError::internal("no key"))?;
        match from {
            Some(at) => {
                let adopted = self.storage.adopt(m.machine(), &key, at).await?;
                fetched.objects = u32::try_from(adopted.gets).unwrap_or(u32::MAX);
                fetched.bytes = adopted.bytes;
                fetched.stored_bytes = adopted.stored_bytes;
                fetched.first_chunks = adopted.first_chunks;
                fetched.first_cached = adopted.first_cached;
                fetched.fetch_ms = adopted.ms;
                self.shared()
                    .store
                    .seq_at_least(id, at.seq)
                    .map_err(|e| RuntimeError::internal(e.to_string()))?;
                if let Some(disks) = self.storage.disks(id) {
                    let id = id.to_string();
                    let prefetch = disks.prefetch(WAKE_FIRST);
                    drop(disks);
                    tokio::spawn(async move {
                        let done = prefetch.await;
                        debug!(machine = %id, ?done, "prefetched");
                    });
                }
            }
            // Nothing was ever written back: a restore starts from empty volumes.
            None if !moving => self.storage.create(m.machine(), &key).await?,
            None => {}
        }
        Ok(())
    }

    /// One move's connection, until the machine runs here or the move fails.
    async fn receive_move(&self, id: String, stream: Stream) {
        let lock = self.machine_lock(&id);
        let _guard = lock.lock().await;
        let (mut rd, wr) = tokio::io::split(stream);
        let wr = AsyncMutex::new(wr);
        let held = self.shared().store.machine(&id);
        let m = match held {
            Ok(Some(m)) if m.record.state == MachineState::Incoming => m,
            _ => {
                let refused = Control::Failed {
                    message: format!("{id} isn't prepared here"),
                };
                let _ = wire::control(&mut *wr.lock().await, &refused).await;
                return;
            }
        };
        let mut cancel = self.cancel_handle(&id);
        let image = self.config.move_dir.join(&id).join("image");
        let result = tokio::select! {
            r = self.take_move(&m, &image, &mut rd, &wr) => r,
            _ = cancel.wait_for(|c| *c) => Err("aborted".into()),
        };
        self.cancel_done(&id);
        let _ = std::fs::remove_dir_all(self.config.move_dir.join(&id));
        if let Err(message) = result {
            warn!(machine = %id, error = %message, "an incoming move failed");
            let _ = wire::control(&mut *wr.lock().await, &Control::Failed { message }).await;
            // Whatever started stops: the source resumes the machine.
            let running = self
                .runtime
                .list()
                .await
                .unwrap_or_default()
                .iter()
                .any(|o| o.id == id && o.running);
            if running && let Err(e) = self.runtime.stop(m.machine()).await {
                warn!(machine = %id, error = %e, "stopping a machine whose move failed");
            }
        }
    }

    async fn take_move<Rd, Wr>(
        &self,
        m: &Stored,
        image: &Path,
        rd: &mut Rd,
        wr: &AsyncMutex<Wr>,
    ) -> Result<(), String>
    where
        Rd: AsyncRead + Unpin + Send,
        Wr: AsyncWrite + Unpin + Send,
    {
        let id = m.spec.id.as_str();
        let _ = std::fs::remove_dir_all(image);
        crate::files::private_dir(image).map_err(|e| e.to_string())?;
        let host = self.runtime.host().await;
        let ready = Control::Ready {
            snapshots: self.storage.snapshots(id).await.map_err(|e| e.message)?,
            disk_free: host.disk_free_bytes,
            memory_free: host
                .memory_available_bytes
                .saturating_sub(self.config.pressure_available_bytes),
        };
        send(wr, &ready).await?;
        loop {
            match wire::expect(rd).await.map_err(|e| e.to_string())? {
                Control::Chain { seq } => {
                    self.shared()
                        .store
                        .seq_at_least(id, seq)
                        .map_err(|e| e.to_string())?;
                }
                Control::Disk { snapshot, .. } => {
                    self.receive_disk(m, rd, &snapshot).await?;
                    send(wr, &Control::Ok).await?;
                }
                Control::File {
                    name,
                    len,
                    encoding,
                    ..
                } => {
                    let room = moves::free(image);
                    moves::receive_file(
                        rd,
                        &mut *wr.lock().await,
                        image,
                        &name,
                        len,
                        encoding,
                        room,
                    )
                    .await
                    .map_err(|e| format!("receiving {name}: {e}"))?;
                }
                Control::Start => {
                    self.open_disks(m).await.map_err(|e| e.message)?;
                    self.runtime
                        .restore_image(m.machine(), image)
                        .await
                        .map_err(|e| format!("restoring the machine: {}", e.message))?;
                    return self.arrived(m, MachineState::Running, wr).await;
                }
                Control::Sleeping => {
                    self.open_disks(m).await.map_err(|e| e.message)?;
                    return self.arrived(m, MachineState::Sleeping, wr).await;
                }
                Control::Stopped => {
                    self.open_disks(m).await.map_err(|e| e.message)?;
                    return self.arrived(m, MachineState::Stopped, wr).await;
                }
                Control::Migrate => {
                    let socket = image.join("receive.sock");
                    let sink = Sink { agent: self, m };
                    let receive = self.runtime.migrate_receive(m.machine(), &socket);
                    let relayed = async {
                        let vmm = relay::connect(&socket, Duration::from_secs(30))
                            .await
                            .map_err(|e| format!("the receiving VMM: {e}"))?;
                        relay::target(vmm, rd, wr, &sink).await
                    };
                    tokio::pin!(receive, relayed);
                    let failed = |e: RuntimeError| format!("receiving the VM: {}", e.message);
                    // A VMM that can't receive says why at once. A relay that ends first closes
                    // the VMM's socket, and `receive` then clears up after itself.
                    tokio::select! {
                        received = &mut receive => {
                            received.map_err(failed)?;
                            relayed.await?;
                        }
                        done = &mut relayed => {
                            let received = receive.await;
                            done?;
                            received.map_err(failed)?;
                        }
                    }
                    return self.arrived(m, MachineState::Running, wr).await;
                }
                other => return Err(format!("unexpected from the source: {other:?}")),
            }
        }
    }

    /// The machine is here: its record under the move's generation, then `started` to the
    /// source.
    async fn arrived<Wr: AsyncWrite + Unpin>(
        &self,
        m: &Stored,
        state: MachineState,
        wr: &AsyncMutex<Wr>,
    ) -> Result<(), String> {
        let mut m = m.clone();
        m.record.state = state;
        m.record.error = None;
        m.record.disk_used_bytes = self.disk_used(&m).await;
        self.store_record(&mut m, Cause::MovedIn)
            .map_err(|e| e.to_string())?;
        info!(machine = %m.spec.id, ?state, generation = m.spec.generation, "moved in");
        send(wr, &Control::Started).await
    }

    /// One disk increment from the connection (data frames to `End`), received into the
    /// machine's volumes; bounded by the room here.
    async fn receive_disk<Rd>(&self, m: &Stored, rd: &mut Rd, snapshot: &str) -> Result<(), String>
    where
        Rd: AsyncRead + Unpin + ?Sized,
    {
        if !safe_name(snapshot) {
            return Err(format!("{snapshot:?} isn't a snapshot name"));
        }
        let key = self
            .key_for(&m.spec)
            .map_err(|e| e.message)?
            .ok_or("no disk key")?;
        let room = self.runtime.host().await.disk_free_bytes;
        let (mut tx, rx) = tokio::io::duplex(1 << 20);
        let receive = self.storage.receive(m.machine(), &key, Box::pin(rx));
        let pump = async move {
            let mut got = 0u64;
            loop {
                match wire::read(rd).await? {
                    Some(Frame::Data(d)) => {
                        got += d.len() as u64;
                        if got > room {
                            return Err(io::Error::other(
                                "a disk increment larger than the room here",
                            ));
                        }
                        // The receiver stopping early is its own error.
                        if tx.write_all(&d).await.is_err() {
                            return Ok(());
                        }
                    }
                    Some(Frame::Control(Control::End { bytes })) if bytes == got => {
                        tx.shutdown().await?;
                        return Ok(());
                    }
                    Some(other) => {
                        return Err(io::Error::other(format!("{other:?} in a disk increment")));
                    }
                    None => return Err(io::Error::other("the source closed the connection")),
                }
            }
        };
        let (received, pumped) = tokio::join!(receive, pump);
        pumped.map_err(|e| format!("receiving the disk: {e}"))?;
        received.map_err(|e| format!("receiving the disk: {}", e.message))
    }
}

async fn send<Wr: AsyncWrite + Unpin>(
    wr: &AsyncMutex<Wr>,
    message: &Control,
) -> Result<(), String> {
    wire::control(&mut *wr.lock().await, message)
        .await
        .map_err(|e| e.to_string())
}

/// The VM's last disk increment, mid-migration: received, then the volumes served, before
/// the VM's devices are made.
struct Sink<'a, R> {
    agent: &'a Agent<R>,
    m: &'a Stored,
}

impl<R: Runtime> DiskSink for Sink<'_, R> {
    fn receive<'r>(
        &'r self,
        rd: &'r mut (dyn AsyncRead + Unpin + Send),
        snapshot: String,
        _base: Option<String>,
    ) -> BoxFuture<'r, Result<(), String>> {
        Box::pin(async move {
            self.agent.receive_disk(self.m, rd, &snapshot).await?;
            self.agent.open_disks(self.m).await.map_err(|e| e.message)
        })
    }
}

impl<R: Runtime> Sessions for Agent<R> {
    fn admit(&self, machine: &str, token: &Secret) -> bool {
        let mut incoming = self.incoming.lock().unwrap_or_else(|e| e.into_inner());
        let ok = incoming
            .get(machine)
            .is_some_and(|want| same_digest(&sha256_hex(token.0.as_bytes()), want));
        if ok {
            // One use.
            incoming.remove(machine);
        }
        ok
    }

    fn serve(self: Arc<Self>, machine: String, stream: Stream) -> BoxFuture<'static, ()> {
        Box::pin(async move { self.receive_move(machine, stream).await })
    }
}

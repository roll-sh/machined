//! A machine arriving here: `prepare` (the image, the replica chain from object storage, the
//! network), then a move's source connects and sends the rest (disk increments, the memory
//! image or the VM's migration), and the machine runs here under its new generation.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use machined_proto::{
    Cause, ErrorCode, IncomingMove, MachineSpec, MachineState, ReplicaPart, Secret,
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex as AsyncMutex;
use tracing::{info, warn};

use super::Agent;
use super::commands::{Done, new_machine, refuse, stale, unchanged};
use crate::moves::relay::{self, DiskSink};
use crate::moves::wire::{self, Control, Frame};
use crate::moves::{self, Sessions, Stream};
use crate::runtime::{Runtime, RuntimeError};
use crate::storage::{BoxFuture, zfs};
use crate::store::Stored;

/// Where replica objects wait between object storage and `zfs receive` (or the other way).
pub(super) const SPOOL: &str = "replica-spool";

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
        replica: Vec<ReplicaPart>,
        incoming: Option<IncomingMove>,
    ) -> anyhow::Result<Done> {
        let held = self.shared().store.machine(&spec.id)?;
        if let Some(m) = &held {
            if spec.generation < m.spec.generation {
                return Ok(stale(m, spec.generation));
            }
            let cut_short = matches!(
                m.record.state,
                MachineState::Creating | MachineState::Failed
            );
            if spec.generation == m.spec.generation && !cut_short {
                if let (Some(incoming), MachineState::Incoming) = (&incoming, m.record.state) {
                    self.expect_move(&m.spec.id, incoming);
                }
                return Ok(unchanged(m.clone()));
            }
        }
        if (!replica.is_empty() || incoming.is_some()) && !self.storage.replication() {
            return Ok(refuse(
                ErrorCode::InvalidState,
                "this host's disks aren't ZFS datasets: it can't receive machines",
            ));
        }
        if replica.iter().any(|p| p.object.machine != spec.id) {
            return Ok(refuse(
                ErrorCode::InvalidSpec,
                "a replica object of another machine",
            ));
        }
        if let Some(refused) = self.admit(&spec).await {
            return Ok(refused);
        }
        // A newer placement (or a prepare cut short) replaces what's here.
        if let Some(m) = held {
            info!(machine = %m.spec.id, from = m.spec.generation, to = spec.generation, "replacing an older placement");
            if let Err(e) = self.erase(&m).await {
                return Ok((super::Change::Unchanged(Some(m.record)), Err(e.into())));
            }
            let seq = self.shared().store.chain(&m.spec.id)?.seq;
            let mut shared = self.shared();
            let tx = shared.store.transaction()?;
            tx.remove(&m.spec.id)?;
            tx.commit()?;
            shared.store.seq_at_least(&m.spec.id, seq)?;
        }
        let mut m = new_machine(spec, MachineState::Creating);
        if !self.store_new(&mut m, command)? {
            return Ok(refuse(ErrorCode::NoCapacity, "the host has no free slots"));
        }
        let result = self.receive_machine(&m, &replica, incoming.is_some()).await;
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
        Ok(self
            .finish_op(m, result, MachineState::Incoming, None)
            .await)
    }

    fn expect_move(&self, id: &str, incoming: &IncomingMove) {
        info!(machine = id, from = %incoming.from_host, "expecting a move");
        self.incoming
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.to_string(), incoming.token_sha256.to_ascii_lowercase());
    }

    /// The machine's disks from its replica chain (or new, empty ones for a restore of a
    /// machine that has none), and what the runtime needs to start it.
    async fn receive_machine(
        &self,
        m: &Stored,
        replica: &[ReplicaPart],
        moving: bool,
    ) -> Result<(), RuntimeError> {
        let id = m.spec.id.as_str();
        self.runtime.prepare(m.machine()).await?;
        if !self.storage.replication() {
            return Ok(());
        }
        for part in replica {
            self.receive_part(m, part).await?;
        }
        let top = replica.iter().map(|p| p.object.seq).max().unwrap_or(0);
        self.shared()
            .store
            .seq_at_least(id, top)
            .map_err(|e| RuntimeError::internal(e.to_string()))?;
        if replica.is_empty() && !moving {
            // Nothing was ever uploaded: a restore starts from an empty disk.
            let key = self
                .key_for(&m.spec)
                .map_err(|e| RuntimeError::new(e.code, e.message))?
                .ok_or_else(|| RuntimeError::internal("no key"))?;
            self.storage.create(m.machine(), &key).await?;
        }
        Ok(())
    }

    /// One replica object: fetched to the spool (bounded by its announced size and the room
    /// here), checked against its SHA-256, then received.
    async fn receive_part(&self, m: &Stored, part: &ReplicaPart) -> Result<(), RuntimeError> {
        let object = &part.object;
        let expected = object
            .sha256
            .as_deref()
            .ok_or_else(|| RuntimeError::internal("a replica object without its SHA-256"))?;
        let free = self.runtime.host().await.disk_free_bytes;
        if object.bytes > free {
            return Err(RuntimeError::new(
                ErrorCode::NoCapacity,
                format!(
                    "a replica object of {} MiB doesn't fit ({} MiB free)",
                    object.bytes >> 20,
                    free >> 20
                ),
            ));
        }
        let spool = self.config.data_dir.join(SPOOL);
        std::fs::create_dir_all(&spool)
            .map_err(|e| RuntimeError::internal(format!("making the spool: {e}")))?;
        let path = spool.join(format!("{}-{}.in", m.spec.id, object.seq));
        let fetched = self.fetch(&part.url, &path, object.bytes).await;
        let result = async {
            let sha = fetched.map_err(RuntimeError::internal)?;
            if !same_digest(&sha, &expected.to_ascii_lowercase()) {
                return Err(RuntimeError::internal(format!(
                    "replica object {} isn't what was stored (SHA-256 differs)",
                    object.seq
                )));
            }
            let file = tokio::fs::File::open(&path)
                .await
                .map_err(|e| RuntimeError::internal(format!("reading the spool: {e}")))?;
            self.storage.receive(m.machine(), Box::pin(file)).await
        }
        .await;
        let _ = std::fs::remove_file(&path);
        result
    }

    /// GETs a presigned URL into `path`, refusing more than `bytes`. Returns the SHA-256.
    async fn fetch(&self, url: &Secret, path: &Path, bytes: u64) -> Result<String, String> {
        let response = self
            .http
            .get(url.0.as_str())
            .timeout(Duration::from_secs(3600))
            .send()
            .await
            .map_err(|e| format!("fetching a replica object: {}", e.without_url()))?;
        if !response.status().is_success() {
            return Err(format!(
                "fetching a replica object: object storage answered {}",
                response.status()
            ));
        }
        let mut file = tokio::fs::File::create(path)
            .await
            .map_err(|e| format!("writing the spool: {e}"))?;
        let mut hash = Sha256::new();
        let mut got = 0u64;
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk =
                chunk.map_err(|e| format!("fetching a replica object: {}", e.without_url()))?;
            got += chunk.len() as u64;
            if got > bytes {
                return Err("a replica object larger than announced".into());
            }
            hash.update(&chunk);
            file.write_all(&chunk)
                .await
                .map_err(|e| format!("writing the spool: {e}"))?;
        }
        file.sync_all()
            .await
            .map_err(|e| format!("writing the spool: {e}"))?;
        if got != bytes {
            return Err(format!(
                "a replica object of {got} bytes, announced as {bytes}"
            ));
        }
        Ok(hex::encode(hash.finalize()))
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
                    let (received, relayed) = tokio::join!(receive, relayed);
                    relayed?;
                    received.map_err(|e| format!("receiving the VM: {}", e.message))?;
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
    /// machine's datasets; bounded by the room here.
    async fn receive_disk<Rd>(&self, m: &Stored, rd: &mut Rd, snapshot: &str) -> Result<(), String>
    where
        Rd: AsyncRead + Unpin + ?Sized,
    {
        if !zfs::safe_name(snapshot) {
            return Err(format!("{snapshot:?} isn't a snapshot name"));
        }
        let room = self.runtime.host().await.disk_free_bytes;
        let (mut tx, rx) = tokio::io::duplex(1 << 20);
        let receive = self.storage.receive(m.machine(), Box::pin(rx));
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

/// The VM's last disk increment, mid-migration: received, then the datasets opened, before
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

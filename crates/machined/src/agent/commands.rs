//! One function per command: what it does to the runtime and to the machine's record.

use std::sync::Arc;
use std::time::{Duration, Instant};

use machined_proto::{
    CommandKind, Env, ErrorCode, FetchReport, HostError, MachineRecord, MachineSpec, MachineState,
    MoveReport, Tier, WakeKind,
};
use tracing::{info, warn};

use super::{Agent, Change, host_error, settle};
use crate::keys::DiskKey;
use crate::runtime::{Runtime, RuntimeError, VM_OVERHEAD_MIB};
use crate::store::Stored;

pub(super) type Done = (Change, Result<(), HostError>);

/// What running a command did, and what its reply reports besides.
pub(super) struct Ran {
    pub done: Done,
    pub moved: Option<MoveReport>,
    pub fetched: Option<FetchReport>,
}

impl From<Done> for Ran {
    fn from(done: Done) -> Ran {
        Ran {
            done,
            moved: None,
            fetched: None,
        }
    }
}

pub(super) fn op_name(kind: &CommandKind) -> &'static str {
    match kind {
        CommandKind::Create { .. } => "create",
        CommandKind::Start { .. } => "start",
        CommandKind::Stop { .. } => "stop",
        CommandKind::Sleep { .. } => "sleep",
        CommandKind::Wake { .. } => "wake",
        CommandKind::Delete { .. } => "delete",
        CommandKind::Prepare { .. } => "prepare",
        CommandKind::SendTo { .. } => "send_to",
        CommandKind::Abort { .. } => "abort",
        CommandKind::Resize { .. } => "resize",
        CommandKind::Release { .. } => "release",
        CommandKind::Forget { .. } => "forget",
    }
}

pub(super) fn unchanged(m: Stored) -> Done {
    (Change::Unchanged(Some(m.record)), Ok(()))
}

pub(super) fn refuse(code: ErrorCode, message: impl Into<String>) -> Done {
    (Change::Unchanged(None), Err(host_error(code, message)))
}

pub(super) fn invalid(m: &Stored, op: &str) -> Done {
    let state = serde_json::to_value(m.record.state)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default();
    refuse(
        ErrorCode::InvalidState,
        format!("can't {op} a machine that is {state}"),
    )
}

impl<R: Runtime> Agent<R> {
    /// Runs the command. `Err` only when the store fails; the command's own failure is the
    /// `Result` in [`Done`].
    pub(super) async fn execute(&self, command: &str, kind: CommandKind) -> anyhow::Result<Ran> {
        let kind = match kind {
            CommandKind::Create { spec } => return Ok(self.create(command, *spec).await?.into()),
            CommandKind::Prepare {
                spec,
                from,
                incoming_move,
                arrive,
                run,
            } => {
                let (done, fetched) = self
                    .prepare(command, *spec, from, incoming_move, arrive, run)
                    .await?;
                return Ok(Ran {
                    done,
                    moved: None,
                    fetched,
                });
            }
            CommandKind::Forget { machine, seq } => {
                return Ok(self.forget(&machine, seq).await.into());
            }
            kind => kind,
        };
        let id = kind.machine().to_string();
        let Some(m) = self.shared().store.machine(&id)? else {
            return Ok(match kind {
                // A copy kept of a released machine goes with it.
                CommandKind::Delete { .. } => {
                    let parked = self.shared().store.parked_one(&id)?;
                    match parked {
                        Some((p, _)) => self.drop_parked(&p, "deleted").await,
                        None => (Change::Unchanged(None), Ok(())),
                    }
                }
                // Gone already: a released machine's copy is erased, a deleted one's too.
                CommandKind::Abort { .. } | CommandKind::Release { .. } => {
                    (Change::Unchanged(None), Ok(()))
                }
                _ => refuse(ErrorCode::NotFound, format!("no machine {id} on this host")),
            }
            .into());
        };
        let releasing = self.shared().store.releasing(&id)?;
        if let Some(seq) = releasing
            && !matches!(
                kind,
                CommandKind::Release { .. } | CommandKind::Delete { .. }
            )
        {
            return Ok(refuse(
                ErrorCode::InvalidState,
                format!(
                    "{id} is being released: it lives in object storage from snapshot {seq}, and \
                     only finishing the release touches it here"
                ),
            )
            .into());
        }
        // machined just restarted: what follows on a running machine needs its disk.
        if m.record.state == MachineState::Running
            && self.unserved(&id).await
            && let Err(e) = self.open_disks(&m).await
        {
            // A checkpoint would wait on that disk for as long as the kernel holds its I/O.
            if matches!(kind, CommandKind::Sleep { .. }) {
                return Ok((Change::Unchanged(Some(m.record)), Err(e)).into());
            }
            warn!(machine = %id, error = %e.message, "a command on a machine whose disk isn't served");
        }
        Ok(match kind {
            CommandKind::Create { .. }
            | CommandKind::Prepare { .. }
            | CommandKind::Forget { .. } => {
                unreachable!("handled above")
            }
            CommandKind::Start { env, image, .. } => self.start(m, env, image).await.into(),
            CommandKind::Stop { .. } => self.stop(m).await.into(),
            CommandKind::Sleep { .. } => self.sleep(m).await.into(),
            CommandKind::Wake { .. } => self.wake(m).await.into(),
            CommandKind::Delete { .. } => self.delete(m).await.into(),
            CommandKind::Abort { .. } => self.abort(m).await.into(),
            CommandKind::Release { seq, .. } => self.release(m, seq, releasing).await?.into(),
            CommandKind::Resize {
                memory_mb, disk_gb, ..
            } => self.resize(m, memory_mb, disk_gb).await.into(),
            CommandKind::SendTo {
                target,
                deadline_secs,
                ..
            } => {
                let (done, report) = self.send_to(m, target, deadline_secs).await;
                Ran {
                    done,
                    moved: Some(report),
                    fetched: None,
                }
            }
        })
    }

    /// Lets go of a resting machine whose newest snapshot holds it as it is now
    /// ([`CommandKind::Release`]): it rests in object storage, bound to no host, and its chunks
    /// stay in this host's cache. The mark goes into the store before anything is erased, so a
    /// crash part way leaves a machine that only the same release (resent by the control
    /// plane) finishes; a mark already there skips the checks, which the first try passed.
    ///
    /// On the first try its copy is kept here as it is ([`Agent::park`]) when it can be, so a
    /// wake back here takes it in place; a resent release erases it.
    async fn release(&self, m: Stored, seq: u64, marked: Option<u64>) -> anyhow::Result<Done> {
        let id = m.spec.id.clone();
        // A write-back in flight finishes first (its snapshot may be the one named), and none
        // starts while this runs.
        let writing = self.writeback_lock(&id);
        let _writing = writing.lock().await;
        match marked {
            Some(at) if at != seq => {
                return Ok(refuse(
                    ErrorCode::InvalidState,
                    format!("{id} is being released down to snapshot {at}, not {seq}"),
                ));
            }
            Some(_) => {}
            None => {
                if !matches!(
                    m.record.state,
                    MachineState::Sleeping | MachineState::Stopped
                ) {
                    return Ok(invalid(&m, "release"));
                }
                let kept = self.shared().store.kept(&id)?;
                let newest = kept.newest.filter(|_| kept.generation == m.spec.generation);
                if newest != Some(seq) || kept.resting_seq != Some(m.record.seq) {
                    return Ok(refuse(
                        ErrorCode::InvalidState,
                        format!(
                            "{id}'s snapshot {seq} isn't its newest as it is now (newest: {}); \
                             nothing was erased",
                            newest.map_or("none".to_string(), |s| s.to_string())
                        ),
                    ));
                }
                // What's written since stays here until a snapshot holds it.
                let dirty = self.storage.used(&id).await;
                if dirty > 0 {
                    return Ok(refuse(
                        ErrorCode::InvalidState,
                        format!(
                            "{id} has {dirty} bytes not in object storage yet; nothing was erased"
                        ),
                    ));
                }
                self.shared().store.set_releasing(&id, seq)?;
                if let Some(at) = self.park(&m, seq).await {
                    info!(machine = %id, snapshot = seq, "released: it rests in object storage now; its copy is kept here");
                    self.keys.forget(&id);
                    return Ok((Change::Parked(id, at), Ok(())));
                }
            }
        }
        Ok(match self.erase(&m).await {
            Ok(()) => {
                info!(machine = %id, snapshot = seq, "released: it rests in object storage now");
                self.keys.forget(&id);
                (Change::Removed(id), Ok(()))
            }
            // The mark stays: the control plane sends the release again.
            Err(e) => (Change::Unchanged(Some(m.record)), Err(e.into())),
        })
    }

    /// Keeps a released machine's copy here as it is, when its volumes are exactly snapshot
    /// `seq` at its generation with nothing written since: they stay served and mounted (the
    /// kernel's page cache with them, which is what makes a wake here fast), and the chunk cache
    /// counts the copy as one entry in its order of use. The copy holds no key in the key store;
    /// its volumes keep the account's chunk key they're open with until the copy goes.
    async fn park(&self, m: &Stored, seq: u64) -> Option<machined_proto::SnapshotRef> {
        if self.config.parked_max == 0 {
            return None;
        }
        let disks = self.storage.disks(&m.spec.id)?;
        let at = disks.root_at()?;
        if at.seq != seq || disks.generation() != m.spec.generation || disks.dirty() {
            return None;
        }
        if self.storage.parked() >= self.config.parked_max {
            self.storage.drop_oldest_parked();
        }
        if let Err(e) = self.storage.park(&m.spec.id).await {
            warn!(machine = %m.spec.id, error = %e, "keeping a released machine's copy; erasing it");
            return None;
        }
        Some(crate::storage::lazy::snapshot_ref(&at))
    }

    /// Erases a released machine's kept copy here: it can never be taken back (`why`).
    pub(super) async fn drop_parked(&self, p: &Stored, why: &str) -> Done {
        let id = p.spec.id.clone();
        self.storage.unpark(&id);
        if let Err(e) = self.erase(p).await {
            warn!(machine = %id, error = %e, why, "erasing a released machine's kept copy");
            return (Change::Unchanged(None), Err(e.into()));
        }
        info!(machine = %id, why, "a released machine's kept copy is erased");
        (Change::Removed(id), Ok(()))
    }

    /// [`CommandKind::Forget`]: the kept copy goes if it's of snapshot `seq` or older. Never a
    /// machine this host holds.
    async fn forget(&self, id: &str, seq: u64) -> Done {
        let parked = match self.shared().store.parked_one(id) {
            Ok(p) => p,
            Err(e) => return refuse(ErrorCode::Internal, e.to_string()),
        };
        match parked {
            Some((p, at)) if at.seq <= seq => self.drop_parked(&p, "adopted elsewhere").await,
            _ => (Change::Unchanged(None), Ok(())),
        }
    }

    /// The machine's disk key, when its disks are lazy volumes (`None` when they aren't).
    pub(super) fn key_for(&self, spec: &MachineSpec) -> Result<Option<Arc<DiskKey>>, HostError> {
        if !self.storage.replication() {
            return Ok(None);
        }
        match self.keys.get(&spec.id, spec.generation) {
            Some(key) => Ok(Some(key)),
            None => Err(host_error(
                ErrorCode::NoKey,
                format!(
                    "no disk key for {} at generation {} has come",
                    spec.id, spec.generation
                ),
            )),
        }
    }

    /// Serves the machine's volumes (made when there are none), with its key. Nothing to do
    /// when disks aren't lazy volumes.
    pub(super) async fn open_disks(&self, m: &Stored) -> Result<(), HostError> {
        let Some(key) = self.key_for(&m.spec)? else {
            return Ok(());
        };
        let result = if self.storage.exists(&m.spec.id).await {
            self.storage.open(m.machine(), &key).await
        } else {
            self.storage.create(m.machine(), &key).await
        };
        result.map_err(HostError::from)
    }

    /// Serves the machine's volumes while its image gets ready (pulled, and a VM's root disk
    /// built): neither waits on the other, and the boot that follows finds both. Both run to
    /// the end even when one fails, so neither is left half made.
    pub(super) async fn prepare_boot(&self, m: &Stored) -> Result<Prepared, HostError> {
        let disks = async {
            let t = Instant::now();
            self.open_disks(m).await.map(|()| ms(t))
        };
        let image = async {
            let t = Instant::now();
            self.runtime
                .warm(&m.spec.image, Some(m.spec.tier))
                .await
                .map(|()| ms(t))
                .map_err(HostError::from)
        };
        let (disks, image) = tokio::join!(disks, image);
        Ok(Prepared {
            disks_ms: disks?,
            image_ms: image?,
        })
    }

    /// The capacity checks a new machine passes here. `Some` is the refusal.
    pub(super) async fn admit(&self, spec: &MachineSpec) -> Option<Done> {
        if self.draining() {
            return Some(refuse(
                ErrorCode::Draining,
                "the host is draining and takes no new machines",
            ));
        }
        if let Err(message) = spec.validate() {
            return Some(refuse(ErrorCode::InvalidSpec, message));
        }
        // Never on another runtime: a tier is a promise about isolation and price.
        if !self.runtime.tiers().contains(&spec.tier) {
            return Some(refuse(
                ErrorCode::NoCapacity,
                format!("this host doesn't run {} machines", spec.tier.as_str()),
            ));
        }
        let host = self.runtime.host().await;
        // A VM's floor share must fit besides the floor kept for the host: the balloon gives
        // back what its guest doesn't use, and one that grows back is the pressure ladder's.
        let reserved = match spec.tier {
            Tier::Shared => 0,
            Tier::Vm => {
                let whole = (spec.size.memory_mb + VM_OVERHEAD_MIB) << 20;
                (whole as f64 * machined_proto::VM_MEMORY_FLOOR) as u64
            }
        };
        if host.memory_available_bytes < self.config.pressure_available_bytes + reserved {
            return Some(refuse(
                ErrorCode::NoCapacity,
                format!(
                    "the host has {} MiB of memory available",
                    host.memory_available_bytes >> 20
                ),
            ));
        }
        if host.disk_free_bytes < spec.size.disk_bytes(spec.tier) {
            return Some(refuse(
                ErrorCode::NoCapacity,
                format!(
                    "the host has {} GiB of disk free",
                    host.disk_free_bytes >> 30
                ),
            ));
        }
        if let Err(e) = self.key_for(spec) {
            return Some((Change::Unchanged(None), Err(e)));
        }
        None
    }

    async fn create(&self, command: &str, spec: MachineSpec) -> anyhow::Result<Done> {
        if let Some(m) = self.shared().store.machine(&spec.id)? {
            if spec.generation < m.spec.generation {
                return Ok(stale(&m, spec.generation));
            }
            return Ok(unchanged(m));
        }
        if let Some(refused) = self.admit(&spec).await {
            return Ok(refused);
        }
        let mut m = new_machine(spec, MachineState::Creating);
        if !self.store_new(&mut m, command)? {
            return Ok(refuse(ErrorCode::NoCapacity, "the host has no free slots"));
        }
        let started = Instant::now();
        let result = match self.prepare_boot(&m).await {
            Ok(prepared) => {
                let t = Instant::now();
                let result = self.runtime.create(m.machine()).await;
                info!(
                    machine = %m.spec.id,
                    tier = m.spec.tier.as_str(),
                    disks_ms = prepared.disks_ms,
                    image_ms = prepared.image_ms,
                    boot_ms = ms(t),
                    ms = ms(started),
                    ok = result.is_ok(),
                    "create"
                );
                result
            }
            Err(e) => Err(RuntimeError::new(e.code, e.message)),
        };
        if result.is_err() {
            // Take down whatever was made; the failed record stays until a delete.
            if let Err(e) = self.erase(&m).await {
                warn!(machine = %m.spec.id, error = %e, "cleaning up a failed create");
            }
        }
        Ok(self.finish_op(m, result, MachineState::Running, None).await)
    }

    /// Stops the machine and erases everything it has here: sandbox, volumes, disks, network.
    pub(super) async fn erase(&self, m: &Stored) -> Result<(), RuntimeError> {
        // Datasets are mounted where the runtime keeps its files: stop, unmount, then erase.
        if self.storage.replication() {
            self.runtime.stop(m.machine()).await?;
            self.storage.destroy(&m.spec.id).await?;
        }
        self.runtime.delete(m.machine()).await?;
        let _ = std::fs::remove_dir_all(self.config.move_dir.join(&m.spec.id));
        Ok(())
    }

    /// A cold boot, on the image `image` names when it's given ([`CommandKind::Start`]): from
    /// then on the machine runs that image, its home (and a VM's swap) kept. Its root
    /// filesystem is the new image's; a gVisor sandbox's writes outside home and a VM's scratch
    /// disk start fresh at every cold boot anyway, and a checkpoint (which holds the old image's
    /// memory) never survives it.
    pub(super) async fn start(
        &self,
        mut m: Stored,
        env: Option<Env>,
        image: Option<String>,
    ) -> Done {
        // A sleeping machine told which image to boot boots cold, whichever it is.
        let named = image.is_some();
        let image = image.filter(|i| *i != m.spec.image);
        if let Some(image) = &image
            && machined_proto::image_digest(image).is_none()
        {
            return refuse(
                ErrorCode::InvalidSpec,
                format!("{image} isn't pinned by a sha256 digest (registry/repo@sha256:<64 hex>)"),
            );
        }
        match m.record.state {
            // A running machine changes its image only through a stop and a cold boot.
            MachineState::Running if image.is_some() => {
                return refuse(
                    ErrorCode::InvalidState,
                    "a running machine boots another image only after a stop",
                );
            }
            // Already running: a new env is kept for the next boot.
            MachineState::Running => {
                return match env {
                    Some(env) if env != m.spec.env => {
                        m.spec.env = env;
                        (Change::Put(Box::new(m)), Ok(()))
                    }
                    _ => unchanged(m),
                };
            }
            // A prepared machine starts from what it received (a restore is a cold boot).
            MachineState::Stopped | MachineState::Failed | MachineState::Incoming => {}
            // A sleeping machine's memory is the old image's: it's dropped, and the machine
            // boots the new one cold (below).
            MachineState::Sleeping if named => {}
            MachineState::Sleeping | MachineState::Creating | MachineState::Moved => {
                return invalid(&m, "start");
            }
        }
        if let Some(env) = env {
            m.spec.env = env;
        }
        let cold = image.is_some() || m.record.state == MachineState::Sleeping;
        let was = m.spec.image.clone();
        if let Some(image) = &image {
            m.spec.image = image.clone();
            m.record.image = image.clone();
        }
        let started = Instant::now();
        // The new image is ready (pulled, a VM's root disk built) before anything of the old
        // one is let go: a pull that fails leaves the machine as it was.
        let prepared = match self.prepare_boot(&m).await {
            Ok(p) => p,
            Err(e) => {
                m.spec.image = was;
                m.record.image = m.spec.image.clone();
                return (Change::Unchanged(Some(m.record)), Err(e));
            }
        };
        if cold {
            // Nothing of the old image's memory may come back.
            if let Err(e) = self.runtime.drop_checkpoint(m.machine()).await {
                warn!(machine = %m.spec.id, error = %e, "dropping a checkpoint before an image change");
            }
            info!(machine = %m.spec.id, from = %was, to = %m.spec.image, "booting an image cold");
        }
        let t = Instant::now();
        let result = self.runtime.start(m.machine()).await;
        info!(
            machine = %m.spec.id,
            disks_ms = prepared.disks_ms,
            image_ms = prepared.image_ms,
            boot_ms = ms(t),
            ms = ms(started),
            ok = result.is_ok(),
            "start"
        );
        self.finish_op(m, result, MachineState::Running, None).await
    }

    async fn stop(&self, m: Stored) -> Done {
        let result = match m.record.state {
            MachineState::Stopped | MachineState::Incoming | MachineState::Moved => {
                return unchanged(m);
            }
            MachineState::Sleeping => self.runtime.drop_checkpoint(m.machine()).await,
            _ => self.runtime.stop(m.machine()).await,
        };
        self.finish_op(m, result, MachineState::Stopped, None).await
    }

    async fn sleep(&self, m: Stored) -> Done {
        match m.record.state {
            MachineState::Sleeping => return unchanged(m),
            MachineState::Running => {}
            _ => return invalid(&m, "sleep"),
        }
        let result = self.runtime.checkpoint(m.machine()).await;
        let slept = result.is_ok();
        if slept && let Some(d) = self.storage.disks(&m.spec.id) {
            // What it read since it woke is its working set: the next wake fetches it first.
            d.finish_hot();
        }
        let done = self
            .finish_op(m, result, MachineState::Sleeping, None)
            .await;
        if slept {
            // The checkpoint goes up to object storage now.
            self.writeback_now.notify_one();
        }
        done
    }

    pub(super) async fn wake(&self, m: Stored) -> Done {
        let started = Instant::now();
        match m.record.state {
            MachineState::Running => return unchanged(m),
            MachineState::Creating | MachineState::Incoming | MachineState::Moved => {
                return invalid(&m, "wake");
            }
            MachineState::Sleeping => {
                let prepared = match self.prepare_boot(&m).await {
                    Ok(p) => p,
                    Err(e) => return (Change::Unchanged(Some(m.record)), Err(e)),
                };
                if let Some(d) = self.storage.disks(&m.spec.id) {
                    d.record_hot();
                }
                let t = Instant::now();
                let restored = self.runtime.restore(m.machine()).await;
                info!(
                    machine = %m.spec.id,
                    disks_ms = prepared.disks_ms,
                    image_ms = prepared.image_ms,
                    restore_ms = ms(t),
                    ms = ms(started),
                    ok = restored.is_ok(),
                    "wake: restore"
                );
                match restored {
                    Ok(()) => {
                        return self
                            .finish_op(m, Ok(()), MachineState::Running, Some(WakeKind::Restored))
                            .await;
                    }
                    Err(e) => {
                        warn!(machine = %m.spec.id, error = %e, "restore failed; cold-booting");
                    }
                }
                if let Err(e) = self.runtime.drop_checkpoint(m.machine()).await {
                    warn!(machine = %m.spec.id, error = %e, "dropping the checkpoint");
                }
            }
            // Stopped, or failed: there's no checkpoint, so waking is a cold boot.
            MachineState::Stopped | MachineState::Failed => {
                if let Err(e) = self.prepare_boot(&m).await {
                    return (Change::Unchanged(Some(m.record)), Err(e));
                }
            }
        }
        let t = Instant::now();
        let result = self.runtime.start(m.machine()).await;
        info!(
            machine = %m.spec.id,
            boot_ms = ms(t),
            ms = ms(started),
            ok = result.is_ok(),
            "wake: cold boot"
        );
        self.finish_op(m, result, MachineState::Running, Some(WakeKind::ColdBoot))
            .await
    }

    /// More memory for a running machine now (a VM's plugged in live), any size for a stopped
    /// one at its next boot.
    async fn resize(&self, mut m: Stored, memory_mb: u64, disk_gb: Option<u32>) -> Done {
        let was = m.spec.size;
        let mut size = was;
        size.memory_mb = memory_mb;
        size.disk_gb = disk_gb.unwrap_or(was.disk_gb);
        if size == was {
            return unchanged(m);
        }
        if size.disk_gb < was.disk_gb {
            return refuse(ErrorCode::InvalidState, "a disk only gets larger");
        }
        if let Err(e) = (MachineSpec {
            size,
            ..m.spec.clone()
        })
        .validate()
        {
            return refuse(ErrorCode::InvalidSpec, e);
        }
        match m.record.state {
            MachineState::Stopped | MachineState::Failed => {}
            MachineState::Running => {
                if memory_mb < was.memory_mb {
                    return refuse(
                        ErrorCode::InvalidState,
                        "a running machine's memory only grows; stop it to make it smaller",
                    );
                }
                // A VM's memory is reserved: the growth must fit above the host's floor.
                if m.spec.tier == Tier::Vm && memory_mb > was.memory_mb {
                    let host = self.runtime.host().await;
                    let more = (memory_mb - was.memory_mb) << 20;
                    if host.memory_available_bytes < self.config.pressure_available_bytes + more {
                        return refuse(
                            ErrorCode::NoCapacity,
                            format!(
                                "the host can't fit {} MiB more ({} MiB available)",
                                memory_mb - was.memory_mb,
                                host.memory_available_bytes >> 20
                            ),
                        );
                    }
                }
                if memory_mb != was.memory_mb
                    && let Err(e) = self.runtime.resize(m.machine(), memory_mb).await
                {
                    return (Change::Unchanged(Some(m.record)), Err(e.into()));
                }
                // The memory it has now, whatever becomes of its disk.
                m.spec.size.memory_mb = memory_mb;
                m.record.size.memory_mb = memory_mb;
                let mut grown = m.clone();
                grown.spec.size = size;
                if size.disk_gb != was.disk_gb
                    && let Err(e) = self.grow_disk(&grown).await
                {
                    warn!(machine = %m.spec.id, error = %e, "making its disk larger");
                    let error = Err(e.into());
                    return if memory_mb == was.memory_mb {
                        (Change::Unchanged(Some(m.record)), error)
                    } else {
                        (Change::Put(Box::new(m)), error)
                    };
                }
            }
            _ => return invalid(&m, "resize"),
        }
        info!(
            machine = %m.spec.id,
            from_mib = was.memory_mb, to_mib = memory_mb,
            from_gb = was.disk_gb, to_gb = size.disk_gb,
            "resized"
        );
        m.spec.size = size;
        m.record.size = size;
        (Change::Put(Box::new(m)), Ok(()))
    }

    /// Makes a running machine's disk as large as `m`'s spec says: its volume, what serves it,
    /// and the filesystem on it, or its VM is told.
    async fn grow_disk(&self, m: &Stored) -> Result<(), RuntimeError> {
        self.storage.grow(m.machine()).await?;
        self.runtime.grow_disk(m.machine()).await
    }

    async fn delete(&self, m: Stored) -> Done {
        match self.erase(&m).await {
            Ok(()) => {
                info!(machine = %m.spec.id, "deleted");
                self.keys.forget(&m.spec.id);
                (Change::Removed(m.spec.id), Ok(()))
            }
            Err(e) => self.finish_op(m, Err(e), MachineState::Stopped, None).await,
        }
    }

    /// On success, moves the record to `state`. On failure, the record follows what the
    /// runtime shows (a create that failed is `failed`), and the reply carries the error.
    pub(super) async fn finish_op(
        &self,
        mut m: Stored,
        result: Result<(), RuntimeError>,
        state: MachineState,
        wake: Option<WakeKind>,
    ) -> Done {
        // A runtime only sees "I/O error": the volume knows why.
        let result = result.map_err(|mut e| {
            let why = self.storage.disks(&m.spec.id).and_then(|d| {
                d.volumes
                    .iter()
                    .find_map(|v| v.trouble(Duration::from_secs(600)))
            });
            if let Some(why) = why {
                e.message = format!("{} (its disk: {why})", e.message);
            }
            e
        });
        let result = match result {
            Ok(()) => {
                m.record.state = state;
                m.record.error = None;
                if wake.is_some() {
                    m.record.last_wake = wake;
                }
                Ok(())
            }
            Err(e) => {
                let error = HostError::from(e);
                if m.record.state == MachineState::Creating {
                    m.record.state = MachineState::Failed;
                    m.record.error = Some(error.clone());
                } else {
                    let seen = self.runtime.list().await.unwrap_or_default();
                    let seen = seen.iter().find(|o| o.id == m.spec.id);
                    settle(&mut m.record, seen, &error.message);
                }
                Err(error)
            }
        };
        m.record.disk_used_bytes = self.disk_used(&m).await;
        (Change::Put(Box::new(m)), result)
    }
}

/// How long a boot's preparation took, for the log.
pub(super) struct Prepared {
    disks_ms: u64,
    image_ms: u64,
}

fn ms(since: Instant) -> u64 {
    since.elapsed().as_millis() as u64
}

/// A record for a machine new to this host.
pub(super) fn new_machine(spec: MachineSpec, state: MachineState) -> Stored {
    Stored {
        record: MachineRecord {
            id: spec.id.clone(),
            seq: 0,
            state,
            image: spec.image.clone(),
            size: spec.size,
            tier: spec.tier,
            last_wake: None,
            disk_used_bytes: 0,
            error: None,
            last_cause: None,
            generation: spec.generation,
            updated_at: String::new(),
        },
        spec,
        slot: 0,
    }
}

/// A command for an older placement than the one held here.
pub(super) fn stale(m: &Stored, generation: u64) -> Done {
    refuse(
        ErrorCode::InvalidState,
        format!(
            "this host holds {} at generation {}, newer than {generation}",
            m.spec.id, m.spec.generation
        ),
    )
}

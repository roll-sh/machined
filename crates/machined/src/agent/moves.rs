//! A move's source (docs/moves.md §3): catch the target's disk up while the machine runs, send
//! a memory base, cut over in a quiet gap (shared tier) or migrate live (VM), and the machine is
//! `moved` here. A sleeping or stopped machine sends its disk only. Anything that fails before the target runs it resumes it here; `abort` stops a
//! move in flight the same way.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use machined_proto::{
    ErrorCode, HostError, MachineState, MoveBase, MoveReport, MoveTarget, Tier, WakeKind,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::{info, warn};

use super::commands::{Done, invalid, refuse, unchanged};
use super::{Agent, Change, host_error};
use crate::moves::relay::{self, Counters, DiskSend};
use crate::moves::wire::{self, Control};
use crate::moves::{self, CATCH_UP_UNDER};
use crate::quiet;
use crate::runtime::Runtime;
use crate::store::Stored;

/// Disk increments sent before the cut-over at most, whatever their size.
const CATCH_UP_ROUNDS: u32 = 8;
/// A sleep checkpoint younger than this is the memory base.
const BASE_RECENT: Duration = Duration::from_secs(30 * 60);
/// How long past its deadline a move may take before it's given up.
const OVERRUN: Duration = Duration::from_secs(120);

/// Why a move ended without the target holding the machine.
enum Failure {
    /// Nothing the target can run went over: the machine resumes here.
    Before(String),
    /// The target may run the machine (the connection broke after it was told to start): it
    /// stays stopped here, so it never runs in two places, until an `abort` resumes it.
    InDoubt(String),
}

fn ms(d: Duration) -> u64 {
    d.as_millis() as u64
}

fn io_err(e: io::Error) -> String {
    e.to_string()
}

/// A snapshot name for a move's increment, unique on this machine.
fn move_snapshot(round: u32) -> String {
    let at = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    format!("mv{at}-{round}")
}

impl<R: Runtime> Agent<R> {
    /// What reaches a moved machine's fleet address here goes on to the target until the
    /// fleet's routes switch: a client's packets sent in between (its ACKs among them) aren't
    /// dropped, so its connections don't stall waiting for retransmits. A cut-over sets it
    /// before the target starts the machine (nothing runs here by then); every move sets it
    /// again once it's done. It's stored first, so a restart forwards there again
    /// ([`Agent::reconcile`]) until the copy here is deleted or the move is aborted.
    async fn forward_to_target(&self, m: &Stored, target: &str) {
        if crate::network::fleet_addr(m.machine()).is_none() {
            return;
        }
        let via = match target.parse::<std::net::SocketAddr>() {
            Ok(std::net::SocketAddr::V4(a)) => *a.ip(),
            _ => {
                warn!(machine = %m.spec.id, addr = %target, "a move's target isn't an IPv4 address; not forwarding to it");
                return;
            }
        };
        if let Err(e) = self.shared().store.set_forward(&m.spec.id, via) {
            warn!(machine = %m.spec.id, error = %e, "storing a moved machine's forward");
        }
        if let Err(e) = self.runtime.forward(m.machine(), via).await {
            warn!(machine = %m.spec.id, error = %e.message, "forwarding a moved machine's address to its target");
        }
    }

    pub(super) async fn send_to(
        &self,
        mut m: Stored,
        target: MoveTarget,
        deadline_secs: u32,
    ) -> (Done, MoveReport) {
        let mut report = MoveReport::default();
        let was = m.record.state;
        if !matches!(
            was,
            MachineState::Running | MachineState::Sleeping | MachineState::Stopped
        ) {
            return (invalid(&m, "move"), report);
        }
        if !self.storage.replication() {
            return (
                refuse(
                    ErrorCode::InvalidState,
                    "this host's disks aren't lazy volumes: it can't move machines",
                ),
                report,
            );
        }
        // Its address goes with it, or its connections break: only a fleet address does.
        if m.record.state == MachineState::Running
            && crate::network::fleet_addr(m.machine()).is_none()
        {
            return (
                refuse(
                    ErrorCode::InvalidState,
                    "a running machine moves only with a fleet address (spec.address)",
                ),
                report,
            );
        }
        let started = Instant::now();
        let deadline = started + Duration::from_secs(deadline_secs.into());
        let dir = self.config.move_dir.join(&m.spec.id);
        let _ = std::fs::remove_dir_all(&dir);
        if let Err(e) = crate::files::private_dir(&dir) {
            return (
                refuse(
                    ErrorCode::MoveFailed,
                    format!("making {}: {e}", dir.display()),
                ),
                report,
            );
        }
        let committed = AtomicBool::new(false);
        let mut cancel = self.cancel_handle(&m.spec.id);
        let outcome = tokio::select! {
            r = tokio::time::timeout_at(
                (deadline + OVERRUN).into(),
                self.move_out(&m, &target, deadline, &dir, &mut report, &committed),
            ) => r.unwrap_or_else(|_| Err("the move overran its deadline".into())),
            _ = cancel.wait_for(|c| *c) => Err("aborted".into()),
        };
        self.cancel_done(&m.spec.id);
        report.total_ms = ms(started.elapsed());
        if outcome.is_ok() || committed.load(Ordering::SeqCst) {
            // So an `abort` puts it back as it was, not running.
            if let Err(e) = self.shared().store.set_moved_from(&m.spec.id, was) {
                warn!(machine = %m.spec.id, error = %e, "storing what a moved machine was");
            }
        }
        let failure = match outcome {
            Ok(()) => {
                info!(machine = %m.spec.id, to = %target.host_id, "moved");
                self.forward_to_target(&m, &target.addr).await;
                m.record.state = MachineState::Moved;
                m.record.error = None;
                let _ = std::fs::remove_dir_all(dir.join("base"));
                return ((Change::Put(Box::new(m)), Ok(())), report);
            }
            Err(message) if committed.load(Ordering::SeqCst) => Failure::InDoubt(message),
            Err(message) => Failure::Before(message),
        };
        match failure {
            Failure::InDoubt(message) => {
                warn!(machine = %m.spec.id, error = %message, "a move ended in doubt; the machine stays stopped here");
                if self
                    .runtime
                    .list()
                    .await
                    .unwrap_or_default()
                    .iter()
                    .any(|o| o.id == m.spec.id && o.running)
                    && let Err(e) = self.runtime.stop(m.machine()).await
                {
                    warn!(machine = %m.spec.id, error = %e, "stopping a machine whose move is in doubt");
                }
                m.record.state = MachineState::Moved;
                let error = host_error(
                    ErrorCode::MoveFailed,
                    format!(
                        "{message}; the target may run the machine, so it's stopped here \
                         (an abort resumes it)"
                    ),
                );
                ((Change::Put(Box::new(m)), Err(error)), report)
            }
            Failure::Before(message) => {
                warn!(machine = %m.spec.id, error = %message, "a move failed; resuming the machine here");
                // A stopped machine stays stopped: nothing ran, nothing resumes.
                let resumed = match was {
                    MachineState::Stopped => Ok(()),
                    _ => self.resume(&mut m, &dir).await,
                };
                let _ = std::fs::remove_dir_all(&dir);
                let message = match resumed {
                    Ok(()) => message,
                    Err(e) => format!("{message}; resuming it failed too: {}", e.message),
                };
                let error = host_error(ErrorCode::MoveFailed, message);
                ((Change::Put(Box::new(m)), Err(error)), report)
            }
        }
    }

    /// Runs the machine here again after a move that didn't finish: as it was if it still
    /// runs, from the cut-over's image if one was taken, else a cold boot. A sleeping machine
    /// stays asleep.
    async fn resume(&self, m: &mut Stored, dir: &Path) -> Result<(), HostError> {
        let running = self
            .runtime
            .list()
            .await
            .unwrap_or_default()
            .iter()
            .any(|o| o.id == m.spec.id && o.running);
        if running || m.record.state == MachineState::Sleeping {
            return Ok(());
        }
        self.open_disks(m).await?;
        let cut = dir.join("cut");
        if cut.is_dir() {
            match self.runtime.restore_image(m.machine(), &cut).await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    warn!(machine = %m.spec.id, error = %e, "resuming from the cut-over image; cold-booting")
                }
            }
        }
        match self.runtime.start(m.machine()).await {
            Ok(()) => {
                m.record.last_wake = Some(WakeKind::ColdBoot);
                Ok(())
            }
            Err(e) => {
                m.record.state = MachineState::Stopped;
                m.record.error = Some(e.clone().into());
                Err(e.into())
            }
        }
    }

    /// `abort`: a target discards what it got; a moved source runs the machine again.
    pub(super) async fn abort(&self, mut m: Stored) -> Done {
        match m.record.state {
            MachineState::Incoming => {
                self.incoming
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&m.spec.id);
                match self.erase(&m).await {
                    Ok(()) => {
                        info!(machine = %m.spec.id, "discarded an incoming machine");
                        (Change::Removed(m.spec.id), Ok(()))
                    }
                    Err(e) => (Change::Unchanged(Some(m.record)), Err(e.into())),
                }
            }
            MachineState::Moved => {
                let dir = self.config.move_dir.join(&m.spec.id);
                let was = self
                    .shared()
                    .store
                    .moved_from(&m.spec.id)
                    .ok()
                    .flatten()
                    .unwrap_or(MachineState::Running);
                // A machine that was asleep or stopped goes back to that, never running.
                m.record.state = was;
                let result = match was {
                    MachineState::Stopped => Ok(()),
                    _ => self.resume(&mut m, &dir).await,
                };
                if let Err(e) = self.shared().store.clear_moved_from(&m.spec.id) {
                    warn!(machine = %m.spec.id, error = %e, "clearing what a moved machine was");
                }
                let _ = std::fs::remove_dir_all(&dir);
                if result.is_ok() {
                    info!(machine = %m.spec.id, state = ?was, "a move was aborted; the machine is back here");
                    m.record.error = None;
                }
                m.record.disk_used_bytes = self.disk_used(&m).await;
                (Change::Put(Box::new(m)), result)
            }
            _ => unchanged(m),
        }
    }

    async fn move_out(
        &self,
        m: &Stored,
        target: &MoveTarget,
        deadline: Instant,
        dir: &Path,
        report: &mut MoveReport,
        committed: &AtomicBool,
    ) -> Result<(), String> {
        let id = m.spec.id.as_str();
        let conn = moves::connect(&target.addr, &target.cert_sha256, id, &target.token)
            .await
            .map_err(|e| format!("connecting to the target: {e}"))?;
        let (mut rd, mut wr) = tokio::io::split(conn);
        let Control::Ready {
            snapshots: mut theirs,
            disk_free,
            memory_free,
        } = wire::expect(&mut rd).await.map_err(io_err)?
        else {
            return Err("the target didn't say it was ready".into());
        };
        let memory = m.spec.size.memory_mb << 20;
        if m.record.state == MachineState::Running && memory_free < memory {
            return Err(format!(
                "the target has {} MiB of memory free, the machine needs {}",
                memory_free >> 20,
                memory >> 20
            ));
        }
        // Snapshot numbers go on past every one used: kept, or taken here and not (yet) kept.
        let used = self.storage.disks(id).map_or(0, |d| d.seq());
        let seq = self
            .shared()
            .store
            .kept(id)
            .map_err(|e| e.to_string())?
            .seq
            .max(used);
        wire::control(&mut wr, &Control::Chain { seq })
            .await
            .map_err(io_err)?;

        // Catch the disk up while the machine runs.
        let catch_up = Instant::now();
        let mut last;
        loop {
            let name = move_snapshot(report.catch_up_rounds);
            let bytes = self
                .send_disk(id, &name, &theirs, disk_free, &mut rd, &mut wr)
                .await?;
            theirs.push(name.clone());
            last = name;
            report.catch_up_rounds += 1;
            report.catch_up_bytes += bytes;
            if bytes < CATCH_UP_UNDER
                || report.catch_up_rounds >= CATCH_UP_ROUNDS
                || Instant::now() >= deadline
            {
                break;
            }
        }
        report.catch_up_ms = ms(catch_up.elapsed());

        match (m.record.state, m.spec.tier) {
            // Nothing runs: the volumes (a sleeping one's checkpoint volume too) are whole already.
            (MachineState::Sleeping | MachineState::Stopped, _) => {
                report.base = MoveBase::Disk;
                committed.store(true, Ordering::SeqCst);
                let last = match m.record.state {
                    MachineState::Sleeping => Control::Sleeping,
                    _ => Control::Stopped,
                };
                wire::control(&mut wr, &last).await.map_err(io_err)?;
                expect_started(&mut rd).await
            }
            (_, Tier::Shared) => {
                self.cut_over(
                    m,
                    &target.addr,
                    deadline,
                    dir,
                    report,
                    committed,
                    &theirs,
                    disk_free,
                    &mut rd,
                    &mut wr,
                )
                .await
            }
            (_, Tier::Vm) => {
                self.migrate(m, dir, report, committed, &last, &mut rd, &mut wr)
                    .await
            }
        }
    }

    /// Snapshots the machine and sends what the target lacks: an increment on the newest
    /// snapshot it holds, else everything. Returns the bytes sent.
    async fn send_disk<Rd, Wr>(
        &self,
        id: &str,
        name: &str,
        theirs: &[String],
        disk_free: u64,
        rd: &mut Rd,
        wr: &mut Wr,
    ) -> Result<u64, String>
    where
        Rd: AsyncRead + Unpin + ?Sized,
        Wr: AsyncWrite + Unpin + ?Sized,
    {
        self.storage
            .snapshot(id, name)
            .await
            .map_err(|e| e.message)?;
        let ours = self.storage.snapshots(id).await.map_err(|e| e.message)?;
        let base = ours
            .iter()
            .rev()
            .find(|s| s.as_str() != name && theirs.contains(s))
            .cloned();
        if base.is_none() && self.storage.used(id).await > disk_free {
            return Err("the target hasn't the room for the machine's disk".into());
        }
        let mut sending = self
            .storage
            .send(id, base.as_deref(), name)
            .await
            .map_err(|e| e.message)?;
        wire::control(
            wr,
            &Control::Disk {
                snapshot: name.into(),
                base,
            },
        )
        .await
        .map_err(io_err)?;
        let bytes = wire::stream(&mut sending.stream, wr)
            .await
            .map_err(|e| format!("sending the disk: {e}"))?;
        sending.done.await.map_err(|e| e.message)?;
        moves::acked(rd).await.map_err(io_err)?;
        Ok(bytes)
    }

    /// Samples the machine every 100 ms until a gap (no traffic, little CPU) or `until`. True
    /// in a gap.
    async fn wait_gap(&self, m: &Stored, until: Instant) -> bool {
        let addr = crate::network::address(m.machine());
        let sample = || async {
            let cpu = self.runtime.cpu_ms(m.machine()).await.unwrap_or(0);
            quiet::Sample::take(Instant::now(), cpu, addr, &self.probe.flows())
        };
        let mut before = sample().await;
        loop {
            tokio::time::sleep(quiet::GAP).await;
            let now = sample().await;
            if quiet::calm(&before, &now, quiet::GAP_CPU) {
                return true;
            }
            if Instant::now() >= until {
                return false;
            }
            before = now;
        }
    }

    /// The shared tier's cut-over: a memory base goes while the machine runs, then in a gap the
    /// machine is checkpointed and only what changed goes, with the disk's last increment.
    #[allow(clippy::too_many_arguments)]
    async fn cut_over<Rd, Wr>(
        &self,
        m: &Stored,
        target: &str,
        deadline: Instant,
        dir: &Path,
        report: &mut MoveReport,
        committed: &AtomicBool,
        theirs: &[String],
        disk_free: u64,
        rd: &mut Rd,
        wr: &mut Wr,
    ) -> Result<(), String>
    where
        Rd: AsyncRead + Unpin + ?Sized,
        Wr: AsyncWrite + Unpin + ?Sized,
    {
        let machine = m.machine();
        let recent = self
            .runtime
            .last_image(machine)
            .await
            .filter(|(_, at)| at.elapsed().is_ok_and(|age| age < BASE_RECENT));
        let base: PathBuf = match recent {
            Some((image, _)) => {
                report.base = MoveBase::Sleep;
                image
            }
            None => {
                // A save while it runs: local and short, so in a gap if one comes soon.
                report.base = MoveBase::LeaveRunning;
                let now = Instant::now();
                self.wait_gap(m, now + deadline.saturating_duration_since(now) / 2)
                    .await;
                let base = dir.join("base");
                std::fs::create_dir_all(&base).map_err(io_err)?;
                self.runtime
                    .image(machine, &base, true)
                    .await
                    .map_err(|e| format!("the memory base: {}", e.message))?;
                base
            }
        };
        report.base_bytes = moves::send_base(&base, rd, wr).await.map_err(io_err)?;
        let hashes = moves::hash_base(base.clone()).await.map_err(io_err)?;

        let gap = Instant::now();
        report.in_gap = self.wait_gap(m, deadline).await;
        report.gap_wait_ms = ms(gap.elapsed());

        // The pause: from here the machine is stopped until the target runs it.
        let pause = Instant::now();
        let cut = dir.join("cut");
        std::fs::create_dir_all(&cut).map_err(io_err)?;
        self.runtime
            .image(machine, &cut, false)
            .await
            .map_err(|e| format!("the cut-over's image: {}", e.message))?;
        let name = move_snapshot(report.catch_up_rounds);
        report.pause_bytes += self
            .send_disk(&m.spec.id, &name, theirs, disk_free, rd, wr)
            .await?;
        report.pause_bytes += moves::send_cut(&cut, &base, &hashes, rd, wr)
            .await
            .map_err(io_err)?;
        committed.store(true, Ordering::SeqCst);
        self.forward_to_target(m, target).await;
        wire::control(wr, &Control::Start).await.map_err(io_err)?;
        expect_started(rd).await?;
        report.pause_ms = ms(pause.elapsed());
        Ok(())
    }

    /// A VM's live migration: Cloud Hypervisor's own protocol over the move's connection, the
    /// disk's last increment sent while the VM is paused.
    #[allow(clippy::too_many_arguments)]
    async fn migrate<Rd, Wr>(
        &self,
        m: &Stored,
        dir: &Path,
        report: &mut MoveReport,
        committed: &AtomicBool,
        last: &str,
        rd: &mut Rd,
        wr: &mut Wr,
    ) -> Result<(), String>
    where
        Rd: AsyncRead + Unpin,
        Wr: AsyncWrite + Unpin,
    {
        report.base = MoveBase::Live;
        let id = m.spec.id.as_str();
        wire::control(wr, &Control::Migrate).await.map_err(io_err)?;
        let socket = dir.join("send.sock");
        let _ = std::fs::remove_file(&socket);
        let listener = tokio::net::UnixListener::bind(&socket).map_err(io_err)?;
        let counters = Counters::default();
        let paused_at = std::sync::Mutex::new(None::<Instant>);
        let name = move_snapshot(report.catch_up_rounds);
        let last_disk = Box::pin(async {
            self.storage
                .snapshot(id, &name)
                .await
                .map_err(|e| e.message)?;
            let sending = self
                .storage
                .send(id, Some(last), &name)
                .await
                .map_err(|e| e.message)?;
            Ok(DiskSend {
                snapshot: name.clone(),
                base: Some(last.to_string()),
                sending,
            })
        });
        let relayed = async {
            let (vmm, _) = listener.accept().await.map_err(io_err)?;
            relay::source(vmm, rd, wr, last_disk, &counters).await
        };
        let send = self.runtime.migrate_send(m.machine(), &socket);
        // When the VM pauses for its last pass: the pause the machine sees starts there.
        let watch_pause = async {
            loop {
                if self.runtime.paused(m.machine()).await {
                    counters.paused.store(true, Ordering::Relaxed);
                    *paused_at.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            std::future::pending::<()>().await
        };
        let (sent, relayed) = tokio::select! {
            r = async { tokio::join!(send, relayed) } => r,
            _ = watch_pause => unreachable!("never ends"),
        };
        let _ = std::fs::remove_file(&socket);
        let completed = counters.completed.load(Ordering::SeqCst);
        if let Err(e) = relayed.and(sent.map_err(|e| e.message)) {
            committed.store(completed, Ordering::SeqCst);
            return Err(e);
        }
        let paused = paused_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .or(*counters.state_at.lock().unwrap_or_else(|e| e.into_inner()));
        report.pause_ms = paused.map_or(0, |p| ms(p.elapsed()));
        report.pause_bytes = counters.pause_bytes.load(Ordering::Relaxed);
        report.base_bytes = counters
            .bytes
            .load(Ordering::Relaxed)
            .saturating_sub(report.pause_bytes);
        Ok(())
    }
}

async fn expect_started<Rd: AsyncRead + Unpin + ?Sized>(rd: &mut Rd) -> Result<(), String> {
    match wire::expect(rd).await {
        Ok(Control::Started) => Ok(()),
        Ok(other) => Err(format!("the target answered {other:?}")),
        Err(e) => Err(format!("the target: {e}")),
    }
}

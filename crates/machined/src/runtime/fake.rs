//! An in-memory runtime for tests: nothing runs, but every state change is tracked, and any
//! operation can be made to fail.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Mutex;
use std::time::Instant;

use machined_proto::{ErrorCode, RuntimeKind, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};

use super::{HostStats, Machine, Observed, Result, Runtime, RuntimeError, SandboxUsage};
use crate::moves::chproto;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    Create,
    Start,
    Stop,
    Checkpoint,
    Restore,
    Delete,
    Prepare,
    Image,
    RestoreImage,
    MigrateSend,
    MigrateReceive,
    Resize,
    GrowDisk,
    Warm,
}

/// A checkpoint's memory on the machine's (fake) `ckpt` dataset.
pub const CHECKPOINT_FILE: &str = "ckpt/memory";

/// Each fake machine's memory, as its images hold it.
pub const FAKE_MEMORY: usize = 4 << 20;
/// What a fake migration's receiver accepts at most.
const MAX_MIGRATION: u64 = 64 << 20;

#[derive(Clone, Debug, Default)]
struct FakeMachine {
    /// Its disk after it was made larger live.
    disk_gb: Option<u32>,
    /// Its memory after a live resize.
    memory_mb: Option<u64>,
    running: bool,
    checkpoint: bool,
    broken_checkpoint: bool,
    memory_bytes: u64,
    cpu_ms: u64,
    /// What its memory images hold.
    memory: Vec<u8>,
    /// Busy machines use a whole vCPU from then on.
    busy_since: Option<Instant>,
    cpu_spent: u64,
    paused: bool,
    /// The OOM killer ended it (cleared by its next boot).
    oom: bool,
    signals: Option<crate::memory::Signals>,
    cpu: Option<crate::cpu::Counters>,
    /// The image its last cold boot ran.
    image: String,
}

/// Distinct, incompressible-ish bytes per machine.
fn fill(id: &str) -> Vec<u8> {
    let mut x: u64 = id.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3)
    });
    (0..FAKE_MEMORY)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn io(context: &str) -> impl Fn(std::io::Error) -> RuntimeError + '_ {
    move |e| RuntimeError::internal(format!("{context}: {e}"))
}

/// Where the fake routes a machine's fleet address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// To the machine, running here.
    Here,
    /// On to a move's target.
    Via(std::net::Ipv4Addr),
}

#[derive(Default)]
struct State {
    machines: BTreeMap<String, FakeMachine>,
    /// Like the kernel's routes: they outlive machined, and only `adopt` and the machine's own
    /// operations change them.
    routes: BTreeMap<String, Route>,
    fail_next: HashMap<Op, RuntimeError>,
    calls: HashMap<Op, usize>,
    host_cpu: Option<crate::cpu::HostCounters>,
    /// Images warmed (digests), most recently used first, and for which tier.
    warm: Vec<(String, Option<Tier>)>,
    disk_free: Option<u64>,
}

pub struct Fake {
    state: Mutex<State>,
    /// Where checkpoints are kept besides memory, when set: the machine's (fake) `ckpt`
    /// dataset, as the real runtimes keep them, so a checkpoint goes wherever the machine's
    /// volumes go (a move, or a release and a wake on another host).
    disks: Mutex<Option<std::sync::Arc<crate::storage::fake::Fake>>>,
    tiers: Vec<Tier>,
    memory_total: u64,
    /// What the host uses besides machines.
    base_used: u64,
}

const DEFAULT_MACHINE_MEMORY: u64 = 64 << 20;

impl Default for Fake {
    fn default() -> Fake {
        Fake::new()
    }
}

impl Fake {
    /// Runs every tier.
    pub fn new() -> Fake {
        Fake::with_tiers(&[Tier::Shared, Tier::Vm])
    }

    pub fn with_tiers(tiers: &[Tier]) -> Fake {
        Fake {
            state: Mutex::default(),
            disks: Mutex::default(),
            tiers: tiers.to_vec(),
            memory_total: 16 << 30,
            base_used: 1 << 30,
        }
    }

    /// Keeps each checkpoint on the machine's (fake) datasets too, as [`CHECKPOINT_FILE`].
    pub fn keep_checkpoints_on(&self, disks: std::sync::Arc<crate::storage::fake::Fake>) {
        *self.disks.lock().unwrap_or_else(|e| e.into_inner()) = Some(disks);
    }

    fn disks(&self) -> Option<std::sync::Arc<crate::storage::fake::Fake>> {
        self.disks.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The next call of `op` fails with `code`.
    /// The images warmed here (digests) and for which tier, most recently used first.
    pub fn warmed(&self) -> Vec<(String, Option<Tier>)> {
        self.lock().warm.clone()
    }

    /// What the host's disk has free from now on.
    pub fn set_disk_free(&self, bytes: u64) {
        self.lock().disk_free = Some(bytes);
    }

    pub fn fail_next(&self, op: Op, code: ErrorCode, message: &str) {
        self.lock()
            .fail_next
            .insert(op, RuntimeError::new(code, message));
    }

    pub fn calls(&self, op: Op) -> usize {
        self.lock().calls.get(&op).copied().unwrap_or(0)
    }

    /// The machine's checkpoint exists but can't be restored.
    pub fn break_checkpoint(&self, id: &str) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            m.broken_checkpoint = true;
        }
    }

    /// A running machine's disk after it was made larger, if it was.
    pub fn disk_grown(&self, id: &str) -> Option<u32> {
        self.lock().machines.get(id).and_then(|m| m.disk_gb)
    }

    /// A running machine's memory after a live resize, if it had one.
    pub fn resized(&self, id: &str) -> Option<u64> {
        self.lock().machines.get(id).and_then(|m| m.memory_mb)
    }

    pub fn set_memory(&self, id: &str, bytes: u64) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            m.memory_bytes = bytes;
        }
    }

    /// The machine ran out of its own memory: the OOM killer ended it.
    pub fn oom(&self, id: &str) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            m.running = false;
            m.oom = true;
        }
    }

    /// The machine's processes end on their own (an ordinary exit).
    pub fn stop_on_its_own(&self, id: &str) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            m.running = false;
        }
    }

    /// What the machine's cgroup (or guest) says about its memory from now on.
    pub fn set_signals(&self, id: &str, signals: crate::memory::Signals) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            m.signals = Some(signals);
        }
    }

    /// What the machine's cgroup says about its CPU from now on (counters since its boot).
    pub fn set_cpu(&self, id: &str, cpu: crate::cpu::Counters) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            m.cpu = Some(cpu);
        }
    }

    /// What the host's CPU counters say from now on.
    pub fn set_host_cpu(&self, cpu: crate::cpu::HostCounters) {
        self.lock().host_cpu = Some(cpu);
    }

    /// Where the machine's fleet address goes, if anywhere.
    pub fn route(&self, id: &str) -> Option<Route> {
        self.lock().routes.get(id).copied()
    }

    /// The image the machine's last create or start booted.
    pub fn booted_image(&self, id: &str) -> Option<String> {
        self.lock().machines.get(id).map(|m| m.image.clone())
    }

    pub fn running(&self, id: &str) -> bool {
        self.lock().machines.get(id).is_some_and(|m| m.running)
    }

    /// The machine writes `bytes` into its memory at `offset`.
    pub fn dirty(&self, id: &str, offset: usize, bytes: &[u8]) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            let end = (offset + bytes.len()).min(m.memory.len());
            m.memory[offset..end].copy_from_slice(&bytes[..end - offset]);
        }
    }

    pub fn memory(&self, id: &str) -> Option<Vec<u8>> {
        self.lock().machines.get(id).map(|m| m.memory.clone())
    }

    /// A busy machine uses a whole vCPU, so it never has a quiet gap.
    pub fn set_busy(&self, id: &str, busy: bool) {
        if let Some(m) = self.lock().machines.get_mut(id) {
            if let Some(since) = m.busy_since.take() {
                m.cpu_spent += since.elapsed().as_millis() as u64;
            }
            if busy {
                m.busy_since = Some(Instant::now());
            }
        }
    }

    /// A host reboot: sandboxes are gone, checkpoints (on disk) stay.
    pub fn reboot(&self) {
        for m in self.lock().machines.values_mut() {
            m.running = false;
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn enter(&self, op: Op) -> Result<std::sync::MutexGuard<'_, State>> {
        let mut state = self.lock();
        *state.calls.entry(op).or_default() += 1;
        match state.fail_next.remove(&op) {
            Some(e) => Err(e),
            None => Ok(state),
        }
    }

    fn boot(&self, op: Op, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let mut state = self.enter(op)?;
        state.routes.insert(id.to_string(), Route::Here);
        let m = state.machines.entry(id.to_string()).or_default();
        m.image = machine.spec.image.clone();
        m.running = true;
        m.oom = false;
        m.signals = None;
        m.cpu = None;
        m.memory_mb = None;
        if m.memory_bytes == 0 {
            m.memory_bytes = DEFAULT_MACHINE_MEMORY;
        }
        if m.memory.is_empty() {
            m.memory = fill(id);
        }
        Ok(())
    }

    fn set(&self, id: &str, f: impl FnOnce(&mut FakeMachine)) {
        let mut state = self.lock();
        state.routes.insert(id.to_string(), Route::Here);
        let m = state.machines.entry(id.to_string()).or_default();
        if m.memory_bytes == 0 {
            m.memory_bytes = DEFAULT_MACHINE_MEMORY;
        }
        f(m);
    }
}

async fn header(stream: &mut UnixStream) -> std::io::Result<(u16, u64)> {
    let mut h = [0u8; chproto::HEADER];
    stream.read_exact(&mut h).await?;
    Ok(chproto::decode(&h))
}

/// Sends one request as Cloud Hypervisor does and waits for an OK.
async fn request(stream: &mut UnixStream, cmd: u16, payload: &[u8]) -> Result<()> {
    let send = async {
        stream
            .write_all(&chproto::encode(cmd, payload.len() as u64))
            .await?;
        stream.write_all(payload).await?;
        header(stream).await
    };
    let (status, _) = send.await.map_err(io("migrating"))?;
    if status != chproto::STATUS_OK {
        return Err(RuntimeError::internal(format!(
            "the receiver refused command {cmd}"
        )));
    }
    Ok(())
}

/// A `memory` request as Cloud Hypervisor sends one: the header's length is the range table's,
/// and the ranges' bytes follow it.
async fn send_memory(stream: &mut UnixStream, memory: &[u8], from: usize, to: usize) -> Result<()> {
    let send = async {
        stream
            .write_all(&chproto::encode(chproto::MEMORY, chproto::RANGE))
            .await?;
        stream
            .write_all(&chproto::range(from as u64, (to - from) as u64))
            .await?;
        stream.write_all(&memory[from..to]).await?;
        header(stream).await
    };
    let (status, _) = send.await.map_err(io("migrating"))?;
    if status != chproto::STATUS_OK {
        return Err(RuntimeError::internal("the receiver refused memory"));
    }
    Ok(())
}

/// Copies `length` bytes of a payload, bounded.
async fn payload(stream: &mut UnixStream, length: u64) -> Result<Vec<u8>> {
    if length > MAX_MIGRATION {
        return Err(RuntimeError::internal(
            "a migration payload past the fake's bound",
        ));
    }
    let mut buf = Vec::new();
    (&mut *stream)
        .take(length)
        .read_to_end(&mut buf)
        .await
        .map_err(io("migrating"))?;
    if buf.len() as u64 != length {
        return Err(RuntimeError::internal("a migration payload cut short"));
    }
    Ok(buf)
}

impl Runtime for Fake {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Fake
    }

    fn tiers(&self) -> Vec<Tier> {
        self.tiers.clone()
    }

    async fn adopt(
        &self,
        machines: &[Machine<'_>],
        forwards: &HashMap<String, std::net::Ipv4Addr>,
    ) -> Result<()> {
        let mut state = self.lock();
        for m in machines {
            let route = match forwards.get(&m.spec.id) {
                Some(via) => Route::Via(*via),
                None => Route::Here,
            };
            state.routes.insert(m.spec.id.clone(), route);
        }
        Ok(())
    }

    async fn forward(&self, machine: Machine<'_>, via: std::net::Ipv4Addr) -> Result<()> {
        self.lock()
            .routes
            .insert(machine.spec.id.clone(), Route::Via(via));
        Ok(())
    }

    async fn create(&self, machine: Machine<'_>) -> Result<()> {
        self.boot(Op::Create, machine)
    }

    async fn start(&self, machine: Machine<'_>) -> Result<()> {
        self.boot(Op::Start, machine)
    }

    async fn stop(&self, machine: Machine<'_>) -> Result<()> {
        let mut state = self.enter(Op::Stop)?;
        if let Some(m) = state.machines.get_mut(&machine.spec.id) {
            m.running = false;
        }
        Ok(())
    }

    async fn resize(&self, machine: Machine<'_>, memory_mb: u64) -> Result<()> {
        let mut state = self.enter(Op::Resize)?;
        let m = state
            .machines
            .get_mut(&machine.spec.id)
            .filter(|m| m.running)
            .ok_or_else(|| RuntimeError::internal("no running machine to resize"))?;
        m.memory_mb = Some(memory_mb);
        Ok(())
    }

    async fn grow_disk(&self, machine: Machine<'_>) -> Result<()> {
        let mut state = self.enter(Op::GrowDisk)?;
        let m = state
            .machines
            .get_mut(&machine.spec.id)
            .filter(|m| m.running)
            .ok_or_else(|| RuntimeError::internal("no running machine to resize"))?;
        m.disk_gb = Some(machine.spec.size.disk_gb);
        Ok(())
    }

    async fn checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let memory = {
            let mut state = self.enter(Op::Checkpoint)?;
            let m = state
                .machines
                .get_mut(id)
                .filter(|m| m.running)
                .ok_or_else(|| RuntimeError::internal("no sandbox to checkpoint"))?;
            m.running = false;
            m.checkpoint = true;
            m.broken_checkpoint = false;
            m.memory.clone()
        };
        if let Some(disks) = self.disks() {
            disks.write(id, CHECKPOINT_FILE, &memory).await;
        }
        Ok(())
    }

    async fn restore(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let on_disk = match self.disks() {
            Some(d) => d.read(id, CHECKPOINT_FILE).await,
            None => None,
        };
        {
            let mut state = self.enter(Op::Restore)?;
            match state.machines.get_mut(id) {
                Some(m) if m.broken_checkpoint => {
                    return Err(RuntimeError::internal("the checkpoint can't be restored"));
                }
                Some(m) if m.checkpoint => {
                    m.running = true;
                    m.checkpoint = false;
                    state.routes.insert(id.to_string(), Route::Here);
                }
                // Only on its disks: received from another host.
                _ => {
                    let memory = on_disk.ok_or_else(|| {
                        RuntimeError::internal("the checkpoint can't be restored")
                    })?;
                    let m = state.machines.entry(id.to_string()).or_default();
                    m.memory = memory;
                    m.memory_bytes = DEFAULT_MACHINE_MEMORY;
                    m.running = true;
                    m.checkpoint = false;
                    state.routes.insert(id.to_string(), Route::Here);
                }
            }
        }
        if let Some(disks) = self.disks() {
            disks.remove(id, CHECKPOINT_FILE).await;
        }
        Ok(())
    }

    async fn drop_checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        if let Some(m) = self.lock().machines.get_mut(&machine.spec.id) {
            m.checkpoint = false;
            m.broken_checkpoint = false;
        }
        if let Some(disks) = self.disks() {
            disks.remove(&machine.spec.id, CHECKPOINT_FILE).await;
        }
        Ok(())
    }

    async fn delete(&self, machine: Machine<'_>) -> Result<()> {
        let mut state = self.enter(Op::Delete)?;
        state.machines.remove(&machine.spec.id);
        state.routes.remove(&machine.spec.id);
        Ok(())
    }

    async fn list(&self) -> Result<Vec<Observed>> {
        let seen: Vec<Observed> = self
            .lock()
            .machines
            .iter()
            .map(|(id, m)| Observed {
                id: id.clone(),
                running: m.running,
                checkpoint: m.checkpoint,
            })
            .collect();
        let mut out = Vec::with_capacity(seen.len());
        for mut o in seen {
            if !o.checkpoint
                && let Some(d) = self.disks()
            {
                o.checkpoint = d.read(&o.id, CHECKPOINT_FILE).await.is_some();
            }
            out.push(o);
        }
        Ok(out)
    }

    async fn usage(&self) -> Vec<SandboxUsage> {
        let mut state = self.lock();
        state
            .machines
            .iter_mut()
            .filter(|(_, m)| m.running)
            .map(|(id, m)| {
                m.cpu_ms += 10;
                SandboxUsage {
                    id: id.clone(),
                    memory_bytes: m.memory_bytes,
                    cpu_total_ms: m.cpu_ms,
                    memory: m.signals.clone(),
                    cpu: m.cpu,
                }
            })
            .collect()
    }

    async fn host(&self) -> HostStats {
        let (machines, cpu) = {
            let state = self.lock();
            let used: u64 = state
                .machines
                .values()
                .filter(|m| m.running)
                .map(|m| m.memory_bytes)
                .sum();
            (used, state.host_cpu)
        };
        HostStats {
            memory_total_bytes: self.memory_total,
            memory_available_bytes: self
                .memory_total
                .saturating_sub(self.base_used)
                .saturating_sub(machines),
            load_one: 0.5,
            cpus: 8,
            disk_total_bytes: 500 << 30,
            disk_free_bytes: self.lock().disk_free.unwrap_or(400 << 30),
            disk_quota_enforced: false,
            cpu,
            swap: None,
        }
    }

    async fn disk_used(&self, _machine: Machine<'_>) -> u64 {
        4096
    }

    async fn warm(&self, image: &str, tier: Option<Tier>) -> Result<()> {
        let digest = machined_proto::image_digest(image)
            .ok_or_else(|| RuntimeError::new(ErrorCode::Image, "not pinned"))?
            .to_string();
        let mut state = self.enter(Op::Warm)?;
        state
            .warm
            .retain(|(d, t)| !(d == &digest && (t == &tier || tier.is_none())));
        state.warm.insert(0, (digest, tier));
        Ok(())
    }

    fn warm_images(&self) -> Vec<String> {
        let mut seen = Vec::new();
        for (d, _) in &self.lock().warm {
            if !seen.contains(d) {
                seen.push(d.clone());
            }
        }
        seen.truncate(machined_proto::MAX_WARM);
        seen
    }

    async fn evict_images(&self, keep: std::collections::HashSet<String>, pressed: bool) -> usize {
        let mut state = self.lock();
        let spare = if pressed { 0 } else { super::KEEP_COLD };
        let mut cold = 0;
        let before = state.warm.len();
        state.warm.retain(|(d, _)| {
            if keep.contains(d) {
                return true;
            }
            cold += 1;
            cold <= spare
        });
        before - state.warm.len()
    }

    async fn prepare(&self, _machine: Machine<'_>) -> Result<()> {
        self.enter(Op::Prepare).map(drop)
    }

    async fn image(&self, machine: Machine<'_>, dir: &Path, leave_running: bool) -> Result<()> {
        let id = machine.spec.id.as_str();
        let memory = {
            let state = self.enter(Op::Image)?;
            let m = state
                .machines
                .get(id)
                .filter(|m| m.running)
                .ok_or_else(|| RuntimeError::internal("no sandbox to image"))?;
            m.memory.clone()
        };
        std::fs::create_dir_all(dir).map_err(io("making the image dir"))?;
        std::fs::write(dir.join("pages.img"), &memory).map_err(io("writing the image"))?;
        std::fs::write(dir.join("checkpoint.img"), id).map_err(io("writing the image"))?;
        if !leave_running {
            self.set(id, |m| m.running = false);
        }
        Ok(())
    }

    async fn restore_image(&self, machine: Machine<'_>, dir: &Path) -> Result<()> {
        let id = machine.spec.id.as_str();
        drop(self.enter(Op::RestoreImage)?);
        let whose = std::fs::read(dir.join("checkpoint.img")).map_err(io("reading the image"))?;
        if whose != id.as_bytes() {
            return Err(RuntimeError::internal("the image is another machine's"));
        }
        let memory = std::fs::read(dir.join("pages.img")).map_err(io("reading the image"))?;
        self.set(id, |m| {
            m.memory = memory;
            m.running = true;
        });
        Ok(())
    }

    /// Speaks Cloud Hypervisor's side: start, config, memory while running, then paused: the
    /// last pages, state, complete.
    async fn migrate_send(&self, machine: Machine<'_>, socket: &Path) -> Result<()> {
        let id = machine.spec.id.as_str();
        let memory = {
            let state = self.enter(Op::MigrateSend)?;
            state
                .machines
                .get(id)
                .filter(|m| m.running)
                .map(|m| m.memory.clone())
                .ok_or_else(|| RuntimeError::internal("no VM to migrate"))?
        };
        let mut stream = UnixStream::connect(socket)
            .await
            .map_err(io("connecting to the migration socket"))?;
        let result = async {
            request(&mut stream, chproto::START, &[]).await?;
            request(&mut stream, chproto::CONFIG, id.as_bytes()).await?;
            let last = memory.len().saturating_sub(4096);
            send_memory(&mut stream, &memory, 0, last).await?;
            self.set(id, |m| m.paused = true);
            let memory = self.memory(id).unwrap_or(memory);
            send_memory(&mut stream, &memory, last, memory.len()).await?;
            request(&mut stream, chproto::STATE, b"state").await?;
            request(&mut stream, chproto::COMPLETE, &[]).await
        }
        .await;
        self.set(id, |m| {
            m.paused = false;
            m.running = result.is_err();
        });
        result
    }

    async fn migrate_receive(&self, machine: Machine<'_>, socket: &Path) -> Result<()> {
        let id = machine.spec.id.as_str();
        drop(self.enter(Op::MigrateReceive)?);
        let _ = std::fs::remove_file(socket);
        let listener = UnixListener::bind(socket).map_err(io("listening for the migration"))?;
        let (mut stream, _) = listener
            .accept()
            .await
            .map_err(io("accepting the migration"))?;
        let mut memory = vec![0u8; FAKE_MEMORY];
        loop {
            let (cmd, length) = header(&mut stream).await.map_err(io("migrating"))?;
            let body = payload(&mut stream, length).await?;
            match cmd {
                chproto::START | chproto::STATE => {}
                chproto::CONFIG if body != id.as_bytes() => {
                    return Err(RuntimeError::internal("the config is another machine's"));
                }
                chproto::CONFIG => {}
                chproto::MEMORY => {
                    // The table, then each range's bytes.
                    for r in body.as_chunks::<{ chproto::RANGE as usize }>().0 {
                        let gpa = u64::from_le_bytes(r[..8].try_into().expect("8"));
                        let len = chproto::range_length(r);
                        let end = gpa
                            .checked_add(len)
                            .filter(|end| *end <= memory.len() as u64)
                            .ok_or_else(|| RuntimeError::internal("pages past the VM's memory"))?;
                        let pages = payload(&mut stream, len).await?;
                        memory[gpa as usize..end as usize].copy_from_slice(&pages);
                    }
                }
                chproto::COMPLETE => {
                    stream
                        .write_all(&chproto::encode(chproto::STATUS_OK, 0))
                        .await
                        .map_err(io("migrating"))?;
                    self.set(id, |m| {
                        m.memory = memory;
                        m.running = true;
                    });
                    return Ok(());
                }
                other => {
                    return Err(RuntimeError::internal(format!(
                        "unexpected command {other}"
                    )));
                }
            }
            stream
                .write_all(&chproto::encode(chproto::STATUS_OK, 0))
                .await
                .map_err(io("migrating"))?;
        }
    }

    async fn paused(&self, machine: Machine<'_>) -> bool {
        self.lock()
            .machines
            .get(&machine.spec.id)
            .is_some_and(|m| m.paused)
    }

    async fn out_of_memory(&self, machine: Machine<'_>) -> Option<String> {
        let state = self.lock();
        let m = state.machines.get(&machine.spec.id)?;
        (m.oom && !m.running).then(|| {
            format!(
                "the machine used all of its {} MiB of memory and the OOM killer ended it",
                machine.spec.size.memory_mb
            )
        })
    }

    async fn cpu_ms(&self, machine: Machine<'_>) -> Option<u64> {
        let state = self.lock();
        let m = state.machines.get(&machine.spec.id).filter(|m| m.running)?;
        Some(m.cpu_spent + m.busy_since.map_or(0, |s| s.elapsed().as_millis() as u64))
    }
}

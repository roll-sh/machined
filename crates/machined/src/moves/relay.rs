//! A VM's live migration over a move's connection: Cloud Hypervisor's own protocol between the
//! two VMMs (each on a local UNIX socket), relayed in data frames, with the last disk increment
//! slipped in during the pause.
//!
//! Cloud Hypervisor pauses the VM before its last memory pass and sends its device state after
//! it; the target builds the VM's devices (opening its disks) on that `state` request. So the
//! source relay holds `state` back, sends the disk's last increment (the VM is paused: it's
//! whole), waits for the target to have it, and only then lets `state` through.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::{Mutex, mpsc};

use super::chproto::{self, COMPLETE, COMPLETE_PAUSED, HEADER, MEMORY, RANGE, STATE};
use super::wire::{self, Control, Frame, MAX_DATA};
use crate::storage::{BoxFuture, Sending};

/// What the source sends in the pause.
pub struct DiskSend {
    pub snapshot: String,
    pub base: Option<String>,
    pub sending: Sending,
}

/// Counted while relaying: bytes, and bytes since the VM paused.
#[derive(Default)]
pub struct Counters {
    pub paused: AtomicBool,
    pub bytes: AtomicU64,
    pub pause_bytes: AtomicU64,
    pub state_at: std::sync::Mutex<Option<Instant>>,
    /// `complete` went to the target: its VM may run from here on.
    pub completed: AtomicBool,
}

impl Counters {
    fn add(&self, n: u64) {
        self.bytes.fetch_add(n, Ordering::Relaxed);
        if self.paused.load(Ordering::Relaxed) {
            self.pause_bytes.fetch_add(n, Ordering::Relaxed);
        }
    }
}

fn other(message: impl Into<String>) -> io::Error {
    io::Error::other(message.into())
}

/// Copies exactly `n` bytes from `from` into data frames.
async fn copy_n<R, W>(from: &mut R, to: &mut W, mut n: u64, counters: &Counters) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buf = vec![0u8; MAX_DATA];
    while n > 0 {
        let want = (n as usize).min(buf.len());
        from.read_exact(&mut buf[..want]).await?;
        wire::data(to, &buf[..want]).await?;
        counters.add(want as u64);
        n -= want as u64;
    }
    Ok(())
}

/// Relays one request's payload: a memory request's range table (summing its ranges as it
/// goes), then the ranges' bytes; any other request's `length` bytes.
async fn payload<R, W>(
    cmd: u16,
    length: u64,
    from: &mut R,
    to: &mut W,
    counters: &Counters,
) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    if cmd != MEMORY {
        return copy_n(from, to, length, counters).await;
    }
    if !length.is_multiple_of(RANGE) {
        return Err(other("a memory table that isn't whole ranges"));
    }
    let mut pages = 0u64;
    let mut left = length;
    let mut table = vec![0u8; (MAX_DATA as u64 / RANGE * RANGE) as usize];
    while left > 0 {
        let want = (left as usize).min(table.len());
        from.read_exact(&mut table[..want]).await?;
        for r in table[..want].as_chunks::<{ RANGE as usize }>().0 {
            pages = pages
                .checked_add(chproto::range_length(r))
                .ok_or_else(|| other("memory ranges past 2^64 bytes"))?;
        }
        wire::data(to, &table[..want]).await?;
        counters.add(want as u64);
        left -= want as u64;
    }
    copy_n(from, to, pages, counters).await
}

/// The source's side. `vmm` is the source VMM's connection to the local socket; `last_disk`
/// takes the disk's last snapshot and starts its send (run when `state` comes). Returns once
/// the target says the VM runs there.
pub async fn source<R, W>(
    vmm: UnixStream,
    rd: &mut R,
    wr: &mut W,
    last_disk: BoxFuture<'_, Result<DiskSend, String>>,
    counters: &Counters,
) -> Result<(), String>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (mut vmm_rd, mut vmm_wr) = vmm.into_split();
    let (disk_ok_tx, mut disk_ok) = mpsc::channel::<()>(1);
    let mut last_disk = Some(last_disk);
    // VMM → target, holding `state` back for the disk.
    let up = async {
        loop {
            let mut h = [0u8; HEADER];
            match vmm_rd.read_exact(&mut h).await {
                Ok(_) => {}
                // The VMM is done (after `complete`), or gone.
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(e) => return Err(e.to_string()),
            }
            let (cmd, length) = chproto::decode(&h);
            if cmd == STATE
                && let Some(disk) = last_disk.take()
            {
                *counters.state_at.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                counters.paused.store(true, Ordering::Relaxed);
                let DiskSend {
                    snapshot,
                    base,
                    mut sending,
                } = disk.await?;
                wire::control(wr, &Control::Disk { snapshot, base })
                    .await
                    .map_err(|e| e.to_string())?;
                let n = wire::stream(&mut sending.stream, wr)
                    .await
                    .map_err(|e| format!("sending the last disk increment: {e}"))?;
                sending.done.await.map_err(|e| e.message)?;
                counters.add(n);
                disk_ok
                    .recv()
                    .await
                    .ok_or("the target never took the last disk increment")?;
            }
            if cmd == COMPLETE || cmd == COMPLETE_PAUSED {
                counters.completed.store(true, Ordering::SeqCst);
            }
            wire::data(wr, &h).await.map_err(|e| e.to_string())?;
            counters.add(HEADER as u64);
            payload(cmd, length, &mut vmm_rd, wr, counters)
                .await
                .map_err(|e| e.to_string())?;
        }
    };
    // Target → VMM: its VMM's responses, and our acknowledgements.
    let down = async {
        loop {
            match wire::read(rd).await.map_err(|e| e.to_string())? {
                Some(Frame::Data(d)) => vmm_wr.write_all(&d).await.map_err(|e| e.to_string())?,
                Some(Frame::Control(Control::Ok)) => {
                    let _ = disk_ok_tx.send(()).await;
                }
                Some(Frame::Control(Control::Started)) => return Ok(()),
                Some(Frame::Control(Control::Failed { message })) => {
                    return Err(format!("the target: {message}"));
                }
                Some(Frame::Control(c)) => {
                    return Err(format!("unexpected from the target: {c:?}"));
                }
                None => return Err("the target closed the connection".into()),
            }
        }
    };
    tokio::pin!(up, down);
    tokio::select! {
        r = &mut up => {
            r?;
            down.await
        }
        r = &mut down => {
            r?;
            // The target runs the VM; give the VMM a moment to see its last answer.
            let _ = tokio::time::timeout(Duration::from_secs(5), &mut up).await;
            Ok(())
        }
    }
}

/// Where the target puts a disk increment that arrives mid-migration: data frames from `rd`
/// to [`Control::End`].
pub trait DiskSink: Send + Sync {
    fn receive<'r>(
        &'r self,
        rd: &'r mut (dyn AsyncRead + Unpin + Send),
        snapshot: String,
        base: Option<String>,
    ) -> BoxFuture<'r, Result<(), String>>;
}

/// Connects to the receiving VMM's socket once it listens.
pub async fn connect(socket: &Path, within: Duration) -> io::Result<UnixStream> {
    let deadline = Instant::now() + within;
    loop {
        match UnixStream::connect(socket).await {
            Ok(s) => return Ok(s),
            Err(e) if Instant::now() > deadline => return Err(e),
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
}

/// The target's side, until the receiving VMM closes its end (after `complete`). `disk`
/// receives one disk increment (data frames to `End`) and answers when it's in.
pub async fn target<R, W>(
    vmm: UnixStream,
    rd: &mut R,
    wr: &Mutex<W>,
    disk: &dyn DiskSink,
) -> Result<(), String>
where
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin,
{
    let (mut vmm_rd, mut vmm_wr) = vmm.into_split();
    let down = async {
        loop {
            match wire::read(rd).await.map_err(|e| e.to_string())? {
                Some(Frame::Data(d)) => vmm_wr.write_all(&d).await.map_err(|e| e.to_string())?,
                Some(Frame::Control(Control::Disk { snapshot, base })) => {
                    disk.receive(rd, snapshot, base).await?;
                    wire::control(&mut *wr.lock().await, &Control::Ok)
                        .await
                        .map_err(|e| e.to_string())?;
                }
                Some(Frame::Control(Control::Failed { message })) => {
                    return Err(format!("the source: {message}"));
                }
                Some(Frame::Control(c)) => {
                    return Err(format!("unexpected from the source: {c:?}"));
                }
                None => return Err("the source closed the connection".into()),
            }
        }
    };
    let up = async {
        let mut buf = vec![0u8; MAX_DATA];
        loop {
            let n = vmm_rd.read(&mut buf).await.map_err(|e| e.to_string())?;
            if n == 0 {
                return Ok::<(), String>(());
            }
            wire::data(&mut *wr.lock().await, &buf[..n])
                .await
                .map_err(|e| e.to_string())?;
        }
    };
    // The source sends nothing once its VMM is done, so the end is the receiving VMM's.
    tokio::select! {
        r = up => r,
        r = down => r,
    }
}

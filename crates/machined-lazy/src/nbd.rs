//! A volume served to the host's kernel as a block device (`/dev/nbdN`), over NBD's
//! transmission phase on a socket pair.
//!
//! The device is made through NBD's netlink interface ([`linux::connect`]) with a dead
//! connection timeout, so a machined restart doesn't fail a single I/O: the kernel holds
//! requests while no server is connected, and the new machined hands it a fresh socket
//! ([`linux::reconfigure`]) and serves them. (E2B's NBD devices never reconnect; ours must
//! survive our own upgrades.)
//!
//! Requests are served concurrently (a read waiting on object storage doesn't hold up others)
//! and answered in any order, as NBD allows; a flush is answered once every write answered
//! before it is durable. Anything that isn't a well-formed request ends the connection.

use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::volume::Volume;

const REQUEST_MAGIC: u32 = 0x2560_9513;
const REPLY_MAGIC: u32 = 0x6744_6698;
const CMD_READ: u16 = 0;
const CMD_WRITE: u16 = 1;
const CMD_DISC: u16 = 2;
const CMD_FLUSH: u16 = 3;
const CMD_TRIM: u16 = 4;
const CMD_WRITE_ZEROES: u16 = 6;
const FLAG_FUA: u16 = 1;

pub const FLAG_HAS_FLAGS: u64 = 1 << 0;
pub const FLAG_SEND_FLUSH: u64 = 1 << 2;
pub const FLAG_SEND_FUA: u64 = 1 << 3;
pub const FLAG_SEND_TRIM: u64 = 1 << 5;
pub const FLAG_SEND_WRITE_ZEROES: u64 = 1 << 6;
/// What every device says it can do.
pub const SERVER_FLAGS: u64 =
    FLAG_HAS_FLAGS | FLAG_SEND_FLUSH | FLAG_SEND_FUA | FLAG_SEND_TRIM | FLAG_SEND_WRITE_ZEROES;
/// The largest request served (the kernel sends far less).
pub const MAX_REQUEST: u32 = 32 << 20;

const EIO: u32 = 5;
const EINVAL: u32 = 22;
const ENOSPC: u32 = 28;

/// What the server answers with.
struct Reply {
    handle: u64,
    error: u32,
    data: Vec<u8>,
}

fn errno(e: &crate::Error) -> u32 {
    match e {
        crate::Error::Invalid(_) => EINVAL,
        crate::Error::Io(io) if io.raw_os_error() == Some(28) => ENOSPC,
        _ => EIO,
    }
}

/// How serving a connection ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// The kernel said goodbye: the device is being taken away.
    Disconnected,
    /// The connection went without a word (a request ran past its time): the kernel still holds
    /// the device and its I/O, and waits for another one ([`linux::reconfigure`]).
    Lost,
    /// Told to stop: everything read off the connection is answered, and what the kernel sent
    /// since waits in it for whoever serves it next.
    Stopped,
}

/// Serves `volume` on `stream` until the kernel disconnects (or the stream ends).
pub async fn serve<S>(volume: Arc<Volume>, stream: S) -> std::io::Result<End>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (_never, stop) = tokio::sync::watch::channel(false);
    serve_until(volume, stream, stop).await.map(|(end, _)| end)
}

/// [`serve`], until `stop` turns true: then ([`End::Stopped`]) the connection comes back, between
/// two requests and with none unanswered.
pub async fn serve_until<S>(
    volume: Arc<Volume>,
    stream: S,
    stop: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<(End, Option<S>)>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (mut rd, mut wr) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::channel::<Reply>(256);
    let writer = tokio::spawn(async move {
        while let Some(r) = rx.recv().await {
            let mut head = [0u8; 16];
            head[..4].copy_from_slice(&REPLY_MAGIC.to_be_bytes());
            head[4..8].copy_from_slice(&r.error.to_be_bytes());
            head[8..].copy_from_slice(&r.handle.to_be_bytes());
            wr.write_all(&head).await?;
            if r.error == 0 && !r.data.is_empty() {
                wr.write_all(&r.data).await?;
            }
        }
        wr.flush().await?;
        Ok::<_, std::io::Error>(wr)
    });
    let result = requests(&volume, &mut rd, &tx, stop).await;
    drop(tx);
    // Ends once every request in flight has answered (each holds a sender).
    let written = writer
        .await
        .unwrap_or_else(|e| Err(std::io::Error::other(e)));
    let end = result?;
    match written {
        Ok(wr) if end == End::Stopped => Ok((end, Some(rd.unsplit(wr)))),
        // Answers nobody was left to read are what a lost connection is.
        Err(_) if end == End::Stopped => Ok((End::Lost, None)),
        Err(e) if end == End::Disconnected => Err(e),
        _ => Ok((end, None)),
    }
}

async fn requests<R: AsyncRead + Unpin>(
    volume: &Arc<Volume>,
    rd: &mut R,
    tx: &mpsc::Sender<Reply>,
    stop: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<End> {
    // Writes in flight, which a connection's end waits for.
    let inflight = Arc::new(tokio::sync::RwLock::new(()));
    let end = until_the_end(volume, rd, tx, &inflight, stop).await;
    // However it ended, its writes are over before it's said to be: the kernel sends a lost
    // connection's unanswered writes again on the next one, and an old one finishing late would
    // undo whatever was written there since.
    let _all = inflight.write().await;
    end
}

async fn until_the_end<R: AsyncRead + Unpin>(
    volume: &Arc<Volume>,
    rd: &mut R,
    tx: &mpsc::Sender<Reply>,
    inflight: &Arc<tokio::sync::RwLock<()>>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<End> {
    loop {
        let mut head = [0u8; 28];
        // Stops only between requests: a `read` dropped here took nothing off the connection.
        let first = tokio::select! {
            biased;
            Ok(_) = stop.wait_for(|stop| *stop) => return Ok(End::Stopped),
            n = rd.read(&mut head) => n?,
        };
        if first == 0 {
            return Ok(End::Lost);
        }
        match rd.read_exact(&mut head[first..]).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(End::Lost),
            Err(e) => return Err(e),
        }
        let magic = u32::from_be_bytes(head[..4].try_into().expect("4"));
        let flags = u16::from_be_bytes(head[4..6].try_into().expect("2"));
        let kind = u16::from_be_bytes(head[6..8].try_into().expect("2"));
        let handle = u64::from_be_bytes(head[8..16].try_into().expect("8"));
        let offset = u64::from_be_bytes(head[16..24].try_into().expect("8"));
        let len = u32::from_be_bytes(head[24..28].try_into().expect("4"));
        if magic != REQUEST_MAGIC {
            return Err(std::io::Error::other("not an NBD request"));
        }
        // What a read answers or a write carries is allocated here, so it's bounded; a discard
        // or write-zeroes carries nothing, and the kernel sends them up to 4 GiB (deleting a
        // large file on an ext4 mounted with `discard`): the volume checks their range.
        if matches!(kind, CMD_READ | CMD_WRITE) && len > MAX_REQUEST {
            return Err(std::io::Error::other(format!(
                "an NBD request of {len} bytes"
            )));
        }
        let volume = volume.clone();
        let tx = tx.clone();
        match kind {
            CMD_READ => {
                tokio::spawn(async move {
                    let mut data = vec![0u8; len as usize];
                    let error = match volume.read(offset, &mut data).await {
                        Ok(()) => 0,
                        Err(e) => {
                            volume.failed(&e);
                            warn!(volume = %volume.name, offset, len, error = %e, "a read failed");
                            errno(&e)
                        }
                    };
                    let _ = tx
                        .send(Reply {
                            handle,
                            error,
                            data,
                        })
                        .await;
                });
            }
            CMD_WRITE => {
                let mut data = vec![0u8; len as usize];
                rd.read_exact(&mut data).await?;
                let guard = inflight.clone().read_owned().await;
                tokio::spawn(async move {
                    let mut result = volume.write(offset, &data).await;
                    if result.is_ok() && flags & FLAG_FUA != 0 {
                        result = volume.flush().await;
                    }
                    drop(guard);
                    let error = match result {
                        Ok(()) => 0,
                        Err(e) => {
                            volume.failed(&e);
                            warn!(volume = %volume.name, offset, len, error = %e, "a write failed");
                            errno(&e)
                        }
                    };
                    let _ = tx
                        .send(Reply {
                            handle,
                            error,
                            data: Vec::new(),
                        })
                        .await;
                });
            }
            CMD_TRIM | CMD_WRITE_ZEROES => {
                let guard = inflight.clone().read_owned().await;
                tokio::spawn(async move {
                    let mut result = volume.zero(offset, u64::from(len)).await;
                    if result.is_ok() && flags & FLAG_FUA != 0 {
                        result = volume.flush().await;
                    }
                    drop(guard);
                    let error = result.as_ref().map(|_| 0).unwrap_or_else(errno);
                    let _ = tx
                        .send(Reply {
                            handle,
                            error,
                            data: Vec::new(),
                        })
                        .await;
                });
            }
            CMD_FLUSH => {
                // Every write answered before this flush was sent has finished, and that's all
                // a flush promises. It never waits for those still running: one of them may be
                // fetching its chunk's rest from object storage, and everything the device was
                // asked since would wait with it.
                tokio::spawn(async move {
                    let error = match volume.flush().await {
                        Ok(()) => 0,
                        Err(e) => {
                            volume.failed(&e);
                            warn!(volume = %volume.name, error = %e, "a flush failed");
                            errno(&e)
                        }
                    };
                    let _ = tx
                        .send(Reply {
                            handle,
                            error,
                            data: Vec::new(),
                        })
                        .await;
                });
            }
            CMD_DISC => {
                debug!(volume = %volume.name, "the kernel disconnected");
                return Ok(End::Disconnected);
            }
            other => {
                let _ = tx
                    .send(Reply {
                        handle,
                        error: EINVAL,
                        data: Vec::new(),
                    })
                    .await;
                debug!(kind = other, "an NBD request this server doesn't do");
            }
        }
    }
}

#[cfg(target_os = "linux")]
pub mod linux {
    //! NBD's generic netlink interface (`linux/nbd-netlink.h`).

    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

    const NETLINK_GENERIC: i32 = 16;
    const GENL_ID_CTRL: u16 = 0x10;
    const CTRL_CMD_GETFAMILY: u8 = 3;
    const CTRL_ATTR_FAMILY_ID: u16 = 1;
    const CTRL_ATTR_FAMILY_NAME: u16 = 2;
    const NLM_F_REQUEST: u16 = 1;
    const NLM_F_ACK: u16 = 4;
    const NLMSG_ERROR: u16 = 2;
    const NLA_F_NESTED: u16 = 1 << 15;

    const NBD_CMD_CONNECT: u8 = 1;
    const NBD_CMD_DISCONNECT: u8 = 2;
    const NBD_CMD_RECONFIGURE: u8 = 3;
    const NBD_ATTR_INDEX: u16 = 1;
    const NBD_ATTR_SIZE_BYTES: u16 = 2;
    const NBD_ATTR_BLOCK_SIZE_BYTES: u16 = 3;
    const NBD_ATTR_TIMEOUT: u16 = 4;
    const NBD_ATTR_SERVER_FLAGS: u16 = 5;
    const NBD_ATTR_CLIENT_FLAGS: u16 = 6;
    const NBD_ATTR_SOCKETS: u16 = 7;
    const NBD_ATTR_DEAD_CONN_TIMEOUT: u16 = 8;
    const NBD_SOCK_ITEM: u16 = 1;
    const NBD_SOCK_FD: u16 = 1;

    /// How long the kernel holds I/O while no server is connected (a machined restart).
    pub const DEAD_CONN_SECS: u64 = 300;
    /// How long one request may take before the kernel gives up on it.
    pub const REQUEST_SECS: u64 = 600;

    struct Attrs(Vec<u8>);

    impl Attrs {
        fn put(&mut self, kind: u16, value: &[u8]) {
            let len = 4 + value.len();
            self.0.extend_from_slice(&(len as u16).to_ne_bytes());
            self.0.extend_from_slice(&kind.to_ne_bytes());
            self.0.extend_from_slice(value);
            while !self.0.len().is_multiple_of(4) {
                self.0.push(0);
            }
        }

        fn u32(&mut self, kind: u16, v: u32) {
            self.put(kind, &v.to_ne_bytes());
        }

        fn u64(&mut self, kind: u16, v: u64) {
            self.put(kind, &v.to_ne_bytes());
        }

        fn nested(&mut self, kind: u16, inner: Attrs) {
            self.put(kind | NLA_F_NESTED, &inner.0);
        }
    }

    static NETNS: std::sync::OnceLock<std::fs::File> = std::sync::OnceLock::new();

    /// Opens NBD's netlink sockets in the network namespace at `path` (the initial one, the
    /// only one with the kernel's `nbd` family) when this process runs in another, as each host
    /// of a test on one machine does. A socket stays in the namespace it was made in.
    pub fn use_netns(path: &std::path::Path) -> io::Result<()> {
        let ns = std::fs::File::open(path)?;
        NETNS
            .set(ns)
            .map_err(|_| io::Error::other("NBD's network namespace is already set"))
    }

    fn socket() -> io::Result<OwnedFd> {
        let Some(ns) = NETNS.get() else {
            return netlink_socket();
        };
        let ns = ns.as_raw_fd();
        // A thread of its own joins the namespace, so no other thread's sockets move.
        std::thread::scope(|s| {
            s.spawn(|| {
                // SAFETY: `ns` is an open namespace file; only this thread changes namespace.
                if unsafe { libc::setns(ns, libc::CLONE_NEWNET) } != 0 {
                    return Err(io::Error::last_os_error());
                }
                netlink_socket()
            })
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("opening a netlink socket panicked")))
        })
    }

    fn netlink_socket() -> io::Result<OwnedFd> {
        let fd = unsafe {
            libc::socket(
                libc::AF_NETLINK,
                libc::SOCK_RAW | libc::SOCK_CLOEXEC,
                NETLINK_GENERIC,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    /// Sends one generic netlink request and returns the answer's attributes.
    fn request(sock: &OwnedFd, family: u16, cmd: u8, attrs: &Attrs) -> io::Result<Vec<u8>> {
        let len = 16 + 4 + attrs.0.len();
        let mut msg = Vec::with_capacity(len);
        msg.extend_from_slice(&(len as u32).to_ne_bytes());
        msg.extend_from_slice(&family.to_ne_bytes());
        msg.extend_from_slice(&(NLM_F_REQUEST | NLM_F_ACK).to_ne_bytes());
        msg.extend_from_slice(&1u32.to_ne_bytes());
        msg.extend_from_slice(&0u32.to_ne_bytes());
        msg.extend_from_slice(&[cmd, 1, 0, 0]);
        msg.extend_from_slice(&attrs.0);
        let sent = unsafe { libc::send(sock.as_raw_fd(), msg.as_ptr().cast(), msg.len(), 0) };
        if sent < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut answer = Vec::new();
        let mut buf = vec![0u8; 16 << 10];
        loop {
            let n = unsafe { libc::recv(sock.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len(), 0) };
            if n < 0 {
                return Err(io::Error::last_os_error());
            }
            let mut at = 0usize;
            let n = n as usize;
            while at + 16 <= n {
                let mlen = u32::from_ne_bytes(buf[at..at + 4].try_into().expect("4")) as usize;
                let kind = u16::from_ne_bytes(buf[at + 4..at + 6].try_into().expect("2"));
                if mlen < 16 || at + mlen > n {
                    return Err(io::Error::other("a short netlink message"));
                }
                if kind == NLMSG_ERROR {
                    let code = i32::from_ne_bytes(buf[at + 16..at + 20].try_into().expect("4"));
                    if code != 0 {
                        return Err(io::Error::from_raw_os_error(-code));
                    }
                    return Ok(answer);
                }
                // A generic netlink answer: the header, then attributes.
                if mlen > 20 {
                    answer.extend_from_slice(&buf[at + 20..at + mlen]);
                }
                at += (mlen + 3) & !3;
            }
        }
    }

    fn attr(attrs: &[u8], kind: u16) -> Option<&[u8]> {
        let mut at = 0;
        while at + 4 <= attrs.len() {
            let len = u16::from_ne_bytes(attrs[at..at + 2].try_into().ok()?) as usize;
            let k = u16::from_ne_bytes(attrs[at + 2..at + 4].try_into().ok()?) & !NLA_F_NESTED;
            if len < 4 || at + len > attrs.len() {
                return None;
            }
            if k == kind {
                return Some(&attrs[at + 4..at + len]);
            }
            at += (len + 3) & !3;
        }
        None
    }

    fn family(sock: &OwnedFd) -> io::Result<u16> {
        let mut a = Attrs(Vec::new());
        a.put(CTRL_ATTR_FAMILY_NAME, b"nbd\0");
        let answer = request(sock, GENL_ID_CTRL, CTRL_CMD_GETFAMILY, &a)?;
        attr(&answer, CTRL_ATTR_FAMILY_ID)
            .and_then(|v| v.get(..2))
            .map(|v| u16::from_ne_bytes([v[0], v[1]]))
            .ok_or_else(|| io::Error::other("the kernel has no NBD netlink family (modprobe nbd)"))
    }

    fn sockets(fd: RawFd) -> Attrs {
        let mut item = Attrs(Vec::new());
        item.u32(NBD_SOCK_FD, fd as u32);
        let mut list = Attrs(Vec::new());
        list.nested(NBD_SOCK_ITEM, item);
        list
    }

    /// Makes device `index` (or one the kernel picks) served on `fd` (one end of a connected
    /// socket pair), `size` bytes with 4 KiB blocks. Returns its index (`/dev/nbd<index>`). The
    /// device stays when it's disconnected, for the next machine (the installer makes enough:
    /// `nbds_max`).
    pub fn connect(fd: RawFd, size: u64, index: Option<u32>) -> io::Result<u32> {
        let sock = socket()?;
        let family = family(&sock)?;
        let mut a = Attrs(Vec::new());
        if let Some(index) = index {
            a.u32(NBD_ATTR_INDEX, index);
        }
        a.u64(NBD_ATTR_SIZE_BYTES, size);
        a.u64(NBD_ATTR_BLOCK_SIZE_BYTES, 4096);
        a.u64(NBD_ATTR_TIMEOUT, REQUEST_SECS);
        a.u64(NBD_ATTR_DEAD_CONN_TIMEOUT, DEAD_CONN_SECS);
        a.u64(NBD_ATTR_SERVER_FLAGS, super::SERVER_FLAGS);
        a.u64(NBD_ATTR_CLIENT_FLAGS, 0);
        a.nested(NBD_ATTR_SOCKETS, sockets(fd));
        let answer = request(&sock, family, NBD_CMD_CONNECT, &a)?;
        attr(&answer, NBD_ATTR_INDEX)
            .and_then(|v| v.get(..4))
            .map(|v| u32::from_ne_bytes([v[0], v[1], v[2], v[3]]))
            .ok_or_else(|| io::Error::other("the kernel didn't say which device it made"))
    }

    /// Hands device `index` a new server socket (after a machined restart).
    pub fn reconfigure(index: u32, fd: RawFd) -> io::Result<()> {
        let sock = socket()?;
        let family = family(&sock)?;
        let mut a = Attrs(Vec::new());
        a.u32(NBD_ATTR_INDEX, index);
        a.u64(NBD_ATTR_DEAD_CONN_TIMEOUT, DEAD_CONN_SECS);
        a.nested(NBD_ATTR_SOCKETS, sockets(fd));
        request(&sock, family, NBD_CMD_RECONFIGURE, &a).map(drop)
    }

    /// Makes device `index` `size` bytes, while it's in use: what's mounted on it, or a VM that
    /// has it, sees a larger disk at once.
    pub fn resize(index: u32, size: u64) -> io::Result<()> {
        let sock = socket()?;
        let family = family(&sock)?;
        let mut a = Attrs(Vec::new());
        a.u32(NBD_ATTR_INDEX, index);
        a.u64(NBD_ATTR_SIZE_BYTES, size);
        request(&sock, family, NBD_CMD_RECONFIGURE, &a).map(drop)
    }

    /// Device `index`'s size in bytes, as the kernel has it.
    pub fn size(index: u32) -> io::Result<u64> {
        let sectors = std::fs::read_to_string(format!("/sys/block/nbd{index}/size"))?;
        let sectors: u64 = sectors.trim().parse().map_err(io::Error::other)?;
        Ok(sectors * 512)
    }

    /// Takes device `index` away.
    pub fn disconnect(index: u32) -> io::Result<()> {
        let sock = socket()?;
        let family = family(&sock)?;
        let mut a = Attrs(Vec::new());
        a.u32(NBD_ATTR_INDEX, index);
        request(&sock, family, NBD_CMD_DISCONNECT, &a).map(drop)
    }
}

#[cfg(target_os = "linux")]
pub use attach::{Attached, attach, free_device, hand_over, inherit, reattach};

#[cfg(target_os = "linux")]
pub use patience::{restore_all, served_again, settle};

/// How long the kernel waits for an answer before it sends a request again.
///
/// A request a machined read and never answered, because it ended, is only sent to the next one
/// after its own deadline, [`linux::REQUEST_SECS`]: ten minutes, in which whatever waits on it (a
/// program, a filesystem's journal) stands still. A deadline is the device's `io_timeout` as it was
/// when the request started, so with a short one set a little before machined is replaced, what's
/// lost then is sent again within seconds. Nothing fails either way: with one connection and a
/// timeout, the kernel's NBD puts a request that ran out of time back in the queue.
#[cfg(target_os = "linux")]
mod patience {
    use std::io;
    use std::time::Duration;

    fn set(index: u32, patience: Duration) -> io::Result<()> {
        let path = format!("/sys/block/nbd{index}/queue/io_timeout");
        match std::fs::write(&path, patience.as_millis().to_string()) {
            // Taken away meanwhile.
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            other => other.map_err(|e| io::Error::new(e.kind(), format!("{path}: {e}"))),
        }
    }

    /// Back to [`super::linux::REQUEST_SECS`], for a device that's served again.
    pub fn restore(index: u32) -> io::Result<()> {
        set(index, Duration::from_secs(super::linux::REQUEST_SECS))
    }

    /// The devices connected on this host.
    fn connected() -> io::Result<Vec<u32>> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir("/sys/block")? {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if let Some(index) = name.strip_prefix("nbd").and_then(|n| n.parse().ok())
                && std::path::Path::new(&format!("/sys/block/{name}/pid")).exists()
            {
                found.push(index);
            }
        }
        Ok(found)
    }

    /// Gives every connected device the deadline `short`, for a machined about to be replaced, and
    /// lets what still has the usual one be answered for `wait`. The device's `inflight` can't tell
    /// when that's over: it leaves out flushes, which take the longest. Answers the devices. An answer that takes longer than `short` costs a new connection and the request
    /// again, not an error.
    pub fn settle(short: Duration, wait: Duration) -> io::Result<Vec<u32>> {
        let devices = connected()?;
        for &index in &devices {
            set(index, short)?;
        }
        if !devices.is_empty() {
            std::thread::sleep(wait);
        }
        Ok(devices)
    }

    /// Whether device `index` is served by the machined that came after [`settle`]: it has its
    /// usual deadline again (`reattach`).
    pub fn served_again(index: u32) -> bool {
        std::fs::read_to_string(format!("/sys/block/nbd{index}/queue/io_timeout"))
            .is_ok_and(|ms| ms.trim() == (super::linux::REQUEST_SECS * 1000).to_string())
    }

    /// [`restore`] for every connected device: the update [`settle`] was for is over, or never
    /// came.
    pub fn restore_all() -> io::Result<()> {
        connected()?.into_iter().try_for_each(restore)
    }
}

#[cfg(target_os = "linux")]
const PR_SET_IO_FLUSHER: libc::c_int = 57;

/// Marks the calling thread as one that serves block devices (`PR_SET_IO_FLUSHER`, Linux
/// 5.6): its writes aren't throttled behind the dirty pages of the devices it serves, and its
/// allocations don't recurse into I/O. Every thread of a runtime that serves NBD needs it
/// (`on_thread_start`), or the kernel's writeback to a lazy volume can end up waiting on
/// itself under memory pressure. Needs `CAP_SYS_RESOURCE`.
#[cfg(target_os = "linux")]
pub fn io_flusher() -> std::io::Result<()> {
    // SAFETY: prctl with integer arguments only.
    if unsafe { libc::prctl(PR_SET_IO_FLUSHER, 1, 0, 0, 0) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Takes [`io_flusher`]'s mark off the calling thread. For a process about to `exec`: the mark
/// is inherited, and a process with it can't swap. Async-signal-safe.
#[cfg(target_os = "linux")]
pub fn not_io_flusher() {
    // SAFETY: prctl with integer arguments only.
    unsafe { libc::prctl(PR_SET_IO_FLUSHER, 0, 0, 0, 0) };
}

/// Disconnects every NBD device this host has connected (a test's or a benchmark's leftovers:
/// never on a host serving machines).
#[cfg(target_os = "linux")]
pub fn disconnect_all() -> std::io::Result<u32> {
    let mut n = 0;
    for entry in std::fs::read_dir("/sys/block")? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        let Some(index) = name.strip_prefix("nbd").and_then(|i| i.parse::<u32>().ok()) else {
            continue;
        };
        if std::path::Path::new(&format!("/sys/block/{name}/pid")).exists() {
            linux::disconnect(index)?;
            n += 1;
        }
    }
    Ok(n)
}

#[cfg(target_os = "linux")]
mod attach {
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::path::PathBuf;
    use std::sync::Arc;

    use crate::volume::Volume;

    /// A volume the kernel has as `/dev/nbd<index>`, and the task serving it.
    pub struct Attached {
        pub index: u32,
        pub serving: tokio::task::JoinHandle<io::Result<()>>,
    }

    impl Attached {
        pub fn device(&self) -> PathBuf {
            PathBuf::from(format!("/dev/nbd{}", self.index))
        }
    }

    /// Room on the kernel's end for everything it can have in flight on a device (128 requests of
    /// 128 KiB, each with its overhead), in bytes; it's only allocated for what isn't read yet.
    ///
    /// So a send there never waits, and a signal never cuts one short. Before Linux 6.14 (`nbd: fix
    /// partial sending`, 8337b029f788) a request cut short goes on under another tag: the kernel
    /// doesn't know the answer, drops the connection, and what was in flight waits out its
    /// deadline. With the default 208 KiB a busy gVisor machine did that within seconds.
    const KERNEL_SNDBUF: libc::c_int = 64 << 20;

    fn pair() -> io::Result<(OwnedFd, std::os::unix::net::UnixStream)> {
        let mut fds = [0; 2];
        let r = unsafe {
            libc::socketpair(
                libc::AF_UNIX,
                libc::SOCK_STREAM | libc::SOCK_CLOEXEC,
                0,
                fds.as_mut_ptr(),
            )
        };
        if r != 0 {
            return Err(io::Error::last_os_error());
        }
        let kernel = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let ours = unsafe { std::os::unix::net::UnixStream::from_raw_fd(fds[1]) };
        ours.set_nonblocking(true)?;
        // The kernel doubles it. `FORCE`: past `net.core.wmem_max`, for root.
        let half = KERNEL_SNDBUF / 2;
        // SAFETY: a socket we own, and a c_int with its size.
        let r = unsafe {
            libc::setsockopt(
                kernel.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUFFORCE,
                (&raw const half).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if r != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((kernel, ours))
    }

    /// Tries at handing the kernel another connection for a device it lost one of, a second
    /// apart: well inside the time it holds the device's I/O ([`super::linux::DEAD_CONN_SECS`]).
    const AGAIN: u32 = 120;

    /// Every device served here, and the connections handed over by a machined before this one.
    struct Handover {
        stop: tokio::sync::watch::Sender<bool>,
        serving: std::collections::HashSet<u32>,
        stopped: Vec<(u32, std::os::unix::net::UnixStream)>,
        inherited: std::collections::HashMap<u32, std::os::unix::net::UnixStream>,
    }

    fn handover() -> std::sync::MutexGuard<'static, Handover> {
        static HANDOVER: std::sync::OnceLock<std::sync::Mutex<Handover>> =
            std::sync::OnceLock::new();
        HANDOVER
            .get_or_init(|| {
                std::sync::Mutex::new(Handover {
                    stop: tokio::sync::watch::Sender::new(false),
                    serving: Default::default(),
                    stopped: Vec::new(),
                    inherited: Default::default(),
                })
            })
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Stops serving every device here, each once what it was asked is answered, and leaves their
    /// connections open for the process this one becomes (`exec`): what it passes to
    /// [`inherit`]. The kernel never sees one drop, so no request is lost: one unanswered on a
    /// connection that closes is only sent again after [`super::linux::REQUEST_SECS`]. A device
    /// still busy after `within` isn't in it: the next process gives the kernel a new connection.
    pub async fn hand_over(within: std::time::Duration) -> String {
        let _ = handover().stop.send(true);
        let until = std::time::Instant::now() + within;
        while !handover().serving.is_empty() && std::time::Instant::now() < until {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        let mut handover = handover();
        if !handover.serving.is_empty() {
            tracing::warn!(devices = ?handover.serving, "devices still busy: not handed over");
        }
        let mut passed = Vec::new();
        for (index, stream) in std::mem::take(&mut handover.stopped) {
            use std::os::fd::IntoRawFd;
            // SAFETY: a descriptor we own.
            if unsafe { libc::fcntl(stream.as_raw_fd(), libc::F_SETFD, 0) } == 0 {
                passed.push(format!("{index}:{}", stream.into_raw_fd()));
            }
        }
        passed.join(",")
    }

    /// Takes the connections [`hand_over`] left open in the process this one was: each serves its
    /// device again at [`reattach`].
    ///
    /// # Safety
    /// `passed` must come from [`hand_over`] in this same process, before its `exec`, and be taken
    /// once: the descriptors it names become ours.
    pub unsafe fn inherit(passed: &str) {
        let mut handover = handover();
        for one in passed.split(',') {
            let Some((index, fd)) = one.split_once(':') else {
                continue;
            };
            let (Ok(index), Ok(fd)) = (index.parse::<u32>(), fd.parse::<i32>()) else {
                continue;
            };
            // Closed on the next exec, as every descriptor here (and never one that isn't open).
            if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } != 0 {
                continue;
            }
            let stream = unsafe { std::os::unix::net::UnixStream::from_raw_fd(fd) };
            handover.inherited.insert(index, stream);
        }
    }

    /// Serves `volume`, device `index`, on `ours` on `io`: the runtime that does nothing but
    /// volumes' I/O, so no blocking call elsewhere in the process (a `stat` of a path on this
    /// very device) can stand between the kernel and its answer. A connection the kernel gave up
    /// on is replaced: left alone, every read and write of the device would fail five minutes
    /// later, and for good. Ends when the device is taken away (or can't be served any more).
    fn spawn_serving(
        io: &tokio::runtime::Handle,
        index: u32,
        volume: Arc<Volume>,
        ours: std::os::unix::net::UnixStream,
    ) -> tokio::task::JoinHandle<io::Result<()>> {
        let stop = {
            let mut handover = handover();
            handover.serving.insert(index);
            handover.stop.subscribe()
        };
        io.spawn(async move {
            let _serving = Serving(index);
            let name = volume.name.clone();
            let mut ours = ours;
            loop {
                // Registered with the serving runtime's reactor, not the caller's.
                let stream = tokio::net::UnixStream::from_std(ours)?;
                match super::serve_until(volume.clone(), stream, stop.clone()).await {
                    Ok((super::End::Stopped, stream)) => {
                        if let Some(stream) = stream {
                            handover().stopped.push((index, stream.into_std()?));
                        }
                        return Ok(());
                    }
                    Ok((super::End::Disconnected, _)) => {
                        tracing::debug!(volume = %name, "serving a volume ended");
                        return Ok(());
                    }
                    Ok((super::End::Lost, _)) => {
                        tracing::warn!(volume = %name, index, "the kernel dropped a volume's connection: serving it again");
                    }
                    Err(e) => {
                        tracing::warn!(volume = %name, index, error = %e, "serving a volume failed: serving it again");
                    }
                }
                ours = again(index).await?;
            }
        })
    }

    /// A device being served, until this drops.
    struct Serving(u32);

    impl Drop for Serving {
        fn drop(&mut self) {
            handover().serving.remove(&self.0);
        }
    }

    async fn again(index: u32) -> io::Result<std::os::unix::net::UnixStream> {
        let mut last = io::Error::other("no try");
        for _ in 0..AGAIN {
            // Taken away meanwhile: nothing to serve.
            if !std::path::Path::new(&format!("/sys/block/nbd{index}/pid")).exists() {
                return Err(io::Error::other(format!("nbd{index} is gone")));
            }
            let (kernel, ours) = pair()?;
            match super::linux::reconfigure(index, kernel.as_raw_fd()) {
                Ok(()) => return Ok(ours),
                Err(e) => last = e,
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        tracing::error!(index, error = %last, "a volume can't be served again");
        Err(last)
    }

    /// A device that isn't serving anything (`/sys/block/nbd<n>` without a `pid`), lowest
    /// first.
    pub fn free_device() -> io::Result<u32> {
        let mut free = Vec::new();
        for entry in std::fs::read_dir("/sys/block")? {
            let name = entry?.file_name().to_string_lossy().into_owned();
            let Some(n) = name.strip_prefix("nbd").and_then(|n| n.parse::<u32>().ok()) else {
                continue;
            };
            let busy = std::path::Path::new(&format!("/sys/block/{name}/pid")).exists();
            if !busy && std::path::Path::new(&format!("/dev/{name}")).exists() {
                free.push(n);
            }
        }
        free.sort_unstable();
        free.first()
            .copied()
            .ok_or_else(|| io::Error::other("no free NBD device (nbds_max)"))
    }

    /// Serves `volume` as a new device, on `io`.
    pub fn attach(volume: Arc<Volume>, io: &tokio::runtime::Handle) -> io::Result<Attached> {
        let (kernel, ours) = pair()?;
        let mut last = None;
        // Another process can take the device we picked first: try a few.
        for _ in 0..8 {
            let index = free_device()?;
            match super::linux::connect(kernel.as_raw_fd(), volume.size(), Some(index)) {
                Ok(index) => {
                    // What an earlier machined served there is over.
                    handover().inherited.remove(&index);
                    let serving = spawn_serving(io, index, volume, ours);
                    return Ok(Attached { index, serving });
                }
                Err(e) if e.raw_os_error() == Some(libc::EBUSY) => last = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::other("no free NBD device")))
    }

    /// Serves `volume` again on device `index`, which a previous machined served: on the
    /// connection it handed over ([`inherit`]), else on a new one. The kernel held the device's I/O
    /// meanwhile.
    pub fn reattach(
        index: u32,
        volume: Arc<Volume>,
        io: &tokio::runtime::Handle,
    ) -> io::Result<Attached> {
        let inherited = handover().inherited.remove(&index);
        let ours = match inherited {
            Some(ours) => ours,
            None => {
                let (kernel, ours) = pair()?;
                super::linux::reconfigure(index, kernel.as_raw_fd())?;
                ours
            }
        };
        // What an update shortened it to ([`super::settle`]).
        if let Err(e) = super::patience::restore(index) {
            tracing::warn!(index, error = %e, "a device keeps its short deadline");
        }
        let serving = spawn_serving(io, index, volume, ours);
        Ok(Attached { index, serving })
    }
}

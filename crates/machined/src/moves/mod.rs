//! Moving a running machine to another host (docs/moves.md in the machines repo): the move
//! listener every replicating host runs on its private address, the connection a source opens
//! to it, and what travels on it (disk increments, a memory base and the cut-over's diff, or a
//! VM's live migration).

pub mod chproto;
pub mod diff;
pub mod relay;
pub mod tls;
pub mod wire;

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use machined_proto::Secret;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{debug, warn};

use crate::storage::BoxFuture;
use wire::{Control, Encoding, Frame};

/// A move's connection, as either side holds it.
pub trait Conn: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Conn for T {}
pub type Stream = Box<dyn Conn>;

const HANDSHAKE: Duration = Duration::from_secs(10);
/// Disk increments stop catching up once one is under this (moves.md: 64 MB).
pub const CATCH_UP_UNDER: u64 = 64 << 20;

/// A network in CIDR form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Net(pub Ipv4Addr, pub u8);

impl std::str::FromStr for Net {
    type Err = String;

    fn from_str(s: &str) -> Result<Net, String> {
        let (ip, len) = s.split_once('/').unwrap_or((s, "32"));
        let ip: Ipv4Addr = ip
            .parse()
            .map_err(|_| format!("{s}: not an IPv4 network"))?;
        let len: u8 = len
            .parse()
            .ok()
            .filter(|l| *l <= 32)
            .ok_or(format!("{s}: bad prefix"))?;
        Ok(Net(ip, len))
    }
}

impl Net {
    pub fn contains(&self, ip: Ipv4Addr) -> bool {
        let mask = u32::MAX.checked_shl(32 - u32::from(self.1)).unwrap_or(0);
        u32::from(ip) & mask == u32::from(self.0) & mask
    }
}

pub fn from_fleet(peer: IpAddr, fleet: &[Net]) -> bool {
    let ip = match peer {
        IpAddr::V4(ip) => ip,
        IpAddr::V6(ip) => match ip.to_ipv4_mapped() {
            Some(ip) => ip,
            None => return false,
        },
    };
    fleet.iter().any(|n| n.contains(ip))
}

/// What the listener hands a verified connection to.
pub trait Sessions: Send + Sync + 'static {
    /// Takes the one-use token for `machine`: true only for the token a `prepare` announced,
    /// once.
    fn admit(&self, machine: &str, token: &Secret) -> bool;
    fn serve(self: Arc<Self>, machine: String, stream: Stream) -> BoxFuture<'static, ()>;
}

/// Accepts moves: only from fleet addresses, only over TLS with this host's certificate, only
/// with a token a `prepare` announced.
pub async fn listen(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    fleet: Vec<Net>,
    sessions: Arc<dyn Sessions>,
) -> anyhow::Result<()> {
    loop {
        let (tcp, peer) = listener.accept().await?;
        if !from_fleet(peer.ip(), &fleet) {
            warn!(%peer, "refused a move connection from outside the fleet");
            continue;
        }
        let (acceptor, sessions) = (acceptor.clone(), sessions.clone());
        tokio::spawn(async move {
            let _ = tcp.set_nodelay(true);
            let hello = async {
                let mut tls = acceptor.accept(tcp).await?;
                match wire::expect(&mut tls).await? {
                    Control::Hello { machine, token } => Ok::<_, io::Error>((machine, token, tls)),
                    other => Err(io::Error::other(format!("{other:?} before hello"))),
                }
            };
            let (machine, token, mut tls) = match tokio::time::timeout(HANDSHAKE, hello).await {
                Ok(Ok(hello)) => hello,
                Ok(Err(e)) => return debug!(%peer, error = %e, "a move connection failed"),
                Err(_) => return debug!(%peer, "a move connection timed out"),
            };
            if !sessions.admit(&machine, &token) {
                warn!(%peer, %machine, "refused a move: not the announced token");
                let refused = Control::Failed {
                    message: "this host expects no such move".into(),
                };
                let _ = wire::control(&mut tls, &refused).await;
                return;
            }
            sessions.serve(machine, Box::new(tls)).await;
        });
    }
}

/// Opens a move to the target: TLS pinned to its certificate, then the token.
pub async fn connect(
    addr: &str,
    cert_sha256: &str,
    machine: &str,
    token: &Secret,
) -> io::Result<Stream> {
    let config = tls::client_config(cert_sha256).map_err(io::Error::other)?;
    let open = async {
        let tcp = TcpStream::connect(addr).await?;
        tcp.set_nodelay(true)?;
        let mut tls = TlsConnector::from(config)
            .connect(tls::server_name(), tcp)
            .await?;
        wire::control(
            &mut tls,
            &Control::Hello {
                machine: machine.into(),
                token: token.clone(),
            },
        )
        .await?;
        Ok::<_, io::Error>(tls)
    };
    let tls = tokio::time::timeout(HANDSHAKE, open)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connecting to the target"))??;
    Ok(Box::new(tls))
}

/// Runs a blocking producer of chunks, sending each as a data frame, then `End`.
async fn produce<W, F>(wr: &mut W, f: F) -> io::Result<u64>
where
    W: AsyncWrite + Unpin + ?Sized,
    F: FnOnce(&mut dyn FnMut(Vec<u8>) -> io::Result<()>) -> io::Result<()> + Send + 'static,
{
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(8);
    let worker = tokio::task::spawn_blocking(move || {
        f(&mut |chunk| {
            tx.blocking_send(chunk)
                .map_err(|_| io::Error::other("the connection went away"))
        })
    });
    let mut total = 0u64;
    while let Some(chunk) = rx.recv().await {
        total += chunk.len() as u64;
        wire::data(wr, &chunk).await?;
    }
    worker.await.map_err(io::Error::other)??;
    wire::control(wr, &Control::End { bytes: total }).await?;
    Ok(total)
}

fn files_of(dir: &Path) -> io::Result<Vec<(String, u64)>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if meta.is_file() && wire::safe_file(&name) {
            files.push((name, meta.len()));
        }
    }
    files.sort();
    Ok(files)
}

pub async fn acked<R: AsyncRead + Unpin + ?Sized>(rd: &mut R) -> io::Result<()> {
    match wire::expect(rd).await? {
        Control::Ok => Ok(()),
        other => Err(io::Error::other(format!("expected ok, got {other:?}"))),
    }
}

/// Sends every file of a memory image whole (the base, while the machine runs). Returns the
/// bytes sent.
pub async fn send_base<R, W>(dir: &Path, rd: &mut R, wr: &mut W) -> io::Result<u64>
where
    R: AsyncRead + Unpin + ?Sized,
    W: AsyncWrite + Unpin + ?Sized,
{
    let mut total = 0;
    for (name, len) in files_of(dir)? {
        let header = Control::File {
            name: name.clone(),
            len,
            encoding: Encoding::Whole,
            base: true,
        };
        wire::control(wr, &header).await?;
        let path = dir.join(&name);
        total += produce(wr, move |out| diff::encode_whole(&path, out)).await?;
        acked(rd).await?;
    }
    Ok(total)
}

/// Each base file's block hashes and length, for the cut-over's diff.
pub type BaseHashes = HashMap<String, (Vec<u64>, u64)>;

pub async fn hash_base(dir: PathBuf) -> io::Result<BaseHashes> {
    tokio::task::spawn_blocking(move || {
        let mut all = HashMap::new();
        for (name, len) in files_of(&dir)? {
            all.insert(name.clone(), (diff::hashes(&dir.join(&name))?, len));
        }
        Ok(all)
    })
    .await
    .map_err(io::Error::other)?
}

/// Sends the cut-over's image as what changed since the base. Returns the bytes sent.
pub async fn send_cut<R, W>(
    cut: &Path,
    base: &Path,
    hashes: &BaseHashes,
    rd: &mut R,
    wr: &mut W,
) -> io::Result<u64>
where
    R: AsyncRead + Unpin + ?Sized,
    W: AsyncWrite + Unpin + ?Sized,
{
    let mut total = 0;
    for (name, len) in files_of(cut)? {
        let path = cut.join(&name);
        let known = hashes.get(&name).cloned();
        let (encoding, changed) = match known {
            Some((h, base_len)) => {
                let p = path.clone();
                let hashes = h.clone();
                let changed = tokio::task::spawn_blocking(move || diff::changed(&hashes, &p))
                    .await
                    .map_err(io::Error::other)??;
                (
                    diff::choose(Some((&h, base_len)), len, changed.len()),
                    changed,
                )
            }
            None => (Encoding::Whole, vec![]),
        };
        wire::control(
            wr,
            &Control::File {
                name: name.clone(),
                len,
                encoding,
                base: false,
            },
        )
        .await?;
        let base_file = base.join(&name);
        total += match encoding {
            Encoding::Whole => produce(wr, move |out| diff::encode_whole(&path, out)).await?,
            Encoding::Blocks => {
                produce(wr, move |out| diff::encode_blocks(&path, &changed, out)).await?
            }
            Encoding::Patch => {
                produce(wr, move |out| diff::encode_patch(&base_file, &path, out)).await?
            }
        };
        acked(rd).await?;
    }
    Ok(total)
}

/// The target's side of one [`Control::File`]: its data frames applied into `dir` (where the
/// base's files are), bounded by the announced length and `room`. Returns the bytes received.
pub async fn receive_file<R, W>(
    rd: &mut R,
    wr: &mut W,
    dir: &Path,
    name: &str,
    len: u64,
    encoding: Encoding,
    room: u64,
) -> io::Result<u64>
where
    R: AsyncRead + Unpin + ?Sized,
    W: AsyncWrite + Unpin + ?Sized,
{
    if !wire::safe_file(name) {
        return Err(io::Error::other(format!(
            "{name:?} isn't an image file's name"
        )));
    }
    if len > room {
        return Err(io::Error::other(format!(
            "an image file of {len} bytes doesn't fit ({room} free)"
        )));
    }
    let out = dir.join(name);
    let (base, target) = match encoding {
        Encoding::Whole => (None, out.clone()),
        Encoding::Blocks => (Some(out.clone()), out.clone()),
        Encoding::Patch => (Some(out.clone()), dir.join(format!("{name}.new"))),
    };
    if base.as_ref().is_some_and(|b| !b.is_file()) {
        return Err(io::Error::other(format!("no base for {name}")));
    }
    let (tx, rx) = tokio::sync::mpsc::channel::<Vec<u8>>(8);
    let applied = {
        let target = target.clone();
        tokio::task::spawn_blocking(move || {
            diff::apply(
                encoding,
                base.as_deref(),
                &target,
                len,
                diff::ChannelReader::new(rx),
            )
        })
    };
    // What comes over the wire is compressed: never more than the file plus zstd's overhead.
    let bound = len + len / 64 + (1 << 20);
    let mut got = 0u64;
    let pumped = async {
        loop {
            match wire::read(rd).await? {
                Some(Frame::Data(d)) => {
                    got += d.len() as u64;
                    if got > bound {
                        return Err(io::Error::other("more data than the file announced"));
                    }
                    if tx.send(d).await.is_err() {
                        return Ok(()); // The applier stopped; its error says why.
                    }
                }
                Some(Frame::Control(Control::End { bytes })) if bytes == got => return Ok(()),
                Some(other) => return Err(io::Error::other(format!("{other:?} in a file"))),
                None => return Err(io::Error::other("the source closed the connection")),
            }
        }
    }
    .await;
    drop(tx);
    let result = applied.await.map_err(io::Error::other)?;
    pumped?;
    result?;
    if encoding == Encoding::Patch {
        std::fs::rename(&target, &out)?;
    }
    wire::control(wr, &Control::Ok).await?;
    Ok(got)
}

/// Bytes free on the filesystem holding `dir`.
pub fn free(dir: &Path) -> u64 {
    crate::usage::disk(dir).1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_fleet_peers_are_heard() {
        let fleet: Vec<Net> = vec![
            "10.0.0.0/8".parse().unwrap(),
            "100.64.7.0/24".parse().unwrap(),
        ];
        let ok = |ip: &str| from_fleet(ip.parse().unwrap(), &fleet);
        assert!(ok("10.0.3.8") && ok("100.64.7.9") && ok("::ffff:10.1.2.3"));
        assert!(!ok("51.38.1.2") && !ok("100.64.8.1") && !ok("fd00::1"));
        assert!("10.0.0.0/33".parse::<Net>().is_err());
        assert_eq!(
            "10.0.3.8".parse::<Net>().unwrap(),
            Net(Ipv4Addr::new(10, 0, 3, 8), 32)
        );
    }

    #[tokio::test]
    async fn an_image_crosses_as_its_base_then_only_what_changed() {
        let dir = tempfile::tempdir().unwrap();
        let (src_base, cut, dst) = (
            dir.path().join("src_base"),
            dir.path().join("cut"),
            dir.path().join("dst"),
        );
        for d in [&src_base, &cut, &dst] {
            std::fs::create_dir_all(d).unwrap();
        }
        let pages: Vec<u8> = (0..(3u32 << 20))
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        std::fs::write(src_base.join("pages.img"), &pages).unwrap();
        std::fs::write(src_base.join("checkpoint.img"), b"state-1").unwrap();
        let mut now = pages.clone();
        now[100_000..100_100].fill(9);
        std::fs::write(cut.join("pages.img"), &now).unwrap();
        std::fs::write(cut.join("checkpoint.img"), b"state-2, longer").unwrap();
        std::fs::write(cut.join("extra.img"), b"new").unwrap();

        let (a, b) = tokio::io::duplex(1 << 20);
        let (mut a_rd, mut a_wr) = tokio::io::split(a);
        let (mut b_rd, mut b_wr) = tokio::io::split(b);
        let target = {
            let dst = dst.clone();
            tokio::spawn(async move {
                let mut received = 0;
                loop {
                    match wire::read(&mut b_rd).await.unwrap() {
                        Some(Frame::Control(Control::File {
                            name,
                            len,
                            encoding,
                            ..
                        })) => {
                            received += receive_file(
                                &mut b_rd,
                                &mut b_wr,
                                &dst,
                                &name,
                                len,
                                encoding,
                                1 << 30,
                            )
                            .await
                            .unwrap();
                        }
                        None => return received,
                        other => panic!("{other:?}"),
                    }
                }
            })
        };
        let base_bytes = send_base(&src_base, &mut a_rd, &mut a_wr).await.unwrap();
        let hashes = hash_base(src_base.clone()).await.unwrap();
        let cut_bytes = send_cut(&cut, &src_base, &hashes, &mut a_rd, &mut a_wr)
            .await
            .unwrap();
        drop((a_rd, a_wr));
        assert_eq!(target.await.unwrap(), base_bytes + cut_bytes);
        assert!(cut_bytes < 64 << 10, "the cut-over sent {cut_bytes} bytes");
        for f in ["pages.img", "checkpoint.img", "extra.img"] {
            assert_eq!(
                std::fs::read(dst.join(f)).unwrap(),
                std::fs::read(cut.join(f)).unwrap(),
                "{f}"
            );
        }
    }
}

//! Frames on a move's connection (inside TLS): a type byte, a big-endian `u32` length, then
//! that many bytes. Control messages are JSON, at most [`MAX_CONTROL`]; data frames carry at
//! most [`MAX_DATA`]. A length past its type's bound is refused before anything is allocated.

use std::fmt;
use std::io;

use machined_proto::Secret;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX_CONTROL: usize = 64 << 10;
pub const MAX_DATA: usize = 1 << 20;

const CONTROL: u8 = 1;
const DATA: u8 = 2;

/// How a memory image's file travels at the cut-over.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    /// zstd of the whole file.
    Whole,
    /// Only the 64 KiB blocks that differ from the base's same file: records of a `u64` block
    /// index, a `u32` length and that block zstd-compressed.
    Blocks,
    /// zstd with the base's same file as its dictionary (`--patch-from`), for when the layout
    /// shifted.
    Patch,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Control {
    /// Source → target, first: which machine, and the one-use token.
    Hello {
        machine: String,
        token: Secret,
    },
    /// Target → source: the snapshots it holds of the machine (oldest first), and room.
    Ready {
        snapshots: Vec<String>,
        disk_free: u64,
        memory_free: u64,
    },
    /// Source → target: the highest replica `seq` the machine used, so the target's own
    /// replicas number above it.
    Chain {
        seq: u64,
    },
    /// A raw ZFS send follows in data frames, to [`Control::End`].
    Disk {
        snapshot: String,
        base: Option<String>,
    },
    /// One file of a memory image follows in data frames, to [`Control::End`]. `base` says
    /// whether it's part of the base (else the cut-over's image).
    File {
        name: String,
        len: u64,
        encoding: Encoding,
        base: bool,
    },
    End {
        bytes: u64,
    },
    /// Target → source: the disk increment or file is in.
    Ok,
    /// Source → target: the memory image is whole; start the machine from it.
    Start,
    /// Source → target: the VM's migration follows; data frames carry Cloud Hypervisor's
    /// protocol in both directions, the last disk increment in between.
    Migrate,
    /// Source → target: the machine was sleeping; its checkpoint came with its disk.
    Sleeping,
    /// Source → target: the machine was stopped; its disk is all there is.
    Stopped,
    /// Target → source: the machine runs (or sleeps, or is stopped) here now.
    Started,
    Failed {
        message: String,
    },
}

impl fmt::Debug for Control {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Control::Hello { machine, .. } => write!(f, "Hello({machine})"),
            other => {
                let json = serde_json::to_string(other).unwrap_or_default();
                f.write_str(&json)
            }
        }
    }
}

#[derive(Debug)]
pub enum Frame {
    Control(Control),
    Data(Vec<u8>),
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub async fn control<W: AsyncWrite + Unpin + ?Sized>(
    w: &mut W,
    message: &Control,
) -> io::Result<()> {
    let json = serde_json::to_vec(message).map_err(io::Error::other)?;
    if json.len() > MAX_CONTROL {
        return Err(invalid("a control message past its bound"));
    }
    w.write_all(&[CONTROL]).await?;
    w.write_all(&(json.len() as u32).to_be_bytes()).await?;
    w.write_all(&json).await?;
    w.flush().await
}

/// Writes `bytes` as data frames of at most [`MAX_DATA`], and sees them off: a TLS stream keeps
/// what the network has no room for until the next write, and the other side may answer only once
/// it has it all.
pub async fn data<W: AsyncWrite + Unpin + ?Sized>(w: &mut W, bytes: &[u8]) -> io::Result<()> {
    for chunk in bytes.chunks(MAX_DATA) {
        w.write_all(&[DATA]).await?;
        w.write_all(&(chunk.len() as u32).to_be_bytes()).await?;
        w.write_all(chunk).await?;
    }
    w.flush().await
}

/// The next frame, or `None` at a clean end of the stream.
pub async fn read<R: AsyncRead + Unpin + ?Sized>(r: &mut R) -> io::Result<Option<Frame>> {
    let mut kind = [0u8; 1];
    match r.read_exact(&mut kind).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let mut len = [0u8; 4];
    r.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    let bound = match kind[0] {
        CONTROL => MAX_CONTROL,
        DATA => MAX_DATA,
        other => return Err(invalid(format!("an unknown frame type {other}"))),
    };
    if len > bound {
        return Err(invalid("a frame past its bound"));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await?;
    Ok(Some(match kind[0] {
        CONTROL => Frame::Control(
            serde_json::from_slice(&body).map_err(|_| invalid("an unreadable control message"))?,
        ),
        _ => Frame::Data(body),
    }))
}

/// The next frame, which must be a control message.
pub async fn expect<R: AsyncRead + Unpin + ?Sized>(r: &mut R) -> io::Result<Control> {
    match read(r).await? {
        Some(Frame::Control(Control::Failed { message })) => Err(io::Error::other(message)),
        Some(Frame::Control(c)) => Ok(c),
        Some(Frame::Data(_)) => Err(invalid("data where a control message was due")),
        None => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "the other host closed the connection",
        )),
    }
}

/// Copies `reader` to the end as data frames, then [`Control::End`]. Returns the bytes sent.
pub async fn stream<R, W>(reader: &mut R, w: &mut W) -> io::Result<u64>
where
    R: AsyncRead + Unpin + ?Sized,
    W: AsyncWrite + Unpin + ?Sized,
{
    let mut buf = vec![0u8; MAX_DATA];
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        data(w, &buf[..n]).await?;
        total += n as u64;
    }
    control(w, &Control::End { bytes: total }).await?;
    Ok(total)
}

/// A file name in a memory image: plain, never a path.
pub fn safe_file(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frames_round_trip_and_lengths_are_bounded_before_allocating() {
        let (mut a, mut b) = tokio::io::duplex(1 << 16);
        let hello = Control::Hello {
            machine: "m_a".into(),
            token: Secret("mv_secret_token".into()),
        };
        assert!(!format!("{hello:?}").contains("mv_secret"));
        tokio::spawn(async move {
            control(&mut a, &hello).await.unwrap();
            data(&mut a, &vec![7u8; MAX_DATA + 10]).await.unwrap();
            // A data frame claiming 4 GiB.
            a.write_all(&[DATA, 0xff, 0xff, 0xff, 0xff]).await.unwrap();
        });
        assert!(matches!(
            read(&mut b).await.unwrap(),
            Some(Frame::Control(Control::Hello { .. }))
        ));
        match read(&mut b).await.unwrap() {
            Some(Frame::Data(d)) => assert_eq!(d.len(), MAX_DATA),
            f => panic!("{f:?}"),
        }
        match read(&mut b).await.unwrap() {
            Some(Frame::Data(d)) => assert_eq!(d.len(), 10),
            f => panic!("{f:?}"),
        }
        let e = read(&mut b).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn data_never_waits_for_the_next_write() {
        let (a, mut b) = tokio::io::duplex(1 << 16);
        let mut a = tokio::io::BufWriter::new(a);
        data(&mut a, b"the last pages").await.unwrap();
        // Nothing more is written until the other side has them.
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), read(&mut b)).await;
        let got = got.expect("the last frame stayed behind").unwrap();
        assert!(matches!(got, Some(Frame::Data(d)) if d == b"the last pages"));
    }

    #[test]
    fn image_file_names_are_never_paths() {
        assert!(safe_file("pages.img") && safe_file("checkpoint.img"));
        for bad in ["", "../x", "a/b", ".hidden", "a b"] {
            assert!(!safe_file(bad), "{bad}");
        }
    }
}

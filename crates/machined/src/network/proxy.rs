//! The SNI proxy for `allow` egress. nftables redirects a machine's TCP 443 here; the proxy
//! reads the ClientHello's server name, checks it against that machine's list, resolves the
//! name itself (so a machine can't pick the address), and splices the connection to it.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use super::sni::{self, MAX_HELLO, Sni};
use super::{GATEWAY, PROXY_PORT, is_blocked};

const TIMEOUT: Duration = Duration::from_secs(10);

/// Each `allow` machine's address and its allowed names.
pub type Allowed = Arc<RwLock<HashMap<Ipv4Addr, Vec<String>>>>;

pub async fn start(allowed: Allowed) -> anyhow::Result<()> {
    let listener = TcpListener::bind((GATEWAY, PROXY_PORT)).await?;
    info!(addr = %listener.local_addr()?, "SNI proxy listening");
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, peer)) => {
                    let allowed = allowed.clone();
                    tokio::spawn(async move {
                        if let Err(e) = serve(stream, peer, allowed).await {
                            debug!(%peer, error = %e, "proxied connection ended");
                        }
                    });
                }
                Err(e) => {
                    warn!(error = %e, "SNI proxy accept");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    });
    Ok(())
}

async fn serve(mut stream: TcpStream, peer: SocketAddr, allowed: Allowed) -> anyhow::Result<()> {
    let SocketAddr::V4(peer) = peer else {
        return Ok(());
    };
    let domains = allowed
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(peer.ip())
        .cloned();
    let Some(domains) = domains else {
        return Ok(()); // Not an `allow` machine (or just deleted).
    };
    let mut hello = Vec::with_capacity(4096);
    let name = tokio::time::timeout(TIMEOUT, async {
        loop {
            match sni::parse(&hello) {
                Sni::Incomplete => {}
                Sni::Name(name) => return Some(name),
                Sni::Invalid => return None,
            }
            let mut chunk = [0u8; 4096];
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 || hello.len() + n > MAX_HELLO {
                return None;
            }
            hello.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    .ok()
    .flatten();
    let Some(name) = name else {
        info!(machine = %peer.ip(), "refused HTTPS without a readable server name");
        return Ok(());
    };
    if !sni::allowed(&name, &domains) {
        info!(machine = %peer.ip(), %name, "refused HTTPS to a name the policy doesn't allow");
        return Ok(());
    }
    let addrs =
        tokio::time::timeout(TIMEOUT, tokio::net::lookup_host((name.as_str(), 443))).await??;
    let target = addrs
        .filter_map(|a| match a {
            SocketAddr::V4(v4) if !is_blocked(*v4.ip()) => Some(v4),
            _ => None,
        })
        .next()
        .ok_or_else(|| anyhow::anyhow!("{name} has no public IPv4 address"))?;
    let mut upstream = tokio::time::timeout(TIMEOUT, TcpStream::connect(target)).await??;
    upstream.write_all(&hello).await?;
    tokio::io::copy_bidirectional(&mut stream, &mut upstream).await?;
    Ok(())
}

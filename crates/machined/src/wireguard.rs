//! A WireGuard interface's peers, set from the control plane ([`ServerMessage::Peers`]): an
//! AWS host's tunnel to its site's gateway pair, or the gateways' end of every such tunnel.
//!
//! The interface itself (its private key, address and listen port) is the installer's:
//! machined only reads its public key and sets its peers, with `wg`. It never reads the
//! private key (`wg show <if> dump` would print it): only `public-key` and `peers`.
//!
//! [`ServerMessage::Peers`]: machined_proto::ServerMessage::Peers

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Mutex;

use machined_proto::WireguardPeer;

use crate::moves::Net;
use crate::storage::BoxFuture;

/// How often a host behind NAT (an AWS instance) says it's there, so the gateways can reach it.
pub const KEEPALIVE_SECS: u16 = 25;

/// One peer as `wg set` takes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerConf {
    pub public_key: String,
    pub endpoint: Option<SocketAddr>,
    /// CIDRs, in order.
    pub allowed_ips: Vec<Net>,
    pub keepalive: Option<u16>,
}

/// Whether `key` is a WireGuard key: base64 of 32 bytes.
pub fn valid_key(key: &str) -> bool {
    use base64::Engine;
    key.len() == 44
        && base64::engine::general_purpose::STANDARD
            .decode(key)
            .is_ok_and(|k| k.len() == 32)
}

impl PeerConf {
    /// A peer from the control plane, checked: a real key, an `ip:port` endpoint and IPv4
    /// networks. `Err` says what's wrong (never quoting a key).
    pub fn from_wire(peer: &WireguardPeer) -> Result<PeerConf, String> {
        if !valid_key(&peer.public_key) {
            return Err(format!("{}: not a WireGuard public key", peer.name));
        }
        let endpoint = match &peer.endpoint {
            Some(e) => Some(
                e.parse::<SocketAddr>()
                    .map_err(|_| format!("{}: {e} isn't ip:port", peer.name))?,
            ),
            None => None,
        };
        let allowed_ips = peer
            .allowed_ips
            .iter()
            .map(|n| n.parse::<Net>().map_err(|e| format!("{}: {e}", peer.name)))
            .collect::<Result<_, _>>()?;
        Ok(PeerConf {
            public_key: peer.public_key.clone(),
            endpoint,
            allowed_ips,
            // A host keeps its tunnel open from behind its NAT; the gateways, which have an
            // endpoint of their own, needn't.
            keepalive: endpoint.map(|_| KEEPALIVE_SECS),
        })
    }
}

/// The `wg` calls that take the interface from the peers it has to `desired`: every desired
/// peer set whole (repeating one is harmless), then every other one removed.
pub fn plan(iface: &str, current: &[String], desired: &[PeerConf]) -> Vec<Vec<String>> {
    let mut out = vec![];
    let wanted: BTreeSet<&str> = desired.iter().map(|p| p.public_key.as_str()).collect();
    for p in desired {
        let mut args = vec![
            "set".to_string(),
            iface.to_string(),
            "peer".to_string(),
            p.public_key.clone(),
        ];
        if let Some(e) = p.endpoint {
            args.extend(["endpoint".to_string(), e.to_string()]);
        }
        if let Some(k) = p.keepalive {
            args.extend(["persistent-keepalive".to_string(), k.to_string()]);
        }
        let ips: Vec<String> = p
            .allowed_ips
            .iter()
            .map(|Net(ip, len)| format!("{ip}/{len}"))
            .collect();
        args.extend(["allowed-ips".to_string(), ips.join(",")]);
        out.push(args);
    }
    for key in current {
        if !wanted.contains(key.as_str()) {
            out.push(vec![
                "set".into(),
                iface.into(),
                "peer".into(),
                key.clone(),
                "remove".into(),
            ]);
        }
    }
    out
}

/// A WireGuard interface machined sets the peers of.
pub trait Wireguard: Send + Sync + 'static {
    /// The interface's public key, for the facts.
    fn public_key(&self) -> BoxFuture<'_, anyhow::Result<String>>;
    /// Makes the interface's peers exactly `peers`.
    fn set_peers(&self, peers: Vec<PeerConf>) -> BoxFuture<'_, anyhow::Result<()>>;
}

/// The real interface, through `wg`.
#[cfg(target_os = "linux")]
pub struct Wg {
    pub iface: String,
}

#[cfg(target_os = "linux")]
impl Wg {
    async fn wg(args: &[String]) -> anyhow::Result<String> {
        let out = tokio::process::Command::new("wg")
            .args(args)
            .output()
            .await
            .map_err(|e| anyhow::anyhow!("running wg: {e}"))?;
        if !out.status.success() {
            // `wg` never prints a key in its errors; the arguments may hold public keys only.
            anyhow::bail!(
                "wg {}: {}",
                args.first().map(String::as_str).unwrap_or_default(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }
}

#[cfg(target_os = "linux")]
impl Wireguard for Wg {
    fn public_key(&self) -> BoxFuture<'_, anyhow::Result<String>> {
        Box::pin(async move {
            let key = Self::wg(&["show".into(), self.iface.clone(), "public-key".into()])
                .await?
                .trim()
                .to_string();
            anyhow::ensure!(valid_key(&key), "{} has no usable public key", self.iface);
            Ok(key)
        })
    }

    fn set_peers(&self, peers: Vec<PeerConf>) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            let current: Vec<String> =
                Self::wg(&["show".into(), self.iface.clone(), "peers".into()])
                    .await?
                    .lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(str::to_string)
                    .collect();
            for args in plan(&self.iface, &current, &peers) {
                Self::wg(&args).await?;
            }
            Ok(())
        })
    }
}

/// For tests: remembers the peers it was given.
pub struct Fake {
    pub key: String,
    pub peers: Mutex<Vec<PeerConf>>,
}

impl Fake {
    pub fn new(key: &str) -> Fake {
        Fake {
            key: key.into(),
            peers: Mutex::default(),
        }
    }

    pub fn peers(&self) -> Vec<PeerConf> {
        self.peers.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl Wireguard for Fake {
    fn public_key(&self) -> BoxFuture<'_, anyhow::Result<String>> {
        Box::pin(async move { Ok(self.key.clone()) })
    }

    fn set_peers(&self, peers: Vec<PeerConf>) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            *self.peers.lock().unwrap_or_else(|e| e.into_inner()) = peers;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    const KEY_A: &str = "HIgo9xNzJMWLKASShiTqIybxZ0U3wGLiUeJ1PKf8ykw=";
    const KEY_B: &str = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";

    #[test]
    fn peers_are_checked_and_set_whole_and_others_removed() {
        let gateways = PeerConf::from_wire(&WireguardPeer {
            name: "gra".into(),
            public_key: KEY_B.into(),
            endpoint: Some("203.0.113.10:51820".into()),
            allowed_ips: vec!["0.0.0.0/0".into()],
        })
        .unwrap();
        assert_eq!(gateways.keepalive, Some(KEEPALIVE_SECS));
        let host = PeerConf::from_wire(&WireguardPeer {
            name: "h_1".into(),
            public_key: KEY_A.into(),
            endpoint: None,
            allowed_ips: vec!["10.63.0.5/32".into()],
        })
        .unwrap();
        assert_eq!(host.keepalive, None);
        let host = PeerConf {
            allowed_ips: vec![
                Net(Ipv4Addr::new(10, 63, 0, 5), 32),
                Net(Ipv4Addr::new(10, 64, 0, 7), 32),
            ],
            ..host
        };
        let plan = plan(
            "wg-roll",
            &["stale".into(), KEY_A.into()],
            &[gateways, host],
        );
        let lines: Vec<String> = plan.iter().map(|a| a.join(" ")).collect();
        assert_eq!(
            lines,
            [
                format!(
                    "set wg-roll peer {KEY_B} endpoint 203.0.113.10:51820 persistent-keepalive 25 allowed-ips 0.0.0.0/0"
                ),
                format!("set wg-roll peer {KEY_A} allowed-ips 10.63.0.5/32,10.64.0.7/32"),
                "set wg-roll peer stale remove".to_string(),
            ]
        );

        for bad in [
            WireguardPeer {
                name: "short".into(),
                public_key: "abc".into(),
                endpoint: None,
                allowed_ips: vec![],
            },
            WireguardPeer {
                name: "spaces".into(),
                public_key: format!("{KEY_A} allowed-ips 0.0.0.0/0"),
                endpoint: None,
                allowed_ips: vec![],
            },
            WireguardPeer {
                name: "endpoint".into(),
                public_key: KEY_A.into(),
                endpoint: Some("gateway.example:51820".into()),
                allowed_ips: vec![],
            },
            WireguardPeer {
                name: "net".into(),
                public_key: KEY_A.into(),
                endpoint: None,
                allowed_ips: vec!["10.63.0.5/33".into()],
            },
        ] {
            let e = PeerConf::from_wire(&bad).unwrap_err();
            assert!(e.starts_with(&bad.name), "{e}");
            assert!(!e.contains(KEY_A), "an error quoted a key: {e}");
        }
    }
}

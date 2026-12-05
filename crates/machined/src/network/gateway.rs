//! A host that sends its fleet machines' traffic through the egress gateways (`--gateway
//! <vip>`; docs/moves.md §1), so a machine keeps its public address and its connections when
//! it moves:
//! - traffic from fleet addresses, as it comes off the bridge, is routed to the gateway pair's
//!   private address over the private interface (a rule on the source, its own table);
//! - the nftables ruleset stops masquerading fleet machines, lets them out only towards the
//!   gateways, and takes traffic for them from the private interface only from public
//!   addresses (what the gateways forward, unNATed), never from another private address;
//! - private ranges reached only through the gateways (`--via-gateway`: the AWS hosts'
//!   WireGuard network seen from OVH, or the vRack seen from AWS) are routed to them.
//!
//! The pair's address is a private-network address, never [`FLEET_GATEWAY`]: that one is on
//! every host's bridge, and the kernel refuses its own address as a next hop.
//!
//! [`FLEET_GATEWAY`]: machined_proto::FLEET_GATEWAY

use std::net::Ipv4Addr;

use machined_proto::{FLEET_NETWORK, FLEET_PREFIX};

use super::BRIDGE;
use crate::gateway::render::Step;
use crate::moves::Net;

/// The routing table (and rule priority) fleet sources are looked up in.
pub const TABLE: u32 = 1064;

/// How a host reaches its site's gateways.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Egress {
    /// The gateway pair's private address.
    pub vip: Ipv4Addr,
    /// The private network's interface (the vRack, or WireGuard on an AWS host).
    pub iface: String,
    /// Whether `iface` is WireGuard: no next hop on a tunnel, the peer's allowed IPs pick it.
    pub wireguard: bool,
    /// Private ranges reached through the gateways.
    pub via: Vec<Net>,
}

fn argv(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|s| s.to_string()).collect()
}

impl Egress {
    /// `<to> via <vip> dev <iface>`, or `<to> dev <iface>` on a tunnel.
    fn to_gateways(&self, to: &str, table: Option<&str>) -> Vec<String> {
        let vip = self.vip.to_string();
        let mut out = argv(&["ip", "route", "replace", to]);
        if !self.wireguard {
            out.extend(argv(&["via", &vip]));
        }
        out.extend(argv(&["dev", &self.iface]));
        if let Some(t) = table {
            out.extend(argv(&["table", t]));
        }
        out
    }
}

/// What a host runs when its bridge is set up: the rule is always removed first (a host that
/// was started with `--gateway` and isn't any more routes as before), and added back with
/// `--gateway`.
pub fn steps(egress: Option<&Egress>) -> Vec<Step> {
    let table = TABLE.to_string();
    let mut out = vec![Step {
        argv: argv(&["ip", "rule", "del", "priority", &table]),
        may_fail: true,
    }];
    let Some(e) = egress else { return out };
    let must = |argv| Step {
        argv,
        may_fail: false,
    };
    // Loose reverse-path checks: what the gateways forward in comes from public addresses,
    // whose best route isn't the private interface.
    out.push(must(argv(&[
        "sysctl",
        "-qw",
        &format!("net.ipv4.conf.{}.rp_filter=2", e.iface),
    ])));
    out.push(must(e.to_gateways("default", Some(&table))));
    let fleet = format!("{FLEET_NETWORK}/{FLEET_PREFIX}");
    out.push(must(argv(&[
        "ip", "rule", "add", "priority", &table, "from", &fleet, "iif", BRIDGE, "lookup", &table,
    ])));
    for Net(ip, len) in &e.via {
        out.push(must(e.to_gateways(&format!("{ip}/{len}"), None)));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(steps: &[Step]) -> Vec<String> {
        steps.iter().map(|s| s.argv.join(" ")).collect()
    }

    #[test]
    fn fleet_sources_go_to_the_gateways_over_the_private_interface() {
        let vrack = Egress {
            vip: Ipv4Addr::new(10, 0, 255, 1),
            iface: "vrack0".into(),
            wireguard: false,
            via: vec!["10.63.0.0/16".parse().unwrap()],
        };
        let steps = steps(Some(&vrack));
        assert_eq!(
            lines(&steps),
            [
                "ip rule del priority 1064",
                "sysctl -qw net.ipv4.conf.vrack0.rp_filter=2",
                "ip route replace default via 10.0.255.1 dev vrack0 table 1064",
                "ip rule add priority 1064 from 10.64.0.0/10 iif mbr0 lookup 1064",
                "ip route replace 10.63.0.0/16 via 10.0.255.1 dev vrack0",
            ]
        );
        assert!(steps[0].may_fail && steps[1..].iter().all(|s| !s.may_fail));

        // An AWS host's tunnel has no next hop.
        let tunnel = Egress {
            vip: Ipv4Addr::new(10, 0, 255, 1),
            iface: "wg-roll".into(),
            wireguard: true,
            via: vec!["10.0.0.0/16".parse().unwrap()],
        };
        let l = lines(&super::steps(Some(&tunnel)));
        assert!(l.contains(&"ip route replace default dev wg-roll table 1064".to_string()));
        assert!(l.contains(&"ip route replace 10.0.0.0/16 dev wg-roll".to_string()));

        // Without --gateway, only the rule's removal: routing as before.
        assert_eq!(lines(&super::steps(None)), ["ip rule del priority 1064"]);
    }
}

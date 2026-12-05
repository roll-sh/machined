//! What a gateway puts on its server, rendered whole from flags and the route table: the
//! nftables ruleset (NAT, inbound forwards, isolation), the setup it runs once (`ip`,
//! `sysctl`), and the pair's `keepalived` and `conntrackd` configs. Pure, so all of it is
//! tested here; [`super::System`] applies it.

use std::fmt::Write;
use std::net::Ipv4Addr;
use std::path::PathBuf;

use machined_proto::{FLEET_NETWORK, FLEET_PREFIX, PortForward};

use crate::moves::Net;
use crate::network::BLOCKED;

/// The gateway's nftables table.
pub const TABLE: &str = "machined_gateway";
/// The routing table (and rule priority) fleet traffic leaves by when the public address has a
/// next hop of its own (`--public-gateway`).
pub const EGRESS_TABLE: u32 = 2064;
pub const WIREGUARD_PORT: u16 = 51820;
/// conntrackd's sync port between the pair.
pub const CONNTRACKD_PORT: u16 = 3780;

/// How a gateway sits on its networks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Interfaces {
    /// Where the pair's public address is (on OVH, the vRack interface itself when the
    /// Additional IP block is routed to the vRack, which is what lets it fail over).
    pub public_iface: String,
    /// The pair's public address: every fleet machine's traffic leaves from it.
    pub public_addr: Ipv4Addr,
    /// The public address's next hop when it isn't the server's default route's (an
    /// Additional IP block routed to the vRack has a gateway of its own).
    pub public_gateway: Option<Ipv4Addr>,
    /// The private network's interface (the vRack): hosts send fleet traffic here.
    pub private_iface: String,
    /// The WireGuard interface AWS hosts' tunnels end on, if any, and its port on the public
    /// address.
    pub wireguard_iface: Option<String>,
    pub wireguard_port: u16,
}

impl Interfaces {
    /// The interfaces hosts reach the gateway on, as an nft set.
    fn inside(&self) -> String {
        let mut names = vec![format!("\"{}\"", self.private_iface)];
        if let Some(wg) = &self.wireguard_iface {
            names.push(format!("\"{wg}\""));
        }
        format!("{{ {} }}", names.join(", "))
    }
}

fn fleet() -> String {
    format!("{FLEET_NETWORK}/{FLEET_PREFIX}")
}

/// The whole ruleset, replacing the gateway's table atomically:
/// - fleet sources leave through the public interface, source-NATed to the pair's address
///   (`snat`, not `masquerade`: it must be the shared address, and `masquerade` forgets its
///   connections when an address goes, which a failover does);
/// - each forward's public port goes to its machine, with the client's own address;
/// - fleet addresses never reach each other, nor any private address, through the gateway;
/// - hosts' own private traffic passes between the vRack and WireGuard (moves to and from
///   AWS hosts); nothing else is forwarded;
/// - a packet of a connection the gateway doesn't know is dropped, never answered: a TCP
///   packet that isn't a SYN (a new fleet connection starts with one), and anything to the
///   public address but WireGuard and ping. Right after a failover, until `conntrackd` has put
///   the peer's connections in this kernel, their packets are only lost (and resent), never
///   reset or NATed afresh.
pub fn ruleset(ifs: &Interfaces, forwards: &[(PortForward, Ipv4Addr)]) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "table inet {TABLE}\ndelete table inet {TABLE}\n");
    let _ = writeln!(out, "table inet {TABLE} {{");
    let _ = writeln!(
        out,
        "    set fleet {{ type ipv4_addr; flags interval; elements = {{ {} }} }}",
        fleet()
    );
    let private: Vec<String> = BLOCKED.iter().map(|(n, l)| format!("{n}/{l}")).collect();
    let _ = writeln!(
        out,
        "    set private {{ type ipv4_addr; flags interval; elements = {{ {} }} }}",
        private.join(", ")
    );
    let public = ifs.public_addr;
    let _ = write!(
        out,
        "\n    chain prerouting {{\n        type nat hook prerouting priority dstnat; policy accept;\n"
    );
    for (f, machine) in forwards {
        let _ = writeln!(
            out,
            "        ip daddr {public} {proto} dport {pp} dnat ip to {machine}:{port}",
            proto = f.protocol.as_str(),
            pp = f.public_port,
            port = f.port,
        );
    }
    let inside = ifs.inside();
    let pub_if = &ifs.public_iface;
    let wireguard = match ifs.wireguard_iface {
        Some(_) => format!(
            "        ip daddr {public} udp dport {} accept\n",
            ifs.wireguard_port
        ),
        None => String::new(),
    };
    let _ = write!(
        out,
        r#"    }}

    chain input {{
        type filter hook input priority filter; policy accept;
        ip daddr {public} ct state established,related accept
{wireguard}        ip daddr {public} icmp type echo-request accept
        ip daddr {public} drop
    }}

    chain forward {{
        type filter hook forward priority filter; policy drop;
        meta nfproto ipv6 drop
        ip saddr @fleet ip daddr @fleet drop
        ct state established,related accept
        tcp flags & (fin | syn | rst | ack) != syn drop
        iifname {inside} ip saddr @fleet oifname "{pub_if}" ip daddr != @private accept
        oifname {inside} ip daddr @fleet ct status dnat accept
        iifname {inside} oifname {inside} ip saddr != @fleet ip daddr != @fleet ip saddr @private ip daddr @private accept
    }}

    chain postrouting {{
        type nat hook postrouting priority srcnat; policy accept;
        oifname "{pub_if}" ip saddr @fleet snat ip to {public}
    }}
}}
"#
    );
    out
}

/// A command to run once at start, and whether it may fail (a delete of what isn't there).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub argv: Vec<String>,
    pub may_fail: bool,
}

fn step(argv: &[&str]) -> Step {
    Step {
        argv: argv.iter().map(|s| s.to_string()).collect(),
        may_fail: false,
    }
}

fn may_fail(argv: &[&str]) -> Step {
    Step {
        may_fail: true,
        ..step(argv)
    }
}

/// Forwarding on, loose reverse-path checks on the inside (during a handover a machine's
/// packets can come from its new host just before its route does), and, with a public next
/// hop of its own, fleet sources routed out through it.
pub fn setup(ifs: &Interfaces) -> Vec<Step> {
    let mut out = vec![step(&["sysctl", "-qw", "net.ipv4.ip_forward=1"])];
    let mut inside = vec![ifs.private_iface.as_str()];
    inside.extend(ifs.wireguard_iface.as_deref());
    for iface in inside {
        out.push(step(&[
            "sysctl",
            "-qw",
            &format!("net.ipv4.conf.{iface}.rp_filter=2"),
        ]));
    }
    let table = EGRESS_TABLE.to_string();
    out.push(may_fail(&["ip", "rule", "del", "priority", &table]));
    if let Some(gw) = ifs.public_gateway {
        out.push(step(&[
            "ip",
            "route",
            "replace",
            "default",
            "via",
            &gw.to_string(),
            "dev",
            &ifs.public_iface,
            "table",
            &table,
        ]));
        out.push(step(&[
            "ip",
            "rule",
            "add",
            "priority",
            &table,
            "from",
            &fleet(),
            "lookup",
            &table,
        ]));
    }
    out
}

/// The pair: two gateways, one `keepalived` VRRP instance moving both shared addresses, one
/// `conntrackd` syncing connection state over the private network.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pair {
    /// This gateway's name in keepalived (`gra-1`).
    pub router_id: String,
    pub private_iface: String,
    /// This gateway's own private address, and the other's.
    pub self_addr: Ipv4Addr,
    pub peer_addr: Ipv4Addr,
    /// Higher starts as the primary; equal is allowed (the first up wins).
    pub priority: u8,
    /// The VRRP router id, the same on both (one per site on a shared network).
    pub vrid: u8,
    /// The pair's private address hosts route to, with the private network's prefix.
    pub vip: Net,
    pub public_iface: String,
    pub public_addr: Ipv4Addr,
    /// Run on every change of role with `primary`, `backup` or `fault` and the conntrackd config.
    pub notify: PathBuf,
    /// conntrackd's own files (two on one server in the e2e).
    pub conntrackd_conf: PathBuf,
    pub conntrackd_socket: PathBuf,
    pub conntrackd_lock: PathBuf,
}

/// `keepalived.conf`. Both start as `BACKUP` with `nopreempt`: a gateway that comes back
/// doesn't take the addresses back (every failover is a moment connections rely on the sync),
/// and VRRP goes unicast over the private network (OVH carries no multicast).
pub fn keepalived(p: &Pair) -> String {
    let notify = |role: &str| {
        format!(
            "\"{} {role} {}\"",
            p.notify.display(),
            p.conntrackd_conf.display()
        )
    };
    format!(
        r#"# Rendered by `machined gateway config`; don't edit by hand.
global_defs {{
    router_id {router_id}
    enable_script_security
    script_user root
    vrrp_garp_master_refresh 60
}}

vrrp_instance fleet {{
    state BACKUP
    nopreempt
    interface {private_iface}
    virtual_router_id {vrid}
    priority {priority}
    advert_int 1
    unicast_src_ip {self_addr}
    unicast_peer {{
        {peer_addr}
    }}
    virtual_ipaddress {{
        {vip}/{vip_len} dev {private_iface}
        {public_addr}/32 dev {public_iface}
    }}
    notify_master {primary}
    notify_backup {backup}
    notify_fault {fault}
}}
"#,
        router_id = p.router_id,
        private_iface = p.private_iface,
        vrid = p.vrid,
        priority = p.priority,
        self_addr = p.self_addr,
        peer_addr = p.peer_addr,
        vip = p.vip.0,
        vip_len = p.vip.1,
        public_addr = p.public_addr,
        public_iface = p.public_iface,
        primary = notify("primary"),
        backup = notify("backup"),
        fault = notify("fault"),
    )
}

/// `conntrackd.conf`: FTFW (reliable) sync to the other gateway over the private network, an
/// external cache the failover script commits when this one becomes the primary.
pub fn conntrackd(p: &Pair) -> String {
    format!(
        r#"# Rendered by `machined gateway config`; don't edit by hand.
Sync {{
    Mode FTFW {{
        DisableExternalCache Off
        CommitTimeout 1800
        PurgeTimeout 5
    }}
    UDP {{
        IPv4_address {self_addr}
        IPv4_Destination_Address {peer_addr}
        Port {port}
        Interface {private_iface}
        SndSocketBuffer 1249280
        RcvSocketBuffer 1249280
        Checksum on
    }}
}}

General {{
    HashSize 32768
    HashLimit 131072
    Syslog on
    LockFile {lock}
    UNIX {{
        Path {socket}
    }}
    NetlinkBufferSize 2097152
    NetlinkBufferSizeMaxGrowth 8388608
    Filter From Userspace {{
        Protocol Accept {{
            TCP
            UDP
            ICMP
        }}
        Address Ignore {{
            IPv4_address 127.0.0.1
            IPv4_address {self_addr}
            IPv4_address {peer_addr}
        }}
    }}
}}
"#,
        self_addr = p.self_addr,
        peer_addr = p.peer_addr,
        port = CONNTRACKD_PORT,
        private_iface = p.private_iface,
        lock = p.conntrackd_lock.display(),
        socket = p.conntrackd_socket.display(),
    )
}

#[cfg(test)]
mod tests {
    use machined_proto::Protocol;

    use super::*;

    fn ifs() -> Interfaces {
        Interfaces {
            public_iface: "vrack0".into(),
            public_addr: Ipv4Addr::new(203, 0, 113, 10),
            public_gateway: Some(Ipv4Addr::new(203, 0, 113, 14)),
            private_iface: "vrack0".into(),
            wireguard_iface: Some("wg-roll".into()),
            wireguard_port: 51820,
        }
    }

    #[test]
    fn the_ruleset_nats_the_fleet_forwards_ports_and_keeps_machines_apart() {
        let forwards = [(
            PortForward {
                protocol: Protocol::Tcp,
                public_port: 20007,
                port: 8080,
            },
            Ipv4Addr::new(10, 64, 0, 7),
        )];
        let rules = ruleset(&ifs(), &forwards);
        let has = |line: &str| assert!(rules.contains(line), "missing {line:?} in\n{rules}");
        assert!(
            rules.starts_with("table inet machined_gateway\ndelete table inet machined_gateway\n")
        );
        has("set fleet { type ipv4_addr; flags interval; elements = { 10.64.0.0/10 } }");
        // The shared address, never masquerade.
        has(r#"oifname "vrack0" ip saddr @fleet snat ip to 203.0.113.10"#);
        assert!(!rules.contains("masquerade"));
        // Only the fleet goes out, and only to public addresses.
        has(
            r#"iifname { "vrack0", "wg-roll" } ip saddr @fleet oifname "vrack0" ip daddr != @private accept"#,
        );
        // No traffic between fleet addresses, before anything is accepted.
        let isolation = "ip saddr @fleet ip daddr @fleet drop";
        has(isolation);
        assert!(
            rules.find(isolation) < rules.find("\n        ct state established,related accept")
        );
        has("policy drop;");
        // Inbound: the forward's port, to the machine's /32, unNATed.
        has("ip daddr 203.0.113.10 tcp dport 20007 dnat ip to 10.64.0.7:8080");
        has(r#"oifname { "vrack0", "wg-roll" } ip daddr @fleet ct status dnat accept"#);
        // Hosts' private traffic between the vRack and WireGuard (moves to AWS hosts).
        has(
            r#"iifname { "vrack0", "wg-roll" } oifname { "vrack0", "wg-roll" } ip saddr != @fleet ip daddr != @fleet ip saddr @private ip daddr @private accept"#,
        );
        has("meta nfproto ipv6 drop");
        // A connection it doesn't know (a failover before conntrackd's commit) is never reset
        // or NATed afresh: dropped, so TCP resends it.
        let unknown = "tcp flags & (fin | syn | rst | ack) != syn drop";
        has(unknown);
        assert!(rules.find("\n        ct state established,related accept") < rules.find(unknown));
        assert!(rules.find(unknown) < rules.find("ip saddr @fleet oifname"));
        has("ip daddr 203.0.113.10 ct state established,related accept");
        has("ip daddr 203.0.113.10 udp dport 51820 accept");
        has("ip daddr 203.0.113.10 drop");

        let plain = ruleset(
            &Interfaces {
                public_iface: "eth0".into(),
                wireguard_iface: None,
                ..ifs()
            },
            &[],
        );
        assert!(plain.contains(r#"iifname { "vrack0" } ip saddr @fleet oifname "eth0""#));
        assert!(!plain.contains("udp dport 51820"));
        assert!(!plain.contains("dnat ip to"));
    }

    #[test]
    fn setup_routes_fleet_sources_out_by_the_public_next_hop() {
        let lines: Vec<String> = setup(&ifs()).iter().map(|s| s.argv.join(" ")).collect();
        assert_eq!(
            lines,
            [
                "sysctl -qw net.ipv4.ip_forward=1",
                "sysctl -qw net.ipv4.conf.vrack0.rp_filter=2",
                "sysctl -qw net.ipv4.conf.wg-roll.rp_filter=2",
                "ip rule del priority 2064",
                "ip route replace default via 203.0.113.14 dev vrack0 table 2064",
                "ip rule add priority 2064 from 10.64.0.0/10 lookup 2064",
            ]
        );
        assert!(setup(&ifs())[3].may_fail);
        let without: Vec<String> = setup(&Interfaces {
            public_gateway: None,
            ..ifs()
        })
        .iter()
        .map(|s| s.argv.join(" "))
        .collect();
        assert!(
            !without
                .iter()
                .any(|l| l.contains("table 2064 ") || l.contains("rule add"))
        );
    }

    fn pair() -> Pair {
        Pair {
            router_id: "gra-1".into(),
            private_iface: "vrack0".into(),
            self_addr: Ipv4Addr::new(10, 0, 255, 2),
            peer_addr: Ipv4Addr::new(10, 0, 255, 3),
            priority: 150,
            vrid: 64,
            vip: Net(Ipv4Addr::new(10, 0, 255, 1), 16),
            public_iface: "vrack0".into(),
            public_addr: Ipv4Addr::new(203, 0, 113, 10),
            notify: "/usr/local/lib/machined/gateway-failover".into(),
            conntrackd_conf: "/etc/conntrackd/conntrackd.conf".into(),
            conntrackd_socket: "/var/run/conntrackd.ctl".into(),
            conntrackd_lock: "/var/lock/conntrackd.lock".into(),
        }
    }

    #[test]
    fn keepalived_moves_both_addresses_over_unicast_vrrp() {
        let conf = keepalived(&pair());
        let has = |line: &str| assert!(conf.contains(line), "missing {line:?} in\n{conf}");
        has("router_id gra-1");
        has("state BACKUP\n    nopreempt");
        has("interface vrack0");
        has("virtual_router_id 64");
        has("priority 150");
        has("unicast_src_ip 10.0.255.2");
        has("unicast_peer {\n        10.0.255.3\n    }");
        has("10.0.255.1/16 dev vrack0");
        has("203.0.113.10/32 dev vrack0");
        has(
            r#"notify_master "/usr/local/lib/machined/gateway-failover primary /etc/conntrackd/conntrackd.conf""#,
        );
        has(
            r#"notify_backup "/usr/local/lib/machined/gateway-failover backup /etc/conntrackd/conntrackd.conf""#,
        );
        has(
            r#"notify_fault "/usr/local/lib/machined/gateway-failover fault /etc/conntrackd/conntrackd.conf""#,
        );
        // Braces balance (keepalived reads an unbalanced file without complaint).
        assert_eq!(conf.matches('{').count(), conf.matches('}').count());
    }

    #[test]
    fn conntrackd_syncs_to_the_other_gateway() {
        let conf = conntrackd(&pair());
        let has = |line: &str| assert!(conf.contains(line), "missing {line:?} in\n{conf}");
        has("Mode FTFW {");
        has("IPv4_address 10.0.255.2\n        IPv4_Destination_Address 10.0.255.3");
        has("Port 3780");
        has("Interface vrack0");
        has("Path /var/run/conntrackd.ctl");
        has("LockFile /var/lock/conntrackd.lock");
        has("DisableExternalCache Off");
        // The NATed address is never filtered out: it's every synced connection's.
        assert!(!conf.contains("203.0.113.10"));
        assert_eq!(conf.matches('{').count(), conf.matches('}').count());
    }
}

//! The host's nftables ruleset for machines, rendered whole and applied atomically with
//! `nft -f`.

use std::fmt::Write;
use std::net::Ipv4Addr;

use super::{BLOCKED, BRIDGE, PROXY_PORT, SUBNET, is_blocked};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Egress {
    Public,
    /// HTTPS only, through the SNI proxy.
    Allow,
    None,
}

#[derive(Clone, Debug)]
pub struct MachineNet {
    pub ip: Ipv4Addr,
    /// The machine's port on the bridge: a sandbox's veth (`mh<slot>`) or a VM's TAP
    /// (`mt<slot>`, or `mf…` for a fleet address). The rules are the same for both.
    pub port: String,
    pub egress: Egress,
    /// Whether `ip` is the machine's fleet address (routed here as a `/32`).
    pub fleet: bool,
}

pub struct Ruleset<'a> {
    /// The host's own addresses; machines never reach them.
    pub host_addrs: &'a [Ipv4Addr],
    /// DNS resolvers `allow` machines may query.
    pub resolvers: &'a [Ipv4Addr],
    pub machines: &'a [MachineNet],
    /// The interface of the fleet's private network: traffic to it isn't masqueraded (a fleet
    /// machine keeps its address through the egress gateways), and the gateways reach fleet
    /// machines through it.
    pub private_iface: Option<&'a str>,
    /// Whether fleet machines' traffic goes through the egress gateways (`--gateway`, with a
    /// private interface): never masqueraded here, out only towards the private interface,
    /// and in from it only from public addresses (what the gateways forward), so no other
    /// host's machine, or host, reaches a machine directly.
    pub via_gateway: bool,
}

fn set(name: &str, interval: bool, elements: impl IntoIterator<Item = String>) -> String {
    let elements: Vec<String> = elements.into_iter().collect();
    let flags = if interval { " flags interval;" } else { "" };
    if elements.is_empty() {
        format!("    set {name} {{ type ipv4_addr;{flags} }}\n")
    } else {
        format!(
            "    set {name} {{ type ipv4_addr;{flags} elements = {{ {} }} }}\n",
            elements.join(", ")
        )
    }
}

fn of(machines: &[MachineNet], egress: Egress) -> impl Iterator<Item = String> + '_ {
    machines
        .iter()
        .filter(move |m| m.egress == egress)
        .map(|m| m.ip.to_string())
}

pub fn render(rules: &Ruleset<'_>) -> String {
    let mut out = String::new();
    // Declaring then deleting makes the replacement atomic whether or not the table exists.
    out.push_str("table inet machined\ndelete table inet machined\n");
    out.push_str("table bridge machined\ndelete table bridge machined\n\n");

    out.push_str("table inet machined {\n");
    let blocked = BLOCKED
        .iter()
        .map(|(net, len)| format!("{net}/{len}"))
        // nft refuses overlapping elements, so only host addresses not in a range already.
        .chain(
            rules
                .host_addrs
                .iter()
                .filter(|a| !is_blocked(**a))
                .map(|a| a.to_string()),
        );
    out.push_str(&set("blocked", true, blocked));
    out.push_str(&set(
        "resolvers",
        false,
        rules.resolvers.iter().map(|r| r.to_string()),
    ));
    out.push_str(&set(
        "egress_allow",
        false,
        of(rules.machines, Egress::Allow),
    ));
    out.push_str(&set("egress_none", false, of(rules.machines, Egress::None)));
    let fleet: Vec<String> = rules
        .machines
        .iter()
        .filter(|m| m.fleet)
        .map(|m| m.ip.to_string())
        .collect();
    // Where machines' traffic may come from: the slots' subnet, and each fleet address here.
    out.push_str(&set(
        "sources",
        true,
        std::iter::once(SUBNET.to_string()).chain(fleet.iter().cloned()),
    ));
    out.push_str(&set("fleet", false, fleet));
    let (inbound, not_private, fleet_out, masq_from) = match rules.private_iface {
        Some(iface) if rules.via_gateway => (
            format!(
                "        iifname \"{iface}\" oifname \"{BRIDGE}\" ip daddr @fleet ip saddr != @blocked accept\n"
            ),
            format!(" oifname != \"{iface}\""),
            format!("        iifname \"{BRIDGE}\" ip saddr @fleet oifname != \"{iface}\" drop\n"),
            format!("ip saddr {SUBNET}"),
        ),
        Some(iface) => (
            format!("        iifname \"{iface}\" oifname \"{BRIDGE}\" ip daddr @fleet accept\n"),
            format!(" oifname != \"{iface}\""),
            String::new(),
            "ip saddr @sources".to_string(),
        ),
        None => (
            String::new(),
            String::new(),
            String::new(),
            "ip saddr @sources".to_string(),
        ),
    };
    let _ = write!(
        out,
        r#"
    chain prerouting {{
        type nat hook prerouting priority dstnat; policy accept;
        iifname "{BRIDGE}" ip saddr @egress_allow tcp dport 443 redirect to :{PROXY_PORT}
    }}

    chain input {{
        type filter hook input priority filter; policy accept;
        iifname "{BRIDGE}" meta nfproto ipv6 drop
        iifname "{BRIDGE}" ct state established,related accept
        iifname "{BRIDGE}" ip saddr @egress_allow tcp dport {PROXY_PORT} accept
        iifname "{BRIDGE}" drop
    }}

    chain forward {{
        type filter hook forward priority filter; policy accept;
        oifname "{BRIDGE}" ct state established,related accept
{inbound}        oifname "{BRIDGE}" drop
        iifname "{BRIDGE}" meta nfproto ipv6 drop
        iifname "{BRIDGE}" ip saddr != @sources drop
{fleet_out}        iifname "{BRIDGE}" ip daddr @blocked drop
        iifname "{BRIDGE}" ip saddr @egress_none drop
        iifname "{BRIDGE}" ip saddr @egress_allow ip daddr @resolvers meta l4proto {{ tcp, udp }} th dport 53 accept
        iifname "{BRIDGE}" ip saddr @egress_allow drop
    }}

    chain postrouting {{
        type nat hook postrouting priority srcnat; policy accept;
        {masq_from} oifname != "{BRIDGE}"{not_private} masquerade
    }}
}}

table bridge machined {{
    chain prerouting {{
        type filter hook prerouting priority filter; policy accept;
"#
    );
    // Each port speaks only as its own machine's address, so a policy keyed on source address
    // can't be dodged by claiming another machine's.
    for m in rules.machines {
        let _ = writeln!(
            out,
            "        iifname \"{port}\" ether type ip ip saddr != {ip} drop\n        iifname \"{port}\" ether type arp arp saddr ip != {ip} drop",
            port = m.port,
            ip = m.ip
        );
    }
    let _ = write!(
        out,
        r#"        ether type ip6 drop
    }}

    chain forward {{
        type filter hook forward priority filter; policy accept;
        meta ibrname "{BRIDGE}" drop
    }}
}}
"#
    );
    out
}

/// What a host that pays for what it sends (`--aws`) lets all its machines send together: a
/// first few GB as they come, then this steadily (3.6 GB an hour). Small packets always go: a
/// machine that downloads, or answers requests, never waits for one that uploads. A table of its
/// own, so the allowance isn't fresh with every change of the machines' rules.
const PAID_RATE: &str = "1 mbytes/second";
const PAID_BURST: &str = "2000 mbytes";
const PAID_SMALL: u32 = 256;

pub fn paid_egress() -> String {
    format!(
        r#"table inet machined_paid
delete table inet machined_paid

table inet machined_paid {{
    chain forward {{
        type filter hook forward priority filter + 10; policy accept;
        iifname "{BRIDGE}" oifname != "{BRIDGE}" meta length > {PAID_SMALL} limit rate over {PAID_RATE} burst {PAID_BURST} drop
    }}
}}
"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ruleset_isolates_machines_and_applies_policies() {
        let machines = [
            MachineNet {
                ip: Ipv4Addr::new(10, 200, 0, 2),
                port: "mh2".into(),
                egress: Egress::Public,
                fleet: false,
            },
            MachineNet {
                ip: Ipv4Addr::new(10, 200, 0, 3),
                port: "mh3".into(),
                egress: Egress::Allow,
                fleet: false,
            },
            MachineNet {
                ip: Ipv4Addr::new(10, 200, 0, 4),
                port: "mh4".into(),
                egress: Egress::None,
                fleet: false,
            },
        ];
        let rules = render(&Ruleset {
            host_addrs: &[Ipv4Addr::new(51, 38, 1, 2), Ipv4Addr::new(10, 200, 0, 1)],
            resolvers: &[Ipv4Addr::new(1, 1, 1, 1)],
            machines: &machines,
            private_iface: None,
            via_gateway: false,
        });
        let has = |line: &str| assert!(rules.contains(line), "missing {line:?} in\n{rules}");
        // Always blocked, whatever the policy, including the host's own address.
        for range in [
            "10.0.0.0/8",
            "172.16.0.0/12",
            "192.168.0.0/16",
            "100.64.0.0/10",
            "169.254.0.0/16",
            "127.0.0.0/8",
            "224.0.0.0/4",
            "51.38.1.2",
        ] {
            has(range);
        }
        has(r#"iifname "mbr0" ip daddr @blocked drop"#);
        has(r#"iifname "mbr0" meta nfproto ipv6 drop"#);
        has("ether type ip6 drop");
        // Machines never reach each other, routed or bridged, and can't claim another's address.
        has(r#"oifname "mbr0" drop"#);
        has(r#"meta ibrname "mbr0" drop"#);
        has(r#"iifname "mh3" ether type ip ip saddr != 10.200.0.3 drop"#);
        // Policies.
        has("set egress_allow { type ipv4_addr; elements = { 10.200.0.3 } }");
        has("set egress_none { type ipv4_addr; elements = { 10.200.0.4 } }");
        has("ip saddr @egress_allow tcp dport 443 redirect to :15443");
        has(r#"iifname "mbr0" ip saddr @egress_allow drop"#);
        has(r#"iifname "mbr0" ip saddr @egress_none drop"#);
        has(r#"ip saddr @sources oifname != "mbr0" masquerade"#);
        has(r#"iifname "mbr0" ip saddr != @sources drop"#);
        has("set sources { type ipv4_addr; flags interval; elements = { 10.200.0.0/16 } }");
        // The host itself is closed to machines but for the proxy.
        has(r#"iifname "mbr0" ip saddr @egress_allow tcp dport 15443 accept"#);
        has("        iifname \"mbr0\" drop\n");
        assert!(rules.starts_with("table inet machined\ndelete table inet machined\n"));
    }

    #[test]
    fn a_vms_tap_gets_the_rules_a_sandboxs_veth_does() {
        let host_addrs = [Ipv4Addr::new(51, 38, 1, 2)];
        let resolvers = [Ipv4Addr::new(1, 1, 1, 1)];
        let render_with = |port: fn(u32) -> String| {
            let machines: Vec<MachineNet> =
                [(2, Egress::Public), (3, Egress::Allow), (4, Egress::None)]
                    .into_iter()
                    .map(|(slot, egress)| MachineNet {
                        ip: crate::network::ip(slot),
                        port: port(slot),
                        egress,
                        fleet: false,
                    })
                    .collect();
            render(&Ruleset {
                host_addrs: &host_addrs,
                resolvers: &resolvers,
                machines: &machines,
                private_iface: None,
                via_gateway: false,
            })
        };
        let veths = render_with(crate::network::host_veth);
        let taps = render_with(crate::network::tap);
        // Each TAP may speak only as its own VM's address, as each veth does.
        for (slot, ip) in [(2, "10.200.0.2"), (3, "10.200.0.3"), (4, "10.200.0.4")] {
            let tap = crate::network::tap(slot);
            for line in [
                format!(r#"iifname "{tap}" ether type ip ip saddr != {ip} drop"#),
                format!(r#"iifname "{tap}" ether type arp arp saddr ip != {ip} drop"#),
            ] {
                assert!(taps.contains(&line), "missing {line:?} in\n{taps}");
            }
        }
        // Otherwise the very same ruleset: policies key on addresses, isolation on the bridge.
        let veths_as_taps = (2..=4).fold(veths, |r, slot| {
            r.replace(
                &format!("\"{}\"", crate::network::host_veth(slot)),
                &format!("\"{}\"", crate::network::tap(slot)),
            )
        });
        assert_eq!(veths_as_taps, taps);
        assert!(taps.contains("set egress_none { type ipv4_addr; elements = { 10.200.0.4 } }"));
        assert!(taps.contains(r#"meta ibrname "mbr0" drop"#));
    }

    #[test]
    fn fleet_addresses_are_isolated_like_slots_and_reach_the_private_network_unmasqueraded() {
        let machines = [
            MachineNet {
                ip: Ipv4Addr::new(10, 64, 0, 7),
                port: "mh2".into(),
                egress: Egress::Public,
                fleet: true,
            },
            MachineNet {
                ip: Ipv4Addr::new(10, 64, 3, 9),
                port: "mf000309".into(),
                egress: Egress::None,
                fleet: true,
            },
            MachineNet {
                ip: Ipv4Addr::new(10, 200, 0, 4),
                port: "mh4".into(),
                egress: Egress::Allow,
                fleet: false,
            },
        ];
        let rules = render(&Ruleset {
            host_addrs: &[Ipv4Addr::new(51, 38, 1, 2), Ipv4Addr::new(10, 0, 3, 7)],
            resolvers: &[Ipv4Addr::new(1, 1, 1, 1)],
            machines: &machines,
            private_iface: Some("vrack0"),
            via_gateway: false,
        });
        let has = |line: &str| assert!(rules.contains(line), "missing {line:?} in\n{rules}");
        // Each port speaks only as its own address, a fleet one included.
        has(r#"iifname "mh2" ether type ip ip saddr != 10.64.0.7 drop"#);
        has(r#"iifname "mh2" ether type arp arp saddr ip != 10.64.0.7 drop"#);
        has(r#"iifname "mf000309" ether type ip ip saddr != 10.64.3.9 drop"#);
        // Machines never reach each other (the fleet's range is in the blocked one), nor the
        // private network's hosts.
        has("10.0.0.0/8");
        has(r#"iifname "mbr0" ip daddr @blocked drop"#);
        has(r#"meta ibrname "mbr0" drop"#);
        has(r#"iifname "mbr0" ip saddr @egress_none drop"#);
        has("set egress_none { type ipv4_addr; elements = { 10.64.3.9 } }");
        // Sources are the slots' subnet and the fleet addresses held here.
        has(
            "set sources { type ipv4_addr; flags interval; elements = { 10.200.0.0/16, 10.64.0.7, 10.64.3.9 } }",
        );
        has(r#"iifname "mbr0" ip saddr != @sources drop"#);
        // The gateways reach fleet machines over the private network; nothing else comes in.
        has("set fleet { type ipv4_addr; elements = { 10.64.0.7, 10.64.3.9 } }");
        let inbound = r#"iifname "vrack0" oifname "mbr0" ip daddr @fleet accept"#;
        has(inbound);
        assert!(
            rules.find(inbound).unwrap() < rules.find("        oifname \"mbr0\" drop").unwrap(),
            "inbound must come before the drop"
        );
        // Public egress is masqueraded; traffic to the private network keeps its address.
        has(r#"ip saddr @sources oifname != "mbr0" oifname != "vrack0" masquerade"#);
    }

    #[test]
    fn through_the_gateways_fleet_machines_leave_unmasqueraded_and_only_towards_them() {
        let machines = [
            MachineNet {
                ip: Ipv4Addr::new(10, 64, 0, 7),
                port: "mh2".into(),
                egress: Egress::Public,
                fleet: true,
            },
            MachineNet {
                ip: Ipv4Addr::new(10, 200, 0, 3),
                port: "mh3".into(),
                egress: Egress::Public,
                fleet: false,
            },
        ];
        let render_with = |via_gateway| {
            render(&Ruleset {
                host_addrs: &[Ipv4Addr::new(51, 38, 1, 2), Ipv4Addr::new(10, 0, 3, 7)],
                resolvers: &[Ipv4Addr::new(1, 1, 1, 1)],
                machines: &machines,
                private_iface: Some("vrack0"),
                via_gateway,
            })
        };
        let rules = render_with(true);
        let has = |line: &str| assert!(rules.contains(line), "missing {line:?} in\n{rules}");
        // Only slot addresses are masqueraded through the host's own address.
        has(r#"ip saddr 10.200.0.0/16 oifname != "mbr0" oifname != "vrack0" masquerade"#);
        assert!(!rules.contains("ip saddr @sources oifname"));
        // Fleet machines leave only towards the gateways (policy routing sends them there; if
        // it's missing, nothing leaves by the public interface).
        let out = r#"iifname "mbr0" ip saddr @fleet oifname != "vrack0" drop"#;
        has(out);
        assert!(rules.find(out) < rules.find(r#"iifname "mbr0" ip daddr @blocked drop"#));
        // In from the gateways: public sources only, never another private address (another
        // host, or another host's machine).
        has(r#"iifname "vrack0" oifname "mbr0" ip daddr @fleet ip saddr != @blocked accept"#);
        // Machines still never reach each other, nor private addresses.
        has(r#"iifname "mbr0" ip daddr @blocked drop"#);
        has(r#"meta ibrname "mbr0" drop"#);

        // Without --gateway: as before.
        let before = render_with(false);
        assert!(
            before
                .contains(r#"ip saddr @sources oifname != "mbr0" oifname != "vrack0" masquerade"#)
        );
        assert!(!before.contains("oifname != \"vrack0\" drop"));
        assert!(before.contains(r#"iifname "vrack0" oifname "mbr0" ip daddr @fleet accept"#));
    }
}

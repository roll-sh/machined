//! Machines' network: a port per machine on bridge `mbr0` (a veth from a netns for a gVisor
//! sandbox, a TAP for a VM), and one nftables policy (`nft`) over every port. `allow` egress
//! goes through the SNI proxy.
//!
//! A machine's address is its fleet-wide one when the spec has one (`10.64.0.0/10`, kept for
//! its life wherever it runs: a `/32` routed to the bridge here, next hop
//! [`FLEET_GATEWAY`] on every host), else one from its slot in 10.200.0.0/16. A fleet machine's
//! MAC and a fleet VM's TAP name come from its address, and the bridge's MAC is the same on
//! every host, so a machine moved here finds the same next hop at the same MAC and a VM's
//! config (which names its TAP) holds on the new host.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

#[cfg(target_os = "linux")]
pub mod fabric;
pub mod gateway;
pub mod nft;
#[cfg(target_os = "linux")]
pub mod proxy;
#[cfg(target_os = "linux")]
pub mod setup;
pub mod sni;

use std::net::Ipv4Addr;

/// Routes a moved machine's fleet address on to `via`, its move's target (`setup::route_via`).
#[cfg(target_os = "linux")]
pub async fn forward(addr: Ipv4Addr, via: Ipv4Addr) -> anyhow::Result<()> {
    setup::route_via(addr, via).await
}

/// Machines' addresses are routed only on Linux.
#[cfg(not(target_os = "linux"))]
pub async fn forward(_addr: Ipv4Addr, _via: Ipv4Addr) -> anyhow::Result<()> {
    Ok(())
}

use machined_proto::Tier;
pub use machined_proto::{FLEET_GATEWAY, FLEET_NETWORK, FLEET_PREFIX};

use crate::runtime::Machine;

pub const BRIDGE: &str = "mbr0";
pub const SUBNET: &str = "10.200.0.0/16";
pub const PREFIX: u8 = 16;
pub const GATEWAY: Ipv4Addr = Ipv4Addr::new(10, 200, 0, 1);
/// The SNI proxy listens here, on the bridge's address.
pub const PROXY_PORT: u16 = 15443;
/// The bridge's MAC on every host (locally administered).
pub const BRIDGE_MAC: &str = "02:6d:62:72:00:01";

/// How a machine's port is addressed: its own address and prefix, its next hop, its MAC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortNet {
    pub addr: Ipv4Addr,
    pub prefix: u8,
    pub gateway: Ipv4Addr,
    pub mac: String,
    /// Whether the address is the fleet's (routed here as a `/32`).
    pub fleet: bool,
}

/// The machine's fleet address, if its spec has a valid one.
pub fn fleet_addr(machine: Machine<'_>) -> Option<Ipv4Addr> {
    machined_proto::fleet_address(machine.spec.address.as_deref()?)
}

/// The machine's address: its fleet address, or its slot's.
pub fn address(machine: Machine<'_>) -> Ipv4Addr {
    fleet_addr(machine).unwrap_or_else(|| ip(machine.slot))
}

pub fn port_net(machine: Machine<'_>) -> PortNet {
    match fleet_addr(machine) {
        Some(addr) => PortNet {
            addr,
            prefix: FLEET_PREFIX,
            gateway: FLEET_GATEWAY,
            mac: fleet_mac(addr),
            fleet: true,
        },
        None => PortNet {
            addr: ip(machine.slot),
            prefix: PREFIX,
            gateway: GATEWAY,
            mac: mac(machine.slot),
            fleet: false,
        },
    }
}

/// A fleet machine's MAC, from its address (locally administered).
pub fn fleet_mac(addr: Ipv4Addr) -> String {
    let [a, b, c, d] = addr.octets();
    format!("52:55:{a:02x}:{b:02x}:{c:02x}:{d:02x}")
}

/// The VM's TAP: from its fleet address (the same on every host, as its migrated config
/// names it), else from its slot.
pub fn tap_for(machine: Machine<'_>) -> String {
    match fleet_addr(machine) {
        Some(addr) => format!("mf{:06x}", u32::from(addr) & 0x3f_ffff),
        None => tap(machine.slot),
    }
}

/// The machine's port on the bridge.
pub fn port_for(machine: Machine<'_>) -> String {
    match machine.spec.tier {
        Tier::Shared => host_veth(machine.slot),
        Tier::Vm => tap_for(machine),
    }
}

pub fn ip(slot: u32) -> Ipv4Addr {
    let [_, _, hi, lo] = slot.to_be_bytes();
    Ipv4Addr::new(10, 200, hi, lo)
}

/// The host side of the machine's veth pair (interface names are at most 15 bytes).
pub fn host_veth(slot: u32) -> String {
    format!("mh{slot}")
}

/// The TAP a VM's network device is on (`mt<slot>`).
pub fn tap(slot: u32) -> String {
    format!("mt{slot}")
}

/// A VM's MAC address, from its slot (locally administered).
pub fn mac(slot: u32) -> String {
    let [_, _, hi, lo] = slot.to_be_bytes();
    format!("52:54:0a:c8:{hi:02x}:{lo:02x}")
}

pub fn netns(id: &str) -> String {
    format!("machined-{id}")
}

/// Ranges no machine reaches, whatever its policy: private, shared (CGNAT), link-local (cloud
/// metadata), loopback, multicast and reserved.
pub const BLOCKED: &[(Ipv4Addr, u8)] = &[
    (Ipv4Addr::new(0, 0, 0, 0), 8),
    (Ipv4Addr::new(10, 0, 0, 0), 8),
    (Ipv4Addr::new(100, 64, 0, 0), 10),
    (Ipv4Addr::new(127, 0, 0, 0), 8),
    (Ipv4Addr::new(169, 254, 0, 0), 16),
    (Ipv4Addr::new(172, 16, 0, 0), 12),
    (Ipv4Addr::new(192, 0, 0, 0), 24),
    (Ipv4Addr::new(192, 168, 0, 0), 16),
    (Ipv4Addr::new(198, 18, 0, 0), 15),
    (Ipv4Addr::new(224, 0, 0, 0), 4),
    (Ipv4Addr::new(240, 0, 0, 0), 4),
];

pub fn is_blocked(ip: Ipv4Addr) -> bool {
    BLOCKED.iter().any(|&(net, len)| {
        let mask = u32::MAX.checked_shl(32 - u32::from(len)).unwrap_or(0);
        u32::from(ip) & mask == u32::from(net) & mask
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use machined_proto::{Env, MachineSpec, NetworkPolicy, Size};

    use super::*;

    fn spec(address: Option<&str>, tier: Tier) -> MachineSpec {
        MachineSpec {
            id: "m_a".into(),
            image: "alpine@sha256:00".into(),
            size: Size {
                vcpus: 1,
                memory_mb: 256,
                disk_gb: 1,
            },
            tier,
            env: Env::default(),
            command: vec![],
            home: "/home/roll".into(),
            metadata: BTreeMap::new(),
            network: NetworkPolicy::Public,
            address: address.map(str::to_string),
            generation: 1,
        }
    }

    #[test]
    fn a_fleet_address_is_the_same_on_every_host() {
        let vm = spec(Some("10.64.1.7"), Tier::Vm);
        let (here, there) = (
            Machine { spec: &vm, slot: 2 },
            Machine {
                spec: &vm,
                slot: 900,
            },
        );
        for m in [here, there] {
            assert_eq!(
                port_net(m),
                PortNet {
                    addr: Ipv4Addr::new(10, 64, 1, 7),
                    prefix: 10,
                    gateway: Ipv4Addr::new(10, 64, 0, 1),
                    mac: "52:55:0a:40:01:07".into(),
                    fleet: true,
                }
            );
            assert_eq!(tap_for(m), "mf000107");
            assert_eq!(port_for(m), "mf000107");
        }
        let plain = spec(None, Tier::Vm);
        let m = Machine {
            spec: &plain,
            slot: 258,
        };
        assert_eq!(address(m), Ipv4Addr::new(10, 200, 1, 2));
        assert_eq!(tap_for(m), "mt258");
        assert_eq!(port_net(m).gateway, GATEWAY);
        let shared = spec(Some("10.64.1.7"), Tier::Shared);
        assert_eq!(
            port_for(Machine {
                spec: &shared,
                slot: 5
            }),
            "mh5"
        );
        // Interface names are at most 15 bytes.
        let last = spec(Some("10.127.255.254"), Tier::Vm);
        assert!(
            tap_for(Machine {
                spec: &last,
                slot: 2
            })
            .len()
                <= 15
        );
    }
}

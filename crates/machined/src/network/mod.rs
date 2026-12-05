//! Machines' network: a port per machine on bridge `mbr0` (a veth from a netns for a gVisor
//! sandbox, a TAP for a VM), an IP from its slot in 10.200.0.0/16, and one nftables policy
//! (`nft`) over every port. `allow` egress goes through the SNI proxy.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

#[cfg(target_os = "linux")]
pub mod fabric;
pub mod nft;
#[cfg(target_os = "linux")]
pub mod proxy;
#[cfg(target_os = "linux")]
pub mod setup;
pub mod sni;

use std::net::Ipv4Addr;

use machined_proto::Tier;

pub const BRIDGE: &str = "mbr0";
pub const SUBNET: &str = "10.200.0.0/16";
pub const PREFIX: u8 = 16;
pub const GATEWAY: Ipv4Addr = Ipv4Addr::new(10, 200, 0, 1);
/// The SNI proxy listens here, on the bridge's address.
pub const PROXY_PORT: u16 = 15443;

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

/// The machine's port on the bridge: its veth, or its VM's TAP.
pub fn port(tier: Tier, slot: u32) -> String {
    match tier {
        Tier::Shared => host_veth(slot),
        Tier::Vm => tap(slot),
    }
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

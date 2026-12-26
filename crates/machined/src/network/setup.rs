//! The bridge, each machine's netns and veth pair, and applying the nftables ruleset, all
//! through `ip`, `sysctl` and `nft`.

use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::Stdio;

use anyhow::{Context, bail};
use tokio::io::AsyncWriteExt;

use super::{BRIDGE, BRIDGE_MAC, FLEET_GATEWAY, GATEWAY, PREFIX, PortNet, host_veth, netns};

async fn run(program: &str, args: &[&str]) -> anyhow::Result<String> {
    let out = crate::child::tokio(program)
        .args(args)
        .output()
        .await
        .with_context(|| format!("running {program}"))?;
    if !out.status.success() {
        bail!(
            "{program} {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub fn netns_path(id: &str) -> PathBuf {
    PathBuf::from("/run/netns").join(netns(id))
}

/// Makes `mbr0` with the slots' gateway address and the fleet's (a `/32`: each fleet machine
/// gets its own route), the MAC every host's bridge has, and turns on forwarding and
/// conntrack's byte counters (quiet detection reads them). Safe to repeat.
pub async fn bridge() -> anyhow::Result<()> {
    if run("ip", &["link", "show", BRIDGE]).await.is_err() {
        run("ip", &["link", "add", BRIDGE, "type", "bridge"]).await?;
    }
    // Only when it's another: set again, even to what it is, the kernel forgets every neighbour on
    // the bridge, and running machines lose packets and wait for their resends (30 s seen).
    let link = run("ip", &["-o", "link", "show", BRIDGE]).await?;
    if !link.contains(BRIDGE_MAC) {
        run("ip", &["link", "set", BRIDGE, "address", BRIDGE_MAC]).await?;
    }
    let addrs = run("ip", &["-4", "-o", "addr", "show", "dev", BRIDGE]).await?;
    for cidr in [format!("{GATEWAY}/{PREFIX}"), format!("{FLEET_GATEWAY}/32")] {
        if !addrs.contains(&format!(" {cidr} ")) {
            run("ip", &["addr", "add", &cidr, "dev", BRIDGE]).await?;
        }
    }
    run("ip", &["link", "set", BRIDGE, "up"]).await?;
    // Absent when conntrack isn't loaded yet; nftables' first `ct` rule loads it.
    let _ = run("sysctl", &["-qw", "net.netfilter.nf_conntrack_acct=1"]).await;
    run("sysctl", &["-qw", "net.ipv4.ip_forward=1"]).await?;
    run(
        "sysctl",
        &["-qw", &format!("net.ipv6.conf.{BRIDGE}.disable_ipv6=1")],
    )
    .await?;
    Ok(())
}

/// A fresh netns for the machine, with `eth0` at its address (and MAC) on the bridge. runsc
/// takes the interface over (and clears its addresses), so every boot or restore gets a new one.
pub async fn attach(id: &str, slot: u32, net: &PortNet) -> anyhow::Result<()> {
    detach(id, slot).await;
    let ns = netns(id);
    let veth = host_veth(slot);
    run("ip", &["netns", "add", &ns]).await?;
    run(
        "ip",
        &[
            "link", "add", &veth, "type", "veth", "peer", "name", "eth0", "netns", &ns,
        ],
    )
    .await?;
    run("ip", &["link", "set", &veth, "master", BRIDGE]).await?;
    run("ip", &["link", "set", &veth, "up"]).await?;
    // Ports can't talk to each other on the bridge, besides the nftables rule.
    run("bridge", &["link", "set", "dev", &veth, "isolated", "on"]).await?;
    let addr = format!("{}/{}", net.addr, net.prefix);
    run(
        "ip",
        &["-n", &ns, "link", "set", "eth0", "address", &net.mac],
    )
    .await?;
    run("ip", &["-n", &ns, "addr", "add", &addr, "dev", "eth0"]).await?;
    run("ip", &["-n", &ns, "link", "set", "eth0", "up"]).await?;
    run("ip", &["-n", &ns, "link", "set", "lo", "up"]).await?;
    run(
        "ip",
        &[
            "-n",
            &ns,
            "route",
            "add",
            "default",
            "via",
            &net.gateway.to_string(),
        ],
    )
    .await?;
    run(
        "ip",
        &[
            "netns",
            "exec",
            &ns,
            "sysctl",
            "-qw",
            "net.ipv6.conf.all.disable_ipv6=1",
        ],
    )
    .await?;
    Ok(())
}

/// A fresh TAP for a VM's network device, on the bridge and isolated like a veth. The VMM
/// opens it by name; the guest configures its own address (from the kernel command line).
pub async fn tap_up(tap: &str) -> anyhow::Result<()> {
    tap_down(tap).await;
    run("ip", &["tuntap", "add", "dev", tap, "mode", "tap"]).await?;
    run("ip", &["link", "set", tap, "master", BRIDGE]).await?;
    run("ip", &["link", "set", tap, "up"]).await?;
    run("bridge", &["link", "set", "dev", tap, "isolated", "on"]).await?;
    Ok(())
}

pub async fn tap_down(tap: &str) {
    let _ = run("ip", &["link", "del", tap]).await;
}

/// Routes a fleet machine's address to the bridge, from the fleet gateway's address.
pub async fn route_add(addr: Ipv4Addr) -> anyhow::Result<()> {
    let to = format!("{addr}/32");
    let src = FLEET_GATEWAY.to_string();
    run("ip", &["route", "replace", &to, "dev", BRIDGE, "src", &src]).await?;
    Ok(())
}

/// Sends what still reaches a moved machine's address here on to `via` (the move's target), so
/// nothing the machine is sent while the fleet's routes switch is lost. `route_del` (its copy
/// here deleted) or `route_add` (it runs here again) replaces it.
pub async fn route_via(addr: Ipv4Addr, via: Ipv4Addr) -> anyhow::Result<()> {
    let to = format!("{addr}/32");
    run("ip", &["route", "replace", &to, "via", &via.to_string()]).await?;
    Ok(())
}

/// The machine's `/32`, to the bridge or forwarded to a move's target.
pub async fn route_del(addr: Ipv4Addr) {
    let _ = run("ip", &["route", "del", &format!("{addr}/32")]).await;
}

/// The interface that holds `addr` (the fleet's private network).
pub async fn iface_of(addr: Ipv4Addr) -> anyhow::Result<String> {
    let json = run("ip", &["-j", "-4", "addr", "show"]).await?;
    let links: Vec<serde_json::Value> = serde_json::from_str(&json)?;
    links
        .iter()
        .find(|l| {
            l["addr_info"].as_array().is_some_and(|a| {
                a.iter()
                    .any(|i| i["local"].as_str() == Some(&addr.to_string()))
            })
        })
        .and_then(|l| l["ifname"].as_str().map(str::to_string))
        .with_context(|| format!("no interface holds {addr}"))
}

pub async fn detach(id: &str, slot: u32) {
    let _ = run("ip", &["netns", "del", &netns(id)]).await;
    let _ = run("ip", &["link", "del", &host_veth(slot)]).await;
}

/// The host's IPv4 addresses (machines never reach them).
pub async fn host_addrs() -> anyhow::Result<Vec<Ipv4Addr>> {
    let json = run("ip", &["-j", "-4", "addr", "show"]).await?;
    let links: Vec<serde_json::Value> = serde_json::from_str(&json)?;
    Ok(links
        .iter()
        .flat_map(|l| l["addr_info"].as_array().cloned().unwrap_or_default())
        .filter_map(|a| a["local"].as_str()?.parse().ok())
        .collect())
}

/// Runs rendered steps in order; a step that may fail (a delete of what isn't there) may.
pub async fn run_steps(steps: &[crate::gateway::render::Step]) -> anyhow::Result<()> {
    for step in steps {
        let (program, args) = step.argv.split_first().context("an empty step")?;
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        match run(program, &args).await {
            Ok(_) => {}
            Err(_) if step.may_fail => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Replaces machined's nftables tables in one transaction.
pub async fn apply(ruleset: &str) -> anyhow::Result<()> {
    let mut child = crate::child::tokio("nft")
        .args(["-f", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .context("running nft")?;
    let mut stdin = child.stdin.take().context("nft's stdin")?;
    stdin.write_all(ruleset.as_bytes()).await?;
    drop(stdin);
    let out = child.wait_with_output().await?;
    if !out.status.success() {
        bail!("nft: {}", String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(())
}

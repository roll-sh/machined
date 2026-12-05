//! The bridge, each machine's netns and veth pair, and applying the nftables ruleset, all
//! through `ip`, `sysctl` and `nft`.

use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::Stdio;

use anyhow::{Context, bail};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use super::{BRIDGE, GATEWAY, PREFIX, host_veth, ip, netns, tap};

async fn run(program: &str, args: &[&str]) -> anyhow::Result<String> {
    let out = Command::new(program)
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

/// Makes `mbr0` with the gateway address, and turns on forwarding. Safe to repeat.
pub async fn bridge() -> anyhow::Result<()> {
    if run("ip", &["link", "show", BRIDGE]).await.is_err() {
        run("ip", &["link", "add", BRIDGE, "type", "bridge"]).await?;
    }
    let cidr = format!("{GATEWAY}/{PREFIX}");
    let addrs = run("ip", &["-4", "-o", "addr", "show", "dev", BRIDGE]).await?;
    if !addrs.contains(&format!(" {cidr} ")) {
        run("ip", &["addr", "add", &cidr, "dev", BRIDGE]).await?;
    }
    run("ip", &["link", "set", BRIDGE, "up"]).await?;
    run("sysctl", &["-qw", "net.ipv4.ip_forward=1"]).await?;
    run(
        "sysctl",
        &["-qw", &format!("net.ipv6.conf.{BRIDGE}.disable_ipv6=1")],
    )
    .await?;
    Ok(())
}

/// A fresh netns for the machine, with `eth0` at its slot's address on the bridge. runsc takes
/// the interface over (and clears its addresses), so every boot or restore gets a new one.
pub async fn attach(id: &str, slot: u32) -> anyhow::Result<()> {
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
    let addr = format!("{}/{PREFIX}", ip(slot));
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
            &GATEWAY.to_string(),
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
pub async fn tap_up(slot: u32) -> anyhow::Result<()> {
    tap_down(slot).await;
    let tap = tap(slot);
    run("ip", &["tuntap", "add", "dev", &tap, "mode", "tap"]).await?;
    run("ip", &["link", "set", &tap, "master", BRIDGE]).await?;
    run("ip", &["link", "set", &tap, "up"]).await?;
    run("bridge", &["link", "set", "dev", &tap, "isolated", "on"]).await?;
    Ok(())
}

pub async fn tap_down(slot: u32) {
    let _ = run("ip", &["link", "del", &tap(slot)]).await;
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

/// Replaces machined's nftables tables in one transaction.
pub async fn apply(ruleset: &str) -> anyhow::Result<()> {
    let mut child = Command::new("nft")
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

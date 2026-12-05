//! What every machine's network shares, whichever runtime runs it: the bridge, the one nftables
//! ruleset (rendered from every machine, sandbox or VM, and replaced whole on each change) and
//! the SNI proxy. Both runtimes hold the same `Fabric`.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::sync::Mutex;

use machined_proto::NetworkPolicy;
use tokio::sync::OnceCell;

use super::nft::{self, Egress, MachineNet};
use super::{proxy, setup};
use crate::runtime::{Machine, Result, RuntimeError};

struct Net {
    ip: Ipv4Addr,
    port: String,
    egress: Egress,
    domains: Vec<String>,
}

impl Net {
    fn of(machine: Machine<'_>) -> Net {
        let (egress, domains) = match &machine.spec.network {
            NetworkPolicy::Public => (Egress::Public, vec![]),
            NetworkPolicy::Allow { domains } => (Egress::Allow, domains.clone()),
            NetworkPolicy::None => (Egress::None, vec![]),
        };
        Net {
            ip: super::ip(machine.slot),
            port: super::port(machine.spec.tier, machine.slot),
            egress,
            domains,
        }
    }
}

pub struct Fabric {
    dns: Vec<Ipv4Addr>,
    nets: Mutex<HashMap<String, Net>>,
    /// Serializes rendering and applying the ruleset.
    firewall: tokio::sync::Mutex<()>,
    allowed: proxy::Allowed,
    proxy: OnceCell<()>,
}

fn internal(what: &str, e: anyhow::Error) -> RuntimeError {
    RuntimeError::internal(format!("{what}: {e:#}"))
}

impl Fabric {
    pub fn new(dns: Vec<Ipv4Addr>) -> Fabric {
        Fabric {
            dns,
            nets: Mutex::default(),
            firewall: tokio::sync::Mutex::default(),
            allowed: proxy::Allowed::default(),
            proxy: OnceCell::new(),
        }
    }

    /// The resolvers machines use.
    pub fn dns(&self) -> &[Ipv4Addr] {
        &self.dns
    }

    /// At startup, with every stored machine: the bridge, the ruleset for all of them, and the
    /// proxy. Safe to call again (each runtime does).
    pub async fn adopt(&self, machines: &[Machine<'_>]) -> Result<()> {
        setup::bridge()
            .await
            .map_err(|e| internal("setting up the bridge", e))?;
        {
            let mut nets = self.nets.lock().unwrap_or_else(|e| e.into_inner());
            for m in machines {
                nets.insert(m.spec.id.clone(), Net::of(*m));
            }
        }
        self.apply().await?;
        self.proxy
            .get_or_try_init(|| proxy::start(self.allowed.clone()))
            .await
            .map_err(|e| internal("starting the SNI proxy", e))?;
        Ok(())
    }

    /// Records the machine's policy and applies the whole ruleset.
    pub async fn track(&self, machine: Machine<'_>) -> Result<()> {
        self.nets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(machine.spec.id.clone(), Net::of(machine));
        self.apply().await
    }

    pub async fn untrack(&self, id: &str) -> Result<()> {
        self.nets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        self.apply().await
    }

    async fn apply(&self) -> Result<()> {
        let _guard = self.firewall.lock().await;
        let (machines, allowed): (Vec<MachineNet>, HashMap<Ipv4Addr, Vec<String>>) = {
            let nets = self.nets.lock().unwrap_or_else(|e| e.into_inner());
            let machines = nets
                .values()
                .map(|n| MachineNet {
                    ip: n.ip,
                    port: n.port.clone(),
                    egress: n.egress,
                })
                .collect();
            let allowed = nets
                .values()
                .filter(|n| n.egress == Egress::Allow)
                .map(|n| (n.ip, n.domains.clone()))
                .collect();
            (machines, allowed)
        };
        let host_addrs = setup::host_addrs()
            .await
            .map_err(|e| internal("reading host addresses", e))?;
        let rules = nft::render(&nft::Ruleset {
            host_addrs: &host_addrs,
            resolvers: &self.dns,
            machines: &machines,
        });
        setup::apply(&rules)
            .await
            .map_err(|e| internal("applying the firewall", e))?;
        *self.allowed.write().unwrap_or_else(|e| e.into_inner()) = allowed;
        Ok(())
    }
}

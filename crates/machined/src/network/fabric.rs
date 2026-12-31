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
    fleet: bool,
    /// Moved away: its fleet address goes on to its move's target, not to the bridge.
    via: Option<Ipv4Addr>,
}

impl Net {
    fn of(machine: Machine<'_>) -> Net {
        let (egress, domains) = match &machine.spec.network {
            NetworkPolicy::Public => (Egress::Public, vec![]),
            NetworkPolicy::Allow { domains } => (Egress::Allow, domains.clone()),
            NetworkPolicy::None => (Egress::None, vec![]),
        };
        let net = super::port_net(machine);
        Net {
            ip: net.addr,
            port: super::port_for(machine),
            egress,
            domains,
            fleet: net.fleet,
            via: None,
        }
    }
}

pub struct Fabric {
    dns: Vec<Ipv4Addr>,
    /// The fleet's private network's interface, when the host is on one.
    private_iface: Option<String>,
    /// How fleet machines' traffic reaches the egress gateways (`--gateway`).
    egress: Option<super::gateway::Egress>,
    /// Whether what machines send costs by the GB here (`--aws`): `nft::paid_egress`.
    paid: bool,
    paid_set: OnceCell<()>,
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
    pub fn new(
        dns: Vec<Ipv4Addr>,
        private_iface: Option<String>,
        egress: Option<super::gateway::Egress>,
        paid: bool,
    ) -> Fabric {
        Fabric {
            dns,
            private_iface,
            egress,
            paid,
            paid_set: OnceCell::new(),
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
    pub async fn adopt(
        &self,
        machines: &[Machine<'_>],
        forwards: &HashMap<String, Ipv4Addr>,
    ) -> Result<()> {
        setup::bridge()
            .await
            .map_err(|e| internal("setting up the bridge", e))?;
        setup::run_steps(&super::gateway::steps(self.egress.as_ref()))
            .await
            .map_err(|e| internal("routing fleet traffic to the gateways", e))?;
        {
            let mut nets = self.nets.lock().unwrap_or_else(|e| e.into_inner());
            for m in machines {
                let mut net = Net::of(*m);
                net.via = forwards.get(&m.spec.id).copied();
                nets.insert(m.spec.id.clone(), net);
            }
        }
        for m in machines {
            self.route(*m).await?;
        }
        self.apply().await?;
        if self.paid {
            self.paid_set
                .get_or_try_init(|| async { setup::apply(&nft::paid_egress()).await })
                .await
                .map_err(|e| internal("limiting what machines send", e))?;
        }
        self.proxy
            .get_or_try_init(|| proxy::start(self.allowed.clone()))
            .await
            .map_err(|e| internal("starting the SNI proxy", e))?;
        Ok(())
    }

    /// Records the machine's policy, routes its fleet address here (it runs here: a forward to a
    /// move's target ends), and applies the whole ruleset.
    pub async fn track(&self, machine: Machine<'_>) -> Result<()> {
        self.nets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(machine.spec.id.clone(), Net::of(machine));
        self.route(machine).await?;
        self.apply().await
    }

    /// Sends what reaches the moved machine's fleet address here on to `via`, its move's target
    /// (`setup::route_via`), until it runs here again (`track`) or is deleted (`untrack`).
    pub async fn forward(&self, machine: Machine<'_>, via: Ipv4Addr) -> Result<()> {
        self.nets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(machine.spec.id.clone())
            .or_insert_with(|| Net::of(machine))
            .via = Some(via);
        self.route(machine).await
    }

    async fn route(&self, machine: Machine<'_>) -> Result<()> {
        let Some(addr) = super::fleet_addr(machine) else {
            return Ok(());
        };
        let via = self
            .nets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&machine.spec.id)
            .and_then(|n| n.via);
        match via {
            Some(via) => setup::route_via(addr, via)
                .await
                .map_err(|e| internal("forwarding the machine's address to its target", e)),
            None => setup::route_add(addr)
                .await
                .map_err(|e| internal("routing the machine's address", e)),
        }
    }

    pub async fn untrack(&self, id: &str) -> Result<()> {
        let gone = self
            .nets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        if let Some(net) = gone.filter(|n| n.fleet) {
            setup::route_del(net.ip).await;
        }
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
                    fleet: n.fleet,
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
            private_iface: self.private_iface.as_deref(),
            via_gateway: self.egress.is_some(),
        });
        setup::apply(&rules)
            .await
            .map_err(|e| internal("applying the firewall", e))?;
        *self.allowed.write().unwrap_or_else(|e| e.into_inner()) = allowed;
        Ok(())
    }
}

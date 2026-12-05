//! The gateway's route table: every machine's address, its generation and its host. Pure: it
//! says what the kernel should hold; [`super::Gateway`] makes it so.
//!
//! The rule that makes moves safe: per machine, the newest generation wins. An update older
//! than what's held changes nothing (and the ack says the newer generation is held), so a
//! late or repeated message can never point a machine back at a host it left. A withdrawal
//! (`via: None`) is kept as a tombstone at its generation for the same reason.

use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use machined_proto::{GatewayRoute, MachineId, PortForward, RouteUpdate, fleet_address};
use serde::{Deserialize, Serialize};

/// What's held for one machine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub address: Ipv4Addr,
    pub generation: u64,
    /// The host's private address; `None`: withdrawn.
    pub via: Option<Ipv4Addr>,
    #[serde(default)]
    pub forwards: Vec<PortForward>,
    /// Rises with every change, so the newest claim on an address wins.
    pub changed: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Table {
    pub entries: BTreeMap<MachineId, Entry>,
    #[serde(default)]
    counter: u64,
}

/// One route of an update, as taken.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Taken {
    pub machine: MachineId,
    /// The generation held for the machine afterwards.
    pub generation: u64,
    /// Why the route was refused (it changed nothing).
    pub refused: Option<String>,
}

fn check(route: &GatewayRoute) -> Result<(Ipv4Addr, Option<Ipv4Addr>), String> {
    let address = fleet_address(&route.address)
        .ok_or_else(|| format!("{} isn't a machine address", route.address))?;
    let via = match &route.via {
        None => None,
        Some(v) => {
            let ip: Ipv4Addr = v
                .parse()
                .map_err(|_| format!("{v} isn't an IPv4 address"))?;
            let fleet =
                crate::moves::Net(machined_proto::FLEET_NETWORK, machined_proto::FLEET_PREFIX);
            if fleet.contains(ip) {
                return Err(format!("{v} is a fleet address, not a host's"));
            }
            if !ip.is_private() {
                return Err(format!("{v} isn't a host's private address"));
            }
            Some(ip)
        }
    };
    for f in &route.forwards {
        if f.public_port == 0 || f.port == 0 {
            return Err("a forward's ports must be above zero".into());
        }
    }
    Ok((address, via))
}

impl Table {
    /// Takes an update. A `full` one first drops every machine it doesn't name (the control
    /// plane's table is the whole truth), then each route is taken as a delta.
    pub fn update(&mut self, update: &RouteUpdate) -> Vec<Taken> {
        if update.full {
            let named: std::collections::BTreeSet<&str> =
                update.routes.iter().map(|r| r.machine.as_str()).collect();
            self.entries.retain(|id, _| named.contains(id.as_str()));
        }
        update.routes.iter().map(|r| self.take(r)).collect()
    }

    fn take(&mut self, route: &GatewayRoute) -> Taken {
        let held = self.entries.get(&route.machine).map(|e| e.generation);
        let refuse = |why: String| Taken {
            machine: route.machine.clone(),
            generation: held.unwrap_or(0),
            refused: Some(why),
        };
        let (address, via) = match check(route) {
            Ok(v) => v,
            Err(why) => return refuse(why),
        };
        if let Some(h) = held
            && h > route.generation
        {
            return Taken {
                machine: route.machine.clone(),
                generation: h,
                refused: None,
            };
        }
        let mut forwards = route.forwards.clone();
        forwards.sort();
        forwards.dedup();
        let entry = Entry {
            address,
            generation: route.generation,
            via,
            forwards,
            changed: self.counter + 1,
        };
        let same = self.entries.get(&route.machine).is_some_and(|e| {
            Entry {
                changed: e.changed,
                ..entry.clone()
            } == *e
        });
        if !same {
            self.counter += 1;
            // An address belongs to one machine at a time: a newer claim withdraws any other
            // (a delete whose withdrawal never came here, its address since given again).
            if via.is_some() {
                for (id, e) in self.entries.iter_mut() {
                    if *id != route.machine && e.address == address && e.via.is_some() {
                        e.via = None;
                        e.changed = self.counter;
                    }
                }
            }
            self.entries.insert(route.machine.clone(), entry);
        }
        Taken {
            machine: route.machine.clone(),
            generation: route.generation,
            refused: None,
        }
    }

    /// Where each routed address goes, and whose it is.
    pub fn routes(&self) -> BTreeMap<Ipv4Addr, (Ipv4Addr, &MachineId)> {
        self.entries
            .iter()
            .filter_map(|(id, e)| Some((e.address, (e.via?, id))))
            .collect()
    }

    /// Public ports forwarded to routed machines: for a port two machines claim, the newest.
    pub fn forwards(&self) -> Vec<(PortForward, Ipv4Addr)> {
        let routed = self.routes();
        let mut out: BTreeMap<(machined_proto::Protocol, u16), (PortForward, Ipv4Addr, u64)> =
            BTreeMap::new();
        for (id, e) in &self.entries {
            if routed.get(&e.address).is_none_or(|(_, owner)| *owner != id) {
                continue;
            }
            for f in &e.forwards {
                let key = (f.protocol, f.public_port);
                match out.get(&key) {
                    Some((_, _, changed)) if *changed > e.changed => {}
                    _ => {
                        out.insert(key, (*f, e.address, e.changed));
                    }
                }
            }
        }
        out.into_values().map(|(f, a, _)| (f, a)).collect()
    }
}

#[cfg(test)]
mod tests {
    use machined_proto::Protocol;

    use super::*;

    fn route(machine: &str, address: &str, generation: u64, via: Option<&str>) -> GatewayRoute {
        GatewayRoute {
            machine: machine.into(),
            address: address.into(),
            generation,
            via: via.map(str::to_string),
            forwards: vec![],
        }
    }

    fn update(full: bool, routes: Vec<GatewayRoute>) -> RouteUpdate {
        RouteUpdate {
            id: "r".into(),
            full,
            routes,
        }
    }

    fn via(table: &Table, address: &str) -> Option<Ipv4Addr> {
        table
            .routes()
            .get(&address.parse().unwrap())
            .map(|(via, _)| *via)
    }

    #[test]
    fn an_older_generation_never_overwrites_a_newer_one() {
        let mut t = Table::default();
        t.update(&update(
            true,
            vec![route("m_a", "10.64.0.7", 3, Some("10.0.3.7"))],
        ));
        // The move's handover: generation 4 on host B.
        let taken = t.update(&update(
            false,
            vec![route("m_a", "10.64.0.7", 4, Some("10.0.3.8"))],
        ));
        assert_eq!(taken[0].generation, 4);
        assert_eq!(via(&t, "10.64.0.7"), Some("10.0.3.8".parse().unwrap()));
        // A late copy of the old route changes nothing, and says the newer one is held.
        let taken = t.update(&update(
            false,
            vec![route("m_a", "10.64.0.7", 3, Some("10.0.3.7"))],
        ));
        assert_eq!((taken[0].generation, taken[0].refused.clone()), (4, None));
        assert_eq!(via(&t, "10.64.0.7"), Some("10.0.3.8".parse().unwrap()));
        // The same generation again is a no-op success.
        let taken = t.update(&update(
            false,
            vec![route("m_a", "10.64.0.7", 4, Some("10.0.3.8"))],
        ));
        assert_eq!(taken[0].generation, 4);
        // Withdrawn at 5: gone, and a late 4 doesn't bring it back.
        t.update(&update(false, vec![route("m_a", "10.64.0.7", 5, None)]));
        assert_eq!(via(&t, "10.64.0.7"), None);
        let taken = t.update(&update(
            false,
            vec![route("m_a", "10.64.0.7", 4, Some("10.0.3.8"))],
        ));
        assert_eq!(taken[0].generation, 5);
        assert_eq!(via(&t, "10.64.0.7"), None);
    }

    #[test]
    fn a_full_table_drops_what_it_doesnt_name_and_bad_routes_are_refused() {
        let mut t = Table::default();
        t.update(&update(
            false,
            vec![
                route("m_a", "10.64.0.7", 1, Some("10.0.3.7")),
                route("m_b", "10.64.0.8", 1, Some("10.0.3.7")),
            ],
        ));
        let taken = t.update(&update(
            true,
            vec![
                route("m_b", "10.64.0.8", 2, Some("10.0.3.9")),
                route("m_c", "10.64.0.1", 1, Some("10.0.3.9")),
                route("m_d", "10.64.0.10", 1, Some("8.8.8.8")),
                route("m_e", "10.64.0.11", 1, Some("10.64.0.12")),
                route("m_f", "10.64.0.13", 1, Some("not an address")),
            ],
        ));
        assert_eq!(via(&t, "10.64.0.7"), None, "m_a wasn't named");
        assert_eq!(via(&t, "10.64.0.8"), Some("10.0.3.9".parse().unwrap()));
        for (i, machine) in ["m_c", "m_d", "m_e", "m_f"].into_iter().enumerate() {
            assert_eq!(taken[i + 1].machine, machine);
            assert!(taken[i + 1].refused.is_some(), "{machine} was taken");
            assert!(!t.entries.contains_key(machine));
        }
        assert_eq!(t.routes().len(), 1);
    }

    #[test]
    fn an_address_or_a_port_two_machines_claim_goes_to_the_newest_claim() {
        let mut t = Table::default();
        let fwd = |public_port, port| PortForward {
            protocol: Protocol::Tcp,
            public_port,
            port,
        };
        t.update(&update(
            false,
            vec![GatewayRoute {
                forwards: vec![fwd(20007, 8080), fwd(20007, 8080)],
                ..route("m_a", "10.64.0.7", 1, Some("10.0.3.7"))
            }],
        ));
        assert_eq!(
            t.forwards(),
            vec![(fwd(20007, 8080), "10.64.0.7".parse().unwrap())]
        );
        // m_a's address, freed and given to m_b while a stale m_a entry lingers.
        t.update(&update(
            false,
            vec![GatewayRoute {
                forwards: vec![fwd(20007, 9000)],
                ..route("m_b", "10.64.0.7", 1, Some("10.0.3.8"))
            }],
        ));
        assert_eq!(via(&t, "10.64.0.7"), Some("10.0.3.8".parse().unwrap()));
        assert_eq!(
            t.forwards(),
            vec![(fwd(20007, 9000), "10.64.0.7".parse().unwrap())]
        );
        // A withdrawn machine's forwards go with its route, and the address's older claim
        // doesn't come back.
        t.update(&update(false, vec![route("m_b", "10.64.0.7", 2, None)]));
        assert!(t.forwards().is_empty());
        assert_eq!(via(&t, "10.64.0.7"), None);
    }
}

//! The gateway role against the fake control plane: enrolling as a gateway, the route table
//! (full, deltas, generations, acks), WireGuard peers and tunnels, refusals, and a restart that
//! routes from the saved table. The kernel is `FakeSystem`.

mod common;

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use machined::gateway::render::Interfaces;
use machined::gateway::{FakeSystem, GatewayConfig, Hop};
use machined::moves::Net;
use machined::wireguard::Fake as FakeWg;
use machined_proto::{
    CommandKind, ErrorCode, GatewayRoute, HostMessage, HostRole, Outcome, PortForward, Protocol,
    RouteUpdate, RoutesApplied, RuntimeKind, ServerMessage, WireguardPeer,
};
use tokio::task::JoinHandle;

const WG_KEY: &str = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";
const AWS_KEY: &str = "HIgo9xNzJMWLKASShiTqIybxZ0U3wGLiUeJ1PKf8ykw=";

struct Gw {
    _dir: tempfile::TempDir,
    config: GatewayConfig,
    system: Arc<FakeSystem>,
    wg: Arc<FakeWg>,
    task: Option<JoinHandle<anyhow::Result<()>>>,
}

impl Gw {
    fn new(cp: &ControlPlane) -> Gw {
        let dir = tempfile::tempdir().unwrap();
        let mut link = machined::Config::new(
            cp.url.clone(),
            dir.path().join("state"),
            dir.path().join("data"),
        );
        link.backoff_base = Duration::from_millis(20);
        link.backoff_cap = Duration::from_millis(100);
        let token = dir.path().join("enroll-token");
        std::fs::write(&token, ENROLL_TOKEN).unwrap();
        link.enroll_token_file = Some(token);
        Gw {
            config: GatewayConfig {
                link,
                site: "gra".into(),
                interfaces: Interfaces {
                    public_iface: "vrack0".into(),
                    public_addr: Ipv4Addr::new(203, 0, 113, 10),
                    public_gateway: None,
                    private_iface: "vrack0".into(),
                    wireguard_iface: Some("wg-roll".into()),
                    wireguard_port: 51820,
                },
                vip: Ipv4Addr::new(10, 0, 255, 1),
                private_addr: Ipv4Addr::new(10, 0, 255, 2),
            },
            _dir: dir,
            system: Arc::default(),
            wg: Arc::new(FakeWg::new(WG_KEY)),
            task: None,
        }
    }

    fn start(&mut self) {
        self.task = Some(tokio::spawn(machined::gateway::run(
            self.config.clone(),
            self.system.clone(),
            Some(self.wg.clone()),
        )));
    }

    async fn kill(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

fn route(machine: &str, address: &str, generation: u64, via: Option<&str>) -> GatewayRoute {
    GatewayRoute {
        machine: machine.into(),
        address: address.into(),
        generation,
        via: via.map(str::to_string),
        forwards: vec![],
    }
}

async fn routes(link: &mut Link, id: &str, full: bool, routes: Vec<GatewayRoute>) -> RoutesApplied {
    link.send(ServerMessage::Routes(RouteUpdate {
        id: id.into(),
        full,
        routes,
    }));
    match link.recv().await {
        HostMessage::RoutesApplied(applied) => {
            assert_eq!(applied.id, id);
            applied
        }
        m => panic!("expected routes applied, got {m:?}"),
    }
}

fn ip(s: &str) -> Ipv4Addr {
    s.parse().unwrap()
}

#[tokio::test]
async fn a_gateway_enrolls_takes_its_table_and_acks_each_route_at_its_generation() {
    let mut cp = ControlPlane::start().await;
    let mut gw = Gw::new(&cp);
    gw.start();
    let mut link = cp.next_link().await;
    let hello = link.hello_full().await;
    let enrolled = cp.enrolled.lock().unwrap().clone().unwrap();
    for facts in [&hello.facts, &enrolled] {
        assert_eq!(facts.role, HostRole::Gateway);
        assert_eq!(facts.runtime, RuntimeKind::None);
        assert!(facts.tiers.is_empty());
        let g = facts.gateway.as_ref().unwrap();
        assert_eq!(
            (g.site.as_str(), g.public_addr.as_str(), g.vip.as_str()),
            ("gra", "203.0.113.10", "10.0.255.1")
        );
        let wg = facts.wireguard.as_ref().unwrap();
        assert_eq!(wg.public_key, WG_KEY);
        assert_eq!(wg.endpoint.as_deref(), Some("203.0.113.10:51820"));
    }
    assert!(hello.machines.is_empty());
    assert!(
        gw.system
            .steps
            .lock()
            .unwrap()
            .iter()
            .any(|s| s == "sysctl -qw net.ipv4.ip_forward=1")
    );

    // The whole table first.
    let applied = routes(
        &mut link,
        "r_1",
        true,
        vec![
            GatewayRoute {
                forwards: vec![PortForward {
                    protocol: Protocol::Tcp,
                    public_port: 20007,
                    port: 8080,
                }],
                ..route("m_a", "10.64.0.7", 3, Some("10.0.3.7"))
            },
            route("m_b", "10.64.0.8", 1, Some("10.0.3.7")),
        ],
    )
    .await;
    assert!(applied.took("m_a", 3) && applied.took("m_b", 1));
    assert_eq!(
        gw.system.routes().get(&ip("10.64.0.7")),
        Some(&Hop::Via(ip("10.0.3.7")))
    );
    assert!(
        gw.system
            .ruleset()
            .contains("ip daddr 203.0.113.10 tcp dport 20007 dnat ip to 10.64.0.7:8080")
    );

    // A move's handover: m_a at generation 4 on host 10.0.3.8.
    let applied = routes(
        &mut link,
        "r_2",
        false,
        vec![route("m_a", "10.64.0.7", 4, Some("10.0.3.8"))],
    )
    .await;
    assert!(applied.took("m_a", 4));
    assert_eq!(
        gw.system.routes().get(&ip("10.64.0.7")),
        Some(&Hop::Via(ip("10.0.3.8")))
    );
    // The forward went with the route that replaced it (this one has none).
    assert!(!gw.system.ruleset().contains("dnat ip to"));

    // A late copy of generation 3 changes nothing; the ack says 4 is held.
    let applied = routes(
        &mut link,
        "r_3",
        false,
        vec![route("m_a", "10.64.0.7", 3, Some("10.0.3.7"))],
    )
    .await;
    assert_eq!(applied.routes[0].generation, 4);
    assert!(!applied.took("m_a", 5));
    assert_eq!(
        gw.system.routes().get(&ip("10.64.0.7")),
        Some(&Hop::Via(ip("10.0.3.8")))
    );

    // A host the kernel can't reach: an error in the ack, the old route kept.
    gw.system.unreachable.lock().unwrap().push(ip("10.0.9.9"));
    let applied = routes(
        &mut link,
        "r_4",
        false,
        vec![
            route("m_a", "10.64.0.7", 5, Some("10.0.9.9")),
            route("m_c", "10.200.0.2", 1, Some("10.0.3.7")),
        ],
    )
    .await;
    assert!(!applied.took("m_a", 5));
    assert!(
        applied.routes[0]
            .error
            .as_deref()
            .unwrap()
            .contains("invalid gateway")
    );
    assert!(
        applied.routes[1]
            .error
            .as_deref()
            .unwrap()
            .contains("isn't a machine address")
    );
    assert_eq!(
        gw.system.routes().get(&ip("10.64.0.7")),
        Some(&Hop::Via(ip("10.0.3.8")))
    );
    // Once the kernel can, the control plane's resend is taken.
    gw.system.unreachable.lock().unwrap().clear();
    let applied = routes(
        &mut link,
        "r_5",
        false,
        vec![route("m_a", "10.64.0.7", 5, Some("10.0.9.9"))],
    )
    .await;
    assert!(applied.took("m_a", 5));

    // A delete withdraws the route.
    let applied = routes(
        &mut link,
        "r_6",
        false,
        vec![route("m_b", "10.64.0.8", 2, None)],
    )
    .await;
    assert!(applied.took("m_b", 2));
    assert!(!gw.system.routes().contains_key(&ip("10.64.0.8")));

    // A gateway runs no machines.
    let reply = link
        .run(
            "c_1",
            CommandKind::Stop {
                machine: "m_a".into(),
            },
        )
        .await;
    match reply.outcome {
        Outcome::Error { error } => assert_eq!(error.code, ErrorCode::InvalidState),
        o => panic!("expected an error, got {o:?}"),
    }
}

#[tokio::test]
async fn machines_on_aws_hosts_go_through_their_tunnel_and_a_restart_routes_from_the_saved_table() {
    let mut cp = ControlPlane::start().await;
    let mut gw = Gw::new(&cp);
    gw.start();
    let mut link = cp.next_link().await;
    link.hello_full().await;

    // The AWS host's peer comes before any route through it.
    link.send(ServerMessage::Peers {
        peers: vec![WireguardPeer {
            name: "h_aws".into(),
            public_key: AWS_KEY.into(),
            endpoint: None,
            allowed_ips: vec!["10.63.0.5/32".into()],
        }],
    });
    let applied = routes(
        &mut link,
        "r_1",
        true,
        vec![
            route("m_a", "10.64.0.7", 1, Some("10.63.0.5")),
            route("m_b", "10.64.0.8", 1, Some("10.0.3.7")),
        ],
    )
    .await;
    assert!(applied.took("m_a", 1) && applied.took("m_b", 1));
    assert_eq!(gw.system.routes().get(&ip("10.64.0.7")), Some(&Hop::Tunnel));
    assert_eq!(
        gw.system.routes().get(&ip("10.64.0.8")),
        Some(&Hop::Via(ip("10.0.3.7")))
    );
    let peers = gw.wg.peers();
    assert_eq!(peers.len(), 1);
    assert_eq!(
        peers[0].allowed_ips,
        vec![Net(ip("10.63.0.5"), 32), Net(ip("10.64.0.7"), 32)]
    );

    // m_a moves back to an OVH host: out of the tunnel's allowed IPs.
    let applied = routes(
        &mut link,
        "r_2",
        false,
        vec![route("m_a", "10.64.0.7", 2, Some("10.0.3.8"))],
    )
    .await;
    assert!(applied.took("m_a", 2));
    assert_eq!(gw.wg.peers()[0].allowed_ips, vec![Net(ip("10.63.0.5"), 32)]);
    assert_eq!(
        gw.system.routes().get(&ip("10.64.0.7")),
        Some(&Hop::Via(ip("10.0.3.8")))
    );

    // The gateway restarts on a clean kernel (a reboot) with the control plane away: it
    // routes from what it saved before the link is back.
    gw.kill().await;
    link.close();
    gw.system = Arc::default();
    gw.start();
    let mut link = cp.next_link().await;
    link.hello_full().await;
    assert_eq!(
        gw.system.routes().get(&ip("10.64.0.7")),
        Some(&Hop::Via(ip("10.0.3.8")))
    );
    assert_eq!(
        gw.system.routes().get(&ip("10.64.0.8")),
        Some(&Hop::Via(ip("10.0.3.7")))
    );
    // Then the table again: what it doesn't name goes.
    let applied = routes(
        &mut link,
        "r_3",
        true,
        vec![route("m_a", "10.64.0.7", 2, Some("10.0.3.8"))],
    )
    .await;
    assert!(applied.took("m_a", 2));
    assert_eq!(gw.system.routes().len(), 1);
}

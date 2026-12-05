//! Whether a machine is quiet: so little CPU and no traffic that a pause now goes unnoticed.
//!
//! - **CPU** from its cgroup: under 2% of a vCPU over the window (30 s).
//! - **Flows** from conntrack (`/proc/net/nf_conntrack`, with `nf_conntrack_acct` on): no bytes
//!   moved on any of the machine's flows over the window, except long-lived idle ones (a flow
//!   that was already there and moved no more than a keepalive's worth).
//!
//! A move's cut-over uses the same test over 100 ms (a "gap"), with a looser CPU bar.

use std::collections::{HashMap, VecDeque};
use std::net::Ipv4Addr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The window `quiet` is judged over.
pub const WINDOW: Duration = Duration::from_secs(30);
/// Under this share of a vCPU over the window.
pub const QUIET_CPU: f64 = 0.02;
/// A gap is checked over this long...
pub const GAP: Duration = Duration::from_millis(100);
/// ...with at most this share of a vCPU.
pub const GAP_CPU: f64 = 0.05;
/// What an idle flow may move in a window: two small packets (keepalives and their ACKs).
const KEEPALIVE_PACKETS: u64 = 2;
const KEEPALIVE_BYTES: u64 = 2 * 80;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FlowKey {
    pub proto: String,
    pub src: Ipv4Addr,
    pub dst: Ipv4Addr,
    pub sport: u16,
    pub dport: u16,
}

/// One conntrack entry: its original direction's tuple, every address it names (the reply's
/// too, so NAT doesn't hide the machine), and both directions' counters summed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Flow {
    pub key: FlowKey,
    pub addrs: Vec<Ipv4Addr>,
    pub bytes: u64,
    pub packets: u64,
}

/// Parses `/proc/net/nf_conntrack` (IPv4 entries; others are skipped).
pub fn parse_conntrack(text: &str) -> Vec<Flow> {
    text.lines().filter_map(parse_line).collect()
}

fn parse_line(line: &str) -> Option<Flow> {
    let mut fields = line.split_whitespace();
    if fields.next()? != "ipv4" {
        return None;
    }
    let proto = fields.nth(1)?.to_string();
    let (mut src, mut dst, mut sport, mut dport) = (None, None, None, None);
    let (mut bytes, mut packets, mut addrs) = (0u64, 0u64, Vec::new());
    for field in fields {
        let Some((k, v)) = field.split_once('=') else {
            continue;
        };
        match k {
            "src" | "dst" => {
                let ip: Ipv4Addr = v.parse().ok()?;
                addrs.push(ip);
                if k == "src" && src.is_none() {
                    src = Some(ip);
                } else if k == "dst" && dst.is_none() {
                    dst = Some(ip);
                }
            }
            "sport" if sport.is_none() => sport = v.parse().ok(),
            "dport" if dport.is_none() => dport = v.parse().ok(),
            "bytes" => bytes = bytes.saturating_add(v.parse().unwrap_or(0)),
            "packets" => packets = packets.saturating_add(v.parse().unwrap_or(0)),
            _ => {}
        }
    }
    Some(Flow {
        key: FlowKey {
            proto,
            src: src?,
            dst: dst?,
            sport: sport.unwrap_or(0),
            dport: dport.unwrap_or(0),
        },
        addrs,
        bytes,
        packets,
    })
}

/// Where flows come from.
pub trait Probe: Send + Sync + 'static {
    fn flows(&self) -> Vec<Flow>;
}

/// conntrack's table (Linux).
pub struct Conntrack;

impl Probe for Conntrack {
    fn flows(&self) -> Vec<Flow> {
        // Bounded: a full table is ~300 bytes an entry.
        let text = std::fs::read("/proc/net/nf_conntrack")
            .map(|b| String::from_utf8_lossy(&b[..b.len().min(256 << 20)]).into_owned())
            .unwrap_or_default();
        parse_conntrack(&text)
    }
}

/// Flows set by a test.
#[derive(Default)]
pub struct FakeFlows(Mutex<Vec<Flow>>);

impl FakeFlows {
    pub fn set(&self, conntrack: &str) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = parse_conntrack(conntrack);
    }
}

impl Probe for FakeFlows {
    fn flows(&self) -> Vec<Flow> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// One machine at one moment.
#[derive(Clone, Debug)]
pub struct Sample {
    pub at: Instant,
    pub cpu_ms: u64,
    pub flows: HashMap<FlowKey, (u64, u64)>,
}

impl Sample {
    pub fn take(at: Instant, cpu_ms: u64, addr: Ipv4Addr, flows: &[Flow]) -> Sample {
        Sample {
            at,
            cpu_ms,
            flows: flows
                .iter()
                .filter(|f| f.addrs.contains(&addr))
                .map(|f| (f.key.clone(), (f.bytes, f.packets)))
                .collect(),
        }
    }
}

/// Whether nothing happened between `old` and `new`: CPU under `cpu_share` of a vCPU, and no
/// flow moved more than an idle flow's keepalives.
pub fn calm(old: &Sample, new: &Sample, cpu_share: f64) -> bool {
    let elapsed = new.at.saturating_duration_since(old.at).as_secs_f64() * 1000.0;
    if elapsed <= 0.0 {
        return false;
    }
    let cpu = new.cpu_ms.saturating_sub(old.cpu_ms) as f64;
    if cpu > cpu_share * elapsed {
        return false;
    }
    new.flows
        .iter()
        .all(|(key, &(bytes, packets))| match old.flows.get(key) {
            // A long-lived flow: idle if it moved nothing, or only keepalives.
            Some(&(b, p)) => {
                let (db, dp) = (bytes.saturating_sub(b), packets.saturating_sub(p));
                db == 0 || (dp <= KEEPALIVE_PACKETS && db <= KEEPALIVE_BYTES)
            }
            // A flow that started since: traffic.
            None => bytes == 0,
        })
}

/// Samples per machine over the last window.
#[derive(Default)]
pub struct Watch {
    samples: HashMap<String, VecDeque<Sample>>,
}

impl Watch {
    pub fn record(&mut self, id: &str, sample: Sample) {
        let samples = self.samples.entry(id.to_string()).or_default();
        let now = sample.at;
        samples.push_back(sample);
        // Keep the newest sample that's at least a window old, and everything after it.
        while samples.len() > 1 && now.saturating_duration_since(samples[1].at) >= WINDOW {
            samples.pop_front();
        }
    }

    /// Quiet over the whole last window. False until a window has been seen.
    pub fn quiet(&self, id: &str) -> bool {
        let Some(samples) = self.samples.get(id) else {
            return false;
        };
        let (Some(first), Some(last)) = (samples.front(), samples.back()) else {
            return false;
        };
        last.at.saturating_duration_since(first.at) >= WINDOW
            && samples
                .iter()
                .zip(samples.iter().skip(1))
                .all(|(a, b)| calm(a, b, QUIET_CPU))
    }

    pub fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        self.samples.retain(|id, _| keep(id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE: &str = "\
ipv4     2 tcp      6 431999 ESTABLISHED src=10.64.0.7 dst=93.184.216.34 sport=40000 dport=443 packets=10 bytes=1200 src=93.184.216.34 dst=51.38.1.2 sport=443 dport=40000 packets=9 bytes=9000 [ASSURED] mark=0 zone=0 use=2
ipv4     2 udp      17 20 src=10.200.0.3 dst=1.1.1.1 sport=5353 dport=53 packets=1 bytes=60 src=1.1.1.1 dst=10.200.0.3 sport=53 dport=5353 packets=1 bytes=120 mark=0 zone=0 use=2
ipv6     10 tcp      6 300 ESTABLISHED src=fd00::1 dst=fd00::2 sport=1 dport=2 packets=1 bytes=1 src=fd00::2 dst=fd00::1 sport=2 dport=1 packets=1 bytes=1 mark=0 use=1
";

    fn at(base: Instant, secs: u64) -> Instant {
        base + Duration::from_secs(secs)
    }

    #[test]
    fn conntrack_lines_parse_with_both_directions_counted() {
        let flows = parse_conntrack(TABLE);
        assert_eq!(flows.len(), 2, "IPv6 is skipped");
        assert_eq!(flows[0].key.src, Ipv4Addr::new(10, 64, 0, 7));
        assert_eq!(flows[0].key.dport, 443);
        assert_eq!((flows[0].bytes, flows[0].packets), (10_200, 19));
        assert!(flows[0].addrs.contains(&Ipv4Addr::new(51, 38, 1, 2)));
        assert_eq!(flows[1].key.proto, "udp");
    }

    #[test]
    fn quiet_needs_a_whole_window_of_little_cpu_and_no_traffic() {
        let me = Ipv4Addr::new(10, 64, 0, 7);
        let flows = parse_conntrack(TABLE);
        let t0 = Instant::now();
        let mut watch = Watch::default();
        watch.record("m", Sample::take(t0, 1000, me, &flows));
        watch.record("m", Sample::take(at(t0, 15), 1100, me, &flows));
        assert!(!watch.quiet("m"), "not a whole window yet");
        watch.record("m", Sample::take(at(t0, 30), 1200, me, &flows));
        assert!(watch.quiet("m"), "200 ms of CPU in 30 s, and the flow idle");

        // A keepalive on the long-lived flow is still quiet.
        let mut keepalive = flows.clone();
        keepalive[0].bytes += 66;
        keepalive[0].packets += 1;
        watch.record("m", Sample::take(at(t0, 40), 1210, me, &keepalive));
        assert!(watch.quiet("m"));

        // Bytes moving is traffic.
        let mut busy = keepalive.clone();
        busy[0].bytes += 5000;
        busy[0].packets += 4;
        watch.record("m", Sample::take(at(t0, 50), 1220, me, &busy));
        assert!(!watch.quiet("m"));
        // ...until a window passes without it.
        watch.record("m", Sample::take(at(t0, 81), 1230, me, &busy));
        assert!(watch.quiet("m"));

        // A new flow is traffic; CPU over 2% of a vCPU isn't quiet.
        let mut more = busy.clone();
        more.push(Flow {
            key: FlowKey {
                sport: 40001,
                ..busy[0].key.clone()
            },
            ..busy[0].clone()
        });
        let old = Sample::take(t0, 0, me, &busy);
        assert!(!calm(
            &old,
            &Sample::take(at(t0, 30), 0, me, &more),
            QUIET_CPU
        ));
        assert!(!calm(
            &old,
            &Sample::take(at(t0, 30), 601, me, &busy),
            QUIET_CPU
        ));
        assert!(calm(
            &old,
            &Sample::take(at(t0, 30), 599, me, &busy),
            QUIET_CPU
        ));
        // Another machine's traffic isn't this one's.
        let other = Ipv4Addr::new(10, 200, 0, 3);
        assert!(calm(
            &old,
            &Sample::take(at(t0, 30), 0, me, &more[..1]),
            QUIET_CPU
        ));
        assert_eq!(Sample::take(t0, 0, other, &flows).flows.len(), 1);
    }

    #[test]
    fn a_gap_is_a_hundred_milliseconds_of_nothing() {
        let me = Ipv4Addr::new(10, 64, 0, 7);
        let flows = parse_conntrack(TABLE);
        let t0 = Instant::now();
        let later = t0 + GAP;
        let old = Sample::take(t0, 50, me, &flows);
        assert!(calm(&old, &Sample::take(later, 54, me, &flows), GAP_CPU));
        assert!(!calm(&old, &Sample::take(later, 60, me, &flows), GAP_CPU));
        let mut moved = flows.clone();
        moved[0].bytes += 1500;
        moved[0].packets += 3;
        assert!(!calm(&old, &Sample::take(later, 50, me, &moved), GAP_CPU));
    }
}

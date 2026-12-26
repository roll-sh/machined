//! The control plane `scripts/e2e-moves.sh` runs two machineds against (hosts `a` at
//! 10.99.0.2 and `b` at 10.99.0.3, each in its own network namespace on one Linux host, each
//! with its own lazy volumes over NBD). It measures every row of the targets table in docs/moves.md with
//! real machines, and exits 0 only when every row met its target:
//!
//! | Move                  | Pause p50 | Pause p99 | Connections reset | Processes restarted |
//! | a quiet machine       | in a gap  | in a gap  | 0                 | 0                   |
//! | a busy shared machine | ≤ 1 s     | ≤ 3 s     | 0                 | 0                   |
//! | a busy VM             | ≤ 300 ms  | ≤ 1 s     | 0                 | 0                   |
//!
//! `e2e_moves <listen addr> <image> <with vm: yes|no>`; `E2E_MOVES` busy moves per row (10),
//! `E2E_QUIET_MOVES` quiet ones (3), `E2E_RELEASED_WAKES` released wakes (6; `E2E_RELEASED_ONLY`
//! runs only those). `E2E_CPU=1` runs only the CPU contention row ([`cpu_row`]).
//! `E2E_UPGRADES=<version>=<bundle>,…` runs only machined's updates under running machines
//! ([`upgrades`]), one after the other. `E2E_GROW=1` runs only a disk that grows ([`growing`]).
//!
//! Then a quiet machine is slept, released and woken again `E2E_RELEASED_WAKES` times, by one
//! `prepare {run: true}` each, alternately on the host it was released from (which takes back the
//! copy it kept: `kept`) and on the other (which adopts it from object storage, and its last host
//! is told to `forget` its copy, whose directory must then be gone). Each wake is timed from the
//! prepare sent to the machine's first echo; it must never boot again.
//!
//! A busy machine spins a CPU and streams a counter over one TCP connection the whole time (a
//! line every 50 ms); a quiet one holds an idle TCP connection. The clients here connect from
//! 203.0.113.1, an outside address behind the fleet's gateway (this namespace), to the
//! machines' fleet addresses, routed here as `/32`s to the host that has them. The route
//! switches when the target's `moved_in` record arrives, as the gateways' will. Before each move
//! the target adopts the newest snapshot the holder wrote back (its packs here, over HTTP), so
//! write-back and adoption run end to end too.
//!
//! A reset (the stream or the idle connection closing or failing), a gap in the counter, a
//! stalled stream, a second boot (each machine appends to `$HOME/boots` on boot, read over TCP
//! 9001) or a missed pause target fails the run. The pause is what the source measured
//! (`MoveReport::pause_ms`); the largest gap the stream's client saw is printed beside it.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use base64::Engine;
use machined_proto::*;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Notify, mpsc, oneshot};

const HOSTS: [(&str, Ipv4Addr); 2] = [
    ("a", Ipv4Addr::new(10, 99, 0, 2)),
    ("b", Ipv4Addr::new(10, 99, 0, 3)),
];
/// Where the clients connect from: an outside address, as the gateways' clients are.
const CLIENT: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 1);
const STREAM_PORT: u16 = 9000;
const BOOTS_PORT: u16 = 9001;
const ECHO_PORT: u16 = 9002;
const LOG_PORT: u16 = 9003;
const CHECK_PORT: u16 = 9004;
const DISK_PORT: u16 = 9005;

/// A busy machine: a spinning CPU, its boots on 9001, and a counter streamed on 9000 (one
/// connection, one line every 50 ms).
const BUSY: &str = "echo boot >> \"$HOME/boots\"; \
    (while :; do :; done) & \
    nc -lk -p 9001 -e cat \"$HOME/boots\" & \
    exec nc -lk -p 9000 -e sh -c 'i=0; while :; do i=$((i+1)); echo $i || exit; sleep 0.05; done'";
/// A machine that writes all the time: 24 MiB made, summed, moved in place, synced and summed
/// again, over and over, a line for each in `$HOME/log` (`ok <n>` or `bad <n>`), read on 9003;
/// its boots on 9001 and the counter on 9000.
const WRITER: &str = "echo boot >> \"$HOME/boots\"; \
    (n=0; while :; do n=$((n+1)); f=\"$HOME/f$((n%4))\"; \
      if head -c 25165824 /dev/urandom > \"$HOME/t\" && s=$(sha256sum < \"$HOME/t\") \
        && mv \"$HOME/t\" \"$f\" && sync && [ \"$s\" = \"$(sha256sum < \"$f\")\" ] \
        && echo \"$s\" > \"$f.sum\"; then echo \"ok $n\"; else echo \"bad $n\"; fi \
      >> \"$HOME/log\"; done) & \
    nc -lk -p 9001 -e cat \"$HOME/boots\" & \
    nc -lk -p 9003 -e cat \"$HOME/log\" & \
    nc -lk -p 9005 -e sh -c 'i=0; while :; do i=$((i+1)); echo $i > \"$HOME/beat\" \
      && sync -d \"$HOME/beat\" && echo $i || exit; sleep 0.05; done' & \
    exec nc -lk -p 9000 -e sh -c 'i=0; while :; do i=$((i+1)); echo $i || exit; sleep 0.05; done'";
/// A machine that fills its disk: 44 files of 32 MiB, one about every two seconds, each synced and
/// summed (`ok <n>` or `bad <n>` in `$HOME/log`, read on 9003). On 9004: how many of them don't
/// read back as they were written, then `df` of its home. Its boots on 9001, the counter on 9000.
const GROWER: &str = "echo boot >> \"$HOME/boots\"; \
    (cd \"$HOME\"; n=0; while [ $n -lt 44 ]; do n=$((n+1)); \
      if head -c 33554432 /dev/urandom > \"g$n\" && sync && sha256sum \"g$n\" >> sums; \
        then echo \"ok $n\"; else echo \"bad $n\"; fi >> log; sleep 2; done) & \
    nc -lk -p 9001 -e cat \"$HOME/boots\" & \
    nc -lk -p 9003 -e cat \"$HOME/log\" & \
    nc -lk -p 9004 -e sh -c 'cd \"$HOME\"; sha256sum -c sums 2>/dev/null | grep -vc OK; \
      df -k . | tail -n 1' & \
    exec nc -lk -p 9000 -e sh -c 'i=0; while :; do i=$((i+1)); echo $i || exit; sleep 0.05; done'";
/// A quiet machine: its boots on 9001 and an echo server on 9002; nothing runs between requests.
const QUIET: &str = "echo boot >> \"$HOME/boots\"; \
    nc -lk -p 9001 -e cat \"$HOME/boots\" & \
    exec nc -lk -p 9002 -e cat";

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("disconnect") {
        disconnect(&args[2..]);
        return;
    }
    if let [_, mode, from, to] = &args[..]
        && mode == "forward"
    {
        forward(from, to).await;
        return;
    }
    let [_, listen, image, with_vm] = &args[..] else {
        panic!("usage: e2e_moves <listen addr> <image> <with vm: yes|no>");
    };
    let moves = env_number("E2E_MOVES", 10);
    let quiet_moves = env_number("E2E_QUIET_MOVES", 3);
    let released_wakes = env_number("E2E_RELEASED_WAKES", 6);
    let released_only = std::env::var("E2E_RELEASED_ONLY").is_ok_and(|v| v == "1");
    let cpu_only = std::env::var("E2E_CPU").is_ok_and(|v| v == "1");
    let mut fleet = Fleet::start(listen).await;
    if let Ok(bundles) = std::env::var("E2E_UPGRADES")
        && !bundles.is_empty()
    {
        let failed = match upgrades(&mut fleet, image, &bundles).await {
            Ok(()) => false,
            Err(e) => {
                println!("e2e-moves: FAIL: updates: {e}");
                true
            }
        };
        if failed {
            println!("e2e-moves: control plane: FAIL");
            std::process::exit(1);
        }
        println!("e2e-moves: control plane: PASS");
        return;
    }
    if std::env::var("E2E_GROW").is_ok_and(|v| v == "1") {
        let mut failed = false;
        for (tier, addr) in [(Tier::Shared, 30), (Tier::Vm, 31)] {
            if tier == Tier::Vm && with_vm != "yes" {
                println!("e2e-moves: a growing VM: SKIPPED (no KVM here)");
                continue;
            }
            if let Err(e) = growing(&fleet, image, tier, Ipv4Addr::new(10, 64, 0, addr)).await {
                println!("e2e-moves: FAIL: growing ({tier:?}): {e}");
                failed = true;
            }
        }
        if failed || fleet.leaked() {
            println!("e2e-moves: control plane: FAIL");
            std::process::exit(1);
        }
        println!("e2e-moves: control plane: PASS");
        return;
    }
    if cpu_only {
        let ok = match cpu_row(&fleet, image).await {
            Ok(ok) => ok,
            Err(e) => {
                println!("e2e-moves: FAIL: cpu: {e}");
                false
            }
        };
        if fleet.leaked() {
            println!("e2e-moves: FAIL: a key or a presigned URL came up the link where it mustn't");
            std::process::exit(1);
        }
        if !ok {
            println!("e2e-moves: control plane: FAIL");
            std::process::exit(1);
        }
        println!("e2e-moves: control plane: PASS");
        return;
    }

    let mut rows = Vec::new();
    let mut failed = false;
    match released(&fleet, image, Ipv4Addr::new(10, 64, 0, 12), released_wakes).await {
        Ok(wakes) => {
            println!();
            println!("| Wake | On | Copy | Prepare (one command) | First echo | Objects fetched |");
            println!("|---|---|---|---|---|---|");
            for w in &wakes {
                println!(
                    "| {} | {} | {} | {} ms | {} ms | {} |",
                    w.n,
                    w.on,
                    if w.kept { "kept" } else { "adopted" },
                    w.prepare_ms,
                    w.answer_ms,
                    w.objects
                );
            }
            for kept in [true, false] {
                let mut ms: Vec<u64> = wakes
                    .iter()
                    .filter(|w| w.kept == kept)
                    .map(|w| w.answer_ms)
                    .collect();
                ms.sort_unstable();
                println!(
                    "e2e-moves: released wakes {}: first echo {ms:?} ms",
                    if kept {
                        "kept (same host)"
                    } else {
                        "adopted (other host)"
                    }
                );
            }
        }
        Err(e) => {
            println!("e2e-moves: FAIL: released wakes: {e}");
            failed = true;
        }
    }
    if released_only {
        if fleet.leaked() {
            println!("e2e-moves: FAIL: a key or a presigned URL came up the link where it mustn't");
            failed = true;
        }
        if failed {
            println!("e2e-moves: control plane: FAIL");
            std::process::exit(1);
        }
        println!("e2e-moves: control plane: PASS");
        return;
    }
    let runs: [(&str, Tier, &str, Ipv4Addr, usize); 3] = [
        (
            "a quiet machine",
            Tier::Shared,
            QUIET,
            Ipv4Addr::new(10, 64, 0, 10),
            quiet_moves,
        ),
        (
            "a busy shared machine",
            Tier::Shared,
            BUSY,
            Ipv4Addr::new(10, 64, 0, 9),
            moves,
        ),
        (
            "a busy VM",
            Tier::Vm,
            BUSY,
            Ipv4Addr::new(10, 64, 0, 11),
            moves,
        ),
    ];
    for (name, tier, command, addr, count) in runs {
        if tier == Tier::Vm && with_vm != "yes" {
            println!("e2e-moves: {name}: SKIPPED (no KVM here)");
            rows.push(Row::skipped(name));
            continue;
        }
        let row = match measure(&fleet, name, tier, command, image, addr, count).await {
            Ok(row) => row,
            Err(e) => {
                println!("e2e-moves: FAIL: {name}: {e}");
                Row::failed(name, &e)
            }
        };
        failed |= !row.passed();
        rows.push(row);
    }

    println!();
    println!(
        "| Move | Moves | Pause p50 | Pause p99 | Client's longest gap | In a gap | Resets | Restarts | Target | Result |"
    );
    println!("|---|---|---|---|---|---|---|---|---|---|");
    for row in &rows {
        println!("{row}");
    }
    if fleet.leaked() {
        println!("e2e-moves: FAIL: a key or a presigned URL came up the link where it mustn't");
        failed = true;
    }
    if failed {
        println!("e2e-moves: control plane: FAIL");
        std::process::exit(1);
    }
    println!("e2e-moves: control plane: PASS");
}

fn env_number(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// One row of the targets table, as measured.
struct Row {
    name: &'static str,
    pauses: Vec<u64>,
    client_gaps: Vec<u64>,
    in_gap: usize,
    resets: usize,
    restarts: usize,
    target: Target,
    error: Option<String>,
    skipped: bool,
}

#[derive(Clone, Copy)]
enum Target {
    /// Every cut-over in a quiet gap.
    InGap,
    /// p50 and p99 of the pause, in ms.
    Pause { p50: u64, p99: u64 },
}

impl Row {
    fn new(name: &'static str, target: Target) -> Row {
        Row {
            name,
            pauses: Vec::new(),
            client_gaps: Vec::new(),
            in_gap: 0,
            resets: 0,
            restarts: 0,
            target,
            error: None,
            skipped: false,
        }
    }

    fn skipped(name: &'static str) -> Row {
        Row {
            skipped: true,
            ..Row::new(name, Target::InGap)
        }
    }

    fn failed(name: &'static str, error: &str) -> Row {
        Row {
            error: Some(error.into()),
            ..Row::new(name, Target::InGap)
        }
    }

    /// Nearest rank: the smallest sample with at least `p`% of them at or below it.
    fn percentile(samples: &[u64], p: usize) -> Option<u64> {
        let mut sorted = samples.to_vec();
        sorted.sort_unstable();
        let rank = (sorted.len() * p).div_ceil(100).max(1);
        sorted.get(rank - 1).copied()
    }

    fn passed(&self) -> bool {
        if self.skipped {
            return true;
        }
        if self.error.is_some() || self.pauses.is_empty() || self.resets > 0 || self.restarts > 0 {
            return false;
        }
        match self.target {
            Target::InGap => self.in_gap == self.pauses.len(),
            // The client's longest gap is the pause it saw: it's held to the p99 too.
            Target::Pause { p50, p99 } => {
                Row::percentile(&self.pauses, 50).is_some_and(|v| v <= p50)
                    && Row::percentile(&self.pauses, 99).is_some_and(|v| v <= p99)
                    && self.client_gaps.iter().all(|g| *g <= p99)
            }
        }
    }
}

impl std::fmt::Display for Row {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.skipped {
            return write!(f, "| {} | 0 | | | | | | | | SKIPPED |", self.name);
        }
        let ms = |v: Option<u64>| v.map_or("-".into(), |v| format!("{v} ms"));
        let target = match self.target {
            Target::InGap => "every pause in a gap".to_string(),
            Target::Pause { p50, p99 } => format!("p50 ≤ {p50} ms, p99 ≤ {p99} ms"),
        };
        let result = match &self.error {
            Some(e) => format!("FAIL ({e})"),
            None if self.passed() => "PASS".into(),
            None => "FAIL".into(),
        };
        write!(
            f,
            "| {} | {} | {} | {} | {} | {}/{} | {} | {} | {} | {} |",
            self.name,
            self.pauses.len(),
            ms(Row::percentile(&self.pauses, 50)),
            ms(Row::percentile(&self.pauses, 99)),
            ms(self.client_gaps.iter().copied().max()),
            self.in_gap,
            self.pauses.len(),
            self.resets,
            self.restarts,
            target,
            result
        )
    }
}

/// Creates a machine on `a`, moves it back and forth `count` times, and measures each move.
async fn measure(
    fleet: &Fleet,
    name: &'static str,
    tier: Tier,
    command: &str,
    image: &str,
    addr: Ipv4Addr,
    count: usize,
) -> Result<Row, String> {
    let quiet = command == QUIET;
    let target = match (quiet, tier) {
        (true, _) => Target::InGap,
        (false, Tier::Shared) => Target::Pause {
            p50: 1000,
            p99: 3000,
        },
        (false, Tier::Vm) => Target::Pause {
            p50: 300,
            p99: 1000,
        },
    };
    let mut row = Row::new(name, target);
    let id = format!("m_e2emoves{}", addr.octets()[3]);
    println!("e2e-moves: == {name} ({id} at {addr})");
    let mut machine = fleet.create(&id, tier, command, image, addr).await?;

    let stream = if quiet {
        None
    } else {
        Some(Stream::open(addr).await?)
    };
    let mut echo = if quiet {
        Some(Echo::open(addr).await?)
    } else {
        None
    };
    if boots(addr).await? != 1 {
        return Err("the machine booted more than once before any move".into());
    }

    for n in 0..count {
        if quiet {
            fleet.wait_quiet(&machine, Duration::from_secs(120)).await;
        }
        if let Some(stream) = &stream {
            stream.mark();
        }
        let deadline = if quiet { 90 } else { 10 };
        let report = fleet.move_once(&mut machine, deadline).await?;
        println!(
            "e2e-moves: {name} move {}: to {} pause {} ms (in a gap: {}, base {:?}, {} catch-up rounds, {} B in the pause, {} ms in all)",
            n + 1,
            HOSTS[machine.holder].0,
            report.pause_ms,
            report.in_gap,
            report.base,
            report.catch_up_rounds,
            report.pause_bytes,
            report.total_ms
        );
        row.pauses.push(report.pause_ms);
        row.in_gap += usize::from(report.in_gap);

        if let Some(stream) = &stream {
            match stream.after_move().await {
                Ok(gap) => {
                    let gap = gap.as_millis() as u64;
                    row.client_gaps.push(gap);
                    println!(
                        "e2e-moves: move {}: the client's longest gap {gap} ms",
                        n + 1
                    );
                    if let Target::Pause { p99, .. } = row.target
                        && gap > p99
                    {
                        diagnose(addr, STREAM_PORT).await;
                        break;
                    }
                }
                Err(e) => {
                    row.resets += 1;
                    println!("e2e-moves: move {}: the stream: {e}", n + 1);
                    diagnose(addr, STREAM_PORT).await;
                    break;
                }
            }
        }
        if let Some(echo) = &mut echo
            && let Err(e) = echo.check(n).await
        {
            row.resets += 1;
            println!("e2e-moves: move {}: the idle connection: {e}", n + 1);
            diagnose(addr, ECHO_PORT).await;
            break;
        }
        // Its home holds one line per boot: more is a restart, none is lost writes.
        let booted = boots(addr).await?;
        if booted != 1 {
            row.restarts += booted.saturating_sub(1);
            if booted == 0 {
                row.error = Some(format!(
                    "move {}: its home lost what it wrote at boot",
                    n + 1
                ));
            }
            println!(
                "e2e-moves: move {}: the machine booted {booted} times",
                n + 1
            );
            break;
        }
    }
    fleet.delete(&machine).await?;
    Ok(row)
}

/// One core's work, forever (boots on 9001).
const SPIN1: &str = "echo boot >> \"$HOME/boots\"; (while :; do :; done) & \
    exec nc -lk -p 9001 -e cat \"$HOME/boots\"";
/// Two cores' work, forever (boots on 9001).
const SPIN2: &str = "echo boot >> \"$HOME/boots\"; (while :; do :; done) & \
    (while :; do :; done) & exec nc -lk -p 9001 -e cat \"$HOME/boots\"";

/// The next usage report from `host` after the first `seen` of them, and how many there are now.
async fn next_report(fleet: &Fleet, host: usize, seen: usize) -> (usize, Instant, Usage) {
    loop {
        let notified = fleet.shared.changed.notified();
        if let Some((at, usage)) = fleet
            .shared
            .usage
            .lock()
            .unwrap()
            .iter()
            .filter(|(h, _, _)| *h == host)
            .nth(seen)
            .map(|(_, at, u)| (*at, u.clone()))
        {
            return (seen + 1, at, usage);
        }
        let _ = tokio::time::timeout(Duration::from_secs(5), notified).await;
    }
}

/// CPU contention, end to end: host a's machines may use 2 CPUs (the script caps their parent
/// cgroup, which machined reads as the host's cores). A 1-vCPU machine spins one core; then two
/// 2-vCPU neighbours start spinning two each, so it gets well under the core it bought and waits
/// for a CPU most of the time. machined must say it's `starved` once that lasted
/// `--starve-after-secs`, and the host hot. This control plane stands in for the machines repo's
/// CPU mover with its rule (`machines::cpu`): a host busy at or over 80 % for 30 s, or a starved
/// machine on a host over 65 %, is projected at the larger of what it ran and what its machines
/// want (each one's cores over the share of the time it got to run, at most its vCPUs), and its
/// machines with the most demand are live-moved away (up to two at once, a 5 s gap wait) until
/// it's projected under 70 %; it's judged only on reports wholly after the last moves, and keeps
/// on while it's over 70 %. The crowded machine itself stays, to be measured. Measured: load
/// start → `starved` reported → the moves → the first report in which the machine no longer
/// waits (under 20 %). The machine must never restart.
async fn cpu_row(fleet: &Fleet, image: &str) -> Result<bool, String> {
    println!("e2e-moves: == cpu contention");
    let victim = fleet
        .create_sized(
            "m_e2ecpu20",
            Tier::Shared,
            1,
            SPIN1,
            image,
            Ipv4Addr::new(10, 64, 0, 20),
        )
        .await?;
    let mut seen = fleet
        .shared
        .usage
        .lock()
        .unwrap()
        .iter()
        .filter(|(h, _, _)| *h == 0)
        .count();
    // Alone, it has its core: two full reports.
    let mut alone = None;
    for _ in 0..3 {
        let (n, _, usage) = next_report(fleet, 0, seen).await;
        seen = n;
        alone = usage.machines.iter().find(|m| m.id == victim.id).cloned();
        let host = usage.host.cpu.unwrap_or_default();
        println!(
            "e2e-moves: cpu: alone: host {:.0} % busy of {:.1} cores; machine {:?}",
            host.busy * 100.0,
            host.cores,
            alone.as_ref().map(|m| (m.cpu_ms, m.cpu))
        );
    }
    let alone = alone.ok_or("the machine isn't in host a's reports")?;
    if alone.cpu.is_some_and(|c| c.starved) {
        return Err("the machine was starved alone".into());
    }

    let load = Instant::now();
    let mut neighbours = Vec::new();
    for (id, last) in [("m_e2ecpu21", 21), ("m_e2ecpu22", 22)] {
        neighbours.push(
            fleet
                .create_sized(
                    id,
                    Tier::Shared,
                    2,
                    SPIN2,
                    image,
                    Ipv4Addr::new(10, 64, 0, last),
                )
                .await?,
        );
    }
    println!(
        "e2e-moves: cpu: load started (two 2-vCPU neighbours spinning), {} ms to create them",
        load.elapsed().as_millis()
    );

    let secs = |t: Instant| t.duration_since(load).as_secs_f64();
    let mut window: Vec<(Instant, f64)> = Vec::new();
    let mut detected: Option<Instant> = None;
    let mut moves: Vec<(String, Instant, Instant, MoveReport)> = Vec::new();
    let mut relieved: Option<(Instant, f64, CpuHealth)> = None;
    let mut contended: Option<(f64, CpuHealth)> = None;
    let mut last_done: Option<Instant> = None;
    let until = load + Duration::from_secs(300);
    while Instant::now() < until {
        let (n, at, usage) = next_report(fleet, 0, seen).await;
        seen = n;
        let host = usage.host.cpu.unwrap_or_default();
        let interval = Duration::from_millis(host.interval_ms.max(1));
        let Some(me) = usage.machines.iter().find(|m| m.id == victim.id) else {
            return Err("the machine left host a's reports".into());
        };
        let health = me.cpu.unwrap_or_default();
        let cores = me.cpu_ms as f64 / host.interval_ms.max(1) as f64;
        let others: Vec<String> = usage
            .machines
            .iter()
            .filter(|m| m.id != victim.id)
            .map(|m| {
                format!(
                    "{} {:.2}",
                    m.id,
                    m.cpu_ms as f64 / host.interval_ms.max(1) as f64
                )
            })
            .collect();
        println!(
            "e2e-moves: cpu: +{:.1} s: host {:.0} % busy, wait {:.0} %, {} runnable; machine {cores:.2} cores, wait {:.0} %, throttled {:.0} %, starved {}; others [{}]",
            secs(at),
            host.busy * 100.0,
            host.wait * 100.0,
            host.runnable,
            health.wait * 100.0,
            health.throttled * 100.0,
            health.starved,
            others.join(", ")
        );
        // A report covers the interval before it: only one wholly after the last move counts.
        let fresh = last_done.is_none_or(|d| at.checked_sub(interval).is_some_and(|s| s >= d));
        if !fresh {
            continue;
        }
        if health.starved && detected.is_none() {
            detected = Some(at);
            contended = Some((cores, health));
        }
        if !moves.is_empty() && health.wait < STARVED_WAIT {
            relieved = Some((at, cores, health));
            break;
        }
        window.push((at, host.busy));
        let latest = at;
        window.retain(|(t, _)| latest.duration_since(*t) < Duration::from_secs(30));
        let spans = window
            .first()
            .is_some_and(|(t, _)| latest.duration_since(*t) + interval >= Duration::from_secs(28));
        let hot = (spans && window.iter().all(|(_, b)| *b >= 0.80))
            || (health.starved && host.busy >= 0.65);
        let mean = window.iter().map(|(_, b)| b).sum::<f64>() / window.len().max(1) as f64;
        let relieving = !moves.is_empty() && mean > 0.70;
        if !(hot || relieving) {
            continue;
        }
        // Demand: what each machine would use if it had the CPUs.
        let vcpus = |id: &str| if id == victim.id { 1.0 } else { 2.0 };
        let mut wants: Vec<(String, f64)> = usage
            .machines
            .iter()
            .map(|m| {
                let used = m.cpu_ms as f64 / host.interval_ms.max(1) as f64;
                let wait = m.cpu.map_or(0.0, |c| c.wait).clamp(0.0, 0.75);
                (
                    m.id.clone(),
                    (used / (1.0 - wait)).min(vcpus(&m.id)).max(used),
                )
            })
            .collect();
        let wanted: f64 = wants.iter().map(|(_, d)| d).sum();
        let projected = (host.busy * host.cores).max(wanted);
        let mut needed = projected - 0.70 * host.cores;
        if needed <= 0.0 {
            continue;
        }
        wants.retain(|(id, _)| *id != victim.id);
        wants.sort_by(|a, b| b.1.total_cmp(&a.1));
        let mut chosen = Vec::new();
        for (id, d) in wants {
            if needed <= 0.0 || chosen.len() == 2 {
                break;
            }
            if let Some(i) = neighbours.iter().position(|n| n.id == id) {
                needed -= d;
                chosen.push(neighbours.remove(i));
            }
        }
        if chosen.is_empty() {
            continue;
        }
        let started = Instant::now();
        println!(
            "e2e-moves: cpu: +{:.1} s: host a is {} (projected {projected:.2} cores, wanted {wanted:.2}); moving {:?} to b",
            secs(started),
            if hot { "hot" } else { "still over 70 %" },
            chosen.iter().map(|m| m.id.as_str()).collect::<Vec<_>>()
        );
        let reports = match &mut chosen[..] {
            [one] => vec![fleet.move_once(one, 5).await?],
            [one, two] => {
                let (r1, r2) = tokio::join!(fleet.move_once(one, 5), fleet.move_once(two, 5));
                vec![r1?, r2?]
            }
            _ => unreachable!(),
        };
        let done = Instant::now();
        for (m, report) in chosen.iter().zip(reports) {
            println!(
                "e2e-moves: cpu: +{:.1} s: {} moved in {} ms (pause {} ms)",
                secs(done),
                m.id,
                report.total_ms,
                report.pause_ms
            );
            moves.push((m.id.clone(), started, done, report));
        }
        last_done = Some(done);
        window.clear();
        neighbours.extend(chosen);
    }

    let booted = boots(victim.addr).await?;
    let mut ok = true;
    println!();
    println!(
        "| Load → starved | → first move | → relief | Moves | Machine's cores contended → relieved | Its wait contended → relieved | Restarts |"
    );
    println!("|---|---|---|---|---|---|---|");
    let fmt = |t: Option<Instant>| t.map_or("never".to_string(), |t| format!("{:.1} s", secs(t)));
    println!(
        "| {} | {} | {} | {} | {} → {} | {} → {} | {} |",
        fmt(detected),
        fmt(moves.first().map(|m| m.1)),
        fmt(relieved.map(|r| r.0)),
        moves.len(),
        contended.map_or("?".into(), |c| format!("{:.2}", c.0)),
        relieved.map_or("?".into(), |r| format!("{:.2}", r.1)),
        contended.map_or("?".into(), |c| format!("{:.0} %", c.1.wait * 100.0)),
        relieved.map_or("?".into(), |r| format!("{:.0} %", r.2.wait * 100.0)),
        booted.saturating_sub(1)
    );
    if let (Some(d), Some((r, _, _))) = (detected, relieved) {
        println!(
            "e2e-moves: cpu: starved → relieved {:.1} s; load → relieved {:.1} s",
            r.duration_since(d).as_secs_f64(),
            secs(r)
        );
    }
    if detected.is_none() {
        println!("e2e-moves: FAIL: cpu: the machine was never reported starved");
        ok = false;
    }
    match relieved {
        None => {
            println!("e2e-moves: FAIL: cpu: the machine was never relieved");
            ok = false;
        }
        Some((_, cores, health)) => {
            if cores < 0.8 {
                println!("e2e-moves: FAIL: cpu: relieved, it has {cores:.2} of the core it bought");
                ok = false;
            }
            if health.starved {
                println!("e2e-moves: FAIL: cpu: relieved, but still marked starved");
                ok = false;
            }
        }
    }
    if booted != 1 {
        println!("e2e-moves: FAIL: cpu: the machine booted {booted} times");
        ok = false;
    }
    for n in &neighbours {
        fleet.delete(n).await?;
    }
    fleet.delete(&victim).await?;
    Ok(ok)
}

/// `$E2E_DIAG`, when set: what the script wants to see at a reset or a stall, before anything is
/// cleaned up, with the machine's address and port in `DIAG_ADDR` and `DIAG_PORT`.
async fn diagnose(addr: Ipv4Addr, port: u16) {
    if let Ok(cmd) = std::env::var("E2E_DIAG") {
        let _ = tokio::process::Command::new("bash")
            .args(["-c", &cmd])
            .env("DIAG_ADDR", addr.to_string())
            .env("DIAG_PORT", port.to_string())
            .status()
            .await;
    }
}

/// Sends host a's machined a signal in the middle of whatever it does.
fn signal_host_a(signal: i32) -> Result<(), String> {
    for entry in std::fs::read_dir("/proc")
        .map_err(|e| e.to_string())?
        .flatten()
    {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        let runs = std::fs::read_link(entry.path().join("exe"))
            .is_ok_and(|exe| exe == std::path::Path::new("/usr/local/bin/machined-a"))
            && std::fs::read(entry.path().join("cmdline"))
                .is_ok_and(|args| args.split(|b| *b == 0).nth(1) == Some(b"run"));
        if runs {
            // SAFETY: a signal to the machined this test started.
            unsafe { libc::kill(pid, signal) };
            return Ok(());
        }
    }
    Err("host a's machined isn't running".into())
}

/// machined replaced under `E2E_UPGRADE_MACHINES` (1) machines that write all the time, by the
/// update the control plane really sends, or ended by force (`crash`): each keeps its process and its open connection, reads
/// back what it wrote before, during and after, and is written back by the new machined.
async fn upgrades(fleet: &mut Fleet, image: &str, bundles: &str) -> Result<(), String> {
    let count = env_number("E2E_UPGRADE_MACHINES", 1);
    let mut machines = Vec::new();
    for i in 0..count {
        let addr = Ipv4Addr::new(10, 64, 0, 20 + i as u8);
        let id = format!("m_e2eupgrade{i}");
        let machine = fleet.create(&id, Tier::Shared, WRITER, image, addr).await?;
        let stream = Stream::open(addr).await?;
        // Every step of this one waits for the machine's disk.
        let disk = Stream::on(addr, DISK_PORT, 1).await?;
        machines.push((machine, stream, disk));
    }
    // How long a program's write to disk may wait through an update.
    let stall = Duration::from_secs(env_number("E2E_UPGRADE_STALL", 6) as u64);
    for (machine, ..) in &machines {
        writes(machine.addr, 5).await?;
        fleet.newest(machine).await?;
    }
    // From here the script may slow the host's drives down (`E2E_UPGRADE_BUSY`).
    std::fs::write("/tmp/e2e-machines-up", "").map_err(|e| e.to_string())?;
    // What these gaps are with no update at all, to read the others by.
    for (_, stream, disk) in &machines {
        stream.mark();
        disk.mark();
    }
    tokio::time::sleep(Duration::from_secs(30)).await;
    for (machine, stream, disk) in &machines {
        println!(
            "e2e-moves: no update, 30 s: {}: longest gap in its stream {} ms, longest wait for its \
             disk {} ms",
            machine.id,
            stream
                .flowing(1, Duration::from_secs(60))
                .await?
                .as_millis(),
            disk.flowing(1, Duration::from_secs(60)).await?.as_millis()
        );
    }
    // How a build does on these drives with nothing else going on: the one that's there, then the
    // first update.
    let watch = env_number("E2E_UPGRADE_WATCH", 0);
    watched(&machines, fleet, watch).await?;
    for (n, bundle) in bundles.split(',').enumerate() {
        if watch > 0 && n > 0 {
            watched(&machines, fleet, watch).await?;
            return Ok(());
        }
        let before = fleet.hosts[0].facts.machined_version.clone();
        let crash = bundle == "crash";
        let (version, path) = match bundle.split_once('=') {
            Some(named) => named,
            None if crash => (before.as_str(), ""),
            None => return Err("E2E_UPGRADES: version=path, or crash".into()),
        };
        let key = format!("bundle-{n}");
        let mut sha256 = String::new();
        if !crash {
            let body = std::fs::read(path).map_err(|e| format!("{path}: {e}"))?;
            sha256 = hex::encode(Sha256::digest(&body));
            fleet
                .shared
                .objects
                .lock()
                .unwrap()
                .insert(key.clone(), &body)
                .map_err(|e| format!("keeping {key}: {e}"))?;
        }
        for (_, stream, disk) in &machines {
            stream.mark();
            disk.mark();
        }
        // The update from a build that still exits: every machine sleeps through it.
        let asleep = n == 0 && std::env::var("E2E_UPGRADE_ASLEEP").is_ok_and(|v| v == "1");
        let paused = Instant::now();
        if asleep {
            for (machine, ..) in &machines {
                let slept = fleet.hosts[0]
                    .command(CommandKind::Sleep {
                        machine: machine.id.clone(),
                    })
                    .await?
                    .ok_or("sleep: no record")?;
                fleet.resting(machine, slept.seq, 0).await?;
            }
        }
        let sent = Instant::now();
        if crash {
            signal_host_a(libc::SIGKILL)?;
        } else {
            fleet.hosts[0].send(&ServerMessage::Update(Update {
                id: format!("u_{n}"),
                url: Secret(format!("{}/o/{key}", fleet.shared.base_url)),
                sha256,
                version: version.into(),
            }));
        }
        fleet.relink(0).await?;
        let linked = sent.elapsed();
        let now = fleet.hosts[0].facts.machined_version.clone();
        let broken = std::env::var("E2E_UPGRADE_BROKEN").is_ok_and(|v| v == "1");
        let what = match crash {
            true => format!("crash of {before}"),
            false => format!("update {before} -> {version}"),
        };
        if now != if broken { &before } else { version } {
            return Err(format!("host a came back as {now}, not {version}"));
        }
        // All at once, as the control plane does when a host is back.
        for (machine, ..) in &mut machines {
            machine.since = Instant::now();
            fleet.send_keys(0, key_of(machine));
        }
        for (machine, stream, disk) in &mut machines {
            let gap = if asleep {
                let woke = fleet.hosts[0]
                    .command(CommandKind::Wake {
                        machine: machine.id.clone(),
                    })
                    .await?
                    .ok_or("wake: no record")?;
                if woke.state != MachineState::Running {
                    return Err(format!("{} woke {:?}", machine.id, woke.state));
                }
                *stream = Stream::open(machine.addr).await?;
                *disk = Stream::on(machine.addr, DISK_PORT, 1).await?;
                paused.elapsed()
            } else {
                stream.after_move().await?
            };
            let waited = disk.flowing(10, Duration::from_secs(1_000)).await?;
            let wrote = writes(machine.addr, 0).await?;
            // It goes on writing (and reading back) on the new machined, which writes it back.
            let after = writes(machine.addr, wrote + 5).await?;
            let kept = fleet.newest(machine).await?;
            if boots(machine.addr).await? != 1 {
                return Err(format!("{} booted again", machine.id));
            }
            println!(
                "e2e-moves: {what}: {}: {wrote} files checked when it was \
                 back, {after} after, longest gap in its stream {} ms, longest wait for its disk \
                 {} ms, written back at {}",
                machine.id,
                gap.as_millis(),
                waited.as_millis(),
                kept.seq
            );
            // What a crash takes with it, the kernel asks for again 5 s later (`RESEND_SECS`), and
            // a build that doesn't start has 30 s to (`takeover::STARTS`).
            let longer = match (crash, broken) {
                (true, _) => 5,
                (_, true) => 30,
                _ => 0,
            };
            if waited > stall + Duration::from_secs(longer) {
                return Err(format!(
                    "{}: its disk stood still for {waited:?}",
                    machine.id
                ));
            }
        }
        println!("e2e-moves: {what}: back in {} ms", linked.as_millis());
        if broken {
            break;
        }
    }
    // Answers that take several of the kernel's looks at them (`RESEND_SECS`) are waited for: the
    // disks keep their connection (the script reads the kernel's log).
    for (_, _, disk) in &machines {
        disk.mark();
    }
    let slow = Duration::from_secs(17);
    signal_host_a(libc::SIGSTOP)?;
    tokio::time::sleep(slow).await;
    signal_host_a(libc::SIGCONT)?;
    for (machine, _, disk) in &machines {
        let waited = disk.flowing(10, Duration::from_secs(60)).await?;
        let wrote = writes(machine.addr, 0).await?;
        writes(machine.addr, wrote + 5).await?;
        println!(
            "e2e-moves: slow answers: {}: longest wait for its disk {} ms",
            machine.id,
            waited.as_millis()
        );
        if waited > slow + stall {
            return Err(format!("{}: its disk lost a slow answer", machine.id));
        }
    }
    for (machine, ..) in &machines {
        fleet.delete(machine).await?;
    }
    Ok(())
}

/// `minutes` of the writing machines as they are, a line for each machine and minute.
async fn watched(
    machines: &[(Placed, Stream, Stream)],
    fleet: &Fleet,
    minutes: usize,
) -> Result<(), String> {
    let version = fleet.hosts[0].facts.machined_version.clone();
    let mut all = Vec::new();
    let mut files = 0;
    for minute in 1..=minutes {
        let mut before = Vec::new();
        for (machine, _, disk) in machines {
            disk.mark();
            before.push((writes(machine.addr, 0).await?, disk.0.lock().unwrap().lines));
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
        for ((machine, _, disk), (wrote, beats)) in machines.iter().zip(before) {
            let wrote = writes(machine.addr, 0).await? - wrote;
            let s = disk.0.lock().unwrap();
            let mut gaps = s.long_gaps.clone();
            gaps.push(s.last_at.elapsed());
            gaps.sort();
            println!(
                "e2e-moves: watch: {version} minute {minute}: {}: {wrote} files, {} beats, waits {:.1?}",
                machine.id,
                s.lines - beats,
                gaps
            );
            files += wrote;
            all.extend(gaps);
        }
    }
    if minutes > 0 {
        all.sort();
        let at = |q: usize| all[(all.len() - 1) * q / 100];
        println!(
            "e2e-moves: watch: {version}: {files} files in {minutes} min; waits of 1 s and more: {}, \
             half under {:.1?}, 90 % under {:.1?}, longest {:.1?}",
            all.len(),
            at(50),
            at(90),
            at(100)
        );
    }
    Ok(())
}

/// A machine writes 1.4 GB to a disk of 1 GB. This control plane gives it one more whenever a
/// report says it runs low, as the real one does, and nothing it writes may fail, nor its stream
/// stop. Then it's moved, and its files must read back on the other host, on a disk as large.
async fn growing(fleet: &Fleet, image: &str, tier: Tier, addr: Ipv4Addr) -> Result<(), String> {
    let id = format!("m_e2egrow{}", addr.octets()[3]);
    let mut machine = fleet.create(&id, tier, GROWER, image, addr).await?;
    let stream = Stream::open(addr).await?;
    stream.mark();
    // Host a's own reports: `next_report` counts only those.
    let mut seen = {
        let usage = fleet.shared.usage.lock().unwrap();
        usage.iter().filter(|(h, _, _)| *h == 0).count()
    };
    let until = Instant::now() + Duration::from_secs(400);
    let mut wrote = 0;
    while wrote < 44 {
        if Instant::now() > until {
            return Err(format!("only {wrote} files in 400 s"));
        }
        let (now, _, usage) = next_report(fleet, 0, seen).await;
        seen = now;
        let of = usage.machines.iter().find(|m| m.id == id);
        if let Some(used) = of.and_then(|m| m.disk_used_bytes)
            && disk_runs_low(used, machine.disk_gb)
        {
            let asked = Instant::now();
            let record = fleet.hosts[0]
                .command(CommandKind::Resize {
                    machine: id.clone(),
                    memory_mb: 256,
                    disk_gb: Some(machine.disk_gb + 1),
                })
                .await?
                .ok_or("resize: no record")?;
            machine.disk_gb += 1;
            if record.size.disk_gb != machine.disk_gb {
                return Err(format!("its record says {} GB", record.size.disk_gb));
            }
            println!(
                "e2e-moves: {tier:?}: {} MB used: {} GB in {} ms",
                used >> 20,
                machine.disk_gb,
                asked.elapsed().as_millis()
            );
        }
        // Reading its log checks every file so far was written.
        wrote = writes(addr, 0).await?;
    }
    if machine.disk_gb < 2 {
        return Err("it never ran low".into());
    }
    let gap = stream.after_move().await?;
    let there = |disk_gb: u32| async move {
        let mut conn = connect(addr, CHECK_PORT).await?;
        let mut out = String::new();
        let read = conn.read_to_string(&mut out);
        match tokio::time::timeout(Duration::from_secs(120), read).await {
            Ok(Ok(_)) => {}
            other => return Err(format!("checking its files: {other:?}")),
        }
        let kb = out
            .lines()
            .nth(1)
            .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok());
        // ext4 keeps a little for itself.
        let size = kb.unwrap_or(0) as f64 / f64::from(disk_gb << 20);
        if out.lines().next() != Some("0") || !(0.9..=1.0).contains(&size) {
            return Err(format!("on {disk_gb} GB it says {out:?}"));
        }
        Ok(())
    };
    there(machine.disk_gb).await?;
    stream.mark();
    let report = fleet.move_once(&mut machine, 60).await?;
    stream.after_move().await?;
    there(machine.disk_gb).await?;
    if boots(addr).await? != 1 {
        return Err("it booted again".into());
    }
    println!(
        "e2e-moves: growing ({tier:?}): {wrote} files written and read back, on {} GB; longest gap \
         in its stream while it grew {} ms; moved in {} ms",
        machine.disk_gb,
        gap.as_millis(),
        report.pause_ms
    );
    fleet.delete(&machine).await
}

fn key_of(machine: &Placed) -> MachineKey {
    key(&machine.id, machine.generation)
}

/// Waits until a [`WRITER`] checked at least `at_least` files, and answers how many it did: every
/// one in turn, none bad.
async fn writes(addr: Ipv4Addr, at_least: usize) -> Result<usize, String> {
    let until = Instant::now() + Duration::from_secs(180);
    loop {
        let read = async {
            let mut conn = connect(addr, LOG_PORT).await?;
            let mut out = String::new();
            conn.read_to_string(&mut out)
                .await
                .map_err(|e| e.to_string())?;
            Ok::<_, String>(out)
        };
        let log = tokio::time::timeout(Duration::from_secs(60), read)
            .await
            .map_err(|_| "reading the writer's log timed out".to_string())??;
        let lines: Vec<&str> = log.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            if *line != format!("ok {}", i + 1) {
                return Err(format!("its file {} came back {line:?}", i + 1));
            }
        }
        if lines.len() >= at_least {
            return Ok(lines.len());
        }
        if Instant::now() > until {
            return Err(format!(
                "only {} files in 180 s, not {at_least}",
                lines.len()
            ));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

struct ReleasedWake {
    n: usize,
    on: &'static str,
    kept: bool,
    prepare_ms: u64,
    answer_ms: u64,
    objects: u32,
}

/// A quiet machine slept, released and woken `count` times, alternately on the host it was
/// released from and on the other, each by one `prepare {run: true}`.
async fn released(
    fleet: &Fleet,
    image: &str,
    addr: Ipv4Addr,
    count: usize,
) -> Result<Vec<ReleasedWake>, String> {
    let id = format!("m_e2emoves{}", addr.octets()[3]);
    println!("e2e-moves: == released wakes ({id} at {addr})");
    // `E2E_RELEASED_RUN=0`: the prepare, then a wake, as before `run`.
    let one_command = std::env::var("E2E_RELEASED_RUN").map_or(true, |v| v != "0");
    let mut machine = fleet.create(&id, Tier::Shared, QUIET, image, addr).await?;
    Echo::open(addr).await?;
    let mut wakes = vec![];
    for n in 0..count {
        let from = machine.holder;
        let slept = fleet.hosts[from]
            .command(CommandKind::Sleep {
                machine: id.clone(),
            })
            .await?
            .ok_or("sleep: no record")?;
        // A release refused for bytes written since (a fresh ext4 initialises its inode tables
        // in the background) waits for the next resting snapshot, as the control plane does.
        let mut after = 0;
        let mut tries = 0;
        let at = loop {
            tries += 1;
            let at = fleet.resting(&machine, slept.seq, after).await?;
            match fleet.hosts[from]
                .command(CommandKind::Release {
                    machine: id.clone(),
                    seq: at.seq,
                })
                .await
            {
                Ok(_) => break at,
                Err(e) if e.contains("InvalidState") && tries < 5 => {
                    println!("e2e-moves: release refused ({e}); waiting for the next snapshot");
                    after = at.seq;
                }
                Err(e) => return Err(e),
            }
        };
        // Every other wake goes back where it rested, so each host keeps a copy in turn.
        let to = if n % 2 == 0 { from } else { 1 - from };
        fleet.send_keys(to, key(&id, machine.generation));
        route(addr, HOSTS[to].1).await?;
        let t0 = Instant::now();
        let reply = fleet.hosts[to]
            .command_reply(CommandKind::Prepare {
                spec: Box::new(machine.spec(machine.generation)),
                from: Some(at.clone()),
                incoming_move: None,
                arrive: Arrival::Sleeping,
                run: one_command,
            })
            .await?;
        if !one_command {
            fleet.hosts[to]
                .command(CommandKind::Wake {
                    machine: id.clone(),
                })
                .await?;
        }
        let prepare_ms = t0.elapsed().as_millis() as u64;
        let record = match reply.outcome {
            Outcome::Ok { record } => record.ok_or("prepare: no record")?,
            Outcome::Error { error } => {
                return Err(format!("prepare on {}: {error:?}", HOSTS[to].0));
            }
        };
        if record.state != MachineState::Running {
            return Err(format!(
                "a wake's prepare left it {:?}, not running",
                record.state
            ));
        }
        let mut echo = Echo(BufReader::new(connect_now(addr, ECHO_PORT).await?));
        echo.round_trip(&format!("wake{n}")).await?;
        let answer_ms = t0.elapsed().as_millis() as u64;
        let fetched = reply.fetched.unwrap_or_default();
        if fetched.kept != (to == from) {
            return Err(format!(
                "wake {n} on {} ({}): kept is {}",
                HOSTS[to].0,
                if to == from {
                    "where it rested"
                } else {
                    "elsewhere"
                },
                fetched.kept
            ));
        }
        println!(
            "e2e-moves: released wake {n} on {} ({}): prepare {prepare_ms} ms, first echo {answer_ms} ms, {} objects",
            HOSTS[to].0,
            if fetched.kept { "kept" } else { "adopted" },
            fetched.objects
        );
        wakes.push(ReleasedWake {
            n,
            on: HOSTS[to].0,
            kept: fetched.kept,
            prepare_ms,
            answer_ms,
            objects: fetched.objects,
        });
        if to != from {
            // Adopted elsewhere: the host it rested on forgets the copy it kept.
            fleet.hosts[from]
                .command(CommandKind::Forget {
                    machine: id.clone(),
                    seq: at.seq,
                })
                .await?;
            let left = std::path::Path::new("/srv/e2e")
                .join(HOSTS[from].0)
                .join("lazy/m")
                .join(&id);
            if left.exists() {
                return Err(format!(
                    "{} still holds {} after forgetting it",
                    HOSTS[from].0,
                    left.display()
                ));
            }
            machine.holder = to;
        }
        machine.since = Instant::now();
        if boots(addr).await? != 1 {
            return Err(format!("wake {n}: the machine booted again"));
        }
    }
    fleet.delete(&machine).await?;
    Ok(wakes)
}

/// A connection retried every few milliseconds, to time when the machine first answers.
async fn connect_now(addr: Ipv4Addr, port: u16) -> Result<tokio::net::TcpStream, String> {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let socket = tokio::net::TcpSocket::new_v4().map_err(|e| e.to_string())?;
        socket
            .bind(SocketAddr::from((CLIENT, 0)))
            .map_err(|e| format!("binding {CLIENT}: {e}"))?;
        match tokio::time::timeout(
            Duration::from_secs(1),
            socket.connect(SocketAddr::from((addr, port))),
        )
        .await
        {
            Ok(Ok(conn)) => return Ok(conn),
            Ok(Err(e)) if Instant::now() > until => {
                return Err(format!("connecting to {addr}:{port}: {e}"));
            }
            Err(_) if Instant::now() > until => {
                return Err(format!("connecting to {addr}:{port}: timed out"));
            }
            _ => tokio::time::sleep(Duration::from_millis(5)).await,
        }
    }
}

async fn boots(addr: Ipv4Addr) -> Result<usize, String> {
    let read = async {
        let mut conn = connect(addr, BOOTS_PORT).await?;
        let mut out = String::new();
        conn.read_to_string(&mut out)
            .await
            .map_err(|e| e.to_string())?;
        Ok::<_, String>(out.lines().filter(|l| *l == "boot").count())
    };
    tokio::time::timeout(Duration::from_secs(20), read)
        .await
        .map_err(|_| "reading boots timed out".to_string())?
}

/// A connection from [`CLIENT`], retried while the machine comes up.
async fn connect(addr: Ipv4Addr, port: u16) -> Result<tokio::net::TcpStream, String> {
    let mut last = String::new();
    for _ in 0..120 {
        let socket = tokio::net::TcpSocket::new_v4().map_err(|e| e.to_string())?;
        socket
            .bind(SocketAddr::from((CLIENT, 0)))
            .map_err(|e| format!("binding {CLIENT}: {e}"))?;
        match tokio::time::timeout(
            Duration::from_secs(2),
            socket.connect(SocketAddr::from((addr, port))),
        )
        .await
        {
            Ok(Ok(conn)) => return Ok(conn),
            Ok(Err(e)) => last = e.to_string(),
            Err(_) => last = "timed out".into(),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(format!("connecting to {addr}:{port}: {last}"))
}

/// The busy machine's counter stream: every line must be the last plus one.
struct Stream(Arc<Mutex<StreamState>>);

struct StreamState {
    last_at: Instant,
    max_gap: Duration,
    /// Every gap of a second or more since the last mark.
    long_gaps: Vec<Duration>,
    next: Option<u64>,
    lines: u64,
    broken: Option<String>,
}

impl Stream {
    async fn open(addr: Ipv4Addr) -> Result<Stream, String> {
        Stream::on(addr, STREAM_PORT, 10).await
    }

    /// The counter on `port`, which must give `least` lines soon.
    async fn on(addr: Ipv4Addr, port: u16, least: u64) -> Result<Stream, String> {
        let conn = connect(addr, port).await?;
        let state = Arc::new(Mutex::new(StreamState {
            last_at: Instant::now(),
            max_gap: Duration::ZERO,
            long_gaps: Vec::new(),
            next: None,
            lines: 0,
            broken: None,
        }));
        let reading = state.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(conn).lines();
            let why = loop {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        let mut s = reading.lock().unwrap();
                        let now = Instant::now();
                        let gap = now - s.last_at;
                        s.max_gap = s.max_gap.max(gap);
                        if gap >= Duration::from_secs(1) {
                            s.long_gaps.push(gap);
                        }
                        s.last_at = now;
                        s.lines += 1;
                        let Ok(n) = line.trim().parse::<u64>() else {
                            break format!("a line that isn't a number: {line:?}");
                        };
                        if let Some(next) = s.next
                            && n != next
                        {
                            break format!("the counter went from {} to {n}", next - 1);
                        }
                        s.next = Some(n + 1);
                    }
                    Ok(None) => break "the connection closed".into(),
                    Err(e) => break format!("the connection failed: {e}"),
                }
            };
            reading.lock().unwrap().broken = Some(why);
        });
        // The stream is flowing before any move.
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let s = state.lock().unwrap();
            if let Some(why) = &s.broken {
                return Err(why.clone());
            }
            if s.lines >= least {
                break;
            }
            if Instant::now() > until {
                return Err(format!("only {} lines in 20 s", s.lines));
            }
        }
        Ok(Stream(state))
    }

    /// Starts a move's window: the longest gap is measured from here.
    fn mark(&self) {
        let mut s = self.0.lock().unwrap();
        s.max_gap = Duration::ZERO;
        s.long_gaps.clear();
    }

    /// After a move: the stream must flow again; the longest gap the client saw in the move.
    async fn after_move(&self) -> Result<Duration, String> {
        self.flowing(20, Duration::from_secs(15)).await
    }

    /// The longest gap since [`Stream::mark`], once `more` lines came, `within` this long.
    async fn flowing(&self, more: u64, within: Duration) -> Result<Duration, String> {
        let lines = self.0.lock().unwrap().lines;
        let until = Instant::now() + within;
        loop {
            {
                let s = self.0.lock().unwrap();
                if let Some(why) = &s.broken {
                    return Err(why.clone());
                }
                if s.lines >= lines + more {
                    return Ok(s.max_gap);
                }
            }
            if Instant::now() > until {
                return Err(format!(
                    "it stalled: not {more} lines in {} s",
                    within.as_secs()
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// The quiet machine's idle connection: one request before the first move, one after each.
struct Echo(BufReader<tokio::net::TcpStream>);

impl Echo {
    async fn open(addr: Ipv4Addr) -> Result<Echo, String> {
        let mut echo = Echo(BufReader::new(connect(addr, ECHO_PORT).await?));
        echo.round_trip("before").await?;
        Ok(echo)
    }

    async fn round_trip(&mut self, word: &str) -> Result<(), String> {
        let go = async {
            self.0
                .get_mut()
                .write_all(format!("{word}\n").as_bytes())
                .await
                .map_err(|e| e.to_string())?;
            let mut line = String::new();
            let n = self
                .0
                .read_line(&mut line)
                .await
                .map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("the connection closed".to_string());
            }
            if line.trim() != word {
                return Err(format!("sent {word:?}, got {line:?}"));
            }
            Ok(())
        };
        tokio::time::timeout(Duration::from_secs(15), go)
            .await
            .map_err(|_| "no answer in 15 s".to_string())?
    }

    async fn check(&mut self, n: usize) -> Result<(), String> {
        self.round_trip(&format!("after{n}")).await
    }
}

/// A machine as the control plane holds it.
struct Placed {
    id: String,
    tier: Tier,
    vcpus: u32,
    disk_gb: u32,
    command: String,
    image: String,
    addr: Ipv4Addr,
    holder: usize,
    generation: u64,
    /// When `holder` got it: its chain must have gone up after this.
    since: Instant,
}

impl Placed {
    fn spec(&self, generation: u64) -> MachineSpec {
        MachineSpec {
            id: self.id.clone(),
            image: self.image.clone(),
            size: Size {
                vcpus: self.vcpus,
                memory_mb: 256,
                disk_gb: self.disk_gb,
            },
            tier: self.tier,
            env: Env::default(),
            command: vec!["/bin/sh".into(), "-c".into(), self.command.clone()],
            home: "/home/roll".into(),
            metadata: Default::default(),
            network: NetworkPolicy::Public,
            own_users: None,
            address: Some(self.addr.to_string()),
            generation,
        }
    }
}

/// The two hosts' links and what came up them.
struct Fleet {
    hosts: [Arc<HostLink>; 2],
    links: mpsc::UnboundedReceiver<(String, WebSocket)>,
    shared: Arc<Shared>,
}

#[derive(Default)]
struct Shared {
    /// Every snapshot kept: (host, when, snapshot).
    stored: Mutex<Vec<(usize, Instant, Snapshot)>>,
    /// Fleet addresses by machine, to switch routes on `moved_in`.
    addresses: Mutex<HashMap<String, Ipv4Addr>>,
    /// The newest generation each machine moved in at.
    arrived: Mutex<HashMap<String, u64>>,
    /// Each host's last `quiet` per machine.
    quiet: Mutex<HashMap<(usize, String), bool>>,
    /// Every usage report: (host, when it came, the report).
    usage: Mutex<Vec<(usize, Instant, Usage)>>,
    changed: Notify,
    /// Every frame the hosts sent, to check no key or URL came up.
    seen: Mutex<String>,
    /// The keys and URLs sent down, which must never come back up.
    secrets: Mutex<Vec<String>>,
    objects: Mutex<Objects>,
    base_url: String,
}

/// What the hosts uploaded, on disk: a run writes gigabytes, and held in memory they made the
/// hosts under test put their machines to sleep for want of it.
#[derive(Default)]
struct Objects {
    dir: std::path::PathBuf,
    keys: std::collections::HashSet<String>,
}

impl Objects {
    fn new(dir: &str) -> std::io::Result<Objects> {
        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir)?;
        Ok(Objects {
            dir: dir.into(),
            ..Objects::default()
        })
    }

    fn insert(&mut self, key: String, body: &[u8]) -> std::io::Result<()> {
        std::fs::write(self.dir.join(&key), body)?;
        self.keys.insert(key);
        Ok(())
    }

    fn path(&self, key: &str) -> Option<std::path::PathBuf> {
        // Only a key it was given: never a path of a caller's.
        self.keys.get(key).map(|key| self.dir.join(key))
    }

    fn get(&self, key: &str) -> Option<Vec<u8>> {
        std::fs::read(self.path(key)?).ok()
    }

    fn contains_key(&self, key: &str) -> bool {
        self.keys.contains(key)
    }
}

struct HostLink {
    index: usize,
    host_id: String,
    private: Ipv4Addr,
    facts: HostFacts,
    out: mpsc::UnboundedSender<String>,
    pending: Mutex<HashMap<String, oneshot::Sender<Reply>>>,
}

#[derive(Clone)]
struct App {
    links: mpsc::UnboundedSender<(String, WebSocket)>,
    shared: Arc<Shared>,
}

fn token_of(index: usize) -> String {
    format!("mh_e2e_{}", HOSTS[index].0)
}

/// A machine's disk key (the same bytes at every generation) and the one account's chunk key,
/// sent before each command that needs them.
fn key(machine: &str, generation: u64) -> MachineKey {
    let bytes: Vec<u8> = machine.bytes().cycle().take(32).collect();
    MachineKey {
        machine: machine.into(),
        generation,
        key: Secret(base64::engine::general_purpose::STANDARD.encode(bytes)),
        chunks: ChunkKey {
            domain: "e2e".into(),
            key: Secret(base64::engine::general_purpose::STANDARD.encode([9u8; 32])),
        },
    }
}

impl Fleet {
    async fn start(listen: &str) -> Fleet {
        let (tx, mut links) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            base_url: format!("http://{listen}"),
            objects: Mutex::new(Objects::new("/srv/e2e/objects").expect("a folder for uploads")),
            ..Shared::default()
        });
        let app = Router::new()
            .route(ENROLL_PATH, post(enroll))
            .route(LINK_PATH, get(link))
            .route("/o/{key}", put(put_object).get(get_object))
            .layer(DefaultBodyLimit::max(4 << 30))
            .with_state(App {
                links: tx,
                shared: shared.clone(),
            });
        let listener = tokio::net::TcpListener::bind(listen).await.unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        println!("e2e-moves: control plane on {listen}");

        let mut linked: [Option<Arc<HostLink>>; 2] = [None, None];
        while linked.iter().any(Option::is_none) {
            let (token, socket) = tokio::time::timeout(Duration::from_secs(300), links.recv())
                .await
                .expect("both machineds never linked")
                .unwrap();
            let Some(index) = (0..2).find(|&i| token_of(i) == token) else {
                continue;
            };
            linked[index] = Some(HostLink::start(index, socket, shared.clone()).await);
        }
        let [Some(a), Some(b)] = linked else {
            unreachable!()
        };
        Fleet {
            hosts: [a, b],
            links,
            shared,
        }
    }

    /// The host's next link (its machined started again).
    async fn relink(&mut self, index: usize) -> Result<(), String> {
        loop {
            let (token, socket) = tokio::time::timeout(Duration::from_secs(420), self.links.recv())
                .await
                .map_err(|_| "it never linked again".to_string())?
                .ok_or("no more links")?;
            if token == token_of(index) {
                self.hosts[index] = HostLink::start(index, socket, self.shared.clone()).await;
                return Ok(());
            }
        }
    }

    fn leaked(&self) -> bool {
        let seen = self.shared.seen.lock().unwrap();
        self.shared
            .secrets
            .lock()
            .unwrap()
            .iter()
            .any(|s| seen.contains(s.as_str()))
    }

    fn send_keys(&self, host: usize, key: MachineKey) {
        let mut secrets = self.shared.secrets.lock().unwrap();
        secrets.push(key.key.0.clone());
        secrets.push(key.chunks.key.0.clone());
        drop(secrets);
        self.hosts[host].send(&ServerMessage::Keys { keys: vec![key] });
    }

    async fn create(
        &self,
        id: &str,
        tier: Tier,
        command: &str,
        image: &str,
        addr: Ipv4Addr,
    ) -> Result<Placed, String> {
        self.create_sized(id, tier, 1, command, image, addr).await
    }

    async fn create_sized(
        &self,
        id: &str,
        tier: Tier,
        vcpus: u32,
        command: &str,
        image: &str,
        addr: Ipv4Addr,
    ) -> Result<Placed, String> {
        let machine = Placed {
            id: id.into(),
            tier,
            vcpus,
            disk_gb: 1,
            command: command.into(),
            image: image.into(),
            addr,
            holder: 0,
            generation: 1,
            since: Instant::now(),
        };
        if !self.hosts.iter().all(|h| h.facts.tiers.contains(&tier)) {
            return Err(format!("a host doesn't run {tier:?} machines"));
        }
        self.shared
            .addresses
            .lock()
            .unwrap()
            .insert(id.into(), addr);
        route(addr, HOSTS[0].1).await?;
        self.send_keys(0, key(id, 1));
        let record = self.hosts[0]
            .command(CommandKind::Create {
                spec: Box::new(machine.spec(1)),
            })
            .await?;
        if record.map(|r| r.state) != Some(MachineState::Running) {
            return Err("create: not running".into());
        }
        Ok(machine)
    }

    async fn delete(&self, machine: &Placed) -> Result<(), String> {
        self.hosts[machine.holder]
            .command(CommandKind::Delete {
                machine: machine.id.clone(),
            })
            .await
            .map(drop)
    }

    /// The newest snapshot the holder kept since it got the machine.
    async fn newest(&self, machine: &Placed) -> Result<SnapshotRef, String> {
        let until = Instant::now() + Duration::from_secs(300);
        loop {
            let notified = self.shared.changed.notified();
            let newest = self
                .shared
                .stored
                .lock()
                .unwrap()
                .iter()
                .filter(|(host, at, s)| {
                    *host == machine.holder && *at >= machine.since && s.machine == machine.id
                })
                .max_by_key(|(_, _, s)| s.seq)
                .map(|(_, _, s)| SnapshotRef {
                    seq: s.seq,
                    root: s.root.clone(),
                    machine: None,
                });
            if let Some(newest) = newest {
                return Ok(newest);
            }
            if Instant::now() > until {
                return Err(format!(
                    "no snapshot of {} from {} in 300 s",
                    machine.id, HOSTS[machine.holder].0
                ));
            }
            let _ = tokio::time::timeout(Duration::from_secs(5), notified).await;
        }
    }

    /// The newest resting snapshot past `after` the holder kept of the machine's record `seq`.
    async fn resting(&self, machine: &Placed, seq: u64, after: u64) -> Result<SnapshotRef, String> {
        let until = Instant::now() + Duration::from_secs(300);
        loop {
            let notified = self.shared.changed.notified();
            let found = self
                .shared
                .stored
                .lock()
                .unwrap()
                .iter()
                .filter(|(host, _, s)| {
                    *host == machine.holder
                        && s.machine == machine.id
                        && s.generation == machine.generation
                        && s.resting_seq == Some(seq)
                        && s.seq > after
                })
                .max_by_key(|(_, _, s)| s.seq)
                .map(|(_, _, s)| SnapshotRef {
                    seq: s.seq,
                    root: s.root.clone(),
                    machine: None,
                });
            if let Some(found) = found {
                return Ok(found);
            }
            if Instant::now() > until {
                return Err(format!("no resting snapshot of {} in 300 s", machine.id));
            }
            let _ = tokio::time::timeout(Duration::from_secs(5), notified).await;
        }
    }

    async fn wait_quiet(&self, machine: &Placed, within: Duration) {
        let until = Instant::now() + within;
        loop {
            let notified = self.shared.changed.notified();
            let quiet = self
                .shared
                .quiet
                .lock()
                .unwrap()
                .get(&(machine.holder, machine.id.clone()))
                .copied()
                .unwrap_or(false);
            if quiet {
                return;
            }
            if Instant::now() > until {
                println!(
                    "e2e-moves: {} never said quiet in {within:?}; moving anyway",
                    machine.id
                );
                return;
            }
            let _ = tokio::time::timeout(Duration::from_secs(5), notified).await;
        }
    }

    /// Prepares the other host from the holder's newest snapshot and moves the machine there.
    async fn move_once(
        &self,
        machine: &mut Placed,
        deadline_secs: u32,
    ) -> Result<MoveReport, String> {
        let (from, to) = (machine.holder, 1 - machine.holder);
        let from_snapshot = self.newest(machine).await?;
        let generation = machine.generation + 1;
        let token = format!(
            "mv_{}",
            hex::encode(Sha256::digest(
                format!("{}-{generation}-{:?}", machine.id, Instant::now()).as_bytes()
            ))
        );
        self.shared.secrets.lock().unwrap().push(token.clone());
        self.send_keys(to, key(&machine.id, generation));
        // The target may write the machine back before all of this is over, and then have nothing
        // more to write.
        let since = Instant::now();
        let record = self.hosts[to]
            .command(CommandKind::Prepare {
                spec: Box::new(machine.spec(generation)),
                from: Some(from_snapshot),
                incoming_move: Some(IncomingMove {
                    from_host: self.hosts[from].host_id.clone(),
                    token_sha256: hex::encode(Sha256::digest(token.as_bytes())),
                }),
                arrive: Default::default(),
                run: false,
            })
            .await?;
        if record.map(|r| r.state) != Some(MachineState::Incoming) {
            return Err("prepare: not incoming".into());
        }

        let target = &self.hosts[to];
        let (reply, record) = self.hosts[from]
            .command_full(CommandKind::SendTo {
                machine: machine.id.clone(),
                target: MoveTarget {
                    host_id: target.host_id.clone(),
                    addr: format!(
                        "{}:{}",
                        target.private,
                        target.facts.move_port.unwrap_or_default()
                    ),
                    cert_sha256: target.facts.move_cert_sha256.clone().unwrap_or_default(),
                    token: Secret(token),
                },
                deadline_secs,
            })
            .await;
        let report = reply.ok_or("send_to: no move report")?;
        let record = record?;
        if record.map(|r| r.state) != Some(MachineState::Moved) {
            return Err(format!(
                "send_to: the source's machine isn't moved: {report:?}"
            ));
        }
        // The target's `moved_in` switched the route.
        let until = Instant::now() + Duration::from_secs(30);
        loop {
            let notified = self.shared.changed.notified();
            if self.shared.arrived.lock().unwrap().get(&machine.id) == Some(&generation) {
                break;
            }
            if Instant::now() > until {
                return Err("the target never said moved_in".into());
            }
            let _ = tokio::time::timeout(Duration::from_secs(1), notified).await;
        }
        self.hosts[from]
            .command(CommandKind::Delete {
                machine: machine.id.clone(),
            })
            .await?;
        machine.holder = to;
        machine.generation = generation;
        machine.since = since;
        Ok(report)
    }
}

/// `e2e_moves forward <listen> <to>`: a host's loopback control plane (machined takes plain
/// HTTP on loopback only), forwarded to this one on the bridge.
async fn forward(from: &str, to: &str) {
    let listener = tokio::net::TcpListener::bind(from)
        .await
        .expect("binding the forward");
    loop {
        let Ok((mut inbound, _)) = listener.accept().await else {
            continue;
        };
        let to = to.to_string();
        tokio::spawn(async move {
            if let Ok(mut outbound) = tokio::net::TcpStream::connect(&to).await {
                let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
            }
        });
    }
}

/// `e2e_moves disconnect <index>…`: takes away the NBD devices the run's machineds served
/// (the script's cleanup, after it killed them), from the initial network namespace.
#[cfg(target_os = "linux")]
fn disconnect(indices: &[String]) {
    use machined_lazy::nbd::linux;
    linux::use_netns(std::path::Path::new("/proc/1/ns/net")).expect("the initial namespace");
    for index in indices {
        let Ok(index) = index.parse() else { continue };
        match linux::disconnect(index) {
            Ok(()) => println!("e2e-moves: disconnected /dev/nbd{index}"),
            Err(e) => println!("e2e-moves: /dev/nbd{index}: {e}"),
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn disconnect(_: &[String]) {}

/// Routes a fleet address to a host, as the gateways do.
async fn route(addr: Ipv4Addr, via: Ipv4Addr) -> Result<(), String> {
    let out = tokio::process::Command::new("ip")
        .args([
            "route",
            "replace",
            &format!("{addr}/32"),
            "via",
            &via.to_string(),
        ])
        .output()
        .await
        .map_err(|e| format!("ip route: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "ip route replace {addr}/32 via {via}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(())
}

impl HostLink {
    /// Reads `hello`, then serves the link in the background.
    async fn start(index: usize, mut socket: WebSocket, shared: Arc<Shared>) -> Arc<HostLink> {
        let hello = loop {
            let frame = tokio::time::timeout(Duration::from_secs(60), socket.recv())
                .await
                .expect("no hello")
                .expect("the link closed")
                .expect("the link failed");
            if let Message::Text(text) = frame {
                match serde_json::from_str::<HostMessage>(&text) {
                    Ok(HostMessage::Hello(hello)) => break hello,
                    other => panic!("the first message wasn't hello: {other:?}"),
                }
            }
        };
        let facts = hello.facts;
        println!(
            "e2e-moves: host {} hello: replication {}, private {:?}:{:?}, tiers {:?}",
            HOSTS[index].0, facts.replication, facts.private_addr, facts.move_port, facts.tiers
        );
        assert!(
            facts.replication,
            "host {} has no lazy volumes",
            HOSTS[index].0
        );
        assert_eq!(
            facts.private_addr.as_deref(),
            Some(HOSTS[index].1.to_string().as_str())
        );
        let (out, mut outgoing) = mpsc::unbounded_channel::<String>();
        let link = Arc::new(HostLink {
            index,
            host_id: format!("h_{}", HOSTS[index].0),
            private: HOSTS[index].1,
            facts,
            out,
            pending: Mutex::new(HashMap::new()),
        });
        let serving = link.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    frame = socket.recv() => {
                        let Some(Ok(frame)) = frame else {
                            println!("e2e-moves: host {}'s link closed", HOSTS[index].0);
                            return;
                        };
                        if let Message::Text(text) = frame {
                            shared.seen.lock().unwrap().push_str(&text);
                            match serde_json::from_str::<HostMessage>(&text) {
                                Ok(message) => serving.received(message, &shared).await,
                                Err(e) => println!("e2e-moves: an unreadable message: {e}"),
                            }
                        }
                    }
                    Some(text) = outgoing.recv() => {
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            return;
                        }
                    }
                }
            }
        });
        link
    }

    fn send(&self, message: &ServerMessage) {
        let _ = self.out.send(serde_json::to_string(message).unwrap());
    }

    async fn received(&self, message: HostMessage, shared: &Shared) {
        let host = HOSTS[self.index].0;
        match message {
            HostMessage::Reply(reply) => {
                if let Some(waiting) = self.pending.lock().unwrap().remove(&reply.command) {
                    let _ = waiting.send(reply);
                }
            }
            HostMessage::Record { record, cause } => {
                println!(
                    "e2e-moves: host {host}: {} {:?} gen {} ({cause:?})",
                    record.id, record.state, record.generation
                );
                if cause == Cause::MovedIn {
                    let addr = shared.addresses.lock().unwrap().get(&record.id).copied();
                    if let Some(addr) = addr
                        && let Err(e) = route(addr, self.private).await
                    {
                        println!("e2e-moves: {e}");
                    }
                    shared
                        .arrived
                        .lock()
                        .unwrap()
                        .insert(record.id.clone(), record.generation);
                    shared.changed.notify_waiters();
                }
            }
            HostMessage::PackUpload {
                machine,
                generation,
                pack,
            } => {
                println!(
                    "e2e-moves: host {host}: pack of {machine} gen {generation}, {} B",
                    pack.bytes
                );
                let url = format!("{}/o/{}", shared.base_url, pack.pack);
                shared.secrets.lock().unwrap().push(url.clone());
                self.send(&ServerMessage::PackUrl {
                    machine,
                    pack: pack.pack,
                    url: Secret(url),
                });
            }
            HostMessage::PackUrls { machine, packs } => {
                let objects = shared.objects.lock().unwrap();
                let (held, missing): (Vec<String>, Vec<String>) =
                    packs.into_iter().partition(|p| objects.contains_key(p));
                drop(objects);
                let urls = held
                    .into_iter()
                    .map(|pack| {
                        let url = format!("{}/o/{pack}", shared.base_url);
                        shared.secrets.lock().unwrap().push(url.clone());
                        PackUrl {
                            pack,
                            url: Secret(url),
                        }
                    })
                    .collect();
                self.send(&ServerMessage::PackUrls {
                    machine,
                    urls,
                    missing,
                });
            }
            HostMessage::SnapshotStored(snapshot) => {
                let objects = shared.objects.lock().unwrap();
                let uploaded = snapshot.new_packs.iter().all(|p| {
                    objects.get(&p.pack).is_some_and(|body| {
                        body.len() as u64 == p.bytes
                            && hex::encode(Sha256::digest(&body)) == p.sha256
                    })
                });
                let gone: Vec<String> = snapshot
                    .packs
                    .iter()
                    .filter(|p| !objects.contains_key(p))
                    .cloned()
                    .collect();
                drop(objects);
                let kept = uploaded && gone.is_empty();
                println!(
                    "e2e-moves: host {host}: snapshot {} seq {} ({} new packs, {} B stored){}",
                    snapshot.machine,
                    snapshot.seq,
                    snapshot.new_packs.len(),
                    snapshot.stored_bytes,
                    if kept { "" } else { ": not kept" }
                );
                self.send(&ServerMessage::SnapshotAck(SnapshotAck {
                    machine: snapshot.machine.clone(),
                    seq: snapshot.seq,
                    kept,
                    gone,
                    reason: (!kept).then(|| "a pack isn't what was uploaded".into()),
                }));
                if kept {
                    shared
                        .stored
                        .lock()
                        .unwrap()
                        .push((self.index, Instant::now(), snapshot));
                    shared.changed.notify_waiters();
                }
            }
            HostMessage::Usage(usage) => {
                let mut quiet = shared.quiet.lock().unwrap();
                for m in &usage.machines {
                    quiet.insert((self.index, m.id.clone()), m.quiet);
                }
                drop(quiet);
                shared
                    .usage
                    .lock()
                    .unwrap()
                    .push((self.index, Instant::now(), usage));
                shared.changed.notify_waiters();
            }
            HostMessage::Leaving { at } => println!("e2e-moves: host {host}: leaving at {at}"),
            HostMessage::UpdateFailed { id, error } => {
                println!("e2e-moves: host {host}: update {id} failed: {error}")
            }
            HostMessage::Hello(_) => println!("e2e-moves: host {host}: hello again"),
            HostMessage::RoutesApplied(_) => println!("e2e-moves: host {host}: routes?"),
        }
    }

    async fn command(&self, kind: CommandKind) -> Result<Option<MachineRecord>, String> {
        self.command_full(kind).await.1
    }

    /// Sends a command and answers its whole reply.
    async fn command_reply(&self, kind: CommandKind) -> Result<Reply, String> {
        let id = format!(
            "c_r{}",
            NEXT_REPLY.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id.clone(), tx);
        self.send(&ServerMessage::Command(Command {
            id: id.clone(),
            kind,
        }));
        match tokio::time::timeout(Duration::from_secs(600), rx).await {
            Ok(Ok(reply)) => Ok(reply),
            _ => Err(format!("{id} on {}: no reply", self.host_id)),
        }
    }

    /// Sends a command; its move report (a `send_to`'s) and its outcome.
    async fn command_full(
        &self,
        kind: CommandKind,
    ) -> (Option<MoveReport>, Result<Option<MachineRecord>, String>) {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let id = format!(
            "c_{}",
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let op = format!("{kind:?}")
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_string();
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id.clone(), tx);
        self.send(&ServerMessage::Command(Command {
            id: id.clone(),
            kind,
        }));
        let reply = match tokio::time::timeout(Duration::from_secs(600), rx).await {
            Ok(Ok(reply)) => reply,
            _ => return (None, Err(format!("{op} on {}: no reply", self.host_id))),
        };
        let outcome = match reply.outcome {
            Outcome::Ok { record } => Ok(record),
            Outcome::Error { error } => Err(format!(
                "{op} on {}: {:?}: {}",
                self.host_id, error.code, error.message
            )),
        };
        (reply.moved, outcome)
    }
}

static NEXT_REPLY: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

async fn enroll(Json(req): Json<EnrollRequest>) -> impl IntoResponse {
    let index = HOSTS
        .iter()
        .position(|(_, ip)| req.facts.private_addr.as_deref() == Some(ip.to_string().as_str()));
    let Some(index) = index else {
        return StatusCode::FORBIDDEN.into_response();
    };
    axum::Json(EnrollResponse {
        host_id: format!("h_{}", HOSTS[index].0),
        host_token: token_of(index),
    })
    .into_response()
}

async fn link(
    State(app): State<App>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or_default()
        .to_string();
    ws.on_upgrade(move |socket| async move {
        let _ = app.links.send((token, socket));
    })
}

async fn put_object(
    State(app): State<App>,
    Path(key): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    // Object storage needs the length up front (never a chunked upload) and, as R2 does,
    // refuses bytes that don't match the signed checksum.
    if headers.get("content-length").is_none() {
        return StatusCode::LENGTH_REQUIRED;
    }
    let checksum = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(&body));
    if headers
        .get("x-amz-checksum-sha256")
        .is_some_and(|v| v.as_bytes() != checksum.as_bytes())
    {
        return StatusCode::BAD_REQUEST;
    }
    app.shared
        .objects
        .lock()
        .unwrap()
        .insert(key, &body)
        .map_or(StatusCode::INTERNAL_SERVER_ERROR, |()| StatusCode::OK)
}

/// A pack, or the byte range asked for (`bytes=a-b`, or the last `n` with `bytes=-n`).
async fn get_object(
    State(app): State<App>,
    Path(key): Path<String>,
    headers: HeaderMap,
) -> impl IntoResponse {
    use std::os::unix::fs::FileExt;
    let path = app.shared.objects.lock().unwrap().path(&key);
    let Some((file, len)) = path.and_then(|path| {
        let file = std::fs::File::open(path).ok()?;
        let len = file.metadata().ok()?.len();
        Some((file, len))
    }) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // Only what's asked for: a pack holds up to 200 MB, and is asked for a chunk at a time.
    let part = |status: StatusCode, start: u64, end: u64| {
        let mut body = vec![0u8; (end - start) as usize];
        match file.read_exact_at(&mut body, start) {
            Ok(()) => (status, body).into_response(),
            Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    let Some(range) = headers
        .get("range")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
    else {
        return part(StatusCode::OK, 0, len);
    };
    let (start, end) = match range.split_once('-') {
        Some(("", n)) => match n.parse::<u64>() {
            Ok(n) => (len.saturating_sub(n), len),
            Err(_) => return StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
        },
        Some((a, b)) => match (a.parse::<u64>(), b.parse::<u64>()) {
            (Ok(a), Ok(b)) if a <= b && a < len => (a, b.saturating_add(1).min(len)),
            _ => return StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
        },
        None => return StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
    };
    part(StatusCode::PARTIAL_CONTENT, start, end)
}

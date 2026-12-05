#!/usr/bin/env bash
# The egress gateways end to end (docs/moves.md §1), with network namespaces and nftables only
# (no ZFS, no KVM): it runs for real in a privileged container, Docker Desktop's included.
#
#   lan (the private network, 10.30.0.0/24)       wan (the internet, 198.51.100.0/24)
#     hostA 10.30.0.2   hostB 10.30.0.3             inet 198.51.100.20 (a server)
#     gw1 10.30.0.11    gw2 10.30.0.12  ───────────  gw1 .11, gw2 .12; the pair's .10
#     the pair's VIP 10.30.0.1 (keepalived)
#
# Two hosts run machined's own network code with --gateway (the e2e_gateway example's `host`:
# bridge, ruleset, policy routing, each machine's netns and /32); two gateways run `machined
# gateway run` against the e2e control plane (routes pushed, acks awaited), and, when the
# container has them, keepalived and conntrackd with the configs `machined gateway config`
# renders. A machine (a netns with a fleet address, 10.64.0.7) on host A streams numbered lines
# to the server, each acknowledged. Then it moves to host B: its veth is re-plumbed into B's
# bridge (the namespace, its sockets and their TCP state are the same, as a restored sandbox's
# are), A forgets it, and the control plane switches the gateways' /32 and waits for both acks.
# Then the primary gateway dies and the pair fails over. The stream must carry on through all
# of it on one connection from the pair's address, with no gap in its numbers and no reset. A
# second machine (10.64.0.8) must never reach the first, directly or through the gateway's
# forward, and another host must not reach a machine directly; the first machine's forwarded
# port must follow it.
#
# Docker named volumes keep the Linux target dir and cargo's registry apart from the macOS ones:
# machined-e2e-target, machined-e2e-cargo (shared with e2e.sh).
set -euo pipefail

if [[ "${1:-}" != inside ]]; then
  cd "$(dirname "$0")/.."
  docker build -q -t machined-e2e-gateway - <<'DOCKERFILE'
FROM rust:1.99-trixie
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      iproute2 nftables keepalived conntrackd conntrack procps curl ca-certificates >/dev/null \
 && rm -rf /var/lib/apt/lists/*
RUN rustup component add clippy rustfmt
DOCKERFILE
  exec docker run --rm --privileged \
    -v "$PWD":/src \
    -v machined-e2e-target:/src/target \
    -v machined-e2e-cargo:/usr/local/cargo/registry \
    -e CARGO_PROFILE_DEV_DEBUG=line-tables-only \
    -e CARGO_PROFILE_TEST_DEBUG=line-tables-only \
    -e E2E_SKIP_CLIPPY \
    -w /src machined-e2e-gateway bash scripts/e2e-gateway.sh inside
fi

# Inside the container.
if [[ -z "${E2E_SKIP_CLIPPY:-}" ]]; then
  echo "== clippy (Linux)"
  cargo clippy --all-targets -- -D warnings
fi
echo "== build"
cargo build -q --bin machined --example e2e_gateway
M=$PWD/target/debug/machined
E=$PWD/target/debug/examples/e2e_gateway
W=/tmp/e2e-gw
rm -rf "$W" && mkdir -p "$W"

status=0
fail() { echo "FAIL: $*"; status=1; }
# Into a netns without `ip netns exec`'s private mount namespace: the hosts' machined makes
# machines' netns, and they must be seen from here, as on a real host.
ns() {
  local n=$1
  shift
  nsenter --net="/run/netns/$n" -- "$@"
}
pids=()
cleanup() {
  for p in "${pids[@]}"; do kill "$p" 2>/dev/null || :; done
  pkill keepalived 2>/dev/null || :
  pkill conntrackd 2>/dev/null || :
}
trap cleanup EXIT

echo "== topology"
for n in lan wan hostA hostB gw1 gw2 inet; do
  ip netns add "$n"
  ns "$n" ip link set lo up
done
for br in lan wan; do
  ns "$br" ip link add br0 type bridge
  ns "$br" ip link set br0 up
done
# plug <netns> <interface> <lan|wan> <address/len>
plug() {
  local peer="${1}-${2}"
  ip link add "$2" netns "$1" type veth peer name "$peer" netns "$3"
  ns "$3" ip link set "$peer" master br0 up
  ns "$1" ip addr add "$4" dev "$2"
  ns "$1" ip link set "$2" up
}
plug hostA priv lan 10.30.0.2/24
plug hostB priv lan 10.30.0.3/24
plug gw1 priv lan 10.30.0.11/24
plug gw2 priv lan 10.30.0.12/24
plug gw1 pub wan 198.51.100.11/24
plug gw2 pub wan 198.51.100.12/24
plug inet eth0 wan 198.51.100.20/24

echo "== control plane and gateways"
"$E" control-plane 8080 gw1 gw2 >"$W/cp.log" 2>&1 &
pids+=($!)
sleep 0.5
for g in 1 2; do
  mkdir -p "$W/gw$g"
  echo me_e2e >"$W/gw$g/enroll-token"
  RUST_LOG=info ns "gw$g" "$M" gateway run \
    --control-plane http://127.0.0.1:8080 \
    --state-dir "$W/gw$g/state" \
    --enroll-token-file "$W/gw$g/enroll-token" \
    --site e2e \
    --public-iface pub --public-addr 198.51.100.10 \
    --private-addr "10.30.0.1$g" --vip 10.30.0.1/24 >"$W/gw$g.log" 2>&1 &
  pids+=($!)
done
for _ in $(seq 100); do
  [[ "$(curl -sf http://127.0.0.1:8080/linked || :)" == 2 ]] && break
  sleep 0.1
done
[[ "$(curl -sf http://127.0.0.1:8080/linked || :)" == 2 ]] || {
  cat "$W"/gw*.log "$W/cp.log"
  fail "the gateways didn't link"
  exit 1
}
echo "both gateways linked"

pair=no
if command -v keepalived >/dev/null && command -v conntrackd >/dev/null; then
  install -D -m 0755 deploy/gateway-failover.sh /usr/local/lib/machined/gateway-failover
  for g in 1 2; do
    other=$((3 - g))
    ns "gw$g" "$M" gateway config \
      --public-iface pub --public-addr 198.51.100.10 \
      --private-addr "10.30.0.1$g" --vip 10.30.0.1/24 \
      --peer "10.30.0.1$other" --router-id "e2e-$g" --priority $((200 - g * 50)) \
      --keepalived "$W/gw$g/keepalived.conf" --conntrackd "$W/gw$g/conntrackd.conf" \
      --conntrackd-socket "/run/conntrackd-gw$g.ctl" --conntrackd-lock "/run/conntrackd-gw$g.lock"
    ns "gw$g" conntrackd -C "$W/gw$g/conntrackd.conf" -d
  done
  start_keepalived() {
    ns "gw$1" keepalived -n -l -D -P -f "$W/gw$1/keepalived.conf" \
      -p "/run/keepalived-gw$1.pid" -r "/run/keepalived-gw$1-vrrp.pid" >"$W/keepalived-gw$1.log" 2>&1 &
    pids+=($!)
    eval "keepalived_gw$1=$!"
  }
  start_keepalived 1
  for _ in $(seq 100); do
    ns gw1 ip -4 -o addr show dev priv | grep -q ' 10.30.0.1/24' && break
    sleep 0.1
  done
  if ns gw1 ip -4 -o addr show dev priv | grep -q ' 10.30.0.1/24'; then
    start_keepalived 2
    pair=yes
    echo "the pair: keepalived and conntrackd up, gw1 holds the addresses"
  else
    echo "keepalived didn't take the addresses here:"
    cat "$W/keepalived-gw1.log"
  fi
fi
if [[ $pair == no ]]; then
  echo "one gateway: its addresses by hand (no keepalived/conntrackd here)"
  ns gw1 ip addr add 10.30.0.1/24 dev priv
  ns gw1 ip addr add 198.51.100.10/32 dev pub
fi

echo "== hosts and machines"
for h in A B; do
  mkfifo "$W/host$h.in"
  ns "host$h" "$E" host "10.30.0.$([[ $h == A ]] && echo 2 || echo 3)" 10.30.0.1 \
    <"$W/host$h.in" >"$W/host$h.out" 2>&1 &
  pids+=($!)
done
exec 3>"$W/hostA.in" 4>"$W/hostB.in"
# host_do <A|B> <command…>: one line to the host, then its answer.
host_do() {
  local h=$1 fd before now last
  shift
  [[ $h == A ]] && fd=3 || fd=4
  before=$(grep -cE '^(ok|err)' "$W/host$h.out" || :)
  echo "$*" >&"$fd"
  for _ in $(seq 200); do
    now=$(grep -cE '^(ok|err)' "$W/host$h.out" || :)
    if ((now > before)); then
      last=$(grep -E '^(ok|err)' "$W/host$h.out" | tail -1)
      [[ $last == ok ]] && return 0
      echo "host $h: $*: $last"
      return 1
    fi
    sleep 0.05
  done
  echo "host $h: $*: no answer"
  return 1
}
for h in A B; do
  for _ in $(seq 200); do grep -qE '^(ok|err)' "$W/host$h.out" && break; sleep 0.05; done
  [[ "$(head -1 "$W/host$h.out")" == ok ]] || { cat "$W/host$h.out"; fail "host $h didn't set up"; exit 1; }
done
host_do A attach m_a 10.64.0.7 2
host_do B attach m_b 10.64.0.8 3
# route <machine> <address> <generation> <via> [forwards json]
route() {
  curl -sS --fail-with-body -X POST -H 'content-type: application/json' \
    --data "{\"machine\":\"$1\",\"address\":\"$2\",\"generation\":$3,\"via\":\"$4\",\"forwards\":${5:-[]}}" \
    http://127.0.0.1:8080/route
}
FWD='[{"protocol":"tcp","public_port":20007,"port":8080}]'
route m_a 10.64.0.7 1 10.30.0.2 "$FWD"
route m_b 10.64.0.8 1 10.30.0.3

ns machined-m_a "$E" echo-server 0.0.0.0:8080 m_a >/dev/null 2>&1 &
pids+=($!)
ns machined-m_b "$E" echo-server 0.0.0.0:8080 m_b >/dev/null 2>&1 &
pids+=($!)
ns inet "$E" stream-server 198.51.100.20:9000 >"$W/server.log" 2>&1 &
server=$!
pids+=($server)
sleep 0.3
ns machined-m_a "$E" stream-client 198.51.100.20:9000 "$W/stream.stop" >"$W/client.log" 2>&1 &
client=$!
pids+=($client)

# expect <reached|unreachable> <netns> <addr:port> [what the answer must hold]
expect() {
  local out
  out=$(ns "$2" "$E" probe "$3" 1500 || :)
  echo "  $2 → $3: $out"
  [[ $out == "$1"* ]] || fail "$2 → $3: expected $1"
  [[ -z "${4:-}" || $out == *"$4"* ]] || fail "$2 → $3: expected an answer holding $4"
}
checks() {
  echo "-- inbound: the pair's port 20007 reaches m_a, which sees the client's own address"
  expect reached inet 198.51.100.10:20007 "m_a 198.51.100.20:"
  echo "-- isolation"
  expect unreachable machined-m_b 10.64.0.7:8080
  expect unreachable machined-m_b 198.51.100.10:20007
  expect unreachable machined-m_a 10.64.0.8:8080
}

echo "== before the move (m_a on host A)"
sleep 1
grep -q "connection from 198.51.100.10:" "$W/server.log" || fail "the server didn't see the pair's address: $(cat "$W/server.log")"
checks
# Another host on the private network routes to m_a directly: host A must not let it in.
ns hostB ip route add 10.64.0.7/32 via 10.30.0.2
expect unreachable hostB 10.64.0.7:8080
ns hostB ip route del 10.64.0.7/32 via 10.30.0.2
sleep 2

echo "== the move: m_a from host A to host B"
t0=$(date +%s%N)
host_do B track m_a 10.64.0.7 2               # the target's network ready
ip -n hostA link set mh2 netns hostB          # the machine's port moves with it
ns hostB ip link set mh2 master mbr0
ns hostB ip link set mh2 up
ns hostB bridge link set dev mh2 isolated on
host_do A untrack m_a                         # the source forgets it
t1=$(date +%s%N)
echo "  re-plumbed in $(((t1 - t0) / 1000000)) ms; switching the gateways' route"
route m_a 10.64.0.7 2 10.30.0.3 "$FWD"        # the handover: both gateways ack
t2=$(date +%s%N)
echo "  handover done $(((t2 - t0) / 1000000)) ms after the move started"
# A late copy of the old route must not take it back.
route m_a 10.64.0.7 1 10.30.0.2 "$FWD" >/dev/null || :
for g in 1 2; do
  r=$(ns "gw$g" ip -4 route show 10.64.0.7)
  echo "  gw$g: $r"
  [[ $r == *"via 10.30.0.3"* ]] || fail "gw$g routes m_a by $r"
done
sleep 2
echo "== after the move (m_a on host B)"
checks

if [[ $pair == yes ]]; then
  echo "== failover: gw1 dies, gw2 takes the addresses with gw1's connections"
  ns gw2 conntrack -L 2>/dev/null | grep -c 198.51.100.20 | sed 's/^/  gw2 kernel entries before: /' || :
  ns gw2 conntrackd -C "$W/gw2/conntrackd.conf" -e 2>/dev/null | grep -c 198.51.100.20 | sed 's/^/  gw2 synced (external cache): /' || :
  t0=$(date +%s%N)
  kill "$keepalived_gw1"
  ns gw1 ip link set pub down                 # and it's gone from the internet
  for _ in $(seq 100); do
    ns gw2 ip -4 -o addr show dev pub | grep -q ' 198.51.100.10/32' && break
    sleep 0.05
  done
  t1=$(date +%s%N)
  if ns gw2 ip -4 -o addr show dev pub | grep -q ' 198.51.100.10/32'; then
    echo "  gw2 holds the addresses $(((t1 - t0) / 1000000)) ms later"
  else
    fail "gw2 never took the addresses"
    cat "$W/keepalived-gw2.log"
  fi
  sleep 3
  ns gw2 conntrack -L 2>/dev/null | grep 198.51.100.20 | sed 's/^/  gw2: /' || :
  expect reached inet 198.51.100.10:20007 "m_a 198.51.100.20:"
fi

echo "== the stream"
touch "$W/stream.stop"
for _ in $(seq 300); do
  kill -0 "$client" 2>/dev/null || kill -0 "$server" 2>/dev/null || break
  sleep 0.1
done
kill "$client" "$server" 2>/dev/null || :
cat "$W/client.log" "$W/server.log" | sed 's/^/  /'
grep -q "stream-client: PASS" "$W/client.log" || fail "the client"
grep -q "stream-server: PASS" "$W/server.log" || fail "the server"
grep -q "PASS: .* on one connection from 198.51.100.10:" "$W/server.log" ||
  fail "the server didn't see one connection from the pair's address"
local_port=$(sed -n 's/.*connected from 10.64.0.7:\([0-9]*\).*/\1/p' "$W/client.log")
grep -q "from 198.51.100.10:$local_port," "$W/server.log" ||
  echo "  (the gateway mapped the machine's port $local_port to another; still one connection)"

if grep -q me_e2e "$W"/gw*.log; then fail "an enrollment token was logged"; fi
for g in 1 2; do
  [[ ! -f "$W/gw$g/enroll-token" ]] || fail "gw$g's enrollment token is still on disk"
done

echo "== logs"
for f in "$W/cp.log" "$W"/gw*.log "$W"/keepalived-*.log; do
  [[ -f $f ]] || continue
  echo "-- $f"
  tail -n 25 "$f"
done
echo "-- gw1's ruleset"
ns gw1 nft list table inet machined_gateway | sed 's/^/  /'
echo "-- host B's policy routing"
ns hostB ip rule show | sed 's/^/  /'
ns hostB ip route show table 1064 | sed 's/^/  /'

if [[ $status -eq 0 ]]; then echo "e2e-gateway: PASS (pair: $pair)"; else echo "e2e-gateway: FAIL"; fi
exit $status

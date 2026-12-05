#!/usr/bin/env bash
# Moves end to end: two machineds on one Linux host, each with its own ZFS pool (on a loop
# file), network namespace and private address (10.99.0.2 and 10.99.0.3 on one bridge, the
# fleet's private network), driven by the moves control plane
# (crates/machined/examples/e2e_moves.rs). It measures every row of docs/moves.md's targets
# table with real machines: a quiet machine (its cut-overs must fall in a gap), a busy shared
# machine (pause p50 ≤ 1 s, p99 ≤ 3 s) and a busy VM (p50 ≤ 300 ms, p99 ≤ 1 s), each a busy
# loop plus a TCP stream open across every move, with no connection reset and no process
# restarted. It fails on any missed target or reset, and prints the table either way.
#
# It runs in a privileged container, like e2e.sh, and needs the ZFS kernel module where Docker
# runs (it uses the host's /dev/zfs; the container brings the userland). Without /dev/zfs it says
# so and exits 77 (skipped, not passed); without /dev/kvm it skips the VM row only. Docker
# Desktop on macOS has neither.
#
# E2E_MOVES (10) busy moves per row, E2E_QUIET_MOVES (3) quiet ones.
#
# Docker named volumes keep the Linux target dir, cargo's registry and the pools' loop files
# apart: machined-e2e-moves-target, machined-e2e-cargo, machined-e2e-moves-data.
set -euo pipefail

IMAGE=docker.io/library/alpine@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f

if [[ "${1:-}" != inside ]]; then
  cd "$(dirname "$0")/.."
  if ! docker run --rm --privileged "$IMAGE" test -c /dev/zfs; then
    echo "e2e-moves: SKIPPED: Docker's machine has no /dev/zfs (the ZFS kernel module isn't loaded),"
    echo "           so no machine's disk can be a dataset here. Run this on a Linux host with ZFS"
    echo "           (and KVM for the VM row): Docker Desktop on macOS has neither."
    exit 77
  fi
  with_vm=no
  if docker run --rm --privileged "$IMAGE" test -c /dev/kvm; then with_vm=yes; fi
  # The pins live in the installer and in e2e.sh; read them, don't copy them.
  eval "$(grep -E '^(CH_|KERNEL_)[A-Za-z0-9_]+=' deploy/install.sh)"
  eval "$(grep -E '^RUNSC_[A-Za-z0-9_]+=' scripts/e2e.sh)"
  arch=$(docker version --format '{{.Server.Arch}}')
  case "$arch" in arm64|aarch64) garch=aarch64 ;; *) garch=x86_64 ;; esac
  runsc_sha="RUNSC_SHA512_$garch" ch_asset="CH_ASSET_$garch" ch_sha="CH_SHA512_$garch"
  kernel_asset="KERNEL_ASSET_$garch" kernel_sha="KERNEL_SHA512_$garch"
  docker build -q -t machined-e2e-moves - <<DOCKERFILE
FROM rust:1.99-trixie
RUN sed -i 's/^Components: main$/Components: main contrib/' /etc/apt/sources.list.d/debian.sources \
 && apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      iproute2 nftables e2fsprogs zstd ca-certificates curl procps util-linux zfsutils-linux >/dev/null \
 && rm -rf /var/lib/apt/lists/*
RUN cd /tmp && curl -sSfLO https://storage.googleapis.com/gvisor/releases/release/$RUNSC_VERSION/$garch/gvisor.tar.zstd \
 && echo "${!runsc_sha}  gvisor.tar.zstd" | sha512sum -c - \
 && tar --zstd -xf gvisor.tar.zstd -C /usr/local/bin runsc gvisor-bin && rm -f gvisor.tar.zstd
RUN curl -sSfL -o /usr/local/bin/cloud-hypervisor \
      https://github.com/cloud-hypervisor/cloud-hypervisor/releases/download/$CH_VERSION/${!ch_asset} \
 && echo "${!ch_sha}  /usr/local/bin/cloud-hypervisor" | sha512sum -c - \
 && chmod 0755 /usr/local/bin/cloud-hypervisor \
 && mkdir -p /usr/local/lib/machined \
 && curl -sSfL -o /usr/local/lib/machined/vmlinux \
      https://github.com/cloud-hypervisor/linux/releases/download/$KERNEL_RELEASE/${!kernel_asset} \
 && echo "${!kernel_sha}  /usr/local/lib/machined/vmlinux" | sha512sum -c -
RUN rustup target add $garch-unknown-linux-musl
DOCKERFILE
  exec docker run --rm --privileged \
    -v "$PWD":/src \
    -v machined-e2e-moves-target:/src/target \
    -v machined-e2e-cargo:/usr/local/cargo/registry \
    -v machined-e2e-moves-data:/srv \
    -e CARGO_PROFILE_DEV_DEBUG=line-tables-only \
    -e IMAGE="$IMAGE" -e GARCH="$garch" -e WITH_VM="$with_vm" \
    -e E2E_MOVES -e E2E_QUIET_MOVES \
    -w /src machined-e2e-moves bash scripts/e2e-moves.sh inside
fi

# Inside the container.
echo "== zfs"
zfs version

echo "== build"
cargo build --bin machined --example e2e_moves
vm_args=()
if [[ $WITH_VM == yes ]]; then
  cargo build --release -p machined-init --target "$GARCH-unknown-linux-musl"
  vm_args=(--vm --cloud-hypervisor /usr/local/bin/cloud-hypervisor
    --vm-kernel /usr/local/lib/machined/vmlinux
    --vm-init "target/$GARCH-unknown-linux-musl/release/machined-init")
else
  echo "e2e-moves: no /dev/kvm: the busy VM row is skipped"
fi

# As in e2e.sh: move everything out of the root cgroup so children get controllers.
mkdir -p /sys/fs/cgroup/init
xargs -rn1 < /sys/fs/cgroup/cgroup.procs > /sys/fs/cgroup/init/cgroup.procs 2>/dev/null || :
sed -e 's/ / +/g' -e 's/^/+/' < /sys/fs/cgroup/cgroup.controllers > /sys/fs/cgroup/cgroup.subtree_control

HOSTS=(a b)
declare -A ADDR=([a]=10.99.0.2 [b]=10.99.0.3)
pids=()
loops=()

cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  sleep 1
  pkill -KILL -x machined 2>/dev/null || true
  pkill -KILL runsc 2>/dev/null || true
  pkill -KILL cloud-hypervisor 2>/dev/null || true
  sleep 1
  # The pools live in the Docker host's kernel: never leave them imported.
  for h in "${HOSTS[@]}"; do zpool destroy -f "e2e-moves-$h" 2>/dev/null || true; done
  for loop in "${loops[@]}"; do losetup -d "$loop" 2>/dev/null || true; done
  for h in "${HOSTS[@]}"; do ip netns del "e2e-$h" 2>/dev/null || true; done
  ip link del e2e-br 2>/dev/null || true
}
trap cleanup EXIT

echo "== pools"
for h in "${HOSTS[@]}"; do
  pool="e2e-moves-$h"
  zpool destroy -f "$pool" 2>/dev/null || true
  rm -f "/srv/$pool.img"
  truncate -s 8G "/srv/$pool.img"
  loop=$(losetup -f --show "/srv/$pool.img")
  loops+=("$loop")
  zpool create -f -o ashift=12 -O compression=zstd -O atime=off -O mountpoint=none "$pool" "$loop"
  # As the installer lays it out: machines' encryption roots under <pool>/m, the data dir
  # (images, spools) on <pool>/srv.
  zfs create -o mountpoint=none "$pool/m"
  rm -rf "/srv/e2e/$h" "/var/lib/e2e/$h"
  zfs create -o mountpoint="/srv/e2e/$h" "$pool/srv"
  mkdir -p "/var/lib/e2e/$h"
done

echo "== network"
# The bridge is the fleet's private network; this namespace is the gateway (NAT out, and the
# route to each fleet address), and the clients sit behind it at an outside address.
sysctl -qw net.ipv4.ip_forward=1
ip link add e2e-br type bridge
ip addr add 10.99.0.1/24 dev e2e-br
ip link set e2e-br up
ip addr add 203.0.113.1/32 dev lo
nft -f - <<'NFT'
table ip e2e_moves {
  chain post {
    type nat hook postrouting priority srcnat; policy accept;
    ip saddr { 10.99.0.0/24, 10.64.0.0/10 } oifname != "e2e-br" masquerade
  }
}
NFT
for h in "${HOSTS[@]}"; do
  ip netns add "e2e-$h"
  ip link add "e2e-$h" type veth peer name priv0 netns "e2e-$h"
  ip link set "e2e-$h" master e2e-br up
  ip -n "e2e-$h" link set lo up
  ip -n "e2e-$h" link set priv0 up
  ip -n "e2e-$h" addr add "${ADDR[$h]}/24" dev priv0
  ip -n "e2e-$h" route add default via 10.99.0.1
  # Docker's resolver (127.0.0.11) answers in this namespace only.
  mkdir -p "/etc/netns/e2e-$h"
  echo "nameserver 1.1.1.1" > "/etc/netns/e2e-$h/resolv.conf"
done

echo "== e2e (moves)"
target/debug/examples/e2e_moves 10.99.0.1:8080 "$IMAGE" "$WITH_VM" &
cp_pid=$!
pids+=("$cp_pid")
sleep 1
for h in "${HOSTS[@]}"; do
  echo me_e2e > "/tmp/enroll-$h"
  # Each machined in its own network and mount namespace: its own nftables, bridge and
  # machines' netns names (one machine id is on both hosts during a move). `ip netns exec`
  # mounts a fresh /sys, so cgroup2 goes back on it; each takes its own cgroup parent.
  ip netns exec "e2e-$h" unshare --mount --propagation private -- bash -c '
      mount -t cgroup2 none /sys/fs/cgroup
      mkdir -p /run/netns && mount -t tmpfs tmpfs /run/netns
      exec "$@"' _ \
    env RUST_LOG=info,machined=debug target/debug/machined run \
      --control-plane http://10.99.0.1:8080 \
      --state-dir "/var/lib/e2e/$h" \
      --data-dir "/srv/e2e/$h" \
      --enroll-token-file "/tmp/enroll-$h" \
      --runtime gvisor \
      --zfs-root "e2e-moves-$h/m" \
      --private-addr "${ADDR[$h]}" \
      --fleet-network 10.99.0.0/24 \
      --replicate-every-secs 5 \
      --move-dir "/dev/shm/e2e-moves-$h" \
      --cgroup-parent "e2e-$h" \
      "${vm_args[@]}" >"/tmp/machined-$h.log" 2>&1 &
  pids+=("$!")
done

status=0
# Whichever ends first: the control plane's verdict, or a machined dying.
wait -n "${pids[@]}" || status=$?
if kill -0 "$cp_pid" 2>/dev/null; then
  echo "FAIL: a machined exited"
  status=1
fi

for h in "${HOSTS[@]}"; do
  echo "== machined $h's log (last 150 lines)"
  tail -n 150 "/tmp/machined-$h.log"
  for f in "/var/lib/e2e/$h"/runsc-logs/*.log "/var/lib/e2e/$h"/vm-logs/*.log; do
    [[ -s "$f" ]] && { echo "== $f"; tail -n 30 "$f"; }
  done
done

# Keys, tokens and presigned URLs are never logged.
for id in m_e2emoves9 m_e2emoves10 m_e2emoves11; do
  key=$(printf '%s' "$id$id$id$id" | head -c 32 | base64)
  if grep -qF "$key" /tmp/machined-*.log; then
    echo "FAIL: a disk key was logged"
    status=1
  fi
done
if grep -qE '10\.99\.0\.1:8080/o/|mv_[0-9a-f]{64}' /tmp/machined-*.log; then
  echo "FAIL: a presigned URL or a move token was logged"
  status=1
fi
for f in /tmp/enroll-a /tmp/enroll-b; do
  if [[ -f "$f" ]]; then
    echo "FAIL: $f (an enrollment token) is still on disk"
    status=1
  fi
done

if [[ $status -eq 0 ]]; then echo "e2e-moves: PASS"; else echo "e2e-moves: FAIL"; fi
exit $status

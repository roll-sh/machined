#!/usr/bin/env bash
# Moves end to end: two machineds on one Linux host, each with its own lazy volumes (NBD
# devices, written back to this control plane's object store), network namespace and private
# address (10.99.0.2 and 10.99.0.3 on one bridge, the
# fleet's private network), driven by the moves control plane
# (crates/machined/examples/e2e_moves.rs). It measures every row of docs/moves.md's targets
# table with real machines: a quiet machine (its cut-overs must fall in a gap), a busy shared
# machine (pause p50 ≤ 1 s, p99 ≤ 3 s) and a busy VM (p50 ≤ 300 ms, p99 ≤ 1 s), each a busy
# loop plus a TCP stream open across every move, with no connection reset and no process
# restarted. It fails on any missed target or reset, and prints the table either way.
#
# It runs in a privileged container, like e2e.sh, and needs the nbd kernel module where Docker
# runs (Docker Desktop has it). With the ZFS module too (the host's /dev/zfs; the container
# brings the userland) each host keeps machines' own data in encrypted datasets of a pool on a
# loop file, as the installer lays it out (without the installer's LUKS under it, so
# --allow-unencrypted either way); without it, in the data dir.
# Without NBD it says so and exits 77 (skipped, not passed); without /dev/kvm it skips the VM
# row only. The container shares the host's PIDs (--pid host) so machined can open NBD's
# netlink sockets in the initial network namespace (--nbd-netns); it only ever kills what's in
# its own cgroups.
#
# E2E_MOVES (10) busy moves per row, E2E_QUIET_MOVES (3) quiet ones, E2E_RELEASED_WAKES (6)
# released wakes (half taking back the copy their host kept); E2E_RELEASED_ONLY=1 runs only those.
# E2E_CPU=1 runs only CPU contention instead: host a's machines get 2 CPUs (their parent cgroup's
# cpu.max, which machined reads as the host's cores), a machine is crowded by busy neighbours, and
# the run measures load → `starved` → moves → relief (e2e_moves.rs, `cpu_row`).
# E2E_STARVE_AFTER (30) is machined's --starve-after-secs.
# E2E_GROW=1 runs only a disk that grows under its machine, then moves (e2e_moves.rs, `growing`).
# E2E_UPGRADE_FROM=<revision> runs only machined's updates under running machines (e2e_moves.rs,
# `upgrades`): host a starts as that revision's build and is updated to this tree's, then to this
# tree's again five times, with E2E_UPGRADE_MACHINES (1) machines writing all the time. In between
# its machined is killed four times, as a crash would, and at the end it stands still for a while.
# Each says how long a program there waited for its disk, and more than E2E_UPGRADE_STALL (6)
# seconds fails (5 more after a crash, 30 more for a build that never starts).
# E2E_UPGRADE_BROKEN=1 never starts the new build: the old one must be put back, with nothing lost.
# E2E_UPGRADE_BUSY=1 has host a's drives take 20 ms for every write once its machines are up, with
# others writing too: its machined always waits for them somewhere, as on a busy host, and must be replaced all the same
# (E2E_UPGRADE_STALL is 40 then). Needs ZFS and the dm-delay module.
# E2E_OPT_LEVEL=2 builds everything optimised, for times like a real host's.
# E2E_UPGRADE_ASLEEP=1 puts them to sleep for that first update and wakes them after it.
# E2E_UPGRADE_WATCH=5 watches the machines' waits for their disks for so many minutes, then
# for as many after the first update, and ends there: two builds compared on the same drives.
# E2E_UPGRADE_SKIP_OLD=1 starts it as this tree's build and runs those five only.
#
# Docker named volumes keep the Linux target dir, cargo's registry and the pools' loop files
# apart: machined-e2e-moves-target, machined-e2e-cargo, machined-e2e-moves-data.
set -euo pipefail

IMAGE=docker.io/library/alpine@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f

if [[ "${1:-}" != inside ]]; then
  cd "$(dirname "$0")/.."
  if ! docker run --rm --privileged "$IMAGE" test -b /dev/nbd0; then
    echo "e2e-moves: SKIPPED: Docker's machine has no /dev/nbd0 (the nbd kernel module isn't"
    echo "           loaded: modprobe nbd nbds_max=64), so no machine's volume can be served here."
    exit 77
  fi
  with_zfs=no
  if docker run --rm --privileged "$IMAGE" test -c /dev/zfs; then with_zfs=yes; fi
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
      iproute2 nftables e2fsprogs zstd ca-certificates curl procps util-linux zfsutils-linux tcpdump conntrack dmsetup >/dev/null \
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
  old=()
  if [[ -n ${E2E_UPGRADE_FROM:-} ]]; then
    tree=$(mktemp -d)
    git archive "$E2E_UPGRADE_FROM" | tar -x -C "$tree"
    old=(-v "$tree":/old -v machined-e2e-moves-old-target:/old/target
      -e E2E_UPGRADE_FROM="$(git rev-parse --short=12 "$E2E_UPGRADE_FROM")")
    trap 'rm -rf "$tree"' EXIT
  fi
  docker run --rm --privileged --pid host ${old[@]+"${old[@]}"} \
    -v "$PWD":/src \
    -v machined-e2e-moves-target:/src/target \
    -v machined-e2e-cargo:/usr/local/cargo/registry \
    -v machined-e2e-moves-data:/srv \
    -e CARGO_PROFILE_DEV_DEBUG=line-tables-only -e CARGO_PROFILE_DEV_OPT_LEVEL="${E2E_OPT_LEVEL:-0}" \
    -e IMAGE="$IMAGE" -e GARCH="$garch" -e WITH_VM="$with_vm" -e WITH_ZFS="$with_zfs" \
    -e E2E_MOVES -e E2E_QUIET_MOVES -e E2E_RELEASED_WAKES -e E2E_RELEASED_ONLY -e E2E_RELEASED_RUN \
    -e E2E_CPU -e E2E_GROW -e E2E_STARVE_AFTER -e E2E_UPGRADE_MACHINES -e E2E_UPGRADE_SKIP_OLD -e E2E_UPGRADE_ASLEEP -e E2E_UPGRADE_STALL -e E2E_UPGRADE_BROKEN -e E2E_UPGRADE_BUSY -e E2E_UPGRADE_WATCH -e PAIR \
    -w /src machined-e2e-moves bash scripts/e2e-moves.sh inside
  exit
fi

# Inside the container.
if [[ $WITH_ZFS == yes ]]; then
  echo "== zfs"
  zfs version
fi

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

# The machined each host runs: a copy of its own, as an update replaces the file it runs from.
for h in a b; do cp target/debug/machined "/usr/local/bin/machined-$h"; done
if [[ -n ${E2E_UPGRADE_FROM:-} ]]; then
  echo "== build (updates)"
  export E2E_UPGRADES=""
  [[ ${E2E_UPGRADE_BUSY:-} != 1 ]] || export E2E_UPGRADE_STALL="${E2E_UPGRADE_STALL:-40}"
  echo init > /tmp/machined-init
  mkdir -p /usr/local/lib/machined; cp /tmp/machined-init /usr/local/lib/machined/
  for rev in 00000000b001 00000000b002; do
    from=/src; [[ $PAIR != $([[ $rev == *1 ]] && echo 'l?' || echo '?l') ]] || from=/old
    (cd $from && MACHINED_GIT_REV=$rev cargo build --bin machined)
    mkdir -p "/tmp/$rev"
    cp $from/target/debug/machined /tmp/machined-init "/tmp/$rev/"
    echo "e2e-moves: $rev is built from $from"
    tar -czf "/tmp/$rev.tar.gz" -C "/tmp/$rev" machined machined-init
  done
  if [[ ${E2E_UPGRADE_SKIP_OLD:-} == 1 ]]; then
    cp /tmp/00000000b001/machined /usr/local/bin/machined-a
  else
    (cd /old && MACHINED_GIT_REV=$E2E_UPGRADE_FROM cargo build --bin machined)
    cp /old/target/debug/machined /usr/local/bin/machined-a
    E2E_UPGRADES="00000000b001=/tmp/00000000b001.tar.gz,"
  fi
  # Back and forth, so what an update leaves behind meets the next one.
  for rev in 00000000b002 00000000b001 00000000b002 00000000b001; do
    E2E_UPGRADES+="$rev=/tmp/$rev.tar.gz,crash,"
  done
  E2E_UPGRADES+="00000000b002=/tmp/00000000b002.tar.gz"
  dmesg_from=$(dmesg | wc -l)
  [[ -z ${E2E_UPGRADE_WATCH:-} ]] || echo 1000 > /sys/module/zfs/parameters/zfs_txg_history || true
fi

# As in e2e.sh: move everything out of the root cgroup so children get controllers.
mkdir -p /sys/fs/cgroup/init
xargs -rn1 < /sys/fs/cgroup/cgroup.procs > /sys/fs/cgroup/init/cgroup.procs 2>/dev/null || :
sed -e 's/ / +/g' -e 's/^/+/' < /sys/fs/cgroup/cgroup.controllers > /sys/fs/cgroup/cgroup.subtree_control

HOSTS=(a b)
declare -A ADDR=([a]=10.99.0.2 [b]=10.99.0.3)
if [[ ${E2E_CPU:-} == 1 ]]; then
  # Host a's machines may use 2 CPUs between them, however many this machine has.
  mkdir -p /sys/fs/cgroup/e2e-a
  echo "200000 100000" > /sys/fs/cgroup/e2e-a/cpu.max
  echo "e2e-moves: host a's machines get 2 CPUs ($(nproc) here)"
fi
pids=()
loops=()

cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  sleep 1
  # PIDs are the host's (--pid host): kill by our cgroups only, each machined's and its
  # machines', never by name.
  for h in "${HOSTS[@]}"; do
    for cg in "e2e-$h-daemon" "e2e-$h"; do
      [[ -f "/sys/fs/cgroup/$cg/cgroup.kill" ]] && echo 1 > "/sys/fs/cgroup/$cg/cgroup.kill" 2>/dev/null || true
    done
  done
  sleep 1
  # NBD devices and pools live in the Docker host's kernel: never leave them behind.
  for h in "${HOSTS[@]}"; do
    for m in $(awk -v d="/srv/e2e/$h/" 'index($2, d) == 1 { print $2 }' /proc/mounts | sort -r); do
      umount -l "$m" 2>/dev/null || true
    done
  done
  # Only the devices our machineds served (their devices.json): another's may be waiting for
  # its machined to come back.
  ours=$(cat /srv/e2e/*/lazy/m/*/devices.json 2>/dev/null | grep -oE ',[0-9]+\]' | tr -dc '0-9\n' || true)
  if [[ -n $ours ]]; then
    # shellcheck disable=SC2086
    target/debug/examples/e2e_moves disconnect $ours || true
  fi
  for h in "${HOSTS[@]}"; do zpool destroy -f "e2e-moves-$h" 2>/dev/null || true; done
  if [[ -n ${slow_loop:-} ]]; then losetup -d "$slow_loop" 2>/dev/null || true; fi
  dmsetup remove -f e2e-moves-slow 2>/dev/null || true
  for loop in "${loops[@]}"; do losetup -d "$loop" 2>/dev/null || true; done
  for h in "${HOSTS[@]}"; do ip netns del "e2e-$h" 2>/dev/null || true; done
  ip link del e2e-br 2>/dev/null || true
}
trap cleanup EXIT

echo "== data"
mkdir -p /srv/e2e/host /var/lib/e2e/host
zfs_args=()
for h in "${HOSTS[@]}"; do
  rm -rf "/srv/e2e/$h" "/var/lib/e2e/$h"
  mkdir -p "/srv/e2e/$h" "/var/lib/e2e/$h"
  if [[ $WITH_ZFS != yes ]]; then continue; fi
  pool="e2e-moves-$h"
  zpool destroy -f "$pool" 2>/dev/null || true
  rm -f "/srv/$pool.img"
  truncate -s 8G "/srv/$pool.img"
  loop=$(losetup -f --show "/srv/$pool.img")
  loops+=("$loop")
  if [[ $h == a && ${E2E_UPGRADE_BUSY:-} == 1 ]]; then
    dmsetup remove -f e2e-moves-slow 2>/dev/null || true
    # No udev runs in here: dmsetup makes the device's node itself.
    dmsetup create --noudevrules --noudevsync e2e-moves-slow \
      --table "0 $(blockdev --getsz "$loop") delay $loop 0 0 $loop 0 0"
    dmsetup mknodes e2e-moves-slow
    # ZFS takes a loop device as it is, and would partition a mapped one.
    loop=$(losetup -f --show --direct-io=on /dev/mapper/e2e-moves-slow)
    slow_loop=$loop
    slow_on=$(losetup -j "/srv/$pool.img" -O NAME -n | head -n 1)
  fi
  zpool create -f -o ashift=12 -O compression=zstd -O atime=off -O mountpoint=none "$pool" "$loop"
  # As the installer lays it out: machines' encryption roots under <pool>/m, the data dir
  # (images, spools) on <pool>/srv.
  zfs create -o mountpoint=none "$pool/m"
  zfs create -o mountpoint="/srv/e2e/$h" "$pool/srv"
done
if [[ $WITH_ZFS != yes ]]; then
  echo "e2e-moves: no /dev/zfs: machines' own data stays in the data dir"
fi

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
# The busy row's stream and the quiet row's idle connection, on the fleet's network
# (diagnostics on a failure).
tcpdump -i e2e-br -nn -e -U -w /tmp/echo.pcap 'tcp port 9000 or tcp port 9002' 2>/dev/null &
dump_pid=$!
# Run by the control plane at a reset, before the machine is deleted.
export E2E_DIAG='
  for h in a b; do
    echo "== diag: host $h"
    ip netns exec "e2e-$h" ip route get "$DIAG_ADDR"
    ip netns exec "e2e-$h" ip -br addr | grep -F "$DIAG_ADDR"
    ip netns exec "e2e-$h" ss -tanpe "( sport = :$DIAG_PORT or dport = :$DIAG_PORT )"
    ip netns exec "e2e-$h" bridge fdb show br mbr0 | grep -v permanent
    ip netns exec "e2e-$h" ip neigh show dev mbr0
    ip netns exec "e2e-$h" ip -br link show master mbr0
    ip netns exec "e2e-$h" conntrack -L -p tcp --dport "$DIAG_PORT" 2>/dev/null
  done
  echo "== diag: the client"
  ip route get "$DIAG_ADDR"; ss -tanpe "( dport = :$DIAG_PORT )"
  echo "== diag: the flow on the fleet network (last 60 packets)"
  tcpdump -nn -e -r /tmp/echo.pcap "host $DIAG_ADDR and tcp port $DIAG_PORT" 2>/dev/null | tail -n 60
  echo "== diag: sandboxes"
  ps -eo pid,etimes,args | grep -E "runsc.*(boot|sandbox|gofer)" | grep -v grep | cut -c1-200
'

target/debug/examples/e2e_moves 10.99.0.1:8080 "$IMAGE" "$WITH_VM" &
cp_pid=$!
pids+=("$cp_pid")
sleep 1
for h in "${HOSTS[@]}"; do
  echo me_e2e > "/tmp/enroll-$h"
  # The pool is on a loop file, not LUKS: the data and state dirs are in the clear here.
  storage=(--allow-unencrypted)
  if [[ $WITH_ZFS == yes ]]; then
    storage+=(--zfs-root "e2e-moves-$h/m")
  fi
  mkdir -p "/sys/fs/cgroup/e2e-$h-daemon"
  # machined takes plain HTTP from a loopback control plane only.
  ip netns exec "e2e-$h" target/debug/examples/e2e_moves forward 127.0.0.1:8080 10.99.0.1:8080 &
  pids+=("$!")
  # Each machined in its own network and mount namespace: its own nftables, bridge and
  # machines' netns names (one machine id is on both hosts during a move). `ip netns exec`
  # mounts a fresh /sys, so cgroup2 goes back on it; each takes its own cgroup parent.
  ip netns exec "e2e-$h" unshare --mount --propagation private -- bash -c '
      mount -t cgroup2 none /sys/fs/cgroup
      echo $$ > "/sys/fs/cgroup/$0-daemon/cgroup.procs"
      mkdir -p /run/netns && mount -t tmpfs tmpfs /run/netns
      # A VM that moves names its files by their paths: the same on every host.
      mount --bind "/srv/$1" /srv/e2e/host && mount --bind "/var/lib/$1" /var/lib/e2e/host
      shift
      # Updated, it exits and is started again after 2 s, as systemd does (RestartSec); ended by
      # the build that takes over (takeover.rs), at once. Its machines keep running.
      [[ -z ${E2E_UPGRADES:-} ]] || while :; do
        # A new build that never starts (E2E_UPGRADE_BROKEN).
        while [[ -n ${E2E_UPGRADE_BROKEN:-} && -e /usr/local/bin/machined-a.prev ]] \
          && ! cmp -s /usr/local/bin/machined-a.prev /usr/local/bin/machined-a; do sleep 1; done
        "$@"; how=$?
        case $how in 0) sleep 2 ;; 137) ;; *) exit $how ;; esac
      done
      exec "$@"' "e2e-$h" "e2e/$h" \
    env RUST_LOG=info,machined=debug,machined_lazy=debug "/usr/local/bin/machined-$h" run \
      --control-plane http://127.0.0.1:8080 \
      --state-dir /var/lib/e2e/host \
      --data-dir /srv/e2e/host \
      --enroll-token-file "/tmp/enroll-$h" \
      --runtime gvisor \
      --lazy-volumes --nbd-netns /proc/1/ns/net "${storage[@]}" \
      --private-addr "${ADDR[$h]}" \
      --fleet-network 10.99.0.0/24 \
      --writeback-secs 1 \
      --move-dir "/dev/shm/e2e-moves-$h" \
      --cgroup-parent "e2e-$h" \
      --starve-after-secs "${E2E_STARVE_AFTER:-30}" \
      "${vm_args[@]}" >"/tmp/machined-$h.log" 2>&1 &
  pids+=("$!")
done

if [[ ${E2E_UPGRADE_BUSY:-} == 1 ]]; then
  rm -f /tmp/e2e-machines-up
  {
    until [[ -e /tmp/e2e-machines-up ]]; do sleep 1; done
    dmsetup suspend --noudevsync e2e-moves-slow
    dmsetup load e2e-moves-slow \
      --table "0 $(blockdev --getsz "$slow_on") delay $slow_on 0 0 $slow_on 0 20"
    dmsetup resume --noudevrules --noudevsync e2e-moves-slow
    echo "e2e-moves: host a's drives are slow from here: $(dmsetup table e2e-moves-slow)"
    sleep infinity
  } &
  pids+=("$!")
  for i in 1 2; do
    until [[ -e /tmp/e2e-machines-up ]]; do sleep 1; done && while :; do
      dd if=/dev/urandom of="/srv/e2e/a/busy$i" bs=1M count=48 conv=fsync,notrunc 2>/dev/null || sleep 1
    done &
    pids+=("$!")
  done
fi

status=0
# Whichever ends first: the control plane's verdict, or a machined dying.
wait -n "${pids[@]}" || status=$?
if kill -0 "$cp_pid" 2>/dev/null; then
  echo "FAIL: a machined exited"
  status=1
fi

if [[ -n ${E2E_UPGRADE_WATCH:-} && $WITH_ZFS == yes ]]; then
  echo "== the pool's writes (state, dirty, read, written, reads, writes, open, queued, waited, synced in ns)"
  tail -n +2 /proc/spl/kstat/zfs/e2e-moves-a/txgs | awk '{ $2 = int(($2 - b) / 1e9); print }' || true
fi

if [[ -n ${E2E_UPGRADE_FROM:-} ]]; then
  # What the kernel said of the disks while their machined was away.
  if dmesg | tail -n "+$((dmesg_from + 1))" | grep -E "I/O error|EXT4-fs (error|warning)|Remounting"; then
    echo "FAIL: a disk failed"
    status=1
  fi
  # What a new build said that didn't take over, or was taken back.
  dmesg | tail -n "+$((dmesg_from + 1))" | grep -F "machined: " || true
  # Answers the kernel couldn't match to a request: it drops the connection, and what was in
  # flight waits out its deadline (nbd.rs, KERNEL_SNDBUF).
  lost=$(dmesg | tail -n "+$((dmesg_from + 1))" | grep -cE "block nbd[0-9]+: (Double|Unexpected|Suspicious) reply|Connection timed out" || true)
  echo "e2e-moves: $lost answers the kernel didn't know"
  if [[ $lost -gt 0 && ${E2E_UPGRADE_SKIP_OLD:-} == 1 ]]; then
    echo "FAIL: disks lost their connection"
    status=1
  fi
fi

kill "$dump_pid" 2>/dev/null; wait "$dump_pid" 2>/dev/null
if [[ $status -ne 0 ]]; then
  echo "== the idle connection on the fleet's network"
  tcpdump -nn -e -v -r /tmp/echo.pcap 'tcp port 9002' 2>/dev/null | tail -n 80
  echo "== the stream on the fleet's network (its last packets, and its flags)"
  tcpdump -nn -e -r /tmp/echo.pcap 'tcp port 9000' 2>/dev/null | tail -n 40
  tcpdump -nn -e -r /tmp/echo.pcap 'tcp port 9000 and (tcp[tcpflags] & (tcp-syn|tcp-fin|tcp-rst) != 0)' 2>/dev/null | tail -n 20
  for h in "${HOSTS[@]}"; do
    echo "== host $h's conntrack (ports 9000 and 9002)"
    ip netns exec "e2e-$h" conntrack -L -p tcp --dport 9000 2>/dev/null
    ip netns exec "e2e-$h" conntrack -L -p tcp --dport 9002 2>/dev/null
  done
fi

for h in "${HOSTS[@]}"; do
  echo "== machined $h's log (last 150 lines)"
  tail -n 150 "/tmp/machined-$h.log"
  for f in "/var/lib/e2e/$h"/runsc-logs/*.log "/var/lib/e2e/$h"/vm-logs/*.log; do
    [[ -s "$f" ]] && { echo "== $f"; tail -n 30 "$f"; }
  done
done

# Keys, tokens and presigned URLs are never logged.
for id in m_e2emoves9 m_e2emoves10 m_e2emoves11 m_e2emoves12; do
  key=$(printf '%s' "$id$id$id$id" | head -c 32 | base64)
  if grep -qF "$key" /tmp/machined-*.log; then
    echo "FAIL: a disk key was logged"
    status=1
  fi
done
# The account's chunk key ([9; 32]).
if grep -qF "$(head -c 32 /dev/zero | tr '\0' '\t' | base64)" /tmp/machined-*.log; then
  echo "FAIL: a chunk key was logged"
  status=1
fi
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

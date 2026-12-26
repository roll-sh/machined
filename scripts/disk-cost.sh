#!/usr/bin/env bash
# What a host spends on its machines' disks beside the machines' own work (Linux, root):
#
#   sudo -E scripts/disk-cost.sh [machines]
#
# Two kinds of work, each a fixed amount, in ext4s on lazy volumes kept as machined keeps them (a
# ZFS pool on LUKS, an encrypted dataset a machine): builds (cargo, over and over after small
# changes), and small saves (a database and a log). `DATASET` and `DATA` set how the datasets of
# machines and of the cache are made (`zfs create` options), `WRITEBACK_SECS` how often.
set -euo pipefail
cd "$(dirname "$0")/.."
machines=${1:-2}
work=/srv/disk-cost
pool=disk-cost
DATASET=${DATASET:--o compression=lz4 -o recordsize=32K}
DATA=${DATA:-}

cleanup() {
  for m in "$work"/data/mnt*; do umount -l "$m" 2>/dev/null || true; done
  zpool destroy -f "$pool" 2>/dev/null || true
  cryptsetup close "$pool" 2>/dev/null || true
  [[ -z ${loop:-} ]] || losetup -d "$loop" 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

cargo build --release -p machined-lazy --example disk_cost
mkdir -p "$work"
truncate -s 40G "$work/disk.img"
loop=$(losetup -f --show "$work/disk.img")
head -c 32 /dev/urandom > "$work/key"
cryptsetup luksFormat -q --type luks2 --pbkdf pbkdf2 --pbkdf-force-iterations 1000 "$loop" "$work/key"
cryptsetup open --key-file "$work/key" "$loop" "$pool"
modprobe zfs
echo $((1 << 30)) > /sys/module/zfs/parameters/zfs_arc_max
zpool create -f -o ashift=12 -O compression=zstd -O atime=off -O mountpoint=none "$pool" "/dev/mapper/$pool"
zfs create -o mountpoint=none "$pool/m"

measure() {
  echo "== $1 ($machines machines; $DATASET; $DATA)"
  zfs create -o mountpoint="$work/data" $DATA "$pool/srv"
  for ((n = 0; n < machines; n++)); do
    zfs create -o encryption=aes-256-gcm -o keyformat=raw -o keylocation="file://$work/key" \
      -o mountpoint="$work/m/$n" $DATASET "$pool/m/$n"
  done
  perf record -q -a -g -F 199 -o "$work/perf" -- true 2>/dev/null
  perf record -q -a -F 199 -o "$work/perf" 2>/dev/null & perf=$!
  target/release/examples/disk_cost "$work/m" "$work/data" "$(basename "$loop")" "$machines" "$2"
  kill -INT $perf; wait $perf || true
  perf report -i "$work/perf" --stdio --sort comm,symbol --comms disk_cost,tokio-rt-worker 2>/dev/null | grep -v '^#' | grep . | head -40 | sed 's/^/disk_cost: P /'
  perf report -i "$work/perf" --stdio --sort comm 2>/dev/null | grep -v '^#' | grep . | head -14 | sed 's/^/disk_cost: C /'
  perf report -i "$work/perf" --stdio --sort symbol --comms z_wr_iss,z_wr_int,kworker 2>/dev/null | grep -v '^#' | grep . | head -14 | sed 's/^/disk_cost: Z /'
  for ((n = 0; n < machines; n++)); do zfs destroy -r -f "$pool/m/$n"; done
  sleep 2
  zfs destroy -r -f "$pool/srv"
}

export SOURCE="$PWD"
measure builds '
  git clone -q "$SOURCE" src && cd src
  export CARGO_TARGET_DIR=$PWD/target CARGO_BUILD_JOBS=2 CARGO_TERM_QUIET=true
  cargo build --offline -p machined-lazy --example lazy_bench
  for i in 1 2 3 4 5 6; do
    echo "// $i" >> crates/machined-lazy/src/lib.rs
    cargo build --offline -p machined-lazy --example lazy_bench
    git commit -qam "$i"
    sleep 5
  done
  rm -rf target'
measure "small saves" '
  python3 - <<P
import os, sqlite3, time, random
db = sqlite3.connect("state.db"); db.execute("pragma journal_mode=wal"); db.execute("create table t (k integer primary key, v blob)")
log = open("log", "ab", 0)
for i in range(1200):
    db.execute("insert or replace into t values (?, ?)", (random.randrange(20000), os.urandom(400))); db.commit()
    log.write(b"a line of a log that says what happened\n" * 3)
    if i % 10 == 0: os.fsync(log.fileno())
    if i % 5 == 0:
        open("tmp-%d" % (i % 200), "wb").write(os.urandom(6000))
        if i > 200: os.unlink("tmp-%d" % ((i - 100) % 200)) if os.path.exists("tmp-%d" % ((i - 100) % 200)) else None
    time.sleep(0.1)
P'

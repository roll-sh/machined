#!/bin/bash
# What a pool on dm-crypt costs its writers while the processors are full.
set -uo pipefail
N=$(nproc)
if modprobe brd rd_nr=1 rd_size=6291456 2>/dev/null && [ -b /dev/ram0 ]; then D=/dev/ram0
else mkdir -p /ram; mount -t tmpfs -o size=7g tmpfs /ram; truncate -s 6G /ram/d; D=$(losetup -f --show --direct-io=on /ram/d || losetup -f --show /ram/d); fi
R=$(basename "$D"); echo "LAB drive $D"
CG=/sys/fs/cgroup
say() { echo "LAB $*"; }
stat() { awk -v d="$1" '$3==d {print $8, $11}' /proc/diskstats; } # writes done, ms writing
one() { # name crypt(no|wq|direct) compression recordsize hogs
  local name=$1 crypt=$2 comp=$3 rs=$4 hogs=$5 dev=$D dm=
  dd if=/dev/zero of=$D bs=1M count=64 status=none
  if [ $crypt != no ]; then
    local fl=(); [ $crypt = direct ] && fl=(--perf-no_read_workqueue --perf-no_write_workqueue)
    echo -n pw | cryptsetup luksFormat -q --type luks2 --pbkdf pbkdf2 --pbkdf-force-iterations 1000 --sector-size 4096 $D -
    echo -n pw | cryptsetup open "${fl[@]}" $D lab -d - ; dev=/dev/mapper/lab; dm=$(basename "$(readlink -f $dev)")
  fi
  echo passpass > /tmp/k
  zpool create -f -o ashift=12 -O atime=off -O mountpoint=none lab $dev
  zfs create -o encryption=aes-256-gcm -o keyformat=passphrase -o keylocation=file:///tmp/k -o compression=$comp -o recordsize=$rs lab/m
  for i in 1 2 3 4 5 6; do zfs create -o mountpoint=/mnt/l$i lab/m/$i; done
  mkdir -p $CG/hogs $CG/io; echo 100 > $CG/hogs/cpu.weight; echo 100 > $CG/io/cpu.weight
  if [ $hogs = 1 ]; then for i in $(seq $((N*3))); do ( echo $BASHPID > $CG/hogs/cgroup.procs; exec sh -c 'while :; do :; done' ) & done; fi
  sleep 3; local w0=($(stat $R)) c0=(0 0); [ -n "$dm" ] && c0=($(stat $dm))
  ( echo $BASHPID > $CG/io/cgroup.procs
    fio --group_reporting --output-format=json --time_based --runtime=40 --ioengine=psync --buffer_compress_percentage=50 --refill_buffers \
      --name=small --directory=/mnt/l1:/mnt/l2:/mnt/l3:/mnt/l4 --numjobs=4 --size=128m --rw=randwrite --bs=16k --fsync=8 --rate_iops=150 \
      --name=stream --directory=/mnt/l5:/mnt/l6 --numjobs=2 --size=300m --rw=write --bs=128k --rate=12m > /tmp/fio.json ) 2>/tmp/fio.err
  local w1=($(stat $R)) c1=(0 0); [ -n "$dm" ] && c1=($(stat $dm))
  local txg; txg=$(awk 'NR>2 && $3=="C" {s=$12/1e6; t=($9+$10+$11+$12)/1e6; n++; a+=s; if(s>m)m=s} END{printf "%.0f/%.0f ms (%d)", a/n, m, n}' /proc/spl/kstat/zfs/lab/txgs)
  local lat; lat=$(jq -r '[.jobs[]|select(.jobname=="small")][0].sync.lat_ns|"mean \(.mean/1e6*10|round/10) p90 \(.percentile["90.000000"]/1e6*10|round/10) p99 \(.percentile["99.000000"]/1e6*10|round/10) max \(.max/1e6|round)"' /tmp/fio.json)
  local dw=$((c1[0]-c0[0])) dl=-; [ $dw -gt 0 ] && dl=$(awk "BEGIN{printf \"%.2f\", (${c1[1]}-${c0[1]})/$dw}")
  say "$(printf '%-28s' "$name") fsync ms: $lat | pool round mean/max: $txg | write under the pool $dl ms, on the drive $(awk "BEGIN{printf \"%.2f\", (${w1[1]}-${w0[1]})/(${w1[0]}-${w0[0]}+1)}") ms"
  pkill -f 'while :; do :; done'; wait 2>/dev/null
  zpool destroy -f lab; [ $crypt != no ] && cryptsetup close lab; wipefs -aq $D
}
echo 200 > /sys/module/zfs/parameters/zfs_txg_history
say "kernel $(uname -r) $(zfs version | head -1) cores $N"
for round in 1 2; do
  say "round $round"
  one "idle, as live (zstd 128K)" direct zstd 128K 0
  one "full, as live (zstd 128K)" direct zstd 128K 1
  one "full, no dm-crypt" no zstd 128K 1
  one "full, dm-crypt's workers" wq zstd 128K 1
  one "full, new (lz4 32K)" direct lz4 32K 1
  one "full, zstd 32K" direct zstd 32K 1
  echo 10 > /sys/module/zfs/parameters/zfs_vdev_async_write_min_active
  one "full, live, 10 writes at once" direct zstd 128K 1
  echo 2 > /sys/module/zfs/parameters/zfs_vdev_async_write_min_active
done

#!/bin/bash
# In the VM: the server's swap (deploy/install.sh), and one group of processes out of memory.
variant=$1
exec > /dev/ttyS0 2>&1
set -x
uname -r
mdadm --create /dev/md9 --level=1 --raid-devices=2 --assume-clean --run /dev/vdb /dev/vdc
mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 /dev/md9
mkdir -p /sys-drive && mount /dev/md9 /sys-drive
echo Y > /sys/module/zswap/parameters/enabled
echo zstd > /sys/module/zswap/parameters/compressor
echo 20 > /sys/module/zswap/parameters/max_pool_percent
f=/sys-drive/swap.img
crypt() {
  cryptsetup open --type plain --cipher aes-xts-plain64 --key-size 512 --key-file /dev/urandom "$1" machined-swap
  mkswap -q /dev/mapper/machined-swap
  swapon --discard --priority 10 /dev/mapper/machined-swap
}
case $variant in
  server) fallocate -l 8G $f; crypt $f ;;
  direct) fallocate -l 8G $f; crypt "$(losetup -f --show --direct-io=on $f)" ;;
  extents)
    # The file's own blocks, without the file system in between.
    fallocate -l 8G $f; sync
    filefrag -b4096 -v $f | awk '/^ *[0-9]+:/ { gsub(/[.:]/, " "); print $4, $6 }' > /tmp/x
    at=0
    while read -r start len; do
      echo "$at $((len * 8)) linear /dev/md9 $((start * 8))"; at=$((at + len * 8))
    done < /tmp/x > /tmp/table
    wc -l /tmp/table; head -3 /tmp/table
    dmsetup create machined-swap-blocks < /tmp/table; crypt /dev/mapper/machined-swap-blocks ;;
  none) ;;
esac
losetup -a -l; cat /proc/swaps
cg=/sys/fs/cgroup/thrash
echo "+memory +io" > /sys/fs/cgroup/cgroup.subtree_control
mkdir $cg
echo $((1024 << 20)) > $cg/memory.max
echo $((921 << 20)) > $cg/memory.high
echo $((1024 << 20)) > $cg/memory.swap.max
set +x
echo "== calm"
/cid/waits /sys-drive/probe 20
echo "== one group out of memory ($variant)"
( echo $BASHPID > $cg/cgroup.procs; exec /cid/thrash 1700 8 ) &
( while sleep 20; do
    echo "-- up $(cut -d' ' -f1 /proc/uptime) load $(cut -d' ' -f1-4 /proc/loadavg) swap_mib $(( $(cat $cg/memory.swap.current) >> 20 )) $(grep some $cg/memory.pressure) $(grep -E '^(Dirty|Writeback):' /proc/meminfo | tr -s ' ' | tr '\n' ' ')"
  done ) &
( sleep 90
  echo "== what waits"
  for p in /proc/[0-9]*; do
    [ "$(awk '{print $3}' $p/stat 2>/dev/null)" = D ] && echo "$(cat $p/comm) $(tr '\n' ' ' < $p/stack | cut -c1-600)"
  done ) &
sleep 5
/cid/waits /sys-drive/probe 240
echo "== after"
cat $cg/memory.events
grep -E '^(pswpin|pswpout|zswpin|zswpout|zswpwb)' /proc/vmstat
dmesg | grep -i 'blocked for\|error\|hung' | tail
echo FINISHED
poweroff -f

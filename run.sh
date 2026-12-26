#!/bin/bash
# run.sh <variant>: boots Ubuntu 24.04 (kernel 6.8, as on the server) in a VM and runs guest.sh.
set -euo pipefail
v=$1
sudo apt-get update -qq
sudo apt-get install -y -qq qemu-system-x86 qemu-utils cloud-image-utils >/dev/null
sudo chmod 666 /dev/kvm
curl -fsSL -o base.img https://cloud-images.ubuntu.com/noble/current/noble-server-cloudimg-amd64.img
qemu-img resize -q base.img 12G
mkdir -p cid
gcc -O2 -static -pthread -o cid/thrash thrash.c
gcc -O2 -static -o cid/waits waits.c
cp guest.sh cid/
truncate -s 64M files.img
mkfs.ext4 -q -L files -d cid files.img
for d in b c; do truncate -s 20G d$d.img; done
cat > user-data <<Y
#cloud-config
packages: [mdadm, cryptsetup-bin]
runcmd:
  - mkdir -p /cid
  - mount /dev/disk/by-label/files /cid
  - bash /cid/guest.sh $v
Y
echo 'instance-id: x' > meta-data
cloud-localds seed.img user-data meta-data
# Drives of 300 MB/s and 20000 writes a second.
t=throttling.bps-total=300000000,throttling.iops-total=20000
timeout 1500 qemu-system-x86_64 -enable-kvm -cpu host -smp 4 -m 6144 -display none -serial file:out.log -nic user \
  -drive file=base.img,if=virtio,cache=unsafe \
  -drive "file=db.img,if=virtio,format=raw,cache=none,aio=native,$t" \
  -drive "file=dc.img,if=virtio,format=raw,cache=none,aio=native,$t" \
  -drive file=files.img,if=virtio,format=raw \
  -drive file=seed.img,if=virtio,format=raw || true
sed -n '/uname -r/,$p' out.log | tr -d '\r'
grep -q FINISHED out.log

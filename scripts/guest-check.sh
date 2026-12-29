#!/usr/bin/env bash
# Inside deploy/kernel/check.sh's container: boots /kernel with machined-init as a server's VM boots
# it (the same disks, config and initramfs; QEMU without KVM in the VMM's place), with Docker's own
# image, /guest, as its root. Its command runs two containers and says how each step went.
set -euo pipefail

arch=$(uname -m)
work=$(mktemp -d)
cargo build --quiet --locked --release -p machined-init --target "$arch-unknown-linux-musl"

# The initramfs: init and the console it speaks to.
mkdir -p "$work/initramfs/dev"
cp "$CARGO_TARGET_DIR/$arch-unknown-linux-musl/release/machined-init" "$work/initramfs/init"
mknod "$work/initramfs/dev/console" c 5 1
(cd "$work/initramfs" && find . | cpio --quiet -o -H newc) > "$work/initramfs.cpio"

# What the guest runs, as root. Its one image is made of the guest's own files: nothing is pulled.
cat > "$work/steps" <<'STEPS'
set -e
step() { echo "guest-check: $*"; }
trap 'test $? = 0 || { step FAILED; tail -n 40 /var/log/dockerd.log; }' EXIT
i=0; until docker info >/dev/null 2>&1; do i=$((i + 1)); test $i -lt 120; sleep 1; done
step "docker answers, on $(uname -r)"
tar -C / -c bin sbin lib etc usr/bin usr/lib | docker import - guest >/dev/null
docker network create apart >/dev/null
docker run -d --name web --network apart -p 8080:80 guest nc -lk -p 80 -e echo hello >/dev/null
sleep 5
test "$(docker run --rm --network apart guest nc -w 20 web 80 </dev/null)" = hello
step "one container reaches the other by name"
test "$(nc -w 20 10.0.2.15 8080 </dev/null)" = hello
step "a published port answers"
docker run --rm guest nc -w 20 -z 10.0.2.2 9
step "a container reaches past the machine"
step PASSED
STEPS
perl -MJSON::PP -0777 -e '
  my $json = encode_json({ hostname => "check", home => "/home/agent", uid => 0, gid => 0,
    command => ["/bin/sh", "-c", <STDIN>], env => [["PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"]] });
  my $disk = "MCHNCFG1" . pack("V", length $json) . $json;
  print $disk, "\0" x (-length($disk) % 512);
' < "$work/steps" > "$work/config.img"

mkfs.ext4 -q -d /guest "$work/root.img" 1G
mkfs.ext4 -q "$work/scratch.img" 1G
mkfs.ext4 -q "$work/home.img" 4G

disk() { echo "-drive if=none,format=raw,id=$1,file=$work/$1.img$2 -device virtio-blk-pci,drive=$1,serial=machined-$1"; }
case "$arch" in
  x86_64) machine=q35 ;;
  *) machine=virt ;;
esac
# Something to reach from a container: QEMU hands what's sent to 10.0.2.2 to this port here.
nc_port() { perl -MIO::Socket::INET -e 'my $s = IO::Socket::INET->new(Listen => 5, LocalAddr => "127.0.0.1", LocalPort => 9, ReuseAddr => 1) or die; while (my $c = $s->accept) { close $c }'; }
nc_port & trap 'kill %1 2>/dev/null; rm -rf "$work"' EXIT

# QEMU's own power switch isn't the VMM's, and this kernel knows only that one: QEMU is ended once
# the guest says it's done.
# shellcheck disable=SC2046
timeout 1200 "qemu-system-$arch" -M "$machine" -cpu max -smp 2 -m 2G -nodefaults -no-reboot -display none \
  -kernel /kernel -initrd "$work/initramfs.cpio" \
  -append "console=hvc0 quiet panic=-1 ip=10.0.2.15::10.0.2.2:255.255.255.0::eth0:off:10.0.2.3" \
  $(disk root ,readonly=on) $(disk scratch "") $(disk home "") $(disk config ,readonly=on) \
  -netdev user,id=net -device virtio-net-pci,netdev=net,romfile= \
  -device virtio-rng-pci \
  -device virtio-serial-pci -chardev stdio,id=console -device virtconsole,chardev=console \
  -pidfile "$work/qemu.pid" </dev/null | tee "$work/console" &
until grep -qs 'powering off' "$work/console" || ! kill -0 $! 2>/dev/null; do sleep 1; done
kill "$(cat "$work/qemu.pid")" 2>/dev/null || true
grep -q "guest-check: PASSED" "$work/console" || { echo "this kernel can't run Docker's networks: see above" >&2; exit 1; }

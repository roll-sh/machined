#!/usr/bin/env bash
# Installs machined on an Ubuntu 24.04 server (OVH eco): runsc (a pinned gVisor release,
# checksum-checked), nftables, iproute2, xfsprogs and e2fsprogs, the machined binary and its
# systemd unit. When the server has KVM it also installs the VM tier: pinned, checksum-checked
# cloud-hypervisor and ch-remote, the guest kernel, and machined-init from the bundle, and turns
# the tier on (MACHINED_VM=1); --no-vm leaves it off.
#
#   MACHINED_CONTROL_PLANE=https://machines.roll.sh MACHINED_ENROLL_TOKEN=me_… \
#     install.sh [--binary ./machined] [--allow-unencrypted] [--no-vm] \
#       [--zfs-free-space | --zfs-disks "/dev/nvme1n1 /dev/nvme2n1" [--zfs-wipe]] \
#       [--private-addr 10.1.0.5/16 [--private-iface eno2]] [--fleet-network 10.0.0.0/8] \
#       [--gateway 10.1.255.1 [--via-gateway 10.63.0.0/16]] [--aws] [--ksm]
#
# --ksm (VM tier only) turns on the kernel's samepage merging and marks VMs' memory mergeable
# (MACHINED_KSM=1), tuned to scan about 40 MB/s. It's off by default: merging pages across
# tenants is a side channel (README, "The VM tier"), so it's the fleet owner's call.
#
# An egress gateway (README, "Gateways") installs with --role gateway instead: no runsc, VMs or
# ZFS; nftables, keepalived, conntrackd and WireGuard, `machined gateway config` for the pair's
# keepalived.conf and conntrackd.conf, and machined-gateway.service.
#
#   MACHINED_CONTROL_PLANE=… MACHINED_ENROLL_TOKEN=me_… [MACHINED_WIREGUARD_KEY=…] \
#     install.sh --role gateway --site gra --private-addr 10.1.255.2/16 --private-iface eno2 \
#       --vip 10.1.255.1/16 --peer 10.1.255.3 --router-id gra-1 [--priority 150] \
#       --public-iface eno2 --public-addr 203.0.113.10 [--public-gateway 203.0.113.9]
#
# Both gateways of a pair answer AWS hosts' tunnels at the one public address, so they hold
# the same WireGuard key: the first install makes it; give it to the second through
# MACHINED_WIREGUARD_KEY (from the environment only; it's written to
# /etc/wireguard/wg-roll.key, 0600, and never printed). The higher --priority starts primary.
#
# Lazy volumes and moves (README, "Lazy volumes" and "Moves") need ZFS and the private network:
# - --zfs-free-space: the pool's devices are a data partition (GPT name machined-data) made in
#   the largest free region of each disk the system is on: OVH's install (machines' install
#   route) puts the system on a small RAID1 and leaves the rest of every disk unpartitioned.
#   --zfs-disks names the devices instead (whole disks or partitions; ones that hold
#   partitions or a filesystem are refused unless --zfs-wipe).
# - Each device is LUKS2 (aes-xts, 4 KiB sectors), keyed by the control plane: the installer
#   enrolls first (machined disk open), and the host's disk key (POST /v1/hosts/disk-key with
#   its token) goes to cryptsetup on stdin, never to a disk. The pool `fleet` (a mirror of two,
#   else a stripe; zstd, ashift 12; cachefile=none) sits on the opened devices. At every boot
#   machined-disks.service fetches the key again, opens them and imports the pool before
#   machined starts; a revoked host gets no key, so its disks stay closed and machined down.
# - On it: fleet/srv at /srv/machined (the data dir: images, the chunk cache, mountpoints),
#   fleet/state at /var/lib/machined (the state dir: machines' env, output and runsc state),
#   fleet/m (machines' own data, each in a natively encrypted dataset with its own key from
#   the control plane), and fleet/reserve, holding 5 % back so the pool never reaches 100 %.
#   The host's token stays in /etc/machined/host.json (0600), outside them: it's what fetches
#   the key. machines' disks are lazy volumes (NBD, nbds_max 4096) written back to object
#   storage. ZFS's ARC is capped at 8 GB so it never competes with machines. An existing pool
#   `fleet` is used as it is (it must be on machined's LUKS devices).
# - --private-addr: the server's address on the vRack (OVH) or WireGuard (AWS). The move
#   listener binds there (port 7443), and accepts only --fleet-network addresses. With
#   --private-iface the address is configured on that interface (netplan) if it isn't yet.
# - --gateway: the site's gateway pair's address on the private network (their VIP): fleet
#   machines' traffic leaves through the pair's public address, which moves (README,
#   "Gateways"). --via-gateway names private ranges only the gateways reach (the AWS hosts'
#   tunnel network, from an OVH host).
# - --aws: the server is an AWS instance: machined watches for spot interruptions, and its
#   private network is a WireGuard tunnel to its site's gateways. The installer makes the
#   tunnel's interface wg-roll with --private-addr (a /32 in the tunnel network), and its key
#   on this server (/etc/wireguard/wg-roll.key, 0600); only the public key leaves, in the
#   facts. The gateways' peer comes from the control plane. --gateway is then the VIP reached
#   through the tunnel, and --via-gateway the vRack's range. Without --zfs-disks the pool is
#   made on the instance's one empty disk, whatever it's called. What machines send is limited
#   (2 GB as it comes, then 1 MB a second for all of them together): AWS bills it by the GB.
#
# Host swap (README, "Memory"): zswap, and an encrypted swap file on the system disk
# (/var/lib/machined-swap/swap.img, --swap-gb, default half the memory up to 64; 0 for none).
# Its dm-crypt key is random at every boot and never written down, so nothing a machine swapped
# outlives a reboot. With swap, shared machines slow down at memory.high instead of dying at
# their limit; without it machined sets no memory.high.
#
# It runs from the bundle deploy/bundle.sh makes (machined, machined-init, this script and
# machined.service side by side); --binary defaults to the machined beside it. The enrollment token comes only from the
# environment, never the command line, and goes to /etc/machined/enroll-token (0600) without
# being printed; machined deletes it once enrolled.
#
# machined refuses a data or state dir that isn't encrypted at rest: without ZFS they must be
# on dm-crypt already. --allow-unencrypted lifts that, for development only.
set -euo pipefail

RUNSC_VERSION=20261116.0
RUNSC_SHA512_x86_64=a34261504066142b6c1cc4d1813bb2d092761675416e350edc98c4cc66469b63b6f41acdeed09681b6c717c00e80e437f5f2f9c8d37705b8a9260632867c2b7d
RUNSC_SHA512_aarch64=4f95f25e09e856dd868e05a1ea5ee394bbe0ad0843ece141d161ac592385ee61eb654575c3b71fc6eab974eaa51028ed1a736f4821b4d462c3470b1e6616d5f3

# The VM tier: Cloud Hypervisor's static release builds, and the guest kernel it publishes
# (github.com/cloud-hypervisor/linux, built from ch_defconfig). sha512 of each asset.
CH_VERSION=v55.0
CH_ASSET_x86_64=cloud-hypervisor-static
CH_ASSET_aarch64=cloud-hypervisor-static-aarch64
CH_SHA512_x86_64=9f7713acde4821e4d42904285fd682cd5eb2737725ef3d999e5ee43a5cec7000b80f08d170f39808f2e833479eaa37ae7b4572dddde739a926257787869d4405
CH_SHA512_aarch64=2df51c7a6c6f0c0f292b784614968a37ba0d13076f944a8109a9541239fabd44d62d709ffdd9ee80875450c09be691473e8a0753909aebfe7b804f67b56758f0
CH_REMOTE_ASSET_x86_64=ch-remote-static
CH_REMOTE_ASSET_aarch64=ch-remote-static-aarch64
CH_REMOTE_SHA512_x86_64=c6bf491e370aafc1f29621bbd53860b4b58d73bf49a108b000ffd4031ca01b51445a3371aa9001ea57b1ad3be8465c4c18463f63fa1b8d42fcfbeef064035071
CH_REMOTE_SHA512_aarch64=b7c62a47a80432f785571dca65227889c717d6e0bb7067b019f31d3e654dbb7a897c29e55ee5a6507d5d869ce2f4160dd2ec3c7ad9a80885ec3ec4a764d69300
KERNEL_RELEASE=ch-release-v7.2.8-20261125
KERNEL_ASSET_x86_64=vmlinux-x86_64
KERNEL_ASSET_aarch64=Image-arm64
KERNEL_SHA512_x86_64=903ae2fa025236270188d416f676b05b38e241f7bf029b61eb593d43f9d126276c98d21f291599f86221912d4f1ec7848ed42f928b99665b5e526eea69f7b3e2
KERNEL_SHA512_aarch64=a5228e3cb81aa43476dde597cca76c117ad7ca164c59316008d785b00a4a6797c1949870b68846427fa40548a89769a201396b810931a12d002a95af70296925

here=$(cd "$(dirname "$0")" && pwd)
binary="$here/machined" args="" want_vm=1
zfs_disks="" zfs_free_space=0 zfs_wipe=0 private_addr="" private_iface="" fleet_network="10.0.0.0/8" aws=0
swap_gb="" ksm=0
gateway="" via_gateway="" role=machines
site="" vip="" peer="" router_id="" priority=100 public_iface="" public_addr="" public_gateway=""
control_plane="${MACHINED_CONTROL_PLANE:-}" enroll_token="${MACHINED_ENROLL_TOKEN:-}"
wireguard_key="${MACHINED_WIREGUARD_KEY:-}"
unset MACHINED_ENROLL_TOKEN MACHINED_WIREGUARD_KEY
while [[ $# -gt 0 ]]; do
  case "$1" in
    --role) role="$2"; shift 2 ;;
    --gateway) gateway="$2"; shift 2 ;;
    --via-gateway) via_gateway="$2"; shift 2 ;;
    --site) site="$2"; shift 2 ;;
    --vip) vip="$2"; shift 2 ;;
    --peer) peer="$2"; shift 2 ;;
    --router-id) router_id="$2"; shift 2 ;;
    --priority) priority="$2"; shift 2 ;;
    --public-iface) public_iface="$2"; shift 2 ;;
    --public-addr) public_addr="$2"; shift 2 ;;
    --public-gateway) public_gateway="$2"; shift 2 ;;
    --binary) binary="$2"; shift 2 ;;
    --allow-unencrypted) args="--allow-unencrypted"; shift ;;
    --no-vm) want_vm=0; shift ;;
    --zfs-disks) zfs_disks="$2"; shift 2 ;;
    --zfs-wipe) zfs_wipe=1; shift ;;
    --zfs-free-space) zfs_free_space=1; shift ;;
    --private-addr) private_addr="$2"; shift 2 ;;
    --private-iface) private_iface="$2"; shift 2 ;;
    --fleet-network) fleet_network="$2"; shift 2 ;;
    --aws) aws=1; shift ;;
    --swap-gb) swap_gb="$2"; shift 2 ;;
    --ksm) ksm=1; shift ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ -f "$binary" ]] || { echo "no machined binary at $binary (--binary)" >&2; exit 2; }
[[ "$control_plane" =~ ^https?://[^[:space:]]+$ ]] \
  || { echo "MACHINED_CONTROL_PLANE must be the control plane's URL" >&2; exit 2; }
[[ -z "$private_addr" || "$private_addr" =~ ^[0-9]+(\.[0-9]+){3}(/[0-9]+)?$ ]] \
  || { echo "--private-addr must be an IPv4 address (with its /prefix)" >&2; exit 2; }
[[ "$fleet_network" =~ ^[0-9./,]+$ ]] || { echo "--fleet-network must be CIDRs" >&2; exit 2; }
ipv4='^[0-9]+(\.[0-9]+){3}$'
for v in gateway peer public_addr public_gateway; do
  [[ -z "${!v}" || "${!v}" =~ $ipv4 ]] || { echo "--${v//_/-} must be an IPv4 address" >&2; exit 2; }
done
[[ -z "$vip" || "$vip" =~ ^[0-9]+(\.[0-9]+){3}/[0-9]+$ ]] \
  || { echo "--vip must be an IPv4 address with its /prefix" >&2; exit 2; }
[[ -z "$via_gateway" || "$via_gateway" =~ ^[0-9./,]+$ ]] || { echo "--via-gateway must be CIDRs" >&2; exit 2; }
[[ "$priority" =~ ^[0-9]+$ ]] || { echo "--priority must be a number" >&2; exit 2; }
[[ -z "$swap_gb" || "$swap_gb" =~ ^[0-9]+$ ]] || { echo "--swap-gb must be a number" >&2; exit 2; }
[[ "$site$router_id$public_iface" =~ ^[A-Za-z0-9._-]*$ ]] \
  || { echo "--site, --router-id and --public-iface are names" >&2; exit 2; }
[[ -z "$wireguard_key" || "$wireguard_key" =~ ^[A-Za-z0-9+/]{43}=$ ]] \
  || { echo "MACHINED_WIREGUARD_KEY isn't a WireGuard key" >&2; exit 2; }
[[ -z "$gateway" || -n "$private_addr" ]] || { echo "--gateway needs --private-addr" >&2; exit 2; }
[[ -z "$zfs_disks" || $zfs_free_space -eq 0 ]] \
  || { echo "--zfs-free-space and --zfs-disks are either or" >&2; exit 2; }
[[ $EUID -eq 0 ]] || { echo "run as root" >&2; exit 1; }
. /etc/os-release
[[ "$ID" == ubuntu && "$VERSION_ID" == 24.04 ]] || echo "warning: tested on Ubuntu 24.04 only" >&2
export DEBIAN_FRONTEND=noninteractive

# configure_private: puts --private-addr on --private-iface (netplan) unless it's there.
configure_private() {
  local addr=${private_addr%/*}
  ip -4 -o addr show | grep -qw "inet $addr" && return 0
  [[ -n "$private_iface" ]] || { echo "$addr isn't on any interface; --private-iface to configure it" >&2; exit 2; }
  [[ "$private_addr" == */* ]] || { echo "--private-addr needs its /prefix to be configured" >&2; exit 2; }
  cat > /etc/netplan/60-machined-private.yaml <<NETPLAN
network:
  version: 2
  ethernets:
    $private_iface:
      addresses: [$private_addr]
NETPLAN
  chmod 600 /etc/netplan/60-machined-private.yaml
  netplan apply
}

# setup_wireguard <address/prefix or ""> <listen port or "">: the interface wg-roll, with a key
# made on this server (or MACHINED_WIREGUARD_KEY, a gateway pair's shared one) that never
# leaves it: wg-quick reads it from /etc/wireguard/wg-roll.key (0600), and only the public key
# is printed. No routes (Table = off): machined routes through the tunnel, and sets its peers.
setup_wireguard() {
  apt-get install -y -qq --no-install-recommends wireguard-tools
  install -d -m 0700 /etc/wireguard
  if [[ ! -s /etc/wireguard/wg-roll.key ]]; then
    (
      umask 077
      if [[ -n "$wireguard_key" ]]; then
        printf '%s\n' "$wireguard_key" > /etc/wireguard/wg-roll.key
      else
        wg genkey > /etc/wireguard/wg-roll.key
      fi
    )
  fi
  wireguard_key=""
  chmod 600 /etc/wireguard/wg-roll.key
  local conf
  conf=$(
    echo "[Interface]"
    [[ -n "$1" ]] && echo "Address = $1"
    [[ -n "$2" ]] && echo "ListenPort = $2"
    echo "Table = off"
    echo "PostUp = wg set %i private-key /etc/wireguard/wg-roll.key"
  )
  # Restarting the interface drops the peers machined set, so only when its config changes.
  if [[ "$(cat /etc/wireguard/wg-roll.conf 2>/dev/null)" != "$conf" ]]; then
    (umask 077; printf '%s\n' "$conf" > /etc/wireguard/wg-roll.conf)
    systemctl enable -q wg-quick@wg-roll
    systemctl restart wg-quick@wg-roll
  else
    systemctl enable -q --now wg-quick@wg-roll
  fi
  echo "wg-roll: public key $(wg pubkey < /etc/wireguard/wg-roll.key)"
}

# setup_swap: zswap (compressed in memory first) and an encrypted swap file behind it, on at
# every boot before machined starts (machined decides memory.high from whether there's swap).
setup_swap() {
  if [[ -z "$swap_gb" ]]; then
    local mem_gb
    mem_gb=$(awk '/^MemTotal:/ { print int($2 / 1048576) }' /proc/meminfo)
    swap_gb=$(( mem_gb / 2 > 64 ? 64 : mem_gb / 2 ))
  fi
  cat > /etc/tmpfiles.d/machined-zswap.conf <<'ZSWAP'
w /sys/module/zswap/parameters/enabled - - - - Y
w /sys/module/zswap/parameters/compressor - - - - zstd
w /sys/module/zswap/parameters/max_pool_percent - - - - 20
ZSWAP
  systemd-tmpfiles --create /etc/tmpfiles.d/machined-zswap.conf || echo "warning: zswap not enabled" >&2
  [[ $swap_gb -gt 0 ]] || return 0
  local file=/var/lib/machined-swap/swap.img
  install -d -m 0700 /var/lib/machined-swap
  if [[ ! -f $file || $(stat -c %s "$file") -ne $((swap_gb << 30)) ]]; then
    swapoff /dev/mapper/machined-swap 2>/dev/null || :
    cryptsetup close machined-swap 2>/dev/null || :
    rm -f "$file"
    # Allocated, not sparse: swap must never find its blocks missing on a full disk.
    fallocate -l "${swap_gb}G" "$file"
    chmod 0600 "$file"
  fi
  cat > /etc/systemd/system/machined-swap.service <<UNIT
[Unit]
Description=machined: encrypted host swap (a new random key every boot)
DefaultDependencies=no
After=local-fs.target
Before=machined.service swap.target
RequiresMountsFor=/var/lib/machined-swap

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/sbin/cryptsetup open --type plain --cipher aes-xts-plain64 --key-size 512 --key-file /dev/urandom $file machined-swap
ExecStart=/usr/sbin/mkswap -q /dev/mapper/machined-swap
ExecStart=/usr/sbin/swapon --discard --priority 10 /dev/mapper/machined-swap
ExecStop=/usr/sbin/swapoff /dev/mapper/machined-swap
ExecStop=/usr/sbin/cryptsetup close machined-swap

[Install]
WantedBy=multi-user.target
UNIT
  systemctl daemon-reload
  systemctl enable -q machined-swap
  systemctl restart machined-swap
}

# The host's enrollment: outside the state dir, which is encrypted with the key it fetches. A
# gateway holds no machines' data and keeps it in its state dir.
host_file=/etc/machined/host.json
[[ $role == gateway ]] && host_file=/var/lib/machined/host.json

# write_enroll_token: the one-use token, 0600, never printed.
write_enroll_token() {
  if [[ ! -f $host_file ]]; then
    [[ -n "$enroll_token" ]] || { echo "MACHINED_ENROLL_TOKEN is required to enroll" >&2; exit 2; }
    install -m 0600 /dev/null /etc/machined/enroll-token
    printf '%s\n' "$enroll_token" > /etc/machined/enroll-token
  fi
  enroll_token=""
}

if [[ $role == gateway ]]; then
  for v in site vip peer router_id public_iface public_addr private_addr; do
    [[ -n "${!v}" ]] || { echo "--role gateway needs --${v//_/-}" >&2; exit 2; }
  done
  apt-get update -qq
  apt-get install -y -qq --no-install-recommends nftables iproute2 keepalived conntrackd conntrack ca-certificates
  configure_private
  setup_wireguard "" 51820
  install -m 0755 "$binary" /usr/local/bin/machined
  install -D -m 0755 "$here/gateway-failover.sh" /usr/local/lib/machined/gateway-failover
  install -d -m 0700 /etc/machined /var/lib/machined
  install -d -m 0755 /etc/keepalived /etc/conntrackd
  /usr/local/bin/machined gateway config --public-iface "$public_iface" --public-addr "$public_addr" \
    --private-addr "${private_addr%/*}" --vip "$vip" --peer "$peer" --router-id "$router_id" \
    --priority "$priority"
  umask 077
  {
    echo "MACHINED_CONTROL_PLANE=$control_plane"
    echo "MACHINED_SITE=$site"
    echo "MACHINED_PUBLIC_IFACE=$public_iface"
    echo "MACHINED_PUBLIC_ADDR=$public_addr"
    echo "MACHINED_PRIVATE_ADDR=${private_addr%/*}"
    echo "MACHINED_GATEWAY_VIP=$vip"
    echo "MACHINED_WIREGUARD_IFACE=wg-roll"
    if [[ -n "$public_gateway" ]]; then echo "MACHINED_PUBLIC_GATEWAY=$public_gateway"; fi
  } > /etc/machined/gateway.env
  write_enroll_token
  install -m 0644 "$here/machined-gateway.service" /etc/systemd/system/machined-gateway.service
  systemctl daemon-reload
  systemctl enable -q --now nftables conntrackd keepalived machined-gateway
  systemctl restart conntrackd keepalived machined-gateway
  echo "machined gateway installed (site $site, $router_id); journalctl -u machined-gateway -f"
  exit 0
fi
[[ $role == machines ]] || { echo "--role is machines or gateway" >&2; exit 2; }

arch=$(uname -m)
sha_var="RUNSC_SHA512_$arch"
[[ -n "${!sha_var:-}" ]] || { echo "no runsc for $arch" >&2; exit 1; }

apt-get update -qq
apt-get install -y -qq --no-install-recommends nftables iproute2 xfsprogs e2fsprogs zstd ca-certificates curl \
  cryptsetup-bin fdisk
setup_swap
on_zfs=0
[[ -n "$zfs_disks" || $zfs_free_space -eq 1 || $aws -eq 1 ]] && on_zfs=1
if [[ $on_zfs -eq 1 ]]; then
  apt-get install -y -qq --no-install-recommends zfsutils-linux
  # `zfs mount -a` (machined-disks.service, at every boot) takes a lock in /etc/exports.d for
  # NFS shares; without the directory it logs a failure each time. Nothing here is shared.
  mkdir -p /etc/exports.d
fi
# machined and its token first: the ZFS host enrolls before its disks are made.
install -m 0755 "$binary" /usr/local/bin/machined
install -d -m 0700 /etc/machined
write_enroll_token

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -sSfL -o "$tmp/gvisor.tar.zstd" \
  "https://storage.googleapis.com/gvisor/releases/release/$RUNSC_VERSION/$arch/gvisor.tar.zstd"
echo "${!sha_var}  $tmp/gvisor.tar.zstd" | sha512sum -c --quiet -
# runsc runs its sidecars (gvisor_sentry, the gofers) from gvisor-bin/ beside it.
tar --zstd -xf "$tmp/gvisor.tar.zstd" -C "$tmp" runsc gvisor-bin
rm -rf /usr/local/bin/gvisor-bin
install -m 0755 "$tmp/runsc" /usr/local/bin/runsc
cp -a "$tmp/gvisor-bin" /usr/local/bin/gvisor-bin
runsc --version | head -1

# fetch <url> <sha512> <dest> <mode>: downloads into the temp dir, checks, installs.
fetch() {
  local name; name=$(basename "$1")
  curl -sSfL -o "$tmp/$name" "$1"
  echo "$2  $tmp/$name" | sha512sum -c --quiet -
  install -D -m "$4" "$tmp/$name" "$3"
}

# The VM tier, when the server has KVM and the bundle has machined-init.
vm=0
if [[ $want_vm -eq 1 ]]; then
  modprobe kvm_intel 2>/dev/null || modprobe kvm_amd 2>/dev/null || true
  if [[ ! -e /dev/kvm ]]; then
    echo "no /dev/kvm: the vm tier stays off" >&2
  elif [[ ! -f "$here/machined-init" ]]; then
    echo "the bundle has no machined-init: the vm tier stays off" >&2
  else
    a="CH_ASSET_$arch" s="CH_SHA512_$arch" ra="CH_REMOTE_ASSET_$arch" rs="CH_REMOTE_SHA512_$arch"
    ka="KERNEL_ASSET_$arch" ks="KERNEL_SHA512_$arch"
    ch=https://github.com/cloud-hypervisor/cloud-hypervisor/releases/download/$CH_VERSION
    fetch "$ch/${!a}" "${!s}" /usr/local/bin/cloud-hypervisor 0755
    fetch "$ch/${!ra}" "${!rs}" /usr/local/bin/ch-remote 0755
    # roll's own guest kernel (deploy/kernel) when the bundle has it: Docker in a VM has its
    # bridge. The bundle was checked whole before it was unpacked.
    if [[ -f "$here/vmlinux" ]]; then
      install -D -m 0644 "$here/vmlinux" /usr/local/lib/machined/vmlinux
    else
      fetch "https://github.com/cloud-hypervisor/linux/releases/download/$KERNEL_RELEASE/${!ka}" \
        "${!ks}" /usr/local/lib/machined/vmlinux 0644
    fi
    install -D -m 0755 "$here/machined-init" /usr/local/lib/machined/machined-init
    cloud-hypervisor --version
    vm=1
  fi
fi

# The pool never fills: fleet/reserve, an empty dataset, holds 5 % of it (at least 1 GiB) that
# nothing else can take, so a full pool is the control plane's 90 % alert and its moves, never
# a host whose every write fails. In an emergency the operator frees it:
#   zfs set refreservation=none fleet/reserve
# Each run sets it again from the pool's size (its own share counted: used + available).
reserve_pool() {
  local used avail total reserve
  used=$(zfs get -Hp -o value used fleet)
  avail=$(zfs get -Hp -o value available fleet)
  total=$((used + avail))
  reserve=$((total / 20))
  (( reserve < 1 << 30 )) && reserve=$((1 << 30))
  zfs list -H fleet/reserve >/dev/null 2>&1 \
    || zfs create -o mountpoint=none -o canmount=off fleet/reserve
  if ! zfs set refreservation="$reserve" fleet/reserve; then
    echo "warning: couldn't reserve $((reserve >> 30)) GiB of the pool (is it full?)" >&2
  fi
}

# data_partition <disk>: prints the disk's data partition (GPT name machined-data, type LUKS),
# making it once in the disk's largest free region (OVH also puts a config-drive partition at
# the end of one disk, so it isn't always the tail). A new one is wiped: whatever an earlier
# install left at that offset goes.
data_partition() {
  local disk=$1 part start end size sector
  part=$(sfdisk --dump "$disk" 2>/dev/null | awk '/name="machined-data"/ { print $1; exit }')
  if [[ -z "$part" ]]; then
    read -r start end < <(sfdisk --list-free "$disk" | awk '
      $1 ~ /^[0-9]+$/ && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ && $3 > best { best = $3; s = $1; e = $2 }
      END { print s + 0, e + 0 }')
    start=$(( (start + 2047) / 2048 * 2048 ))
    size=$(( (end + 1 - start) / 2048 * 2048 ))
    sector=$(blockdev --getss "$disk" 2>/dev/null || echo 512)
    if (( size <= 0 || size * sector < 64 << 30 )); then
      echo "$disk has under 64 GiB free for data: the system should take a small RAID1 and leave the rest unpartitioned" >&2
      return 2
    fi
    echo "start=$start, size=$size, type=CA7D7CCB-63ED-4C53-861C-1742536059CC, name=machined-data" \
      | sfdisk -q --append --no-reread "$disk" >&2
    # The disk is in use (the system's RAID): add the new partition without a re-read.
    partx -u "$disk" >&2 || partx -a "$disk" >&2 || :
    udevadm settle || :
    part=$(sfdisk --dump "$disk" | awk '/name="machined-data"/ { print $1; exit }')
    [[ -b "$part" ]] || { echo "the kernel doesn't see the new partition on $disk" >&2; return 1; }
    wipefs -q -a "$part"
  fi
  printf '%s' "$part"
}

# free_space_partitions: prints, space-separated, the data partition of every disk the root
# filesystem is on.
free_space_partitions() {
  local disk part
  for disk in $(lsblk -nrso NAME,TYPE "$(findmnt -no SOURCE /)" | awk '$2 == "disk" { print $1 }' | sort -u); do
    part=$(data_partition "/dev/$disk") || return $?
    printf '%s ' "$part"
  done
}

# empty_disk: the one disk with nothing on it (an AWS instance's data volume: which name it gets
# differs, and it may show up after the instance does).
empty_disk() {
  local d
  for _ in $(seq 60); do
    for d in $(lsblk -dnpro NAME,TYPE | awk '$2 == "disk" { print $1 }'); do
      if [[ $(lsblk -nro NAME "$d" | wc -l) -eq 1 && -z "$(lsblk -dnro FSTYPE "$d" | tr -d '[:space:]')" ]] \
          && ! blkid -p "$d" >/dev/null 2>&1; then
        printf '%s\n' "$d"
        return
      fi
    done
    sleep 1
  done
  echo "no empty disk for machines' data" >&2
  return 1
}

# make_pool: LUKS on each device (enrolling first: the key is the host's), and the pool on the
# opened devices.
make_pool() {
  local disks d mapped device_args=()
  read -r -a disks <<< "$zfs_disks"
  [[ ${#disks[@]} -gt 0 ]] || { echo "no devices for the pool" >&2; exit 2; }
  for d in "${disks[@]}"; do
    [[ -b "$d" ]] || { echo "$d isn't a block device" >&2; exit 2; }
    if ! cryptsetup isLuks "$d" && [[ -n "$(lsblk -nro FSTYPE "$d" | tr -d '[:space:]')" \
          || $(lsblk -nro NAME "$d" | wc -l) -gt 1 ]]; then
      [[ $zfs_wipe -eq 1 ]] || { echo "$d holds partitions or a filesystem; --zfs-wipe to use it anyway" >&2; exit 2; }
      wipefs -q -a "$d"
    fi
    device_args+=(--device "$d")
  done
  mapfile -t mapped < <(/usr/local/bin/machined disk open --control-plane "$control_plane" \
    --host-file "$host_file" --enroll-token-file /etc/machined/enroll-token --format "${device_args[@]}")
  [[ ${#mapped[@]} -eq ${#disks[@]} ]] || { echo "not every data device opened" >&2; exit 1; }
  local layout=()
  [[ ${#mapped[@]} -eq 2 ]] && layout=(mirror)
  zpool create -f -o ashift=12 -o cachefile=none -O compression=zstd -O atime=off -O xattr=sa \
    -O acltype=posixacl -O mountpoint=none fleet "${layout[@]}" "${mapped[@]}"
}

# pool_disks: the pool's LUKS devices by their LUKS UUID (stable across boots, unlike nvmeXn1),
# comma-separated, for machined-disks.service. A pool that isn't on machined's LUKS is refused.
pool_disks() {
  local uuids
  uuids=$(zpool list -v -H -P fleet | grep -o '/dev/mapper/machined-[0-9a-f-]*' | sed 's|.*/machined-||')
  [[ -n "$uuids" ]] || { echo "the pool fleet isn't on machined's LUKS devices: machines' data must be encrypted at rest" >&2; exit 1; }
  printf '/dev/disk/by-uuid/%s\n' $uuids | paste -sd, -
}

# ZFS: the pool on LUKS, the data and state dirs and the parent of machines' datasets, the
# ARC's cap, and the unit that opens it all at boot.
luks_disks=""
if [[ $on_zfs -eq 1 ]]; then
  arc=$((8 << 30))
  echo "options zfs zfs_arc_max=$arc" > /etc/modprobe.d/machined-zfs.conf
  modprobe zfs
  echo "$arc" > /sys/module/zfs/parameters/zfs_arc_max
  if ! zpool list -H fleet >/dev/null 2>&1; then
    if [[ $zfs_free_space -eq 1 ]]; then
      zfs_disks=$(free_space_partitions) || exit $?
    elif [[ -z "$zfs_disks" ]]; then
      zfs_disks=$(empty_disk) || exit $?
    fi
    make_pool
  fi
  luks_disks=$(pool_disks) || exit $?
  zfs list -H fleet/m >/dev/null 2>&1 || zfs create -o mountpoint=none fleet/m
  zfs list -H fleet/srv >/dev/null 2>&1 || zfs create -o mountpoint=/srv/machined fleet/srv
  if ! zfs list -H fleet/state >/dev/null 2>&1; then
    if [[ -d /var/lib/machined ]]; then
      rmdir /var/lib/machined || { echo "/var/lib/machined isn't empty: it would be hidden under fleet/state" >&2; exit 1; }
    fi
    zfs create -o mountpoint=/var/lib/machined fleet/state
  fi
  reserve_pool
  install -m 0644 "$here/machined-disks.service" /etc/systemd/system/machined-disks.service
  install -d -m 0755 /etc/systemd/system/machined.service.d
  cat > /etc/systemd/system/machined.service.d/disks.conf <<'DISKS'
[Unit]
Requires=machined-disks.service
After=machined-disks.service
DISKS
  # Machines' disks are lazy volumes (docs/lazy.md): NBD devices machined serves, a few per
  # machine, their own data in encrypted datasets under fleet/m.
  echo "options nbd nbds_max=4096 max_part=0" > /etc/modprobe.d/machined-nbd.conf
  echo nbd > /etc/modules-load.d/machined-nbd.conf
  modprobe nbd
  args="$args --lazy-volumes --zfs-root fleet/m"
else
  rm -f /etc/systemd/system/machined.service.d/disks.conf
fi

# The private network: the address the move listener binds, configured if asked. On AWS
# it's the WireGuard tunnel's address, on wg-roll.
if [[ -n "$private_addr" ]]; then
  if [[ $aws -eq 1 ]]; then
    [[ "$private_addr" == */* ]] || private_addr="$private_addr/32"
    setup_wireguard "$private_addr" ""
    args="$args --wireguard"
  else
    configure_private
  fi
  args="$args --private-addr ${private_addr%/*} --fleet-network $fleet_network"
fi
[[ -n "$gateway" ]] && args="$args --gateway $gateway"
[[ -n "$via_gateway" ]] && args="$args --via-gateway $via_gateway"
[[ $aws -eq 1 ]] && args="$args --aws"

# KSM: on (and tuned) only when asked, for VMs; otherwise left as the kernel has it, and
# machined marks nothing mergeable.
if [[ $ksm -eq 1 && $vm -eq 1 ]]; then
  cat > /etc/tmpfiles.d/machined-ksm.conf <<'KSM'
w /sys/kernel/mm/ksm/pages_to_scan - - - - 500
w /sys/kernel/mm/ksm/sleep_millisecs - - - - 50
w /sys/kernel/mm/ksm/run - - - - 1
KSM
  systemd-tmpfiles --create /etc/tmpfiles.d/machined-ksm.conf || echo "warning: KSM not turned on" >&2
else
  rm -f /etc/tmpfiles.d/machined-ksm.conf
  ksm=0
fi

install -d -m 0700 /var/lib/machined
install -d -m 0711 /srv/machined
umask 077
cat > /etc/machined/env <<ENV
MACHINED_CONTROL_PLANE=$control_plane
MACHINED_HOST_FILE=$host_file
MACHINED_ARGS=${args# }
MACHINED_VM=$vm
MACHINED_KSM=$ksm
ENV
[[ -n "$luks_disks" ]] && echo "MACHINED_DISKS=$luks_disks" >> /etc/machined/env
install -m 0644 "$here/machined.service" /etc/systemd/system/machined.service
install -m 0644 "$here/machined-guard.service" /etc/systemd/system/machined-guard.service
systemctl daemon-reload
systemctl enable --now nftables
[[ $on_zfs -eq 1 ]] && systemctl enable -q machined-disks
systemctl enable --now machined
systemctl restart machined
systemctl enable -q machined-guard
systemctl restart machined-guard
echo "machined installed (vm tier: $([[ $vm -eq 1 ]] && echo on || echo off), data: $([[ $on_zfs -eq 1 ]] && echo "ZFS on LUKS" || echo "the data dir as it is"), replication and moves: $([[ $on_zfs -eq 1 && -n "$private_addr" ]] && echo on || echo off)); journalctl -u machined -f"

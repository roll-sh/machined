#!/usr/bin/env bash
# Installs machined on an Ubuntu 24.04 server (OVH eco): runsc (a pinned gVisor release,
# checksum-checked), nftables, iproute2, xfsprogs and e2fsprogs, the machined binary and its
# systemd unit. When the server has KVM it also installs the VM tier: pinned, checksum-checked
# cloud-hypervisor and ch-remote, the guest kernel, and machined-init from the bundle, and turns
# the tier on (MACHINED_VM=1); --no-vm leaves it off.
#
#   MACHINED_CONTROL_PLANE=https://machines.roll.sh MACHINED_ENROLL_TOKEN=me_… \
#     install.sh [--binary ./machined] [--allow-unencrypted] [--no-vm]
#
# It runs from the bundle deploy/bundle.sh makes (machined, machined-init, this script and
# machined.service side by side); --binary defaults to the machined beside it. The enrollment token comes only from the
# environment, never the command line, and goes to /etc/machined/enroll-token (0600) without
# being printed; machined deletes it once enrolled.
#
# It doesn't set up LUKS on the data volume yet (README, "Next"); until it does, machined
# refuses to start unless --allow-unencrypted is given here.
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
control_plane="${MACHINED_CONTROL_PLANE:-}" enroll_token="${MACHINED_ENROLL_TOKEN:-}"
unset MACHINED_ENROLL_TOKEN
while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary) binary="$2"; shift 2 ;;
    --allow-unencrypted) args="--allow-unencrypted"; shift ;;
    --no-vm) want_vm=0; shift ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ -f "$binary" ]] || { echo "no machined binary at $binary (--binary)" >&2; exit 2; }
[[ "$control_plane" =~ ^https?://[^[:space:]]+$ ]] \
  || { echo "MACHINED_CONTROL_PLANE must be the control plane's URL" >&2; exit 2; }
[[ $EUID -eq 0 ]] || { echo "run as root" >&2; exit 1; }
. /etc/os-release
[[ "$ID" == ubuntu && "$VERSION_ID" == 24.04 ]] || echo "warning: tested on Ubuntu 24.04 only" >&2

arch=$(uname -m)
sha_var="RUNSC_SHA512_$arch"
[[ -n "${!sha_var:-}" ]] || { echo "no runsc for $arch" >&2; exit 1; }

export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq --no-install-recommends nftables iproute2 xfsprogs e2fsprogs zstd ca-certificates curl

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
    fetch "https://github.com/cloud-hypervisor/linux/releases/download/$KERNEL_RELEASE/${!ka}" \
      "${!ks}" /usr/local/lib/machined/vmlinux 0644
    install -D -m 0755 "$here/machined-init" /usr/local/lib/machined/machined-init
    cloud-hypervisor --version
    vm=1
  fi
fi

install -m 0755 "$binary" /usr/local/bin/machined
install -d -m 0700 /etc/machined /var/lib/machined
install -d -m 0711 /srv/machined
umask 077
cat > /etc/machined/env <<ENV
MACHINED_CONTROL_PLANE=$control_plane
MACHINED_ARGS=$args
MACHINED_VM=$vm
ENV
if [[ ! -f /var/lib/machined/host.json ]]; then
  [[ -n "$enroll_token" ]] || { echo "MACHINED_ENROLL_TOKEN is required to enroll" >&2; exit 2; }
  install -m 0600 /dev/null /etc/machined/enroll-token
  printf '%s\n' "$enroll_token" > /etc/machined/enroll-token
fi
enroll_token=""
install -m 0644 "$here/machined.service" /etc/systemd/system/machined.service
systemctl daemon-reload
systemctl enable --now nftables
systemctl enable --now machined
systemctl restart machined
echo "machined installed (vm tier: $([[ $vm -eq 1 ]] && echo on || echo off)); journalctl -u machined -f"

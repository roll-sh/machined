#!/usr/bin/env bash
# Packs the installer bundle a new server fetches (machines' MACHINES_INSTALLER_OBJECT): machined
# and machined-init, built for the server (Linux x86_64; machined-init static, musl),
# install.sh, machined.service and machined-disks.service (a ZFS host's LUKS disks at boot), and
# machined-guard.service, the gateway's unit and failover script, side by side at the top of a .tar.gz. The control plane's
# post-install script unpacks it and runs install.sh.
#
#   MACHINED_GIT_REV=$(git rev-parse --short=12 HEAD) \
#     cargo build --release --target x86_64-unknown-linux-gnu -p machined
#   cargo build --release --target x86_64-unknown-linux-musl -p machined-init
#   deploy/kernel/build.sh x86_64 vmlinux
#   deploy/bundle.sh target/x86_64-unknown-linux-gnu/release/machined \
#     target/x86_64-unknown-linux-musl/release/machined-init machined-x86_64.tar.gz vmlinux
#
# The guest kernel is optional: without it a new server fetches the one install.sh pins (Docker in
# its VMs has no bridge), and one that updates keeps its own.
set -euo pipefail

[[ $# -eq 3 || $# -eq 4 ]] || { echo "usage: bundle.sh <machined> <machined-init> <out.tar.gz> [<vmlinux>]" >&2; exit 2; }
binary=$1 init=$2 out=$3 kernel=${4:-}
if command -v file >/dev/null && ! file "$init" | grep -Eq "statically linked|static-pie linked"; then
  echo "$init must be a static Linux binary (build it for the musl target)" >&2
  exit 2
fi
deploy=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
install -m 0755 "$binary" "$tmp/machined"
install -m 0755 "$init" "$tmp/machined-init"
install -m 0755 "$deploy/install.sh" "$tmp/install.sh"
install -m 0644 "$deploy/machined.service" "$tmp/machined.service"
install -m 0644 "$deploy/machined-disks.service" "$tmp/machined-disks.service"
install -m 0644 "$deploy/machined-gateway.service" "$tmp/machined-gateway.service"
install -m 0644 "$deploy/machined-guard.service" "$tmp/machined-guard.service"
install -m 0755 "$deploy/gateway-failover.sh" "$tmp/gateway-failover.sh"
if [[ -n $kernel ]]; then
  grep -aqE 'Linux version [^ ]+-roll ' "$kernel" || { echo "$kernel isn't roll's guest kernel (deploy/kernel/build.sh)" >&2; exit 2; }
  install -m 0644 "$kernel" "$tmp/vmlinux"
fi
COPYFILE_DISABLE=1 tar --no-xattrs -czf "$out" -C "$tmp" machined machined-init install.sh \
  machined.service machined-disks.service machined-gateway.service machined-guard.service \
  gateway-failover.sh ${kernel:+vmlinux}
echo "$out"

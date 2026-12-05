#!/usr/bin/env bash
# Packs the installer bundle a new server fetches (machines' MACHINES_INSTALLER_URL): machined,
# built for the server (Linux x86_64 on OVH), install.sh and machined.service, side by side at
# the top of a .tar.gz. The control plane's post-install script unpacks it and runs install.sh.
#
#   deploy/bundle.sh target/x86_64-unknown-linux-gnu/release/machined machined-x86_64.tar.gz
set -euo pipefail

[[ $# -eq 2 ]] || { echo "usage: bundle.sh <machined binary> <out.tar.gz>" >&2; exit 2; }
binary=$1 out=$2
deploy=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
install -m 0755 "$binary" "$tmp/machined"
install -m 0755 "$deploy/install.sh" "$tmp/install.sh"
install -m 0644 "$deploy/machined.service" "$tmp/machined.service"
COPYFILE_DISABLE=1 tar --no-xattrs -czf "$out" -C "$tmp" machined install.sh machined.service
echo "$out"

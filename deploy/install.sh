#!/usr/bin/env bash
# Installs machined on an Ubuntu 24.04 server (OVH eco): runsc (a pinned gVisor release,
# checksum-checked), nftables, iproute2 and xfsprogs, the machined binary and its systemd unit.
#
#   MACHINED_CONTROL_PLANE=https://machines.roll.sh MACHINED_ENROLL_TOKEN=me_… \
#     install.sh [--binary ./machined] [--allow-unencrypted]
#
# It runs from the bundle deploy/bundle.sh makes (machined, this script and machined.service side
# by side); --binary defaults to the machined beside it. The enrollment token comes only from the
# environment, never the command line, and goes to /etc/machined/enroll-token (0600) without
# being printed; machined deletes it once enrolled.
#
# It doesn't set up LUKS on the data volume yet (README, "Next"); until it does, machined
# refuses to start unless --allow-unencrypted is given here.
set -euo pipefail

RUNSC_VERSION=20261116.0
RUNSC_SHA512_x86_64=a34261504066142b6c1cc4d1813bb2d092761675416e350edc98c4cc66469b63b6f41acdeed09681b6c717c00e80e437f5f2f9c8d37705b8a9260632867c2b7d
RUNSC_SHA512_aarch64=4f95f25e09e856dd868e05a1ea5ee394bbe0ad0843ece141d161ac592385ee61eb654575c3b71fc6eab974eaa51028ed1a736f4821b4d462c3470b1e6616d5f3

here=$(cd "$(dirname "$0")" && pwd)
binary="$here/machined" args=""
control_plane="${MACHINED_CONTROL_PLANE:-}" enroll_token="${MACHINED_ENROLL_TOKEN:-}"
unset MACHINED_ENROLL_TOKEN
while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary) binary="$2"; shift 2 ;;
    --allow-unencrypted) args="--allow-unencrypted"; shift ;;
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
apt-get install -y -qq --no-install-recommends nftables iproute2 xfsprogs zstd ca-certificates curl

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

install -m 0755 "$binary" /usr/local/bin/machined
install -d -m 0700 /etc/machined /var/lib/machined
install -d -m 0711 /srv/machined
umask 077
cat > /etc/machined/env <<ENV
MACHINED_CONTROL_PLANE=$control_plane
MACHINED_ARGS=$args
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
echo "machined installed; journalctl -u machined -f"

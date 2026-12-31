#!/usr/bin/env bash
# End to end with real gVisor: builds machined in a privileged Linux container, installs a
# pinned runsc there, runs Linux clippy, then drives one machine through create → sleep → wake
# → delete with the e2e control plane (crates/machined/examples/e2e_control_plane.rs).
#
# Docker named volumes keep the Linux target dir, cargo's registry and the data dir apart from
# the macOS ones: machined-e2e-target, machined-e2e-cargo, machined-e2e-data.
#
# E2E_THRASH_ONLY=1 only stops, and puts to sleep, a machine that's out of memory (needs swap on
# the host), of E2E_THRASH_MB (512).
set -euo pipefail

RUNSC_VERSION=20261116.0
# gvisor.tar.zstd's sha512 per architecture, from the release's .sha512 files.
RUNSC_SHA512_aarch64=4f95f25e09e856dd868e05a1ea5ee394bbe0ad0843ece141d161ac592385ee61eb654575c3b71fc6eab974eaa51028ed1a736f4821b4d462c3470b1e6616d5f3
RUNSC_SHA512_x86_64=a34261504066142b6c1cc4d1813bb2d092761675416e350edc98c4cc66469b63b6f41acdeed09681b6c717c00e80e437f5f2f9c8d37705b8a9260632867c2b7d
IMAGE=docker.io/library/alpine@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f

if [[ "${1:-}" != inside ]]; then
  cd "$(dirname "$0")/.."
  arch=$(docker version --format '{{.Server.Arch}}')
  case "$arch" in arm64|aarch64) garch=aarch64 ;; *) garch=x86_64 ;; esac
  sha_var="RUNSC_SHA512_$garch"
  docker build -q -t machined-e2e - <<DOCKERFILE
FROM rust:1.99-trixie
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      iproute2 nftables xfsprogs zstd ca-certificates curl procps >/dev/null \
 && rm -rf /var/lib/apt/lists/*
RUN cd /tmp && curl -sSfLO https://storage.googleapis.com/gvisor/releases/release/$RUNSC_VERSION/$garch/gvisor.tar.zstd \
 && echo "${!sha_var}  gvisor.tar.zstd" | sha512sum -c - \
 && tar --zstd -xf gvisor.tar.zstd -C /usr/local/bin runsc gvisor-bin \
 && rm -f gvisor.tar.zstd && runsc --version
RUN rustup component add clippy rustfmt
DOCKERFILE
  exec docker run --rm --privileged \
    -v "$PWD":/src \
    -v machined-e2e-target:/src/target \
    -v machined-e2e-cargo:/usr/local/cargo/registry \
    -v machined-e2e-data:/srv \
    -e CARGO_PROFILE_DEV_DEBUG=line-tables-only \
    -e CARGO_PROFILE_TEST_DEBUG=line-tables-only \
    -e IMAGE="$IMAGE" -e E2E_THRASH_ONLY -e E2E_THRASH_MB \
    -w /src machined-e2e bash scripts/e2e.sh inside
fi

# Inside the container.
if [[ -z ${E2E_THRASH_ONLY:-} ]]; then
  echo "== clippy (Linux)"
  cargo clippy --all-targets -- -D warnings
fi

echo "== build"
cargo build --bin machined --example e2e_control_plane

# cgroup v2 refuses controllers for children of a cgroup with processes in it, and in a
# container everything starts in the root: move it aside, as docker-in-docker does. (On a
# systemd host the root's controllers are already on.)
mkdir -p /sys/fs/cgroup/init
xargs -rn1 < /sys/fs/cgroup/cgroup.procs > /sys/fs/cgroup/init/cgroup.procs 2>/dev/null || :
sed -e 's/ / +/g' -e 's/^/+/' < /sys/fs/cgroup/cgroup.controllers > /sys/fs/cgroup/cgroup.subtree_control

# While the control plane says so, ending the machine that's out of memory hangs in runsc for as
# long as it runs.
mv /usr/local/bin/runsc /usr/local/bin/runsc.real
cat > /usr/local/bin/runsc <<'SHIM'
#!/bin/sh
case " $* " in *" delete "* | *" kill "*)
  if [ -e /tmp/runsc-hangs ] && grep -q "populated 1" /sys/fs/cgroup/machined/m_e2ehog*/cgroup.events; then
    exec sleep 1000
  fi ;;
esac
exec /usr/local/bin/runsc.real "$@"
SHIM
chmod +x /usr/local/bin/runsc

rm -rf /srv/machined /var/lib/machined
mkdir -p /srv/machined
echo me_e2e > /tmp/enroll-token

echo "== e2e"
target/debug/examples/e2e_control_plane 127.0.0.1:8080 "$IMAGE" /srv/machined &
cp_pid=$!
sleep 1
RUST_LOG=info,machined=debug target/debug/machined run \
  --control-plane http://127.0.0.1:8080 \
  --state-dir /var/lib/machined \
  --data-dir /srv/machined \
  --enroll-token-file /tmp/enroll-token \
  --runtime gvisor \
  --thrash-after-secs 10 \
  --disk-every-secs 5 \
  --aws --imds-url http://127.0.0.1:9 \
  --allow-unencrypted >/tmp/machined.log 2>&1 &
machined_pid=$!

status=0
# Whichever ends first: the control plane's verdict, or machined dying.
wait -n "$cp_pid" "$machined_pid" || status=$?
if kill -0 "$cp_pid" 2>/dev/null; then
  echo "FAIL: machined exited"
  status=1
  kill "$cp_pid" 2>/dev/null || true
fi
kill "$machined_pid" 2>/dev/null || true
wait 2>/dev/null || true
# On a host that pays for what it sends (`--aws`), machines' sending is limited.
nft list table inet machined_paid | grep "limit rate over" || { echo "FAIL: sending isn't limited"; status=1; }

echo "== machined's log"
cat /tmp/machined.log
if grep -q e2e-secret-value /tmp/machined.log; then
  echo "FAIL: an env value was logged"
  status=1
fi
if [[ -f /tmp/enroll-token ]]; then
  echo "FAIL: the enrollment token is still on disk"
  status=1
fi
for f in /var/lib/machined/runsc-logs/*.log; do
  [[ -s "$f" ]] && { echo "== $f"; tail -n 40 "$f"; }
done
if [[ $status -eq 0 ]]; then echo "e2e: PASS"; else echo "e2e: FAIL"; fi
exit $status

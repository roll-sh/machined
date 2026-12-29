#!/usr/bin/env bash
# End to end with real Cloud Hypervisor VMs: builds machined and machined-init in a privileged
# Linux container with /dev/kvm passed through, installs the pinned cloud-hypervisor and guest
# kernel there (the installer's pins), then drives one VM through create → sleep → wake
# (restored) → a broken snapshot (cold boot) → stop → delete, and three VMs probing the egress
# policies from inside, with the e2e control plane (crates/machined/examples/e2e_control_plane.rs,
# in `vm` mode). First, a VM that worked and is idle must give the host its memory back, which
# takes ten minutes: E2E_VM_ONLY=idle runs only that, E2E_VM_ONLY=none all but that, and
# E2E_VM_ONLY=spare only the VM that runs on what others leave. VM_KERNEL=<file> boots that kernel
# (deploy/kernel/build.sh) in place of the pinned one.
#
# It needs KVM where Docker runs. Without /dev/kvm it says so and exits 77 (skipped, not passed):
# Docker Desktop on macOS has none.
#
# Docker named volumes keep the Linux target dir, cargo's registry and the data dir apart:
# machined-e2e-vm-target, machined-e2e-cargo, machined-e2e-vm-data.
set -euo pipefail

IMAGE=docker.io/library/alpine@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f

if [[ "${1:-}" != inside ]]; then
  cd "$(dirname "$0")/.."
  if ! docker run --rm --privileged "$IMAGE" test -c /dev/kvm; then
    echo "e2e-vm: SKIPPED: Docker's machine has no /dev/kvm, so no VM can run here."
    echo "        (Docker Desktop on macOS has none; run this on a Linux host with KVM.)"
    exit 77
  fi
  # The pins live in the installer and in e2e.sh; read them, don't copy them.
  eval "$(grep -E '^(CH_|KERNEL_)[A-Za-z0-9_]+=' deploy/install.sh)"
  eval "$(grep -E '^RUNSC_[A-Za-z0-9_]+=' scripts/e2e.sh)"
  arch=$(docker version --format '{{.Server.Arch}}')
  case "$arch" in arm64|aarch64) garch=aarch64 ;; *) garch=x86_64 ;; esac
  runsc_sha="RUNSC_SHA512_$garch" ch_asset="CH_ASSET_$garch" ch_sha="CH_SHA512_$garch"
  kernel_asset="KERNEL_ASSET_$garch" kernel_sha="KERNEL_SHA512_$garch"
  docker build -q -t machined-e2e-vm - <<DOCKERFILE
FROM rust:1.99-trixie
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      iproute2 nftables xfsprogs e2fsprogs zstd ca-certificates curl procps >/dev/null \
 && rm -rf /var/lib/apt/lists/*
RUN cd /tmp && curl -sSfLO https://storage.googleapis.com/gvisor/releases/release/$RUNSC_VERSION/$garch/gvisor.tar.zstd \
 && echo "${!runsc_sha}  gvisor.tar.zstd" | sha512sum -c - \
 && tar --zstd -xf gvisor.tar.zstd -C /usr/local/bin runsc gvisor-bin && rm -f gvisor.tar.zstd
RUN curl -sSfL -o /usr/local/bin/cloud-hypervisor \
      https://github.com/cloud-hypervisor/cloud-hypervisor/releases/download/$CH_VERSION/${!ch_asset} \
 && echo "${!ch_sha}  /usr/local/bin/cloud-hypervisor" | sha512sum -c - \
 && chmod 0755 /usr/local/bin/cloud-hypervisor && cloud-hypervisor --version \
 && mkdir -p /usr/local/lib/machined \
 && curl -sSfL -o /usr/local/lib/machined/vmlinux \
      https://github.com/cloud-hypervisor/linux/releases/download/$KERNEL_RELEASE/${!kernel_asset} \
 && echo "${!kernel_sha}  /usr/local/lib/machined/vmlinux" | sha512sum -c -
RUN rustup target add $garch-unknown-linux-musl
DOCKERFILE
  own_kernel=()
  if [[ -n "${VM_KERNEL:-}" ]]; then
    own_kernel=(-e E2E_OWN_KERNEL=1 -v "$(cd "$(dirname "$VM_KERNEL")" && pwd)/$(basename "$VM_KERNEL")":/usr/local/lib/machined/vmlinux:ro)
  fi
  exec docker run --rm --privileged --device /dev/kvm ${own_kernel[@]+"${own_kernel[@]}"} \
    -v "$PWD":/src \
    -v machined-e2e-vm-target:/src/target \
    -v machined-e2e-cargo:/usr/local/cargo/registry \
    -v machined-e2e-vm-data:/srv \
    -e CARGO_PROFILE_DEV_DEBUG=line-tables-only \
    -e IMAGE="$IMAGE" -e GARCH="$garch" -e E2E_VM_ONLY="${E2E_VM_ONLY:-}" \
    -w /src machined-e2e-vm bash scripts/e2e-vm.sh inside
fi

# Inside the container.
echo "== build"
cargo build --bin machined --example e2e_control_plane
cargo build --release -p machined-init --target "$GARCH-unknown-linux-musl"
init="target/$GARCH-unknown-linux-musl/release/machined-init"

# As in e2e.sh: move everything out of the root cgroup so children get controllers.
mkdir -p /sys/fs/cgroup/init
xargs -rn1 < /sys/fs/cgroup/cgroup.procs > /sys/fs/cgroup/init/cgroup.procs 2>/dev/null || :
sed -e 's/ / +/g' -e 's/^/+/' < /sys/fs/cgroup/cgroup.controllers > /sys/fs/cgroup/cgroup.subtree_control

rm -rf /srv/machined /var/lib/machined
mkdir -p /srv/machined
echo me_e2e > /tmp/enroll-token

echo "== e2e (vm)"
target/debug/examples/e2e_control_plane 127.0.0.1:8080 "$IMAGE" /srv/machined vm &
cp_pid=$!
sleep 1
RUST_LOG=info,machined=debug target/debug/machined run \
  --control-plane http://127.0.0.1:8080 \
  --state-dir /var/lib/machined \
  --data-dir /srv/machined \
  --enroll-token-file /tmp/enroll-token \
  --runtime gvisor \
  --vm \
  --cloud-hypervisor /usr/local/bin/cloud-hypervisor \
  --vm-kernel /usr/local/lib/machined/vmlinux \
  --vm-init "$init" \
  --allow-unencrypted >/tmp/machined.log 2>&1 &
machined_pid=$!

status=0
wait -n "$cp_pid" "$machined_pid" || status=$?
if kill -0 "$cp_pid" 2>/dev/null; then
  echo "FAIL: machined exited"
  status=1
  kill "$cp_pid" 2>/dev/null || true
fi
kill "$machined_pid" 2>/dev/null || true
pkill -KILL cloud-hypervisor 2>/dev/null || true
wait 2>/dev/null || true

echo "== machined's log"
cat /tmp/machined.log
if grep -q e2e-secret-value /tmp/machined.log; then
  echo "FAIL: an env value was logged"
  status=1
fi
# The config disk (state dir) is the only place the value may be; never the data dir, never a
# VMM's log.
if grep -rlq e2e-secret-value /srv/machined /var/lib/machined/vm-logs 2>/dev/null; then
  echo "FAIL: an env value outside the state dir's config disks:"
  grep -rl e2e-secret-value /srv/machined /var/lib/machined/vm-logs || true
  status=1
fi
for f in /var/lib/machined/vm-logs/*.log /var/lib/machined/vm/*/console.log; do
  [[ -s "$f" ]] && { echo "== $f"; tail -n 80 "$f"; }
done
if [[ $status -eq 0 ]]; then echo "e2e-vm: PASS"; else echo "e2e-vm: FAIL"; fi
exit $status

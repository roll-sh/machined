#!/usr/bin/env bash
# Boots a guest kernel with machined-init and a Docker image as its root under QEMU (no KVM
# needed: it's slow, but it's the real kernel and init), and runs two containers in it: one
# reaches the other by name on a network of their own, and a published port answers. A kernel
# that fails this gives every CI job a Docker without a network.
#
#   deploy/kernel/check.sh Image        # the architecture Docker runs here
set -euo pipefail

[[ $# -eq 1 ]] || { echo "usage: check.sh <kernel>" >&2; exit 2; }
kernel=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
root=$(cd "$(dirname "$0")/../.." && pwd)
docker build -q -t machined-kernel-check - <<'DOCKERFILE' >/dev/null
FROM docker:29-dind AS dind
RUN apk add --no-cache curl >/dev/null
FROM rust:1.99-trixie
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      cpio e2fsprogs qemu-system-arm qemu-system-x86 >/dev/null && rm -rf /var/lib/apt/lists/*
RUN rustup target add "$(uname -m)-unknown-linux-musl"
COPY --from=dind / /guest
DOCKERFILE
docker run --rm -v "$root":/src:ro -v "$kernel":/kernel:ro \
  -v machined-kernel-check-target:/target -v machined-e2e-cargo:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR=/target -w /src machined-kernel-check bash scripts/guest-check.sh

#!/usr/bin/env bash
# The volumes' block devices against the kernel's own NBD, in Docker: a device outlives a
# connection the kernel lost, a mounted one grows under a program writing to it, and 24 at once each
# get one. Seconds; needs a Linux kernel with nbd (Docker Desktop's has it).
set -euo pipefail
cd "$(dirname "$0")/.."
docker run --rm --privileged --network host -v "$PWD":/src -v machined-nbd-target:/target \
  -v machined-e2e-cargo:/usr/local/cargo/registry -e CARGO_TARGET_DIR=/target -w /src \
  rust:1.99-trixie bash -c '
    modprobe nbd nbds_max=64 2>/dev/null || :
    ls /dev/nbd* >/dev/null || { echo "no /dev/nbd*: the kernel has no NBD"; exit 1; }
    apt-get update -qq && apt-get install -y -qq --no-install-recommends cmake e2fsprogs >/dev/null
    # One at a time: one of them cuts the sockets its process has.
    cargo test -p machined-lazy --test nbd -- --include-ignored --test-threads=1'
echo "e2e-nbd: PASS"

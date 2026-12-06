#!/usr/bin/env bash
# Lazy volumes for real: NBD devices served by machined-lazy, ext4 on them, a gVisor sandbox
# checkpointed onto one and restored from it on "another host", against MinIO whose link is
# shaped like a host's to R2 (`tc netem` on MinIO's interface: 1 Gbit/s, +20 ms on every
# response). Prints RESULT lines; docs/lazy.md has what they were.
#
#   scripts/e2e-lazy.sh [sizes in GiB…]     (default: 1 10 50)
#
# The benchmark runs with the Linux VM's network (the nbd netlink family is the initial
# namespace's only); MinIO runs in its own, published on 127.0.0.1. FILL_<n> sets the GiB of
# data a disk of n GiB holds; CHUNK_KIB the chunk size; IDLE_MIB the agent's idle memory;
# RATE_MBIT and LATENCY_MS the link.
set -euo pipefail

MINIO=docker.io/bitnamilegacy/minio:2025.7.23
PYTHON=docker.io/library/python:3.13-alpine
MINIO_PORT=19000
RATE_MBIT=${RATE_MBIT:-1000}
LATENCY_MS=${LATENCY_MS:-20}

if [[ "${1:-}" != inside ]]; then
  cd "$(dirname "$0")/.."
  sizes=("${@:-1 10 50}")
  docker image inspect machined-e2e >/dev/null 2>&1 || { echo "run scripts/e2e.sh once first (it builds machined-e2e)"; exit 1; }
  docker build -q -t machined-e2e-lazy - <<DOCKERFILE
FROM $PYTHON AS python
FROM machined-e2e
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends e2fsprogs >/dev/null \
 && rm -rf /var/lib/apt/lists/*
COPY --from=python / /rootfs
DOCKERFILE
  cleanup() {
    docker rm -f machined-lazy-minio >/dev/null 2>&1 || :
    docker volume rm machined-lazy-minio machined-lazy-work >/dev/null 2>&1 || :
  }
  trap cleanup EXIT
  cleanup
  docker run -d --name machined-lazy-minio -p 127.0.0.1:$MINIO_PORT:9000 \
    -e MINIO_ROOT_USER=bench -e MINIO_ROOT_PASSWORD=bench-bench-bench \
    -e MINIO_DEFAULT_BUCKETS=bench:public \
    -v machined-lazy-minio:/bitnami/minio/data $MINIO >/dev/null
  # Bitnami's image starts MinIO once to make the bucket, stops it and starts it again.
  for _ in $(seq 120); do
    docker logs machined-lazy-minio 2>&1 | grep -q '^API: ' && break
    sleep 1
  done
  # Everything MinIO sends (what a wake fetches) goes through the shaped link.
  docker run --rm --net container:machined-lazy-minio --cap-add NET_ADMIN machined-e2e-lazy \
    tc qdisc add dev eth0 root netem delay "${LATENCY_MS}ms" rate "${RATE_MBIT}mbit" limit 100000
  docker run --rm --privileged --network host \
    -v "$PWD":/src \
    -v machined-lazy-target:/src/target \
    -v machined-e2e-cargo:/usr/local/cargo/registry \
    -v machined-lazy-work:/work \
    -e CARGO_PROFILE_DEV_DEBUG=line-tables-only \
    -e CARGO_PROFILE_TEST_DEBUG=line-tables-only \
    -e CHUNK_KIB -e IDLE_MIB -e FILL_1 -e FILL_10 -e FILL_50 \
    -w /src machined-e2e-lazy bash scripts/e2e-lazy.sh inside ${sizes[*]}
  exit
fi
shift

# Inside the container.
echo "== clippy (Linux)"
cargo clippy -p machined-lazy --all-targets -- -D warnings
echo "== build"
cargo build --release -p machined-lazy --example lazy_bench

for _ in $(seq 60); do
  curl -sf "http://127.0.0.1:$MINIO_PORT/minio/health/ready" >/dev/null && break
  sleep 1
done
modprobe nbd nbds_max=16 2>/dev/null || :
ls /dev/nbd* >/dev/null || { echo "no /dev/nbd*: the kernel has no NBD"; exit 1; }

export FILL_1=${FILL_1:-0.7} FILL_10=${FILL_10:-7} FILL_50=${FILL_50:-20}
url="http://127.0.0.1:$MINIO_PORT/bench"
RUST_LOG=${RUST_LOG:-warn} target/release/examples/lazy_bench /work "$url" "$url" /rootfs "$@"
echo "e2e-lazy: PASS"

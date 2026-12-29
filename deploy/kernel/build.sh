#!/usr/bin/env bash
# Builds the guest kernel of the VM tier: Cloud Hypervisor's own, at the tag install.sh pins
# (KERNEL_RELEASE), with roll.config on top (Docker's bridge networking, IPv6 on loopback, PSI).
# It builds in Docker, on any host, for either architecture, and prints the file's SHA-512.
#
#   deploy/kernel/build.sh x86_64 vmlinux        # what servers run
#   deploy/kernel/build.sh aarch64 Image         # for tests on an ARM machine
#   deploy/kernel/check.sh vmlinux               # boots it under QEMU and runs containers in it
#
# deploy/bundle.sh packs the result, so servers get it with machined (deploy/install.sh).
set -euo pipefail

[[ $# -eq 2 ]] || { echo "usage: build.sh <x86_64|aarch64> <out>" >&2; exit 2; }
arch=$1 out=$2
here=$(cd "$(dirname "$0")" && pwd)
eval "$(grep -E '^KERNEL_RELEASE=' "$here/../install.sh")"
case "$arch" in
  x86_64) karch=x86 cross=x86_64-linux-gnu- target=vmlinux file=vmlinux ;;
  aarch64) karch=arm64 cross=aarch64-linux-gnu- target=Image file=arch/arm64/boot/Image ;;
  *) echo "no such architecture: $arch" >&2; exit 2 ;;
esac
out_dir=$(cd "$(dirname "$out")" && pwd)

DOCKER_BUILDKIT=1 docker build --output "type=local,dest=$out_dir/.kernel-$arch" \
  --build-arg "RELEASE=$KERNEL_RELEASE" --build-arg "KARCH=$karch" --build-arg "CROSS=$cross" \
  --build-arg "TARGET=$target" --build-arg "FILE=$file" --build-arg "JOBS=${JOBS:-}" \
  -f - "$here" <<'DOCKERFILE'
FROM debian:trixie-slim AS build
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      bc bison ca-certificates flex gcc git gcc-aarch64-linux-gnu gcc-x86-64-linux-gnu \
      libc6-dev libelf-dev libssl-dev make python3 rsync xz-utils >/dev/null \
 && rm -rf /var/lib/apt/lists/*
ARG RELEASE
RUN git -c advice.detachedHead=false clone -q --depth 1 --branch "$RELEASE" \
      https://github.com/cloud-hypervisor/linux /linux && rm -rf /linux/.git
COPY roll.config /roll.config
ARG KARCH CROSS TARGET FILE JOBS
WORKDIR /linux
# Every line of roll.config must survive: an option whose dependency went away is silently
# dropped by the kernel's own configuration, and Docker would find out on a server.
RUN export ARCH=$KARCH CROSS_COMPILE=$CROSS KBUILD_BUILD_USER=roll KBUILD_BUILD_HOST=roll \
      KBUILD_BUILD_TIMESTAMP=1970-01-01 \
 && make -s ch_defconfig \
 && ./scripts/kconfig/merge_config.sh -m .config /roll.config >/dev/null \
 && make -s olddefconfig \
 && missing=$(grep -E '^CONFIG_' /roll.config | grep -vxFf .config || true) \
 && { [ -z "$missing" ] || { echo "not in the kernel's configuration:" >&2; echo "$missing" >&2; exit 1; }; } \
 && make -s -j"${JOBS:-$(nproc)}" "$TARGET" \
 && mkdir /out && cp "$FILE" /out/kernel && { [ "$TARGET" != vmlinux ] || ${CROSS}strip --strip-debug /out/kernel; }
FROM scratch
COPY --from=build /out/kernel /kernel
DOCKERFILE
mv "$out_dir/.kernel-$arch/kernel" "$out"
rmdir "$out_dir/.kernel-$arch"
if command -v sha512sum >/dev/null; then sha512sum "$out"; else shasum -a 512 "$out"; fi

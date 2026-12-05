# machined

The agent on each server of roll's machine fleet. It runs **machines** (isolated Linux sandboxes,
gVisor) for the control plane, [`machines`](https://github.com/roll-sh/machines), which serves
machines.roll.sh. roll's agent sandboxes are its first user: each one is a machine running
`roll agent up`.

```
 machines.roll.sh (control plane)            one server (OVH eco, or AWS overflow)
 ┌───────────────────────────┐   WebSocket  ┌─────────────────────────────────────────┐
 │ scheduler, API, OVH, R2   │◀─────────────│ machined                                │
 │                           │  dialled by  │  ├─ link: hello, records, replies, usage │
 └───────────────────────────┘  the host    │  ├─ store: state dir (SQLite, 0600)     │
                                            │  ├─ runtime: runsc (gVisor) │ fake      │
                                            │  ├─ images: OCI pull → rootfs cache     │
                                            │  ├─ disks: home per machine, quota       │
                                            │  └─ network: netns + nftables per machine│
                                            └─────────────────────────────────────────┘
```

## Crates

- `crates/machined-proto`: the wire with the control plane (no I/O). Its fixtures pin the JSON
  shape; `MACHINED_FIXTURES=write cargo test -p machined-proto` regenerates them after a
  deliberate change, and the control plane updates in the same change.
- `crates/machined`: the daemon. By concern:
  - `link.rs` (the WebSocket, 1 MiB frames, jittered backoff), `enroll.rs`;
  - `store.rs` (SQLite: machines with their spec and env, `seq`, command replies);
  - `agent/` (commands, startup reconcile, exits, memory pressure, usage);
  - `runtime/` (`fake.rs` for tests; `gvisor/` on Linux: `runsc` driven directly);
  - `image/` (registry pulls by digest, the hostile-layer unpacker), `bundle.rs` (`config.json`);
  - `network/` (netns and veth per machine, the nftables ruleset, the SNI proxy), `disk.rs`,
    `usage.rs`.

## How it works

- **The host dials out.** No server has a public endpoint. machined enrolls once with a one-use
  token (`POST /v1/hosts/enroll`), stores its host token 0600, and keeps one WebSocket to
  `/v1/hosts/link`, reconnecting with backoff. The first frame is `hello` with every machine the
  host holds, whether it's draining, and its `incarnation`.
- **machined owns the truth for its host.** It stores every machine's record and sends each change
  (`record`, with a rising `seq` and its `cause`: the command that made it, or `exited`,
  `memory_pressure`, `host_restart`, `idle`). The control plane only asks. `seq` is numbered by
  the state database, and the `incarnation` (128 random bits, hex) is made with it: a host that
  loses its state starts `seq` again under a new incarnation, and the control plane takes its
  records afresh.
- **Commands are idempotent by id.** A command id runs once; a repeat gets the stored reply. A
  reply goes out only after the new record is stored. A spec `MachineSpec::validate` refuses
  (an id it can't put in a path, an image not pinned by a valid `sha256:` digest, a zero size, a
  home that isn't absolute or has `..`) is `invalid_spec`; the control plane checks the same
  rules before sending one.
- **Lifecycle.** `create` → `running`; `stop` → `stopped` (disk kept); `sleep` → `sleeping`
  (memory checkpoint on the host's NVMe, `runsc checkpoint`); `wake` restores it
  (`runsc restore`), or cold-boots on the same disk when the checkpoint can't be used, and says
  which in `last_wake` (waking a stopped machine cold-boots it); `delete` erases the disk and
  the checkpoint. Asking for the state a machine is already in (`stop`, `sleep`, `wake`, or
  `start` on a running one) is a no-op success; `start` on a running machine still stores a given
  `env` for its next boot, so a rotated secret isn't lost. `start` on a sleeping machine is
  `invalid_state` (`wake` it).
- **Memory isn't reserved.** gVisor shares host memory across machines. A machine's size is a
  limit. machined reports real use every 10 s and the scheduler places by it. Under memory
  pressure machined stops the heaviest machines first and says so in their records (`error`,
  and the cause `memory_pressure`).
- **Isolation, always on:**
  - gVisor (`runsc`, systrap platform), every machine its own sandbox, non-root inside.
  - A network namespace per machine on a bridge where machines can't reach each other, and an
    nftables policy that drops private, link-local, CGNAT and metadata ranges and the host's own
    addresses whatever the machine's policy says. `allow` policies are HTTPS-only, matched on SNI.
  - A home disk per machine with a hard quota, and a capped writable OS layer.
  - Env values reach the machine's process only; they're never logged, never in a record, and
    stored only inside the state dir.
- **One gVisor sandbox per machine, driven through `runsc`** (no Docker or containerd), with
  `--platform=systrap --network=sandbox --net-raw=false --host-uds=none` and
  `--overlay2=root:dir=<data>/machines/<id>/overlay,size=<--overlay-mb>`: the image's rootfs
  (shared, content-addressed by digest) is never written; writes outside home go to a
  file-backed upper layer in the machine's own directory, capped by `size`. Each runsc call
  logs to `<state>/runsc-logs/<id>.log`; errors come from there, never from the machine's own
  output. The process runs as uid 1000 with no capabilities, `noNewPrivileges`, cgroup limits
  from its size (`memory.max`, a CPU quota of `vcpus`, a pids cap) at `/machined/<id>`, and
  the home disk bind-mounted at `spec.home`.
- **Slots.** Each machine holds a slot (2–65533, stored): its address is 10.200.x.y from it, its
  host veth is `mh<slot>`, and its XFS quota project is 100000 + slot.
- **Network.** A fresh netns (`machined-<id>`) per boot or restore (runsc takes the interface
  over), a veth on bridge `mbr0` (10.200.0.1/16, ports isolated), masquerade out, IPv4 only.
  One nftables ruleset (`table inet machined`, `table bridge machined`) is rendered whole from
  the machines and replaced atomically with `nft -f` on every change. It drops traffic between
  machines (bridged and routed), to private, CGNAT, link-local, loopback, multicast and
  reserved ranges and the host's own addresses, all IPv6, and a port speaking for another
  machine's address. `none` drops all egress. `allow` redirects TCP 443 to machined's SNI proxy
  on 10.200.0.1:15443, which reads the ClientHello's name, matches it against the list, resolves
  it itself and splices to a public address; DNS to the configured resolvers (`--dns`) is the
  only other traffic `allow` machines have.
- **Disk layout.** `<data>/images/<digest>/{rootfs,config.json}`, `<data>/machines/<id>/{home,
  overlay}`, `<data>/checkpoints/<id>` (a `complete` marker makes it usable),
  `<state>/bundles/<id>/config.json` (it holds env values: state dir, 0600). Home quotas are XFS
  project quotas when the data dir's filesystem has them (`prjquota`); otherwise machined logs,
  per machine, that the quota is not enforced, and its facts say `disk_quota_enforced: false`.
- **Disks are encrypted at rest** (LUKS2 on the data volume, key fetched at boot, never on the
  disk). That's the installer's job, not machined's; machined refuses to start on a data dir that
  isn't on an encrypted device unless `--allow-unencrypted` (development).

## Rules

- Edition 2024; dependencies in the root `Cargo.toml` `[workspace.dependencies]`.
- Never size an allocation from a length the control plane sent. Bound frames and bodies.
- Linux-only code is behind `cfg(target_os = "linux")`; everything else, tests included, builds
  and runs on macOS with the fake runtime.
- No test needs root, gVisor or the network. Real gVisor runs in the Docker e2e (`scripts/e2e.sh`).
- Run `cargo clippy --all-targets -- -D warnings` and `cargo test` before you finish.

## Running it

- `machined run --control-plane <url> --state-dir <dir> --data-dir <dir> [--enroll-token-file
  <f>] [--runtime gvisor|fake] [--allow-unencrypted]`. `deploy/install.sh` installs it on Ubuntu
  24.04 with a pinned, checksum-checked gVisor release (runsc and its `gvisor-bin/` sidecars),
  and `deploy/machined.service` runs it (`KillMode=process`: sandboxes outlive a restart, and
  machined finds them again).
- The installer reads `MACHINED_CONTROL_PLANE` and `MACHINED_ENROLL_TOKEN` from its environment
  (never its arguments) and writes the token to `/etc/machined/enroll-token` 0600 without printing
  it. It runs from a bundle: `deploy/bundle.sh <machined> <out.tar.gz>` packs a Linux build with
  `install.sh` and `machined.service`. The control plane's OVH install fetches that bundle from
  `MACHINES_INSTALLER_URL`, unpacks it and runs `install.sh`. This repo is private, so the bundle
  has no public URL: host it where the control plane can reach it (a GitHub release asset's API
  URL, `https://api.github.com/repos/roll-sh/machined/releases/assets/<id>`, works with a
  read-only token in `MACHINES_INSTALLER_TOKEN`, sent as a bearer header with
  `Accept: application/octet-stream`; or a presigned object URL with no token).
- `scripts/e2e.sh` runs real gVisor in a privileged Docker container: Linux clippy, then one
  machine through create → sleep → wake (restored) → a broken checkpoint (cold boot) → delete,
  and three machines probing the egress policies from inside.

## Next

- LUKS on the data volume in the installer (key fetched at boot); machined already refuses an
  unencrypted data dir.
- Registry credentials (pulls are anonymous), zstd layers, and garbage-collecting unused
  rootfs caches.
- A cap and rotation for each machine's output file (`<state>/bundles/<id>/output.log`).
- Setuid and setgid bits are dropped when unpacking: nothing in a machine runs as root.
- The SNI proxy doesn't exclude the host's own public addresses when a name resolves to them,
  and DNS from `allow` machines is open to the configured resolvers (a possible side channel).
- Cgroup v2 only; `runsc events` is the fallback when the cgroup files aren't readable.

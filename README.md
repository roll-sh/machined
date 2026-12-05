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
- `crates/machined`: the daemon.

## How it works

- **The host dials out.** No server has a public endpoint. machined enrolls once with a one-use
  token (`POST /v1/hosts/enroll`), stores its host token 0600, and keeps one WebSocket to
  `/v1/hosts/link`, reconnecting with backoff. The first frame is `hello` with every machine the
  host holds.
- **machined owns the truth for its host.** It stores every machine's record and sends each change
  (`record`, with a rising `seq`). The control plane only asks.
- **Commands are idempotent by id.** A command id runs once; a repeat gets the stored reply. A
  reply goes out only after the new record is stored.
- **Lifecycle.** `create` → `running`; `stop` → `stopped` (disk kept); `sleep` → `sleeping`
  (memory checkpoint on the host's NVMe, `runsc checkpoint`); `wake` restores it
  (`runsc restore`), or cold-boots on the same disk when the checkpoint can't be used, and says
  which in `last_wake`; `delete` erases the disk and the checkpoint.
- **Memory isn't reserved.** gVisor shares host memory across machines. A machine's size is a
  limit. machined reports real use every 10 s and the scheduler places by it. Under memory
  pressure machined stops the heaviest machines first and says so in their records.
- **Isolation, always on:**
  - gVisor (`runsc`, systrap platform), every machine its own sandbox, non-root inside.
  - A network namespace per machine on a bridge where machines can't reach each other, and an
    nftables policy that drops private, link-local, CGNAT and metadata ranges and the host's own
    addresses whatever the machine's policy says. `allow` policies are HTTPS-only, matched on SNI.
  - A home disk per machine with a hard quota, and a capped writable OS layer.
  - Env values reach the machine's process only; they're never logged, never in a record, and
    stored only inside the state dir.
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

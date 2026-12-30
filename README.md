# machined

The agent on each server of roll's machine fleet. It runs **machines** for the control plane,
[`machines`](https://github.com/roll-sh/machines), which serves machines.roll.sh, in two tiers:
`shared` machines are gVisor sandboxes (memory not reserved), `vm` machines are Cloud Hypervisor
microVMs (their own kernel, native Docker, memory reserved). roll's agent sandboxes are its first
user: each one is a machine running `roll agent up`.

```
 machines.roll.sh (control plane)            one server (OVH eco, or AWS overflow)
 ┌───────────────────────────┐   WebSocket  ┌─────────────────────────────────────────┐
 │ scheduler, API, OVH, R2   │◀─────────────│ machined                                │
 │                           │  dialled by  │ ├─ link: hello, records, replies, usage │
 └───────────────────────────┘  the host    │ ├─ store: state dir (SQLite, 0600)      │
                                            │ ├─ runtimes: runsc (shared tier),       │
                                            │ │   cloud-hypervisor (vm tier) │ fake   │
                                            │ ├─ images: OCI pull → rootfs cache      │
                                            │ ├─ disks: lazy volumes over R2 chunks   │
                                            │ ├─ write-back: changed chunks → R2      │
                                            │ ├─ moves: TLS listener on vRack         │
                                            │ └─ network: bridge, nftables, TAP/veth  │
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
  - `drives.rs` (the host's own drives in the log, once a minute: how long writes and flushes
    take, their temperature, and a warning for a slow one), and `nvme.rs` (what the
    drives say of themselves once an hour: their health and last errors, kept across a reset)
  - `log.rs` (its own log, which nothing waits for: a journal that stops must not stop machined)
  - `memory.rs` (each machine's cgroup tuning: `memory.high`, swap, `cpu.weight`, `cpu.max`,
    and the memory signals it reads back);
  - `runtime/` (`fake.rs` for tests, both tiers; `tiered.rs`, which sends each machine to its
    tier's runtime; on Linux `gvisor/` (`runsc` driven directly) and `cloudhv/`
    (`cloud-hypervisor` and its API socket driven directly));
  - `image/` (registry pulls by digest, the hostile-layer unpacker), `bundle.rs` (`config.json`);
  - `network/` (the fabric both runtimes share: bridge, the nftables ruleset over every port,
    veth or TAP, fleet addresses' `/32` routes, the SNI proxy), `disk.rs`, `usage.rs`;
  - `storage/` (machines' volumes: `lazy.rs` over the chunk store, `host.rs` mounting them on
    Linux, `fake.rs` for tests, `Plain` elsewhere), `keys.rs` (machine and chunk keys, in
    memory only), `packs.rs` (pack URLs and snapshot answers from the control plane),
    `quiet.rs` (cgroup CPU and conntrack), `update.rs` and `agent/update.rs` (replacing
    itself with a build the control plane sends);
  - `moves/` (the move listener's TLS, bounded frames, memory diffs, Cloud Hypervisor's
    migration protocol and its relay) and `agent/{moves,target,writeback}.rs` (a move's source,
    its target, write-back and the spot interruption watch);
- `crates/machined-lazy`: the chunk store (docs/lazy.md): its format, crypto, the host's chunk
  cache, fetching, volumes, write-back and the NBD server. No control-plane types.
  - `gateway/` (the gateway role: `table.rs`, routes by generation; `render.rs`, the
    ruleset, keepalived.conf and conntrackd.conf; `mod.rs`, the link's `Peer` and the kernel),
    `network/gateway.rs` (a host's policy routing to the gateways) and `wireguard.rs` (a
    WireGuard interface's peers, through `wg`).
- `crates/machined-init`: a `vm` machine's PID 1 (static, musl), and the config disk's format
  it shares with machined.

## How it works

- **The host dials out.** No server has a public endpoint. machined enrolls once with a one-use
  token (`POST /v1/hosts/enroll`), stores its host token 0600, and keeps one WebSocket to
  `/v1/hosts/link`, reconnecting with backoff. The first frame is `hello` with every machine the
  host holds, whether it's draining, and its `incarnation`.
- **machined owns the truth for its host.** It stores every machine's record and sends each change
  (`record`, with a rising `seq` and its `cause`: the command that made it, or `exited`,
  `memory_pressure`, `oom`, `host_restart`, `idle`). The cause is stored on the record too
  (`last_cause`), so a `hello` carries why each machine is as it is, including a stop the host
  made while the link was down. The control plane only asks. `seq` is numbered by
  the state database, and the `incarnation` (128 random bits, hex) is made with it: a host that
  loses its state starts `seq` again under a new incarnation, and the control plane takes its
  records afresh.
- **Commands are idempotent by id.** A command id runs once; a repeat gets the stored reply. A
  reply goes out only after the new record is stored. A spec `MachineSpec::validate` refuses
  (an id it can't put in a path, an image not pinned by a valid `sha256:` digest, a zero size, a
  home that isn't absolute or has `..`) is `invalid_spec`; the control plane checks the same
  rules before sending one.
- **Tiers.** `facts.tiers` says what the host runs: `[shared]`, or `[shared, vm]` with the VM
  tier on. A create for a tier the host doesn't run answers `no_capacity` ("this host doesn't
  run vm machines") and never runs on the other runtime. A VM's memory plus 160 MiB must also
  fit above the pressure floor; the control plane reserves the same.
- **Lifecycle.** `create` → `running`; `stop` → `stopped` (disk kept); `sleep` → `sleeping`
  (memory checkpoint on the host's NVMe, `runsc checkpoint`); `wake` restores it
  (`runsc restore`), or cold-boots on the same disk when the checkpoint can't be used, and says
  which in `last_wake` (waking a stopped machine cold-boots it); `delete` erases the disk and
  the checkpoint. Asking for the state a machine is already in (`stop`, `sleep`, `wake`, or
  `start` on a running one) is a no-op success; `start` on a running machine still stores a given
  `env` for its next boot, so a rotated secret isn't lost. `start` on a sleeping machine is
  `invalid_state` (`wake` it).
- **A shared machine's memory isn't reserved.** gVisor shares host memory across machines. A
  machine's size is a limit. machined reports real use every 10 s and the scheduler places by
  it. The control plane acts first (no new shared machines on a host under 15 % free; moves
  machines away under 10 %). Under machined's own floor (`--pressure-available-mb`) it
  **sleeps** one machine (stops it only when the sleep fails), says so in its record (`error`,
  cause `memory_pressure`), and checks again; the control plane wakes it on a host with room.
  Which one (`agent/pressure.rs`): shared machines before VMs (their memory is reserved and
  counted); a machine using under half its size only when nothing else is left (a machine
  within its size is the last touched); then the one whose use grew most in the last five
  minutes, then the one using most.
- **A machine that fills its own memory slows down; it's never silently stuck** (`memory.rs`):
  - **Shared**: `memory.max` is its size. On a host with swap (the installer's zswap and
    encrypted swap file), its cgroup also gets `memory.swap.max` = its size and `memory.high`
    at 90 %, so the kernel reclaims it to swap and slows it before the limit. Without host swap
    it gets no `memory.high`: a soft limit with nowhere to reclaim into only stalls a machine.
    gVisor has no OOM killer of its own: past `memory.max` and its swap the host's OOM killer
    ends the whole sandbox (`scripts/e2e.sh` shows it, below).
  - **VM**: the guest manages its own memory. `machined-init` turns on zram (half its memory,
    priority 100) and a swap disk from the host (serial `machined-swap`, its memory's size,
    priority 10, `discard`): on ZFS a sparse, encrypted `swap` zvol in the machine's dataset;
    otherwise a sparse file in its directory on the encrypted data volume. Init
    (`oom_score_adj` −1000) and `dockerd` (−900) are the last the guest's OOM killer picks, so
    it ends the command's processes, not the machine.
  - **When the OOM killer ends a machine**, the record says so in the same pass that notices
    the exit: state `stopped`, cause `oom`, error `out_of_memory` with what happened ("out of
    memory: the machine used all of its 128 MiB of memory and its swap, and the host's OOM
    killer ended its sandbox…"). A shared machine's is the cgroup's `oom_kill` count; a VM's is
    its guest's report (below) that its command died of SIGKILL while its OOM count rose, with
    the process the kernel log names (`python3 (pid 812)`). The control plane restarts it.
  - **Usage carries each machine's memory health** (`MachineUsage.memory`): OOM kills since
    boot, swap in use, `throttled` (went over `memory.high` since the last report),
    `thrashing` (its cgroup's PSI `memory.pressure` `full avg10` at 20 % or more for 60 s:
    stuck on memory, so its owner hears it and can be offered more), and the last process
    killed. A VM's come from its guest (`from_guest`), its stall from the VMM's cgroup. A shared
    machine's says what its memory holds (`split`: its programs' data, its disks' files, what
    can't be taken back, and the most it may swap), and the host's report its swap (`swap`:
    total, free, `vm.swappiness`), so a machine stalled with nothing swapped can be explained
    without a login on the host.
  - **Guest reports are untrusted.** `machined-init` sends one JSON line every 10 s (and on
    exit) over vsock to port 1024 (`--vsock cid=3`, the host's unix socket
    `<vm>/vsock.sock_1024`). machined reads at most 512 bytes per connection, one at a time,
    for at most 2 s, and keeps only printable text (80 characters) of a process name. Reports
    only become warnings to the machine's owner: never placement, billing or pressure.
- **A machine can be given more memory without a restart** (`resize`, `agent/commands.rs`):
  - A running machine only grows. A shared machine's cgroup is raised at once (`memory.max`,
    and its swap and `memory.high` with it). A VM boots with a virtio-mem device three times its
    size (`hotplug_method=virtio-mem,hotplug_size=…`; the guest onlines what's plugged,
    `memhp_default_state=online memory_hotplug.online_policy=auto-movable`), so it grows live up
    to four times its boot size: its VMM's `memory.max` goes up first, then `vm.resize`
    (`desired_ram`), and both go back if that fails. Past that it's `invalid_state` (stop it,
    resize, start).
  - A VM's growth is reserved, so the host must have it free over the pressure floor, or it's
    `no_capacity`. A shared machine's isn't reserved, as at create.
  - A stopped or failed machine takes any valid size (smaller too) at its next start; a
    sleeping one is `invalid_state` (its checkpoint has its old memory). The same size is a
    no-op. The record's `size` is the new one.
- **A machine's disk grows while it runs** (`resize` with `disk_gb`; `facts.features.resize_disk`,
  lazy volumes only; docs/lazy.md, "Growing"): the volume, its device and its filesystem in turn,
  with nothing in the machine paused. A VM's guest grows its own filesystem within three seconds.
  It never shrinks (`invalid_state`). A stopped machine's grows before its next boot.
- **A machine can boot another image and keep its disks** (`start` with `image`,
  `agent/commands.rs`): the image (pinned by digest, else `invalid_spec`) is pulled first, and a
  VM's root disk built (`prepare_boot`), so a pull that fails leaves the machine as it was. Then
  the spec and the record take the new image, and the machine boots it cold, with the same id,
  home, size, env and network. Its home volume is kept as it is; everything else of the old
  image is gone: a sandbox's rootfs and overlay are rebuilt from the new image's (per digest,
  `<data>/images/<digest>/`), and a VM gets the new image's `rootfs.ext4` and a fresh scratch
  disk.
  - A stopped or failed machine boots it now. A sleeping one has its checkpoint dropped first
    (its memory is the old image's) and boots cold: it never restores (whatever image the start
    names). A running one is `invalid_state`: the control plane stops it first.
  - The same image is an ordinary start. A host says it takes `image` in its facts
    (`features.start_image`); the control plane never sends it to one that doesn't.
- **A full disk is a warning first, never a dead host** (the control plane decides; machined
  measures):
  - **Each machine's disk**: about once a minute (`--disk-every-secs`, 60), and in every report
    (10 s) while it runs low, so that it's given more in time (`disk_runs_low`), usage carries each
    running machine's `disk_used_bytes`, as the machine sees its disk against `disk_gb`: a
    shared machine's ZFS `referenced` (what its `refquota` counts, never its snapshots), a VM's
    zvol's `logicalreferenced` (what its guest wrote and didn't discard, before compression),
    or, without ZFS, its home's blocks. The control plane warns its owner at 85 % and 95 %; at
    100 % its writes fail inside it (`ENOSPC`), and nothing else does.
  - **The host's disk**: the same reports carry `disk_total_bytes`, the pool's usable size
    (its root's used plus available: a dataset's own statvfs total shrinks as its siblings
    grow), so the control plane sees how full the pool is and acts on its watermarks (no new
    disks at 75 %, moves at 85 %, the operator at 90 %).
  - **The pool never reaches 100 %**: the installer's `fleet/reserve` holds 5 % of it (at least
    1 GiB) that nothing can take; the operator frees it in an emergency (`zfs set
    refreservation=none fleet/reserve`).
  - **A VM's swap counts**: its swap disk is the size of its memory, so a create needs
    `disk_gb` plus that free (`Size::disk_bytes`), as placement counts it.
- **CPU: no machine starves its neighbours, and none is throttled below its size.** Every
  machine's cgroup has `cpu.max` of its vCPUs (a VM's VMM a quarter CPU more, for its I/O
  threads), so one pegging its vCPUs gets exactly them, all month. `cpu.weight` is 100 per vCPU
  for a shared machine and 200 for a VM's: under contention VMs' vCPUs win, and shared machines
  share by size. A **spare** VM (`spec.spare`; `features.spare` says the host can) runs on what
  the others leave: its vCPUs weigh 10 each, its own disks share a rate (50 MiB/s and 2,000
  operations a second per vCPU, syncs counted, held by its VMM and not measured on a real host
  yet), and it's the first to rest when memory runs short. Contention is measured and reported, and the control plane moves machines
  away (its docs/moves.md, "CPU"; `cpu.rs`):
  - **Per host**, each usage report: how busy its cores were (`/proc/stat`; or, when the
    machines' parent cgroup has a `cpu.max`, CPUs kept back for the host, that cgroup's use
    against its quota), PSI `cpu` `some` (`wait`) and `procs_running` (`runnable`).
  - **Per machine**: `wait`, the share of the interval it waited for a CPU because others had
    them (its cgroup's `cpu.pressure` `some`, less the share its own `cpu.max` throttled it,
    `cpu.stat`'s `throttled_usec`: a throttled task counts in PSI too, and waiting at its own
    size is using what it bought); `throttled`; and `starved` once `wait` stayed at 20 % or more
    for `--starve-after-secs` (30). machined logs it; the control plane tells the machine's
    owner and moves its busy neighbours.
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
- **A copy of another machine** (a prepare whose `from.machine` names it; `facts.features.copies`):
  the new machine adopts the other's snapshot under its own name, reading the same chunks, and
  goes on with its own snapshots. The other machine is never touched. Both must be in one
  account's chunk domain.
- **An image that switches users itself** (`spec.own_users`, the uid of the user it drops to;
  `facts.features.own_users` says the host can): its process starts as root holding only
  `CAP_SETUID`, `CAP_SETGID` and `CAP_KILL`, still with `noNewPrivileges`, and that uid owns the
  home disk. roll's sandboxes use it to keep what agents run away from their daemon's data. Every
  other machine runs as uid 1000 with nothing, in both tiers.
- **The VM tier: one Cloud Hypervisor microVM per machine**, driven through `cloud-hypervisor`
  and its HTTP API socket (no libvirt; `ch-remote` is only for people):
  - **Boot**: `--kernel <vmlinux> --initramfs <machined-init> --cpus boot=<vcpus> --memory
    size=<memory_mb>M`, virtio disks the guest finds by serial (never by order: rootfs, home,
    scratch, config and its swap disk), a virtio-net on the machine's TAP, vsock (CID 3) for
    its memory reports, the console to a file in the state dir, and
    `--guest-reset-action exit-vmm`. The memory line also has `hotplug_method=virtio-mem` and
    `hotplug_size` of three times the memory, for `resize`. The VMM runs in its own session (it outlives a machined
    restart, which finds it again by its API socket) and in cgroup `/machined/<id>` with
    `memory.max` = memory + 160 MiB, entered before it allocates guest memory. Usage is that
    cgroup's `memory.current` (guest memory the VM touched plus the VMM's own) and `cpu.stat`.
  - **A VM gives memory back like a shared machine**: `--balloon
    size=0,deflate_on_oom=on,free_page_reporting=on`. The guest reports pages it frees and the
    VMM drops them, so `memory.current` follows what the guest really uses; the balloon is never
    inflated (`size=0`), and deflates if the guest runs out. machined-init drops an
    idle guest's page cache (`memory.reclaim`, `swappiness=0`: file pages only): idle for two minutes (under 5 % of its CPUs),
    then half of what's past 5 % of its memory every 30 s, whatever the kernel thinks of it.
    What it reported stays off the host through a sleep: the snapshot's zeros are made holes, which
    a restore leaves untouched (the guest's kernel wouldn't report the same pages again).
    Its own disks go past the host's page cache (`direct=on`), which kept a second copy. A 2 GiB
    VM that had filled its memory held 0.5 GiB five minutes after its work ended
    (`scripts/e2e-vm.sh`, 2026-12-26); until then it kept all of it for good.
    The control plane places a VM by what it holds plus 15 % of its size, at least half its
    size (`machined_proto::vm_counted_bytes`); a create here needs that half free above the
    pressure floor, a resize the whole growth. A VM that grows back is slept by the memory floor
    after every shared machine, and moved by the control plane's memory mover.
  - **KSM** (`--ksm`, off by default): `mergeable=on` on the VM's memory, so the kernel's
    samepage merging can share identical pages across VMs. Off unless the operator turns it
    on, because merging across tenants is a side channel: a VM can time copy-on-write faults to
    learn whether another holds a page (and Rowhammer can flip shared pages). It's the fleet
    owner's call; the installer's `--ksm` also tunes `/sys/kernel/mm/ksm`.
  - **The guest**: the pinned kernel configures eth0 from `ip=` on its command line (address
    from the slot, the gateway, up to two resolvers). `machined-init` mounts the image
    read-only under an overlay whose upper layer is the scratch disk, mounts the home disk at
    `spec.home` (`discard`, so deletes give blocks back to the sparse file), writes resolv.conf
    and hosts, brings `lo` up, starts `dockerd` when the image has one (its data on the home
    disk, `<home>/.docker-data`), runs the command as uid 1000 (in the `docker` group when
    there is one; as root with the three capabilities for `own_users`, or outright for `root`) with the env a sandbox gets, and powers the VM off when the command exits.
  - **Stop**: the ACPI power button (init sends the command SIGTERM, SIGKILL 10 s later, then
    powers off), SIGKILL to the VMM after 25 s. **Sleep**: pause, `vm.snapshot` to
    `<data>/checkpoints/<id>`, end the VMM, then the `complete` marker (a snapshot is usable
    only once it's whole and its VMM is gone; a new one removes the marker first). **Wake**:
    `--restore` then `vm.resume`, the snapshot dropped once memory is copied back; any failure
    cold-boots on the same disks, and `last_wake` says which. **Delete** removes the disks,
    the snapshot, the config disk and the log. Exits and memory pressure are noticed and
    reported as for gVisor.
  - Errors come from the VMM's own log (`<state>/vm-logs/<id>.log`, its stderr), never from the
    guest's console.
  - **The guest kernel is roll's own** when the bundle has it (`deploy/kernel/build.sh`): Cloud
    Hypervisor's, at the pinned tag, with `deploy/kernel/roll.config` on top (bridges and
    netfilter, IPv6 on loopback, VXLAN, binfmt, PSI). `dockerd` then networks its containers its
    ordinary way (an image without `iptables` keeps `--bridge=none`). Its release ends in `-roll`,
    which machined reads from the file and says in its facts (`features.guest_bridge`). An update
    replaces it like `machined-init`, keeping `.prev`; a VM that runs or sleeps keeps the kernel in
    its memory until its next cold boot. A machined from before 7793727 doesn't know the kernel and
    leaves it out of its update: the update after that one brings it. Without it, the installer fetches Cloud Hypervisor's own,
    which has no netfilter and no bridge: `dockerd` runs with `--bridge=none --iptables=false`, and
    containers get only `lo` unless they use `--network host`.
  - **Root in a VM** (`spec.root`, VMs only, never with `own_users`; `features.root` says the host
    can): the process is root in its own guest with every capability, for CI (`sudo`, package
    installs, service containers). Its home disk still belongs to uid 1000.
- **A guard watches machined** (`machined guard`, `machined-guard.service`, `guard.rs`): machined
  touches a pulse file only while its own work gets done (`pulse.rs`). When it stops, the guard
  logs what every thread waits on and what the kernel says is stuck, and ends machined, which
  starts again under machines that go on running. Only a server that a new machined doesn't bring
  back is rebooted, at most once an hour (`--no-reboot` never), or one whose own drive takes no
  writes for three minutes, at once: nothing on it goes on. A machined that still serves its
  machines' disks is never ended while the pool takes writes: what else of it stands still is only
  written down. The guard needs no drive for any of this, and sends what it saw (every blocked
  thread, the drives' open requests, the kernel's newest messages) to the control plane from
  memory. It also sends the server's journal there, from where it left off, so what happened on a
  server that hung is read there.
- **Slots.** Each machine holds a slot (2–65533, stored): its address is 10.200.x.y from it, its
  port on the bridge is a veth `mh<slot>` (shared) or a TAP `mt<slot>` (vm, MAC
  `52:54:0a:c8:<slot>`), and its XFS quota project is 100000 + slot.
- **Network.** A fresh netns (`machined-<id>`) per boot or restore (runsc takes the interface
  over) with a veth on bridge `mbr0`, or for a VM a fresh TAP on `mbr0` (10.200.0.1/16, ports
  isolated), masquerade out, IPv4 only. One nftables ruleset (`table inet machined`, `table
  bridge machined`) is rendered whole from every machine of both tiers (a TAP gets exactly the
  rules a veth does) and replaced atomically with `nft -f` on every change. It drops traffic between
  machines (bridged and routed), to private, CGNAT, link-local, loopback, multicast and
  reserved ranges and the host's own addresses, all IPv6, and a port speaking for another
  machine's address. `none` drops all egress. `allow` redirects TCP 443 to machined's SNI proxy
  on 10.200.0.1:15443, which reads the ClientHello's name, matches it against the list, resolves
  it itself and splices to a public address; DNS to the configured resolvers (`--dns`) is the
  only other traffic `allow` machines have.
- **Images.** A pull reads the manifest, then downloads the layers it doesn't have, up to four
  at once in the manifest's order, each streamed to a file under its digest, hashed as it comes
  and never past its declared size. The layers unpack in order as their bytes arrive (a layer
  unpacks while it downloads), and the tree counts only once every layer matched its digest; any
  failure throws the tree away. Layers are kept by digest (`<data>/images/blobs/<digest>`), so a
  new version of an image downloads only the layers that changed; a kept layer is checked
  against its digest again as it's read, and dropped if it no longer matches. A create, a start
  and a wake serve the machine's volumes while its image gets ready (pulled, and a VM's root
  disk built), and log how long each part took (`disks_ms`, `image_ms`, `boot_ms`,
  `restore_ms`).
- **Warm images.** The control plane sends `warm` (only to hosts whose facts carry
  `warm_images`): the images machines are likely to run here next, most wanted first, those VMs
  run marked. machined takes the first eight and gets each ready before any machine asks,
  while the disk has room: what it holds besides the chunk cache (which gives way to everything
  else) under 55 %, and 48 GiB free. Images no machine here (or a copy kept here) runs, and that
  `warm` doesn't name, go least recently used first: all but four while there's room, every one
  past 65 % or under 24 GiB free; never one used in the last 15 minutes, and never while a pull
  runs. Layers no remaining image is made of go with them. Facts and usage report the images
  ready (`warm_images`, most recently used first), so placement can prefer a host that has a
  machine's image.
- **Disk layout.** `<data>/images/<digest>/{rootfs,config.json,layers.json,used}`,
  `<data>/images/blobs/<digest>`, `<data>/machines/<id>/{home,
  overlay}`, `<data>/checkpoints/<id>` (a `complete` marker makes it usable),
  `<state>/bundles/<id>/config.json` (it holds env values: state dir, 0600). Home quotas are XFS
  project quotas when the data dir's filesystem has them (`prjquota`); otherwise machined logs,
  per machine, that the quota is not enforced, and its facts say `disk_quota_enforced: false`.
  A VM's disks are files (nothing is mounted on the host; ext4 images built with `mkfs.ext4 -d`):
  - `<data>/images/<digest>/rootfs.ext4`: the image's rootfs as a read-only ext4, built once per
    digest from the cached rootfs and shared by every VM of that image;
  - `<data>/machines/<id>/scratch.ext4`: the overlay's upper layer, sparse, capped at
    `--overlay-mb`, made fresh at every cold boot (a restore keeps it);
  - `<data>/machines/<id>/home.ext4`: a sparse ext4 of `disk_gb`, its root owned by uid 1000.
    The file's size is the quota, always enforced; `disk_used_bytes` is its allocated blocks
    (ext4's own metadata included);
  - `<state>/vm/<id>/{config.img,api.sock,pid,console.log}` (0700): the read-only config disk
    (command, home, uid and env: the only place a VM's env values are on the host, 0600), the
    API socket, the VMM's pid and the guest's console;
  - `<state>/vm-logs/<id>.log`, and `<data>/vm/initramfs.cpio` (`machined-init`, rewritten at
    every start).
- **Disks are encrypted at rest**, in layers:
  - Chunks are sealed under their account's chunk key before they reach the host's cache or
    object storage. What a machine wrote since its last snapshot is in its own natively
    encrypted ZFS dataset with its own key (`--zfs-root`), sent by the control plane and held in
    memory.
  - Under everything, the pool `fleet` is on LUKS2 (aes-xts, 4 KiB sectors, one device per data
    partition), keyed by the control plane: `POST /v1/hosts/disk-key` with the host's token
    answers the host's 32 random bytes, which go to `cryptsetup` on its stdin and are never on a
    disk, in an argument, a log or an error (`luks.rs`). `machined disk open` fetches it
    (retrying network errors and `5xx` with backoff, for as long as it takes) and opens each
    device as `/dev/mapper/machined-<LUKS UUID>`; the installer runs it with `--format` once,
    and `deploy/machined-disks.service` at every boot, before the pool is imported and machined
    starts. A revoked host gets `401`: nothing is retried, the disks stay closed, and machined
    (which requires the unit) doesn't start. At boot a device that's missing or won't open is
    skipped with a warning, so a mirror with a dead disk comes up degraded.
  - So the data dir (`fleet/srv`: images, the chunk cache, mountpoints) and the state dir
    (`fleet/state`: the state database with machines' env, their output, runsc state, the move
    listener's key) are both on LUKS. The host's enrollment is the one thing outside, in
    `/etc/machined/host.json` (`--host-file`, 0600): it's what fetches the key, and revoking the
    host is what makes it worthless.
  - machined refuses to start unless the data dir and the state dir are each on dm-crypt (or
    stacked on it: LVM, a partition), or on a ZFS dataset whose pool's every device (data, log,
    cache and spare) is (`disk.rs`, `encryption`; a dataset's own device is anonymous, so its
    pool's devices are what's checked). `--allow-unencrypted` is for development only; the
    control plane never passes it.

## Moves

Invisible moves (docs/moves.md in the machines repo): a machine changes hosts without a
connection resetting or a process restarting. Its targets, measured by `scripts/e2e-moves.sh`:

| Move | Pause p50 | Pause p99 | Connections reset | Processes restarted |
|---|---|---|---|---|
| a quiet machine | not visible (in a gap) | | 0 | 0 |
| a busy shared machine | ≤ 1 s | ≤ 3 s | 0 | 0 |
| a busy VM | ≤ 300 ms | ≤ 1 s | 0 | 0 |

- **Disks are lazy volumes** (`--lazy-volumes`; docs/lazy.md; `facts.replication` is true
  only then). A machine's home (`disk_gb`), its writable OS layer and its memory checkpoints are
  block devices machined serves (NBD) over fixed-size chunks (`--chunk-kib`, 1024), each sealed
  under its account's chunk key and named by a keyed hash, so they're deduplicated within an
  account and never across. Reads come from the host's chunk cache (`--chunk-cache`), or from
  object storage through presigned `GET`s the control plane signs (`pack_urls`). Every chunk
  is checked against its name before use.
- **Keys.** The control plane sends `keys` (machine, generation, key, and its account's chunk
  key and domain) after every `hello` and before any command that needs one. machined keeps
  them in memory only (zeroed on drop, never logged, never in a `Debug` or an error); a machine
  whose key hasn't come can't be made, started, woken, prepared or received (`no_key`). Every
  spec carries a `generation`: a command or key for an older generation than the one held is
  refused (`invalid_state`), and records say their generation.
- **Write-back**, every `--writeback-secs` (5; 0 turns it off): each machine's chunks written
  since its last snapshot are synced (its filesystems first), sealed, packed and uploaded
  (`pack_upload` → the control plane's `pack_url`, a presigned PUT signing the pack's length
  and SHA-256: object storage refuses other bytes), then the snapshot is reported
  (`snapshot_stored`). Only when the control plane keeps it (`snapshot_ack`) do those chunks
  count clean; a pack it says is `gone` is forgotten and its chunks written again. Failures
  back off; it never blocks a machine. A sleeping or stopped machine is snapshotted once each
  time its record changes, its checkpoint with it: a *resting* snapshot (`resting_seq`, the
  record it holds whole), which is what lets the control plane release it. Usage carries each
  machine's `snapshot_seq` and `dirty_bytes`.
- **The disk is a cache** (the control plane's docs/cache.md). The chunk cache drops its least
  recently used chunks past `cache_limits` (70 % of the pool by default, down to 65 %; the
  control plane sends both after every `hello`), counting what isn't cache first; usage carries
  its bytes, hits and misses. A resting machine is bound to no host: `release {machine, seq}`
  lets a sleeping or stopped machine go once its resting snapshot is verified in object storage,
  only if this host's kept snapshot is still `seq`, at its generation, with the record it was
  taken of and nothing written since (else `invalid_state`, and it stays). The machine is marked
  `releasing` durably before anything is erased; from then every command but `release`, `delete`
  and a `prepare` at a newer generation is refused, and a crash mid-erase is finished by the
  same command resent. Its keys go with it; its chunks stay in the cache, and the host keeps
  its copy (volumes mounted, checkpoint and all) while the cache has room (`--parked-max`, 256):
  a `prepare` naming exactly the snapshot it was released at, at its generation, takes the copy
  back in place, nothing fetched (`fetched.kept`), and `forget {machine, seq}` drops it once the
  machine went elsewhere (docs/lazy.md, "A released machine's copy"). A machine comes back,
  on this host or any other, with `prepare {from, arrive: sleeping | stopped}`: the host adopts
  snapshot `from` (its root and index pages, a few KiB) and the machine is ready; chunks come as
  they're read, from the cache when it holds them, its working set (what its last wake read
  first) and memory checkpoint first in the background. gVisor restores while memory loads
  (`runsc restore --background`). The reply carries a `fetched` report (`GET`s, bytes, the
  snapshot's stored bytes, fetch and total ms, and how many of the chunks its wake reads first
  the cache held). With `run: true` the prepare wakes (or starts) the machine too, so a wake of a
  released machine is one command.
- **Quiet.** Usage says `quiet` when a machine used under 2% of a vCPU and moved no bytes on
  any flow but its long-lived idle ones (conntrack, `nf_conntrack_acct`) over 30 s. A
  cut-over waits for the same test over 100 ms (a gap).
- **Fleet addresses.** A machine with `spec.address` (10.64.0.0/10) has it for life: its port
  is on the bridge as usual, isolated like a slot address, routed here as a `/32` (from
  10.64.0.1 on `mbr0`), reachable from the private interface and not masqueraded towards it.
  Only a machine with one moves while running; a sleeping or stopped one moves without.
- **The move listener**: TLS on `--private-addr:--move-port` (7443) with a self-signed
  certificate made once (`<state>/move-tls`, 0600), its SHA-256 in the facts for sources to
  pin. It accepts connections only from `--fleet-network` (10.0.0.0/8), and a source proves
  itself with the one-use token the target's `prepare` named (`incoming_move.token_sha256`).
  Every frame is bounded before anything is allocated.
- **A move.** `prepare` on the target (image, the source's newest kept snapshot adopted,
  network; `incoming`), then `send_to` on the source, which:
  1. catches the target's disk up with the chunks written since that snapshot while the machine
     runs (until what's left is under 64 MB, 8 rounds, or the deadline);
  2. shared tier: sends a memory base (the last sleep's checkpoint if under 30 min old, else
     `runsc checkpoint --leave-running` in a gap), waits for a gap (or `deadline_secs`), then
     cuts over: checkpoint, the chunks written since the last round and the memory diff against the base,
     restore on the target (`runsc restore --background`);
  3. VM: Cloud Hypervisor's live migration between the two VMMs, relayed over the connection,
     with the chunks written since the last round sent in the pause before the device state;
  4. replies with a `MoveReport` (base, catch-up rounds and bytes, gap wait, `in_gap`,
     `pause_ms`, `pause_bytes`, total) and the machine is `moved` here: stopped, data kept,
     until `delete`. The target sends the record with cause `moved_in`. Until the fleet's
     routes switch, what still reaches the machine's fleet address here is forwarded to the
     target's private address (its `/32` goes `via` the target until `delete`, or until it runs
     here again), so a client's packets in between, ACKs among them, aren't dropped: a restored
     gVisor sandbox doesn't retransmit what was in flight at the checkpoint (docs/lazy.md, "Why
     a restored sandbox doesn't retransmit"). The forward is stored before the route is set: a
     machined restart forwards the address to the target again rather than to this host's
     bridge, until the copy is deleted.

  A failure before the target runs it resumes the machine here (from the cut-over image, else
  a cold boot) and answers `move_failed`. Once the target was told to start it, a failure is
  in doubt: the machine stays `moved` (never running in two places) and `abort` resumes it.
  `abort` on a target discards what it received.

  A sleeping or stopped machine moves with `send_to` too, without a gap or a memory diff: its
  catch-up, then what was written since (a sleeping one's checkpoint is in its volumes), and it arrives as it
  left (`moved_in`, still asleep or stopped). An `abort` puts a moved machine back as it was:
  a stopped one stays stopped.
- **Spot interruptions** (`--aws`): machined polls IMDSv2's `spot/instance-action`; on one it
  says `leaving { at }` (again every 30 s) and writes every machine back at once.

## Gateways

A fleet machine's traffic leaves through its site's **egress gateway pair**, not its host
(docs/moves.md §1), so its connections and its public address survive a move: the gateways
NAT it to one public address (an OVH Additional IP), and only the route to the machine's
`/32` changes when it moves. Measured by `scripts/e2e-gateway.sh` (below).

```
 internet ── 203.0.113.10 (keepalived moves it) ── gateway 1 ═ conntrackd ═ gateway 2
                                                      │  VIP 10.x.255.1 (private)  │
            10.64.0.7/32 via host A ── private network (vRack) ── WireGuard to AWS hosts
```

- **The role.** `machined gateway run` enrolls as role `gateway` (facts: `role`, `gateway`
  {site, public and private addresses, VIP}, `wireguard` {public key, endpoint}, runtime
  `none`), keeps the same link as a host and runs no machines (a command answers
  `invalid_state`).
- **Routes.** After `hello` the control plane sends the site's whole table (`routes`,
  `full: true`), then deltas: per machine, its fleet address, a `generation`, `via` (the host's
  private address; none withdraws it) and inbound port `forwards`. The newest generation wins,
  a withdrawal stays as a tombstone so a late copy can't bring a route back, and an address
  belongs to one machine at a time. Each update is answered with `routes_applied`: every
  machine's generation now held and an `error` when the kernel refused, sent only once the
  kernel has the routes. The table is saved (`<state>/gateway.json`), so a restarted gateway
  routes before the link is back, and it reconciles the kernel every 30 s. A `via` must be a
  private address outside the fleet's range.
- **NAT.** `table inet machined_gateway`: the fleet's traffic is `snat`ed to the public address
  (not masqueraded, so a failover keeps the ports), forwards are DNATed to the machine with the
  client's own address kept, and nothing goes from one fleet address to another, nor from the
  private network to the fleet except as forwards and replies. A flow the gateway doesn't know
  is dropped, never answered: after a failover, a packet that beats conntrackd's commit is
  retransmitted instead of reset. The public address answers only replies, WireGuard and ping.
- **The pair.** keepalived (unicast VRRP, both BACKUP with `nopreempt`) moves the VIP and the
  public address together; conntrackd (FTFW over UDP 3780) keeps the other's connections, and
  `deploy/gateway-failover.sh` commits them into the kernel when a gateway becomes primary.
  `machined gateway config --peer … --router-id … [--priority]` renders both configs.
- **Hosts.** `machined run --gateway <vip>` (needs `--private-addr`): fleet sources from `mbr0`
  go to the VIP by policy routing (`ip rule priority 1064 from 10.64.0.0/10 iif mbr0 lookup
  1064`), fleet machines aren't masqueraded and go out only towards the private interface, and in
  from it only from public sources (what the gateways forward, the client's address kept), so
  no other host or host's machine reaches a machine directly. Slot
  machines (10.200/16) keep leaving through the host. `--via-gateway <cidr>,…` routes private
  ranges only the gateways reach (the AWS tunnels from OVH, the vRack from AWS). Without
  `--gateway` nothing changes.
- **AWS hosts** reach their site over WireGuard (`--wireguard`; the installer's `--aws`): the
  key is made on the host (0600) and only its public key leaves, in the facts. The control
  plane sends `peers`: to the AWS host, the pair (one shared key, endpoint
  `<public>:51820`, allowed `0.0.0.0/0`); to the gateways, each AWS host (its key and tunnel
  `/32`). A gateway adds a machine's `/32` to an AWS host's allowed IPs while its route is via
  that host's tunnel address. machined never reads a private key (`wg show <if> public-key`
  and `peers` only).

## Rules

- Edition 2024; dependencies in the root `Cargo.toml` `[workspace.dependencies]`.
- Never size an allocation from a length the control plane sent. Bound frames and bodies.
- Linux-only code is behind `cfg(target_os = "linux")`; everything else, tests included, builds
  and runs on macOS with the fake runtime.
- No test needs root, gVisor, KVM, ZFS or the network. Real gVisor runs in the Docker e2e
  (`scripts/e2e.sh`), real VMs in `scripts/e2e-vm.sh`, real moves in `scripts/e2e-moves.sh`.
- Keys, tokens and presigned URLs are never logged, never in a `Debug` or an error, and kept in
  memory only (`Secret`, `keys.rs`).
- Run `cargo clippy --all-targets -- -D warnings` and `cargo test` before you finish.

## Updates

There's no SSH to a host for an upgrade: the control plane sends `update` (a presigned GET of
the installer bundle, its SHA-256 and the build's version) to a host whose facts say
`features.update`, and machined replaces itself (`update.rs`, `agent/update.rs`):

1. The bundle is downloaded into `<state>/update/` (at most 512 MiB, hashed as it comes). Its
   SHA-256 must be the one named before anything else happens; otherwise it's deleted and
   nothing is replaced.
2. Only `machined` and `machined-init` are unpacked from it (plain files, at most 256 MiB each;
   a link, a device or a repeated name is refused), beside the files they replace:
   `/usr/local/bin/machined` (the binary that's running, `current_exe`) and `--vm-init`
   (`/usr/local/lib/machined/machined-init`, put there on a server without KVM too).
3. machined waits for a quiet host: no command running (every command holds a gate shared; the
   update takes it alone, and commands that arrive meanwhile wait and are resent by the control
   plane after the restart), no move in flight on either side, no write-back running (none
   starts while it waits). Not quiet within 5 minutes: the update fails and nothing is replaced.
4. It runs the new `machined --version`, which takes over (`takeover.rs`): it waits for a moment in
   which no thread of the old machined waits for a disk that machined itself serves (such a thread
   can't be killed, and until it ends no new machined is started; machined syncs machines' disks
   in processes of their own for the same reason), puts the files in place, ends the old machined
   and restarts the service. Each old file is kept as `<name>.prev` (a hard link), and the new one
   is renamed over it, so whoever opens the path gets the old file or the new one.
5. Sandboxes and VMs keep running and the new machined finds them again, as after any restart;
   their volumes are served again once their keys come over the link, side by side, and until then
   nothing that needs a machine's disk touches it. What the old machined left unanswered the
   kernel sends to the new one within about a second (docs/lazy.md). Its hello's
   `machined_version` is the new revision.
6. If no disk is served again within 30 s, the new build puts the old files back and restarts
   the service; the kernel log says so.

The new build does all of this itself from step 4 on, so a build is only ever as hard to update
*from* as its first three steps. A machined that crashes comes back the same way: systemd starts
it, and a disk waits for that and up to 5 s more.

Any failure sends `update_failed` with why (never the URL, which is a credential). Rolling back
is another update to the old bundle, or by hand: `mv /usr/local/bin/machined.prev
/usr/local/bin/machined && systemctl restart machined`. The version is the git revision the
build is from (`build.rs`: `MACHINED_GIT_REV`, else `git rev-parse --short=12 HEAD`); a release
build in Docker without `.git` sets `MACHINED_GIT_REV`.

`scripts/e2e-moves.sh` with `E2E_UPGRADE_FROM=<revision>` updates a host back and forth under
gVisor sandboxes that write and read back all the time, and kills it in between;
`E2E_UPGRADE_BROKEN=1` rehearses the undo. Not verified: an update with VMs running.

## Running it

- `machined run --control-plane <url> --state-dir <dir> --data-dir <dir> [--host-file <f>]
  [--enroll-token-file <f>] [--runtime gvisor|fake] [--allow-unencrypted]`. `deploy/install.sh`
  installs it on Ubuntu 24.04 with a pinned, checksum-checked gVisor release (runsc and its
  `gvisor-bin/` sidecars), and `deploy/machined.service` runs it (`KillMode=process`: sandboxes
  and VMs outlive a restart, and machined finds them again). Logs go to stderr.
- `machined disk open --control-plane <url> --host-file <f> [--enroll-token-file <f>] --device
  <dev>… [--format]` (or `MACHINED_CONTROL_PLANE`, `MACHINED_HOST_FILE`, `MACHINED_DISKS`
  comma-separated): enrolls if it hasn't (with facts its first hello replaces), fetches the disk
  key and opens each device, printing the mapped paths on stdout. `--format` makes a device
  that isn't LUKS yet, and holds no signature (`blkid -p`), LUKS2 first (pbkdf2 at its minimum:
  the key is 32 random bytes, so stretching it buys nothing); any failure is then an error.
  Devices open with discards (ZFS's TRIM reaches the NVMe) and without dm-crypt's workqueues.
- The VM tier: `--vm` (or `MACHINED_VM=1`), with `--cloud-hypervisor`
  (`/usr/local/bin/cloud-hypervisor`), `--vm-kernel` (`/usr/local/lib/machined/vmlinux`) and
  `--vm-init` (`/usr/local/lib/machined/machined-init`). It's on only when `/dev/kvm`, those
  three and `mkfs.ext4` are there; otherwise machined logs why and runs `shared` machines only
  (`facts.tiers` says so). `--overlay-mb` caps a VM's scratch disk as it caps a sandbox's
  overlay.
- On a server with KVM the installer also installs Cloud Hypervisor v55.0's static
  `cloud-hypervisor` and `ch-remote`, and the guest kernel Cloud Hypervisor publishes
  (`cloud-hypervisor/linux` `ch-release-v7.2.8-20261125`: `vmlinux-x86_64`, or `Image-arm64`),
  each pinned by URL and sha512; puts the bundle's `machined-init` in `/usr/local/lib/machined/`;
  and writes `MACHINED_VM=1` to `/etc/machined/env`. `--no-vm` leaves the tier off.
- The installer reads `MACHINED_CONTROL_PLANE` and `MACHINED_ENROLL_TOKEN` from its environment
  (never its arguments) and writes the token to `/etc/machined/enroll-token` 0600 without printing
  it. It runs from a bundle: `deploy/bundle.sh <machined> <machined-init> <out.tar.gz>` packs a Linux
  build with `machined-init` (static, musl), `install.sh`, `machined.service` and
  `machined-disks.service`. Build it for x86_64 on a glibc no newer than Ubuntu 24.04's (Debian
  bookworm's `rust` image does). It's an object in the fleet's bucket (`installer/machined-<rev>-x86_64.tar.gz`, uploaded
  with its SHA-256): the control plane's `MACHINES_INSTALLER_OBJECT` and `MACHINES_INSTALLER_SHA256`
  name it, and each install gets a GET presigned for a day; the server checks the hash before
  unpacking it and running `install.sh` (machines' `deploy/aws/README.md`, "Publishing an
  installer bundle").
- `scripts/e2e-nbd.sh` serves a volume to the kernel's own NBD and cuts its connection: the device
  must go on. Seconds.
- `scripts/e2e.sh` runs real gVisor in a privileged Docker container: Linux clippy, then one
  machine through create → sleep → wake (restored) → a broken checkpoint (cold boot) → delete,
  and three machines probing the egress policies from inside. Then out of memory: a 128 MiB
  machine allocating 256 MiB (on Docker Desktop's 1 GiB of host swap): its cgroup has
  `memory.high` at 90 %, `memory.swap.max` 128 MiB and `cpu.weight` 100; it's throttled and
  swaps to its limit, is stalled on memory (PSI `full avg10`: 15 % at 28 s, 36 % at 39 s, 53 %
  at 58 s), so usage says `thrashing` (machined runs with `--thrash-after-secs 10` here), and
  the host's OOM killer ends the sandbox at about 60 s: the record is `stopped`, cause `oom`,
  error `out_of_memory`, in the same pass. It starts again. Then resize: a 128 MiB machine is
  resized to 512 MiB while running (its `memory.max` reads 512 MiB) and then allocates 256 MiB:
  it does in 28 s, with no swap and no OOM, and keeps running. (What the machine's own
  `/proc/meminfo` shows after a resize wasn't checked.) Then its disk: it writes 20 MiB to its home, and the next disk
  sample in usage (`--disk-every-secs 5` here) says it uses 20 MiB, with the host's disk size.
- Memory: `--pressure-available-mb` (1024), `--thrash-after-secs` (60). The installer's
  `--swap-gb` (default half the memory, at most 64; 0 for none). `--ksm` (`MACHINED_KSM`; off)
  marks VMs' memory mergeable: see "The VM tier" for why it's off.
- CPU: `--starve-after-secs` (30): how long a machine waits for a CPU (20 % of the time or more,
  past its own quota) before usage says it's starved.
- Volumes: `--lazy-volumes`, `--zfs-root <pool>/m` (each machine's unwritten-back data),
  `--chunk-cache` (`<data>/lazy/cache`), `--chunk-kib` (1024), `--plain-cache-mib` (256),
  `--writeback-secs` (5).
- Moves: `--private-addr <ip>` (the move listener's address, which also
  names the private interface), `--move-port` (7443), `--fleet-network` (who may connect,
  10.0.0.0/8), `--move-dir` (`/dev/shm/machined-moves`: memory
  images in flight), `--aws` (with `--imds-url`), and `--cgroup-parent` (`machined`; another per
  machined sharing a host's cgroups, as the e2e does). The installer's operator inputs:
  `--zfs-disks "<disk> <disk>"` (the pool `fleet`, a mirror of two, zstd, ashift 12; disks with
  partitions or a filesystem are refused unless `--zfs-wipe`; ARC capped at 8 GB; `fleet/m` for
  machines, `fleet/srv` at `/srv/machined` for the data dir, `fleet/reserve` holding 5 % back), `--private-addr <ip/len>` with
  `--private-iface <if>` (the vRack interface, configured through netplan when it isn't yet),
  `--fleet-network` and `--aws`. `--zfs-free-space` makes the pool's devices instead: a
  partition (GPT name `machined-data`, type LUKS) in the largest free region of each disk the
  root filesystem is on, at least 64 GiB, made once and found again by its name. That's how
  the control plane's OVH install lays a server out: the system on a small RAID1 (`/boot` 1
  GiB, `/` 100 GiB, OVH's EFI partition), the rest of each NVMe for the pool, a mirror of the
  two. Either way each device is LUKS2 first (`machined disk open --format`, after enrolling),
  the pool (`cachefile=none`, so nothing imports it at boot before its devices are open) is on
  the opened devices, `fleet/state` is mounted at `/var/lib/machined`, and
  `machined-disks.service` (with a drop-in making `machined.service` require it) opens them
  by LUKS UUID and imports the pool at every boot. An existing pool must be on machined's
  LUKS devices.
- `scripts/e2e-moves.sh` measures every row of the targets table: two machineds on one Linux
  host (each in its own network and mount namespace, with its own lazy volumes over NBD, private
  addresses 10.99.0.2 and .3 on one bridge) and the moves control plane
  (`crates/machined/examples/e2e_moves.rs`), which prepares each target from the snapshot the
  holder wrote back (to the example's own object store), moves a quiet machine, a busy shared machine and a busy VM back and forth
  (`E2E_MOVES`, 10; `E2E_QUIET_MOVES`, 3) with a busy loop and a TCP stream open across every
  move, switches the fleet address's route on `moved_in`, and fails on a missed target, a reset,
  a gap in the stream's counter, a second boot or a home that lost what it wrote. It needs the
  nbd module where Docker runs (exit 77 without it; `/dev/zfs` is optional) and `/dev/kvm` for
  the VM row.
- Gateways: `machined gateway run --control-plane <url> --site <name> --public-iface <if>
  --public-addr <ip> --private-addr <ip> --vip <ip/len> [--public-gateway <ip>]
  [--wireguard-iface wg-roll] [--wireguard-port 51820]` (each also from `MACHINED_*`),
  and `machined gateway config` with the same addresses plus `--peer`, `--router-id`,
  `--priority` (100; the higher starts primary) and `--vrid` (64). `install.sh --role gateway
  --site … --private-addr <ip/len> --private-iface … --vip … --peer … --router-id …
  --public-iface … --public-addr … [--public-gateway …]` installs keepalived, conntrackd,
  WireGuard (`wg-roll`, port 51820; the second gateway takes the first's key from
  `MACHINED_WIREGUARD_KEY`, never an argument), the configs, `gateway-failover` and
  `deploy/machined-gateway.service`. Hosts: `install.sh --gateway <vip> [--via-gateway <cidr>]`,
  and on AWS `--aws --private-addr <tunnel ip>` (wg-roll with a key made there).
- `scripts/e2e-gateway.sh` runs the gateways for real in a privileged container: network
  namespaces for two hosts (real `Fabric`s with `--gateway`), a keepalived + conntrackd pair,
  an internet server, and a fleet machine; the control plane is
  `crates/machined/examples/e2e_gateway.rs`. It checks inbound forwards (the client's own
  address seen), isolation (fleet to fleet, through the public address, another host), moves
  the machine's namespace to the other host and switches its route (waiting for both
  gateways' acks, then a late older generation), kills the primary gateway, and holds one TCP
  stream from the machine across both: it fails on a reset, a second connection or a changed
  source. Last run: the route switch taken by both gateways in 7 ms (handover 166 ms after the
  move started), the failover in 618 ms with 3 connections synced, and 758 lines on one
  connection from 198.51.100.10 with the longest gap 845 ms.
- `scripts/e2e-vm.sh` does the same with real VMs (one VM through create → sleep → wake
  (restored) → a broken snapshot (cold boot) → stop → delete; three VMs probing the policies),
  in a privileged container with `/dev/kvm` and the installer's pins, then a 256 MiB VM whose
  command allocates 1 GiB: its guest must report over vsock, swap, and end with cause `oom`
  naming the process. It needs KVM where Docker
  runs: without `/dev/kvm` it says so and exits 77 (skipped, never passed). Docker Desktop on
  macOS has none.

## Next

- Moves:
  - `scripts/e2e-moves.sh` ran with real gVisor and lazy volumes in Docker Desktop (no KVM:
    the VM row is skipped): docs/lazy.md, "Measured". `E2E_CPU=1` measures CPU contention: a
    machine crowded on a host capped at 2 CPUs is reported starved and its neighbours are
    moved away (the numbers are in the pull request that added it). Unverified: Cloud Hypervisor's
    `send-migration`/`receive-migration` over the relay, and a VM's volumes adopted on another
    host.
  - The control plane's half of the gateways (enrolling them, the route table, waiting for
    `routes_applied` in a handover, `peers`) is in the machines repo.
  - Moves of `incoming` machines that never arrive aren't swept: the control plane aborts them.

- Gateways:
  - An `allow`-policy machine's HTTPS goes through its host's SNI proxy, so it leaves from the
    host and doesn't survive a move; only the fleet's other traffic goes through the gateways.
  - WireGuard has no shared session state: after a failover an AWS host's tunnel is back when
    it next handshakes (up to about 15 s), so its machines' connections stall that long.
  - The WireGuard tunnels and the installer's gateway mode haven't run for real (the e2e has
    no AWS host; `install.sh --role gateway` ran in a container with systemd stubbed).
  - OVH: the Additional IP block must be routed to the vRack for keepalived to move it.
  - The gateway's input chain guards only the public address; its private side is the vRack's.
  - Cloudflare (inbound HTTP) is out of scope here.

- The data disks' LUKS ran with real `cryptsetup` on loop devices in a privileged container
  (format, open, reopen, a revoked token, a device holding a filesystem, the check on both
  dirs) and the partitioning on an OVH-shaped GPT image; not on real hardware: OVH's
  layout leaving the rest of each NVMe free, the pool on two LUKS partitions, a reboot through
  `machined-disks.service`, and machined's check on a real pool (no ZFS module where Docker
  runs). AWS overflow hosts (`install.sh --aws`, no ZFS) have nothing encrypted under their
  data dir yet, so machined refuses to start there.
- Registry credentials (pulls are anonymous) and zstd layers.
- A cap and rotation for each machine's output file (`<state>/bundles/<id>/output.log`).
- Setuid and setgid bits are dropped when unpacking: nothing in a machine runs as root.
- The SNI proxy doesn't exclude the host's own public addresses when a name resolves to them,
  and DNS from `allow` machines is open to the configured resolvers (a possible side channel).
- Cgroup v2 only; `runsc events` is the fallback when the cgroup files aren't readable.
- The VM tier:
  - KSM's saving isn't measured.
  - The pinned guest kernel has no PSI (`# CONFIG_PSI is not set`), so a VM's `thrashing`
    comes only from its VMM's cgroup on the host, which sees the host starving it, not a guest
    thrashing its own swap. A kernel of our own with PSI would let the guest report it.
  - A VM's swap is a lazy volume, so write-back sends what it swapped too; swap of its own,
    never written back, would save that traffic.
  - A VM's live resize hasn't run: no KVM here. Not known yet: that the pinned guest kernel
    onlines virtio-mem memory as the command line asks, and how a VM resized with virtio-mem
    snapshots, restores and moves (a restore should keep the plugged size; a cold boot
    elsewhere boots at the new size, which is the spec's).
  - A VM's growth past four times its boot size needs a restart; a larger hotplug region costs
    the VMM a little memory for page tables per VM.
- Memory:
  - The installer's host swap hasn't run on a real host: its swap file and the unit's
    dm-crypt, `mkswap` and `swapon` steps ran in a privileged Ubuntu 24.04 container (systemd
    stubbed); zswap turned on there, but that kernel has no `zstd` for it.
  - Sleeping a machine under pressure writes its memory to disk while the host is short: a
    host with little disk free stops it instead (the sleep fails). Sleep under pressure hasn't
    run with real gVisor (only the fake runtime).
  - Garbage-collect `rootfs.ext4` images with the other rootfs caches.
- Disk:
  - The pool reserve and the ZFS readings (`referenced`, `logicalreferenced`, the pool's size)
    haven't run on real ZFS: the reserve's arithmetic ran against a stubbed `zfs`, and the
    e2e (no ZFS) reads a shared machine's home by walking it.
  - Without ZFS a shared machine's home is measured by walking it once a minute: a home of
    millions of files costs machined that walk. ZFS hosts read one property.
  - Each machine's writable OS layer (`--overlay-mb`) isn't counted in a create's room, nor
    reported: it's capped, but a host full of them is the pool watermarks' job.
  - A VM resized live keeps the swap disk of its boot size.

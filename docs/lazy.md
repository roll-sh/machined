# Lazy volumes

A machine whose data is only in object storage (R2) wakes in about as long as its memory takes
to load, whatever the size of its disk. Nothing is downloaded first: the machine starts at once,
the blocks and memory pages it touches are fetched as it touches them, and the rest comes in the
background. What it writes goes back to object storage every minute. This page is the
design, what was measured, and what wasn't.

Code: `crates/machined-lazy` (the chunk store: format, crypto, cache, fetching, volumes, write-back,
NBD), `crates/machined/src/storage/{lazy,host,fake}.rs` (machines' volumes on a host),
`crates/machined/src/agent/{writeback,target}.rs` and `src/packs.rs` (the protocol with the
control plane). The control plane's half (snapshots, packs, garbage collection, chunk keys,
prefetch callers) is in the machines repo, docs/cache.md.

## What the others do

- **E2B** (Apache-2.0, `e2b-dev/infra`, now `e2b-dev/runtime`). The sandbox's rootfs is an NBD
  device served in userspace (`packages/orchestrator/pkg/sandbox/nbd/`: one socket pair per
  connection, 4 KiB blocks, `nbds_max=4096`, both the netlink and the ioctl attach). A build is
  a diff: a header maps device ranges to ranges of one build's storage (`header/mapping.go`),
  all-zero blocks to nothing, laid over its parent's mapping. Memory is a file of 4 MiB chunks
  (2 MiB huge pages) served through userfaultfd from the same block layer (`uffd/`), with a
  prefetch package and a background-read priority that rises when a guest waits on it. No
  encryption of its own (object storage's server-side only). Their NBD devices never reconnect
  (`deadconnTimeout = 0`, "this mount never reconnects").
- **boat** (docs.boat.dev). The disk is saved every minute while running, once more on stop,
  only what changed. Memory isn't in a snapshot. A resume is ready "in a few seconds, whatever
  the size of the disk": files download in the background, and a read waits only for its own
  file. The files opened first are recorded (up to 20,000 paths) and downloaded first next
  time; `hydrated` says when everything is there.
- **CodeSandbox** (blog: "Cloning microVMs by sharing memory through userfaultfd", "How we
  scale our microVM infrastructure using low-latency memory decompression"). Firecracker
  memory through their own userfaultfd handler, pages resolved from a file, another VM or zeros;
  snapshots split into small compressed chunks (8 KiB, two pages) so a fault decompresses only
  its own; freed pages tracked so they cost nothing in a snapshot; resume within about a
  second.
- **Modal** (blog: "Fast, lazy container loading", "Memory snapshots"). An image is a small
  index of content-addressed files (about 5 MiB, loaded in 1–100 ms) mounted through a FUSE
  server over a cache hierarchy (page cache, local SSD, zonal cache servers, a CDN, blob
  storage); gVisor runs on it. Even so, startup syscalls drove them to checkpoint/restore.
- **AWS Lambda's container images** (Brooker et al., "On-demand Container Loading in AWS
  Lambda", USENIX ATC '23) are chunked, deduplicated and encrypted convergently, so the same
  chunk is stored once across customers.

What we take: E2B's shape (a userspace NBD server over chunks in object storage, layered
snapshots, holes free, a demand lane ahead of a background lane), boat's working set and
continuous small write-back, CodeSandbox's lesson that memory, not disk, is what a wake waits
for. What we don't: Lambda's cross-customer dedupe (below), E2B's never-reconnecting devices
(ours must survive machined's own upgrades), and FUSE (below).

## Serving volumes to the runtimes

Each machine has up to four volumes (`storage/lazy.rs`, `volume_specs`): `home` (`disk_gb`),
`upper` (the writable OS layer, `--overlay-mb`), `swap` (a VM's, its memory's size) and `ckpt`
(memory checkpoints, twice its memory plus 1 GiB). Each is a block device, `/dev/nbdN`, served
by machined (`machined_lazy::nbd`).

- **gVisor: NBD + ext4 on the host.** The host formats `home`, `upper` and `ckpt` ext4 and
  mounts them (`noatime,discard,nosuid,nodev`) where runsc looks: the home bind mount, the overlay's
  upper dir (`--overlay2=root:dir=`), the checkpoint dir. Why not the others:
  - *FUSE* (Modal's way, and boat's) works per file. It gives file-level laziness, but every
    metadata operation crosses into userspace, and we'd own a filesystem's semantics
    (permissions, hard links, `mmap`, fsync) for what users run. With a block device the
    kernel's ext4 and page cache do all of that, and only cold blocks reach us. A file-level
    working set (boat's) is something we lose; a block-level one (below) does as well.
  - *ublk* (io_uring block devices, Linux 6.0+) is the faster successor to NBD: no socket, no
    copy through the kernel's network stack. Ubuntu 24.04's 6.8 has it. Docker Desktop's
    kernel here doesn't (`CONFIG_BLK_DEV_UBLK` off), so nothing could be measured with it.
    `Volume` is the same whatever serves it, so ublk is a second front end to add on a real
    host, not a redesign. NBD's netlink interface has what we need meanwhile: a dead-connection
    timeout so the kernel holds I/O while machined restarts (`DEAD_CONN_SECS`, 300 s) and
    `NBD_CMD_RECONFIGURE` to hand the same device a new socket.
  - *A request nobody answers stands still, and so does what waits on it*: a journal commit, a
    save, a sleep. A machined that ends (an update, a crash) takes what it had read off the
    connection with it. The devices have no NBD timeout (0): the kernel then never drops a
    connection for being slow, but looks at each waiting request every 5 s (`RESEND_SECS`) and
    sends it again if the connection it went out on was replaced since. So a crash costs a disk
    machined's restart and at most those 5 s; until 2026-12-25 the timeout was 600 s, and it cost
    ten minutes.
  - *The kernel can lose one by itself.* Before Linux 6.14 (`nbd: fix partial
    sending`, 8337b029f788; Ubuntu 24.04's 6.8 lacks it) the driver lost them by itself: a signal
    that cut a send to a full socket short made the request go on under another tag, the answer
    was a "Double reply" or "Unexpected reply" (`dmesg`), and the connection dropped with
    everything in flight on it. gVisor sends signals all the time, so a machine that wrote a lot
    met it within seconds (2026-12-25). The kernel's end of the socket now holds all it can have
    in flight (`KERNEL_SNDBUF`), so no send waits and none is cut short.
  - A volume heals, because one that errors once would otherwise error until machined restarts
    (a build VM was dead for six days of it, 2026-12-16): a read waits up to four minutes for
    object storage or the control plane to answer again (`fetch::PATIENCE`), a connection the
    kernel gives up on is replaced while it still holds the device's I/O, a failed write is
    undone, and a start opens a volume that stopped, or whose device died, again. A start that
    still fails says what the volume said, not only "I/O error".
- **Cloud Hypervisor: the same NBD devices as raw disks.** `home.ext4`, `scratch.ext4` and
  `swap.img` in the machine's dir are links to its devices; the guest formats scratch and
  swap at each cold boot. A vhost-user-blk backend inside machined would cut out the host
  kernel's block layer for VMs; it isn't built (no KVM here to measure it against; see "Not
  verified").
- **Memory.** gVisor's checkpoint is written uncompressed onto the `ckpt` volume, and `runsc
  restore --background` starts the sandbox before its memory is loaded: gVisor loads pages in
  the background and serves a waiting page first (`pkg/sentry/pgalloc/save_restore.go`:
  ranges with waiters go to a priority queue; "the checkpoint must be uncompressed for
  background to work", `runsc/cmd/restore.go`). Its reads of the image file are reads of the
  `ckpt` volume, so they fetch chunks on demand like any other. Cloud Hypervisor's equivalent is
  `--restore ...,memory_restore_mode=ondemand` (userfaultfd, `docs/snapshot_restore.md`); it
  isn't wired in yet (no KVM here).

**Serving runs on a runtime of its own** (`main.rs`, `io_runtime`), with object storage's
requests (`objects::Http`, given that runtime) and nothing else. Anything elsewhere in machined
may block a thread on a path that lives on a volume: a `stat` of a checkpoint's marker is a
directory lookup on ext4, which the kernel answers only once the block is served. If that
thread shared a runtime with serving, the task that would serve the block could be queued
behind it (a task woken into a blocked thread's own slot is stuck with it), and the host would
hang. The e2e found exactly that (the moves e2e, below); paths on volumes are also only touched
through `tokio::fs` or `spawn_blocking` now, but the separate runtime is what makes it safe.
Every thread of both runtimes is an I/O flusher (`PR_SET_IO_FLUSHER`), so the kernel's
writeback to a volume never waits on reclaim that waits on that writeback.

## The format (`format.rs`)

- A **chunk** is a fixed-size piece of a volume, `--chunk-kib` (1024 by default; "Chunk size"
  below). An all-zero chunk is a hole: never stored, never fetched. Filesystems are mounted with
  `discard`, so what a machine deletes becomes holes. A discard can be as large as the kernel
  likes (deleting a 124 MiB checkpoint image sent one of 124 MiB): only reads and writes, whose
  bytes the server holds, are bounded (`nbd::MAX_REQUEST`, 32 MiB). A larger discard used
  to end the connection, leaving the device dead with its writes held.
- A **pack** is one object, written once by one write-back: sealed blobs back to back and a
  footer locating the snapshot's root. A write-back is one `PUT` however many chunks changed
  (several only past 256 MiB). Its name is 16 random bytes; its key is the control plane's,
  `packs/<account domain>/<name>`.
- A **page** maps 1024 consecutive chunks to blobs (`BlobRef`: pack, offset, length, id). A
  page nothing in changed is the same blob in the next snapshot.
- A **root** is one snapshot of a machine: each volume's size, chunk size and pages; the
  working set (the chunks its last wake read first, in order, at most 16,384); and every pack
  any of its blobs is in, which is what garbage collection counts.
- **Versioned.** Every object starts with its magic and version (`RLPACK01`, `RLROOT01`,
  `RLPG`, `RLRT`); a decoder bounds every count by the bytes present before allocating.
- **Repacking.** Past 1,024 packs a root reaches, a write-back copies the live blobs of the
  sparsest packs into its own pack (at most 64 MiB a round, down to 768), so a machine that
  wrote a little at a time for days doesn't need thousands of `GET`s on a cold read. A blob's
  sealed bytes are a function of its plaintext, so it's copied without being opened. A root
  over 4,096 packs is never written.

## Keys: what object storage learns (`crypto.rs`)

Nothing leaves the host unsealed. Every blob (chunk, page, root) is compressed (zstd 1) and
sealed with AES-256-GCM. The choice is how keys are made, because that decides what can be
deduplicated and what someone with read access to the bucket learns:

| Scheme | Deduplicated | What a reader of the bucket learns |
|---|---|---|
| A random key per blob, or per machine | nothing (or only within one machine's history) | sizes, and which packs a snapshot reads |
| **Convergent within one account (chosen)** | the same plaintext anywhere in one account | that two blobs of one account are equal; sizes; which packs a snapshot reads |
| Convergent across accounts (Lambda's) | everything | the above across accounts: anyone who can guess a file's content can learn whether another account holds it |

The third is out: dedupe never crosses accounts. The chosen scheme: each account has a
`ChunkKey` (a domain and 32 bytes) that the control plane keeps sealed and sends with a
machine's keys. A blob's id is `HMAC-SHA256(id_key, plaintext)`; its key is
`HMAC-SHA256(enc_key, id)`; the id is the associated data. One key seals exactly one plaintext,
so the fixed nonce never repeats under a key. Another account's key makes other ids and other
ciphertext, so its blobs can't be compared with ours. Keys live in machined's memory only
(`keys.rs`, zeroed on drop, never in a `Debug`, a log or an error); a host restarted without
them serves nothing until the control plane sends them again.

On the host, what a machine wrote since its last snapshot is in its own encrypted ZFS dataset
(`--zfs-root`: AES-256-GCM, its own key, fed on stdin), in blocks of 32 KiB with lz4: a disk's
writes are small, and ZFS' 128 KiB with zstd took several times the cores for the same saves. The
chunk cache holds only sealed blobs.

## Write-back (`disks.rs`, `agent/writeback.rs`)

Every `--writeback-secs` (5), machined looks for machines with changed chunks (or a first
snapshot, or a rest to record), and writes back each that isn't resting since its last one:

1. **Prepare.** Freeze every volume at one instant (a barrier against writes in flight: every
   volume of the machine at the same point, so a filesystem and the memory image agree), then
   seal the frozen chunks, deduplicating against the base, this snapshot and the host's cache of
   the account's blobs, into pack files on the host, with the changed pages and the new root.
   Writes go on meanwhile: a frozen chunk is copied aside before it's overwritten.
2. **Upload.** Each pack is one `PUT` to a presigned URL that signs its length and SHA-256
   (`x-amz-checksum-sha256`), so object storage refuses other bytes.
3. **The control plane keeps it** (`snapshot_stored` → `snapshot_ack`), after checking every
   new pack is in object storage with that checksum and every pack the root reads is still
   there.
4. **Settle.** The root becomes the base (written to the host's disk first), and chunks not
   written since become clean. Their sealed bytes are in the cache. Their plain ones stay in the
   machine's directory for ten minutes, 2 GiB a volume at most (`volume.rs`, `HERE_FOR`): the
   next small write to one is then only that write, not the blob opened and all of it written.
   On disk the map says clean, so whatever opens the volume next punches them.

A running machine then rests four times as long as that took, at least a minute and at most five
(`writeback.rs`, `REST`): on a full host the CPUs and drives go to the machines first. Until
2026-12-26 it was 5 s at least, and a build's files were sealed and sent up to twelve times a
minute, most of them written again or deleted by the next round.

**What it costs the host** is measured by `scripts/disk-cost.sh`: the same work in two machines'
disks, and how much processor time everything but the work itself took. A chunk is a mebibyte and
most writes are a few KiB, so what counts is how often a chunk is opened and sealed. A discard
costs nothing until all of a chunk is discarded (`Volume::discard`), and a pack on the host is
never synced: most are uploaded and removed before the host writes them to its drives.

A crash or a refusal at any step leaves the chunks dirty for the next round
(`tests/store.rs`, `a_crash_at_any_write_back_step_loses_nothing_acknowledged`). A refusal
naming packs that are gone (collected while the snapshot was taken) makes the host forget them
and write those chunks again.

**What "acknowledged" means.** A write the guest flushed is on the host's mirrored NVMe (the
volume's data file and its durable map are synced before the flush is answered). It's in
object storage within a minute or so: its machine's rest (up to five minutes on a full host) plus
the upload. A machine that sleeps or stops is written back at once. A host lost whole,
both disks at once, loses what was flushed in that window; a machined crash, a reboot or one
disk loses nothing. Making a guest's `fsync` wait for object storage would close the window at
the cost of every `fsync` taking a round trip to R2 (tens to hundreds of milliseconds): not
done.

**Cost.** A machine writing all the time makes one `PUT` a minute: 1,440 a day, about 43,000 a
month. R2 bills those as Class A operations; at R2's published rate (USD 4.50 per million at the
time of writing) that's about $0.20 a month for a machine that never stops writing, and nothing
for one that doesn't write. `--writeback-secs` trades that against the window above.

## Growing (`Disks::grow`, `nbd::linux::resize`, `Storage::grow`)

An index page always holds 1,024 entries, so a larger volume is more pages of nothing: no chunk
moves and no page changes. In order, each step done again harmlessly after a crash:

1. The volume's size and page count, and `state.json` with them. The next flush writes a root of
   the new size; an older root is padded when it's opened.
2. The device: `NBD_CMD_RECONFIGURE` with the new size. Reads and writes in flight aren't
   touched.
3. The filesystem: `resize2fs` on the mounted ext4 of a shared machine. A VM's disk is given to
   its VMM (`vm.resize-disk`), and the guest's own init sees the larger device and grows its
   filesystem (`EXT4_IOC_RESIZE_FS`).

A stopped machine's volumes grow at its next boot. A move's target grows its copy to the source's
size before it takes any of its state. A disk never shrinks.

## The host's cache (`cache.rs`)

One per host, on the mirrored pool (`<data>/lazy/cache`), shared by every machine on it,
keyed by account and blob id: one account's machines share chunks, no two accounts ever do.

- **Only clean blobs are in it**: fetched from object storage, or written there by a write-back
  whose snapshot was kept. So any of them can go at any time and nothing is lost; a machine's
  unsynced data is in its own directory, never in the cache.
- **Eviction is per blob, least recently used first, between two watermarks**: past `high`
  bytes it drops down to `low`. The control plane sets them as percentages of what machines'
  disks can use (`cache_limits`, after every `hello`; 70 % and 65 % until then), folding the
  cache into its own disk watermarks. A blob a write-back deduplicated against is pinned until
  that write-back is settled.
- Each blob is one file, written to a temporary name and renamed; a torn or damaged one fails to
  open (its seal) and is dropped like a miss.

## Waking (`fetch.rs`, `agent/target.rs`)

`prepare {from: <snapshot>}` on any host: machined fetches the root and its pages (one ranged
`GET` each, a few KiB), and the machine can start. Then:

- **Two lanes.** A *demand* fetch (a machine is waiting on this chunk) is one ranged `GET` of
  that blob, now, with 32 in flight. The *background* lane (prefetch) coalesces neighbouring
  blobs of a pack into ranges of up to 8 MiB, 8 in flight. A blob already on its way in either
  lane is never fetched twice: a demand read joins the range bringing it. A read that misses
  also fetches the next 8 chunks behind it.
- **The working set.** For 60 s after a wake (or a boot) the volumes record which chunks were
  read first, in order. The next snapshot carries them, and every adoption fetches them first,
  then the memory checkpoint, in the background (`disks::WAKE_FIRST`); the rest comes as it's
  read. Nothing ever downloads a whole snapshot first. The prepare's `fetched` report says how
  many of those chunks the host's cache already held (`first_chunks`, `first_cached`), counted
  before anything is fetched.
- **The control plane's prefetch callers** (machines repo, docs/cache.md, "Prefetching"):
  `POST /v1/machines/{id}/prefetch {at?}` (for whatever sees a wake coming: the dashboard
  opening a machine, an edge holding a request, a scheduler) and daily wake patterns send a
  released machine's `prepare` to the host it will wake on, ahead of the wake. A bound machine
  isn't prefetched: a `prepare` at its own generation is a no-op.

## Moves and host loss

- **A move** (`storage/lazy.rs`'s delta stream, `RLDELTA1`): the target adopts the source's
  newest kept snapshot from object storage (its root and pages only) and fetches lazily like a
  wake; the source sends over the private network only the chunks written since that snapshot
  (and, at the cut-over, since its last mark). A move's pause doesn't grow with the disk. Its
  measurements are below.
- **A host lost** is a wake elsewhere from the machine's last kept snapshot: `prepare {from}`
  with `arrive: sleeping | stopped`. What it loses is the write-back window above.
- **Releasing** a resting machine (`release {machine, seq}`: it then rests in object storage,
  bound to no host) needs a snapshot taken while it rested (`resting_seq`) that the control
  plane verified (a `HEAD` of every pack its root reads); machined erases nothing a later write
  could have changed (it takes the machine's write-back lock and refuses with dirty bytes). Its
  chunks stay in this host's cache, so a wake adopted back here reads them from disk, and the
  host may keep its whole copy (below).

## A released machine's copy (`agent/commands.rs`, `agent/target.rs`, `cache.rs`)

Most wakes of a released machine come back to the host it rested on. Adopting its own snapshot
there and restoring from it costs 360–670 ms to a first answer (measured below) where restoring
the copy it had costs about 150 ms. So a release **keeps the copy** when it can:

- **What's kept.** On the release's first run, when its volumes are held, its kept snapshot's
  root is `seq` at its generation and nothing is dirty, the host keeps everything a sleeping
  machine has: its row and slot, its volumes served and mounted (the page cache stays warm), its
  checkpoint. The store marks it `parked` (it's in no `hello`, no usage, no write-back), the keys
  go from the key store as for any release, and the chunk cache registers a **keep**: a place in
  its LRU order, pinning the blobs its wake reads first (working set and checkpoint). Anything
  short of that (a crash mid-release, dirty bytes, `--parked-max 0`) erases the copy as before.
- **Taking it back.** `prepare {from, arrive}` for a machine with a kept copy takes it back in
  place only when everything matches: not a move or a restore; the same generation; `from` names
  exactly the root the copy was released at; the same size, tier and image; its volumes still at
  that root, at that generation, with nothing written; the keys sent are the ones its chunks are
  sealed with; and admission has room. Then the copy is the machine again, under the machine's
  command lock: nothing fetched, `fetched.kept: true`, and with `run: true` it's woken (or
  started) in the same command. Anything that doesn't match drops the copy and the prepare
  adopts `from` as before. `run` works for adopted machines too: a wake is one command either way.
- **Never stale.** A copy can only be woken by a prepare naming the snapshot it was released at,
  at its generation. Once the machine is adopted anywhere else, that host's write-backs make
  newer snapshots, and a move or restore a new generation, so the copy never matches again; the
  control plane also sends `forget {machine, seq}` to the host it left, which drops kept copies
  of snapshots up to `seq` and never touches a machine the host holds (a late `forget` can't hurt
  a machine that came back since). `delete` of the id drops it too. A restart abandons every kept
  copy before the host links (`reconcile`: devices disconnected first, so a dead connection's
  timeout never blocks it, then the mounts and files).
- **Room.** Copies take turns with the chunks: the cache's trim drops the oldest keep before any
  blob used after it (its pins released), and the agent erases that copy unless it was taken back
  in between. `--parked-max` (256) caps them by NBD devices; past it the oldest goes first.

## Garbage collection (machines repo, docs/cache.md)

Packs are deleted only by reference: a pack goes once no kept snapshot of any machine of the
account reads it, after a grace period longer than any write-back takes (a snapshot being taken
may be about to reference it; if it was collected anyway, the control plane says so and the host
writes those chunks again). Nothing else deletes from object storage.

## Measured

All on a MacBook (Apple silicon, 18 cores), Docker Desktop's Linux VM (8 GB), real NBD,
ext4 and gVisor (`runsc` 20261116.0), and MinIO (`bitnamilegacy/minio:2025.7.23`) on a link
shaped like a host's to R2: `tc netem` 1 Gbit/s and +20 ms on every response.

**Waking** (`scripts/e2e-lazy.sh`, `crates/machined-lazy/examples/lazy_bench.rs`). A gVisor
sandbox runs a Python agent holding 256 MiB of incompressible heap it doesn't touch and a
16 MiB state it does, waiting for a request, its home an ext4 on a lazy volume filled to the
size below; it's checkpointed onto a lazy volume, written back, and woken on "another host" (a
fresh cache and directory), then asked to answer, which it does by reading its working files
and state. *restored* is the sandbox running again (`runsc restore --background`: its memory
goes on loading behind it); *answer* is the agent's first answer. The second wake is the same
after a write-back that recorded the first wake's working set (`prefetch: working_set`):

| Disk (data) | Written back | Wake: adopt | restored | answer | fetched by then | With working set: restored | answer | fetched | Whole fetch instead |
|---|---|---|---|---|---|---|---|---|---|
| 1 GiB (0.7) | 4.1 s | 110 ms | 1.14 s | 4.24 s | 406 MiB | **0.95 s** | **3.25 s** | 358 MiB | 9.2 s |
| 10 GiB (7) | 33.0 s | 179 ms | 1.44 s | 5.14 s | 401 MiB | **1.11 s** | **3.36 s** | 364 MiB | 63.5 s |
| 50 GiB (20) | 87.5 s | 255 ms | 2.18 s | 4.67 s | 385 MiB | **1.33 s** | **3.39 s** | 350 MiB | 175.6 s |

- **The disk's size doesn't show.** A wake fetches the root and pages (a few KiB), the memory
  checkpoint and what the machine reads: about 360 MiB here whatever the disk holds, nearly
  all of it the checkpoint, which at 1 Gbit/s (124 MB/s measured) is the 3 s before the
  answer: the agent's reads share the link with its memory loading. The sandbox runs in about
  a second. A machine with less memory answers sooner, one with more later; a whole download
  first would take 9 s, a minute, and three minutes.
- **Against the 1–3 s target**: the machine is running in 0.95–1.33 s; its first answer here,
  3.25–3.39 s, is its memory's size over the link. Loading only the pages it touches first
  (the background loader in front of on-demand faults) is where the rest would come from.
- **The working set pays.** Recording what the last wake read first and fetching it in order,
  in coalesced ranges, cut the `GET`s before the answer from about 125 to about 65 and the
  answer by 1–1.8 s.
- **A second write-back** after the wake moved 2.5–2.9 MiB: only what changed.
- **Released, then woken on its last host.** With its copy kept (above): restored in 16–20 ms,
  the agent's first answer at **145–157 ms**, nothing fetched; with the host's page cache dropped
  first (the copy's blocks read back through the chunk cache), restored in 37–44 ms, answer
  317–370 ms. With its copy erased (adopted from its chunks in the cache): adopt 30–34 ms,
  restored 104–123 ms, answer 357–673 ms, nothing fetched (one `GET`: the root). The agent's
  next answer is 49–51 ms either way, as on a machine that never slept (51–52 ms: one
  `runsc exec`, which is what a request to a running machine costs here). 1 and 10 GiB, run on
  2026-12-07. A first answer after a restore includes gVisor's restore of the sandbox, so no wake
  answers as fast as a running machine.

**Released wakes through machined** (`scripts/e2e-moves.sh` with `E2E_RELEASED_ONLY=1`: the
moves harness's quiet machine slept, released and woken by one `prepare {run: true}` each,
alternately where it rested and on the other host; debug builds, unshaped link). From the
prepare sent to the machine's first echo:

| Wake | Where | Prepare (one command) | First echo |
|---|---|---|---|
| kept copy, where it rested (5) | a, b, a, b, a | 159–315 ms (p50 174) | 162–319 ms (p50 177) |
| adopted, on the other host (4) | a, b, a, b | 201–273 ms | 203–276 ms |
| adopted, the image not yet on that host (1) | b | 2,941 ms | 2,944 ms |

Ten wakes, run on 2026-12-07; every one answered on the connection, the machine never booted
again, and each host it left forgot its copy (its directory gone after the `forget`). The
machine here is tiny (a shell and `nc`: a few MiB of memory, a 29 MiB snapshot) on a local
link, so adopting it costs little more than taking its copy back; the bench above, with 256 MiB
of memory over a link like R2's, is where the difference shows. The image pull is the host's
first sight of the image, as on any host.

**Chunk size** (1 GiB disk, the same run with `CHUNK_KIB`):

| Chunk | Wake: answer | fetched | With working set: answer | fetched | Whole fetch |
|---|---|---|---|---|---|
| 256 KiB | 5.28 s | 361 MiB (251 `GET`s) | 3.73 s | 360 MiB | 9.2 s |
| **1 MiB** (default) | 4.24 s | 406 MiB (124 `GET`s) | **3.25 s** | 358 MiB | 9.2 s |
| 4 MiB | 12.2 s | 1,419 MiB (382 `GET`s) | 11.0 s | 539 MiB | 20.8 s |

256 KiB fetches no less (memory pages are spread) and needs twice the `GET`s, each paying the
20 ms; 4 MiB fetches four times the bytes for the same pages. 1 MiB is the default.

**Moves** (`scripts/e2e-moves.sh`: two machineds with lazy volumes, written back to the
example control plane's object store; a busy loop and a TCP stream open across every move):

| Run | Quiet: pause p50 / p99 (in a gap) | Busy shared: pause p50 / p99 | Client's longest gap | Resets | Restarts |
|---|---|---|---|---|---|
| 1 | 191 / 209 ms (3/3) | 204 / 1394 ms (10 moves) | 1358 ms | 0 | 0 |
| 2 | 212 / 253 ms (3/3) | 189 / 265 ms (10 moves) | 310 ms | 0 | 0 |
| 3 | 192 / 198 ms (3/3) | 201 / 838 ms (10 moves) | 855 ms | 0 | 0 |

No VM row: Docker's machine here has no KVM. A pause carried 4.2 MiB in the median, 7.4 MiB at
most (memory diff and the chunks written since the last round). A gVisor sandbox restored a
second time keeps its established connections only with `--allow-connected-on-save`, which
machined passes.

Before the source forwarded the machine's address to the target (README, "a move"), one busy
move in about ten stalled for about 15 s: the client's ACK reached the source, which dropped it,
and the restored sandbox didn't retransmit. Now the source forwards the address to the target
before telling it to start, until its copy is deleted (a machined restart included).

**Why a restored sandbox doesn't retransmit** (gVisor `release-20261116.0`, and master on
2026-12-06): netstack's TCP timers are not saved. `sender.resendTimer`, `probeTimer`,
`reorderTimer` and `corkTimer` (`pkg/tcpip/transport/tcp/snd.go`) and the keepalive timer are
`state:"nosave"`, and `Endpoint.Restore` (`endpoint_state.go`) re-initializes them disabled; for
a connected endpoint it re-arms only the cork, FIN-WAIT-2 and TIME-WAIT timers (master adds the
delayed ACK), never the retransmit or tail-loss probe for data still unacknowledged at the
checkpoint. So when the peer's ACK for that data is lost, nothing in the sandbox sends again
until it transmits something new (`postXmit` arms a timer then) or the peer sends: a client
waiting for the rest of a response waits until its own timeout. It isn't a clock jump: the
stack's monotonic clock resumes where it was saved (`stdClock`, `stdclock_state.go`). No runsc
flag changes it (`--allow-connected-on-save` keeps the connections, not their timers), and no
newer gVisor has it. The fix is in gVisor: `Restore` arming `resendTimer` (or a PTO) when
`SndUna != SndNxt`, as `postXmit` does. machined can't kick a retransmit from outside: it would
need each connection's sequence numbers, which only the sandbox has.

Until gVisor does, a move keeps the peer's packets from being lost where it can:

- **The source's copy outlives the route switch.** The control plane deletes it only once every
  gateway of the site took the route to the target (machines repo, docs/moves.md), and a source
  that restarts mid-handover keeps it; machined stores the forward and routes the address to
  the target again after a restart, never to its own bridge.
- **A forward is a plain route** (`/32 via` the target's private address): it reaches the
  target when the two hosts share the private network's link (OVH's vRack). It doesn't when a
  router sits between them: through an AWS host's WireGuard tunnel, the gateway's peer drops a
  packet whose source is the client's (allowed IPs are the host's tunnel address and its
  machines'), and a router that still routes the address to the source sends it back (the route
  names only the first hop). A move from or to an AWS host is as exposed as before forwarding.
  Encapsulating forwards (IPIP from the source's own address) would close it, but creating the
  device (`ip link add … type ipip external`) oopsed Docker Desktop's kernel (linuxkit
  7.0.14: `rtnl_dev_link_net_capable` from `ipip_newlink`), so it isn't done: a host's kernel
  must not be one command from a crash. A GRE or WireGuard-native path for forwards is the next
  step, tried on the hosts' own kernel first.

## Not verified

- **R2 itself.** Everything ran against MinIO through a shaped link. R2's latency from OVH,
  its throughput per connection, its signed `content-length` and `x-amz-checksum-sha256` on
  presigned `PUT`s, and checksum-mode `HEAD` (which keeping a snapshot depends on) weren't
  measured or checked.
- **A real host.** No OVH server ran this: not the mirrored NVMe, not NBD under a busy host's
  memory pressure, not a host lost mid-write-back (its loss of up to one write-back interval is
  by design, not measured).
- **Cloud Hypervisor.** VMs' volumes are served the same way, but no VM ran on them here (no
  KVM in Docker Desktop): not a VM's wake, its lazy memory (userfaultfd), nor a VM's move.
- **Kept copies on a real host**: how long a page cache stays warm for a copy under memory
  pressure from running machines, and how often a host's last-host wakes find their copy, on
  real traffic (`GET /v1/fleet/cache`'s `kept_rate`).
- **Many machines on one host**: one machine was woken at a time. Concurrent wakes share the
  host's link; the per-host fetch limits haven't been tuned.
- **Days of write-back**: repacking (past 1,024 packs) is unit-tested, not run over a long life.
- **Upgrades of machined with VMs running** on lazy volumes, or on a real host: the handover
  (README, "Updates") ran only under gVisor sandboxes in Docker Desktop.
- **A restored gVisor sandbox's retransmits** (above, "Why a restored sandbox doesn't
  retransmit"). The cause is in gVisor and stays: a packet lost for a reason other than the
  move (the network itself, in the moments after the restore, or a forward through a router or
  a WireGuard tunnel, above) still stalls a connection that had data in flight at the
  checkpoint.

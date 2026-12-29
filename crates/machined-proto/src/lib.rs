//! The wire between `machined` (one per server) and `machines` (the control plane).
//!
//! machined dials the control plane; no server has a public endpoint. The link is one WebSocket
//! at `GET /v1/hosts/link` with `Authorization: Bearer <host token>`, carrying JSON text frames:
//! [`HostMessage`] up, [`ServerMessage`] down. Enrollment is a plain HTTP call before the link
//! exists: [`EnrollRequest`] → [`EnrollResponse`].
//!
//! The rules both sides keep:
//! - **machined owns the truth for its host.** The control plane mirrors [`MachineRecord`]s
//!   (upserts keyed by id; within one [`Hello::incarnation`], the highest `seq` wins) and
//!   decides only what it *wants*.
//! - **Command ids are idempotency keys.** machined runs a command id at most once and answers a
//!   repeat with the stored [`Reply`]. A command that changes a machine replies only after the new
//!   record is stored on the host.
//! - **Env values never leave the host again.** [`MachineSpec::env`] goes down once; no record,
//!   reply, log or `Debug` carries a value.
//!
//! No I/O lives here. Bump [`PROTOCOL_VERSION`] on any change that an older peer would misread.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

/// Sent in [`Hello`]; the control plane refuses a link whose major version it doesn't speak.
pub const PROTOCOL_VERSION: u32 = 3;

/// Path machined enrolls at (`POST`), relative to the control plane's base URL.
pub const ENROLL_PATH: &str = "/v1/hosts/enroll";
/// Path machined opens its link at (`GET`, upgraded to a WebSocket).
pub const LINK_PATH: &str = "/v1/hosts/link";

/// Path a host sends its own log to (`POST`, a [`HostLogs`], authorized by its host token).
pub const HOST_LOGS_PATH: &str = "/v1/hosts/logs";
/// The longest text of one log line, and the most lines in one [`HostLogs`].
pub const MAX_LOG_TEXT: usize = 2048;
pub const MAX_LOG_LINES: usize = 1000;

/// `POST /v1/hosts/logs`: lines of a host's own journal (machined's, its guard's, the kernel's),
/// oldest first, so what happened on a host that hung can be read without it. A line may come
/// twice, when the answer to the first try was lost.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct HostLogs {
    pub lines: Vec<HostLogLine>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct HostLogLine {
    /// When it was logged, Unix milliseconds.
    pub at_ms: u64,
    /// `machined`, `guard` or `kernel`.
    pub from: String,
    /// syslog's: 0 the worst, 7 debug.
    pub priority: u8,
    pub text: String,
}

/// A machine id, minted by the control plane (`m_` + 26 lowercase base32 characters).
pub type MachineId = String;
/// A command id, minted by the control plane; an idempotency key on the host.
pub type CommandId = String;

// ---------------------------------------------------------------------------------------------
// Enrollment
// ---------------------------------------------------------------------------------------------

/// `POST /v1/hosts/enroll`: a new server trades its one-use enrollment token (put on it by the
/// installer) for a host id and a long-lived host token.
#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct EnrollRequest {
    pub enroll_token: String,
    pub facts: HostFacts,
}

impl fmt::Debug for EnrollRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnrollRequest")
            .field("enroll_token", &"<redacted>")
            .field("facts", &self.facts)
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct EnrollResponse {
    pub host_id: String,
    /// `mh_…`. machined stores it 0600 and sends it on every link; it's never logged.
    pub host_token: String,
}

impl fmt::Debug for EnrollResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnrollResponse")
            .field("host_id", &self.host_id)
            .field("host_token", &"<redacted>")
            .finish()
    }
}

/// What a server is. Sent at enrollment and in every [`Hello`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HostFacts {
    /// Logical CPUs (threads).
    pub cpus: u32,
    pub memory_bytes: u64,
    /// Bytes on the filesystem that holds machines' disks and checkpoints.
    pub disk_bytes: u64,
    /// `x86_64` or `aarch64`.
    pub arch: String,
    pub kernel: String,
    pub runtime: RuntimeKind,
    /// The tiers this host runs. A host sent a create for a tier it doesn't run answers
    /// `no_capacity`. Older hosts say nothing: `shared` only.
    #[serde(default = "Tier::shared_only")]
    pub tiers: Vec<Tier>,
    pub machined_version: String,
    /// Whether the data dir's filesystem enforces each home disk's quota (XFS project quotas,
    /// or a ZFS `refquota`). When it doesn't, a machine can fill the disk past its `disk_gb`.
    pub disk_quota_enforced: bool,
    /// The host's address on the fleet's private network (OVH vRack, or WireGuard for an AWS
    /// host). Moves reach the host's move listener there. `None`: the host takes no part in
    /// moves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_addr: Option<String>,
    /// The port of the move listener on `private_addr`: a move's [`MoveTarget::addr`] is
    /// `private_addr:move_port`. Set exactly when `private_addr` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_port: Option<u16>,
    /// SHA-256 (lowercase hex) of the certificate the move listener presents; a source host
    /// pins it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_cert_sha256: Option<String>,
    /// Whether machines' disks are lazy volumes here (`docs/lazy.md` in machined): written back
    /// to object storage as encrypted chunks, woken from there on demand, and able to move.
    /// Older hosts: `false`.
    #[serde(default)]
    pub replication: bool,
    /// What the server is for. Older hosts say nothing: `machines`.
    #[serde(default, skip_serializing_if = "HostRole::is_machines")]
    pub role: HostRole,
    /// A gateway's addresses (set exactly when `role` is `gateway`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway: Option<GatewayFacts>,
    /// The server's WireGuard interface, when its private network is (or includes) one: an
    /// AWS host's tunnel to the gateways (its `private_addr` is the tunnel's address), or a
    /// gateway pair's end of those tunnels. The private key never leaves the server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wireguard: Option<WireguardFacts>,
    /// The images ready to run here (pulled and unpacked), by digest (`sha256:<hex>`), when the
    /// host keeps images warm: `Some` (even empty) says it takes [`ServerMessage::Warm`]. Older
    /// hosts say nothing, and are never sent one. [`Usage::warm_images`] keeps it current.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_images: Option<Vec<String>>,
    /// What this machined can do past what every host does. Older hosts say nothing: none of it,
    /// so the control plane never asks them.
    #[serde(default, skip_serializing_if = "Features::is_empty")]
    pub features: Features,
}

/// What a host's machined can do that older ones can't ([`HostFacts::features`]).
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Features {
    /// A `start` boots the image it names ([`CommandKind::Start::image`]), its disks kept.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub start_image: bool,
    /// It replaces itself with the build an [`ServerMessage::Update`] names.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub update: bool,
    /// It runs a machine whose image switches users itself ([`MachineSpec::own_users`]). An
    /// older host would run it as its one user, so it's never sent one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub own_users: bool,
    /// It prepares a machine from another one's snapshot ([`SnapshotRef::machine`]). An older
    /// host refuses it as a corrupt one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub copies: bool,
    /// A [`CommandKind::Resize`] makes a machine's disk larger too, while it runs. An older host
    /// ignores the disk it asks for.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resize_disk: bool,
    /// It runs a VM's process as root in its guest ([`MachineSpec::root`]). An older host would
    /// run it as its one user, so it's never sent one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub root: bool,
    /// Its guest kernel has bridges and netfilter: a VM whose image has Docker gets Docker's
    /// ordinary networking.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub guest_bridge: bool,
    /// It holds a machine to what others leave ([`MachineSpec::spare`]). An older host would let
    /// it take from them, so it's never sent one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub spare: bool,
}

impl Features {
    /// Everything this version of the crate knows.
    pub fn all() -> Features {
        Features {
            start_image: true,
            update: true,
            own_users: true,
            copies: true,
            resize_disk: true,
            root: true,
            guest_bridge: true,
            spare: true,
        }
    }

    pub fn is_empty(&self) -> bool {
        *self == Features::default()
    }
}

/// Whether two machined versions (git revisions, as [`HostFacts::machined_version`] and an
/// [`Update`] carry them) name the same build: equal, or one a prefix of the other with at least
/// 7 characters of it (a short and a longer form of one revision).
pub fn same_version(a: &str, b: &str) -> bool {
    let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    a == b || (short.len() >= 7 && long.starts_with(short))
}

/// The most images a host keeps warm from one [`ServerMessage::Warm`] (the first ones), and the
/// most digests it lists in [`HostFacts::warm_images`] and [`Usage::warm_images`].
pub const MAX_WARM: usize = 8;

/// The digest (`sha256:<64 lowercase hex>`) of an image reference pinned by one
/// (`registry/repo@sha256:…`), or `None` when it isn't.
pub fn image_digest(image: &str) -> Option<&str> {
    let (name, digest) = image.split_once('@')?;
    let hex = digest.strip_prefix("sha256:")?;
    (!name.is_empty()
        && hex.len() == 64
        && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
    .then_some(digest)
}

/// What a server enrolled with the control plane is for.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum HostRole {
    /// Runs machines.
    #[default]
    Machines,
    /// An egress gateway (docs/moves.md §1): routes each fleet address's `/32` to the host
    /// that holds its machine ([`ServerMessage::Routes`]), NATs the fleet's traffic to one
    /// public address, and forwards inbound ports to machines. It runs no machines: its facts
    /// say `runtime: none` and no tiers, and its `hello` holds no machines.
    Gateway,
}

impl HostRole {
    pub fn is_machines(&self) -> bool {
        *self == HostRole::Machines
    }
}

/// A gateway's part of the fleet. Gateways come in pairs per site, sharing a public address
/// and a private one that `keepalived` moves between them.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GatewayFacts {
    /// The pair it belongs to (`gra`, `bhs`…). Every gateway of a site gets the same routes.
    pub site: String,
    /// The address the fleet's traffic leaves from (an OVH Additional IP), shared by the pair.
    pub public_addr: String,
    /// The pair's address on the private network: the next hop hosts send fleet traffic to
    /// (their `--gateway`).
    pub vip: String,
    /// This gateway's own address on the private network.
    pub private_addr: String,
}

/// A WireGuard interface's public half. The private key is made on the server, kept there
/// 0600 and never sent.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireguardFacts {
    /// Base64 (WireGuard's own encoding, 44 characters).
    pub public_key: String,
    /// Where peers reach it (`ip:port`): a gateway pair's public address and port. `None` for a
    /// host, which dials out and is reached on the tunnel it keeps up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

/// How a machine is isolated, and so how it's packed and priced.
#[derive(
    Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord,
)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    /// A gVisor sandbox: the host's kernel behind gVisor's, memory not reserved (packed by what
    /// machines use), memory checkpoints on sleep.
    #[default]
    Shared,
    /// A Cloud Hypervisor microVM: its own kernel (native Docker, nested KVM), its memory
    /// reserved on the host, CPU shared; snapshots on sleep.
    Vm,
}

impl Tier {
    pub fn shared_only() -> Vec<Tier> {
        vec![Tier::Shared]
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Tier::Shared => "shared",
            Tier::Vm => "vm",
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeKind {
    /// gVisor (`runsc`): memory isn't reserved per machine; checkpoints keep process memory.
    Gvisor,
    /// Tests only: no isolation, nothing runs.
    Fake,
    /// No machines run here: a gateway.
    None,
}

// ---------------------------------------------------------------------------------------------
// The link
// ---------------------------------------------------------------------------------------------

/// Host → control plane.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostMessage {
    /// First frame on every link: the host's facts and every machine it holds, so the control
    /// plane can reconcile after a disconnect without asking.
    Hello(Hello),
    /// A machine's record changed, and why.
    Record { record: MachineRecord, cause: Cause },
    /// The answer to one [`Command`].
    Reply(Reply),
    /// Resource use, every [`USAGE_INTERVAL_SECS`] seconds. The scheduler places by this, not by
    /// machines' nominal sizes.
    Usage(Usage),
    /// A write-back has a pack to upload and asks where: the control plane answers
    /// [`ServerMessage::PackUrl`] (a `PUT` signing the pack's length and SHA-256) when the host
    /// holds the machine at `generation`. Asking again for the same pack gets a fresh URL for
    /// the same bytes; other bytes are refused.
    PackUpload {
        machine: MachineId,
        generation: u64,
        pack: PackObject,
    },
    /// The host needs to read packs of the machine's account (a wake, a move's target, a read
    /// of a chunk not cached here): the control plane answers [`ServerMessage::PackUrls`] with
    /// presigned `GET`s for those it holds in that account.
    PackUrls {
        machine: MachineId,
        packs: Vec<String>,
    },
    /// A snapshot's packs are uploaded: the control plane records it as the machine's newest
    /// and answers [`ServerMessage::SnapshotAck`]. Only once it's kept does the host count its
    /// chunks clean. Repeatable.
    SnapshotStored(Snapshot),
    /// The provider takes this host away soon (an AWS spot interruption: about two minutes).
    /// The control plane moves or restores its machines elsewhere; the host uploads a last
    /// increment of each meanwhile.
    Leaving {
        /// RFC 3339: when the provider takes it.
        at: String,
    },
    /// A gateway took a [`ServerMessage::Routes`]: what it holds now for each route the update
    /// named. Sent only once the kernel has the routes (and forwards), so a move's handover
    /// waits for this from every gateway of the machine's site.
    RoutesApplied(RoutesApplied),
    /// An [`ServerMessage::Update`] the host didn't apply: it runs the build it had, untouched.
    /// (One that worked shows as the version in the next `hello`.)
    UpdateFailed {
        /// The update's `id`.
        id: String,
        /// For people; never carries the URL.
        error: String,
    },
}

/// A gateway's answer to one [`RouteUpdate`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoutesApplied {
    /// The update's `id`.
    pub id: String,
    /// One per route the update named, in its order.
    pub routes: Vec<RouteAck>,
}

/// What a gateway holds for one machine's address after an update.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteAck {
    pub machine: MachineId,
    /// The generation the gateway holds for the machine now: the update's, or a newer one it
    /// already had (an older generation never replaces a newer one).
    pub generation: u64,
    /// Set when the kernel refused the route at that generation: the gateway keeps routing
    /// what it had and tries again on its own every 30 s, but only the control plane resending
    /// the route gets a new ack. The route counts as taken only with no error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl RoutesApplied {
    /// Whether the gateway holds `machine` at `generation` or newer, without an error: what a
    /// handover waits for.
    pub fn took(&self, machine: &str, generation: u64) -> bool {
        self.routes
            .iter()
            .any(|r| r.machine == machine && r.generation >= generation && r.error.is_none())
    }
}

/// Control plane → host.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Command(Command),
    /// The host must stop taking new machines (draining, or about to be cancelled at the
    /// provider). Running machines keep running until they're moved or deleted.
    Drain {
        drain: bool,
    },
    /// Disk keys for machines this host holds or is about to receive. Sent after every `hello`
    /// (for every machine the host holds at its current generation) and before any command
    /// that needs one. A host keeps keys in memory only; a machine whose key hasn't come can't
    /// be made, started or received (`no_key`).
    Keys {
        keys: Vec<MachineKey>,
    },
    /// Where to upload one pack (answers [`HostMessage::PackUpload`]). A presigned `PUT`, valid
    /// for an hour.
    PackUrl {
        machine: MachineId,
        pack: String,
        url: Secret,
    },
    /// Presigned `GET`s, valid for an hour (answers [`HostMessage::PackUrls`]). A pack the
    /// control plane doesn't hold for the machine's account is in `missing` instead.
    PackUrls {
        machine: MachineId,
        urls: Vec<PackUrl>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        missing: Vec<String>,
    },
    /// The answer to [`HostMessage::SnapshotStored`].
    SnapshotAck(SnapshotAck),
    /// How full the host may let its chunk cache make its disk: past `high_percent` of what
    /// machines' disks can use, it drops the least recently used chunks (every one is in object
    /// storage) down to `low_percent`. Sent after every `hello`; until then the host keeps
    /// 70 and 65.
    CacheLimits {
        high_percent: u8,
        low_percent: u8,
    },
    /// Gateways only: fleet addresses' routes. The first after every `hello` is the whole
    /// table (`full`); then deltas, in the order the control plane decided them. Each is
    /// answered with [`HostMessage::RoutesApplied`].
    Routes(RouteUpdate),
    /// The WireGuard peers this server's interface must have, all of them (peers it has and
    /// this doesn't name are removed). To a gateway: the hosts that reach the fleet over
    /// WireGuard. To such a host: its site's gateway pair. Sent after every `hello` (when the
    /// server has a WireGuard interface) and whenever the set changes, before any route through
    /// a new peer.
    Peers {
        peers: Vec<WireguardPeer>,
    },
    /// Images to keep ready on the host before any machine asks for them (image references
    /// pinned by digest, most wanted first): pulled and unpacked, and on a host that runs the VM
    /// tier its root disk built, so a create, a start, a wake or a move's arrival there doesn't
    /// wait for a pull. Sent after every `hello` and whenever the list changes, only to hosts
    /// whose facts carry [`HostFacts::warm_images`]. The host takes the first [`MAX_WARM`],
    /// pulls them only while its disk has room, and may evict, least recently used first,
    /// images no machine there uses that this doesn't name.
    Warm {
        images: Vec<String>,
        /// Of `images`, those `vm` machines run: a host that runs the VM tier builds their root
        /// disks too.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        vm_images: Vec<String>,
    },
    /// Replace machined with another build, only to hosts whose facts say
    /// [`Features::update`]. The host downloads the installer bundle, checks its SHA-256 before
    /// anything else, checks the new `machined` runs and is `version`, waits until no command
    /// or move is in flight, swaps `machined` and `machined-init` in (keeping each old one as
    /// `.prev`) and exits for systemd to start the new one, whose `hello` says `version`. A
    /// failure before the swap leaves everything as it was and answers
    /// [`HostMessage::UpdateFailed`].
    Update(Update),
}

/// [`ServerMessage::Update`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Update {
    /// Names this update in the host's logs and its [`HostMessage::UpdateFailed`].
    pub id: String,
    /// A presigned `GET` of the installer bundle (`.tar.gz`), valid for an hour: a credential,
    /// never logged.
    pub url: Secret,
    /// SHA-256 of the bundle, lowercase hex.
    pub sha256: String,
    /// The build's version: what its `machined --version` says and its facts' `machined_version`
    /// will be ([`same_version`]).
    pub version: String,
}

/// Routes for a gateway.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteUpdate {
    /// Echoed in [`RoutesApplied::id`]; unique per update.
    pub id: String,
    /// The whole table: the gateway removes every route it holds that this doesn't name.
    #[serde(default)]
    pub full: bool,
    pub routes: Vec<GatewayRoute>,
}

/// One machine's address, and where it is.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GatewayRoute {
    pub machine: MachineId,
    /// Its fleet address (a [`fleet_address`]), routed as a `/32`.
    pub address: String,
    /// The machine's placement this route is for ([`MachineSpec::generation`]). A gateway keeps
    /// the newest it has seen per machine and ignores anything older.
    pub generation: u64,
    /// The private address of the host that holds the machine (its facts' `private_addr`).
    /// `None` withdraws the route at this generation (the machine was deleted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
    /// Public ports of the gateway pair's address forwarded to the machine.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forwards: Vec<PortForward>,
}

/// `public_port` on the gateway pair's public address goes to `port` on the machine's fleet
/// address. The machine sees the client's own address (no source NAT).
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PortForward {
    pub protocol: Protocol,
    pub public_port: u16,
    pub port: u16,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    Tcp,
    Udp,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Protocol::Tcp => "tcp",
            Protocol::Udp => "udp",
        }
    }
}

/// One WireGuard peer.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireguardPeer {
    /// The server it is (a host id, or a gateway pair's site).
    pub name: String,
    pub public_key: String,
    /// Where to reach it (`ip:port`); `None` for a host, which dials the gateways.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// What it may send from and is sent: a host's tunnel address (`10.63.0.5/32`), or
    /// `0.0.0.0/0` for the gateways seen from a host. A gateway adds the `/32` of every
    /// machine routed through the peer itself.
    pub allowed_ips: Vec<String>,
}

/// A machine's keys and the generation they're for: its own 32-byte disk key (base64), which
/// encrypts what's on the host (its dataset), and its account's chunk key, which encrypts and
/// names every chunk the account's machines put in object storage.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MachineKey {
    pub machine: MachineId,
    pub generation: u64,
    pub key: Secret,
    pub chunks: ChunkKey,
}

impl fmt::Debug for MachineKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MachineKey")
            .field("machine", &self.machine)
            .field("generation", &self.generation)
            .field("domain", &self.chunks.domain)
            .finish_non_exhaustive()
    }
}

/// An account's chunk key. Chunks are deduplicated within a `domain` (one account) and never
/// across: another account's chunks are other bytes under other names.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkKey {
    /// `[a-z0-9_]{1,64}`: where the account's packs are kept (`packs/<domain>/<pack>`).
    pub domain: String,
    /// 32 bytes, base64.
    pub key: Secret,
}

/// A value nothing may print: a key, a token, a presigned URL. `Debug` shows `<redacted>`.
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct Secret(pub String);

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// One pack in object storage (`packs/<domain>/<pack>`): sealed chunks, index pages and maybe
/// a snapshot's root, written once and never changed.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PackObject {
    /// 32 lowercase hex characters, random.
    pub pack: String,
    pub bytes: u64,
    /// SHA-256 (lowercase hex) of its bytes. The presigned `PUT` signs it as
    /// `x-amz-checksum-sha256`, so object storage refuses other bytes and keeps the checksum
    /// for a later `HEAD` to check (what a release's verification reads).
    pub sha256: String,
}

/// Where a blob is: `len` bytes at `offset` of a pack, named `id` (its keyed hash).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlobAt {
    pub pack: String,
    pub offset: u64,
    pub len: u32,
    /// 64 lowercase hex characters.
    pub id: String,
}

/// A snapshot of a machine's volumes (its home, its writable OS layer, its memory checkpoints)
/// in object storage: a root that names every chunk, in packs.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Snapshot {
    pub machine: MachineId,
    pub generation: u64,
    /// Rises with every snapshot of this machine, across generations.
    pub seq: u64,
    pub root: BlobAt,
    /// Every pack the snapshot reads (its root's, its index pages' and its chunks', some of
    /// them other machines' of the account): none of them may be deleted while it's kept.
    pub packs: Vec<String>,
    /// The packs this snapshot uploaded, each through a [`HostMessage::PackUpload`].
    pub new_packs: Vec<PackObject>,
    /// Bytes of chunks the snapshot holds (its volumes' data, uncompressed).
    pub stored_bytes: u64,
    /// Set when the machine was asleep or stopped as the snapshot was taken: its record's `seq`
    /// then. While its record still has that `seq`, the snapshot holds the machine whole (its
    /// disks, and a sleeping one's memory checkpoint): what a [`CommandKind::Release`] needs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resting_seq: Option<u64>,
}

/// A snapshot to wake from: its number and its root.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotRef {
    pub seq: u64,
    pub root: BlobAt,
    /// The machine it's of, when that's another one of the account: the machine prepared starts
    /// as a copy of it, and its own snapshots go on from there ([`Features::copies`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<MachineId>,
}

/// Whether the control plane kept a snapshot.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotAck {
    pub machine: MachineId,
    pub seq: u64,
    pub kept: bool,
    /// Packs the snapshot reads that object storage no longer holds (deleted as garbage while
    /// it was taken): the host forgets them and writes those chunks again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gone: Vec<String>,
    /// Why it wasn't kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A presigned `GET` for one pack.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PackUrl {
    pub pack: String,
    pub url: Secret,
}

pub const USAGE_INTERVAL_SECS: u64 = 10;

/// Whether a disk of `disk_gb` that uses `used` bytes should be given more: under a quarter of it
/// free, or under 8 GB of a large one. Early enough for what a build writes until it has it.
pub fn disk_runs_low(used: u64, disk_gb: u32) -> bool {
    let size = u64::from(disk_gb) << 30;
    size.saturating_sub(used) < (size / 4).min(8 << 30)
}

/// The most [`MemoryHealth::killed`] holds.
pub const MAX_KILLED: usize = 80;

/// Untrusted text (a guest's process name) made safe to store and show: printable ASCII only,
/// at most `max` characters.
pub fn bounded_text(raw: &str, max: usize) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_graphic() || *c == ' ')
        .take(max)
        .collect()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Hello {
    pub protocol: u32,
    pub host_id: String,
    /// The life of the host's state (128 random bits, hex), made with the state database that
    /// numbers `seq`. A host that lost its state starts `seq` again from 0 under a new
    /// incarnation, so the control plane takes its records afresh whatever their `seq`.
    pub incarnation: String,
    /// Whether the host is draining (it refuses creates), as it last heard from a
    /// [`ServerMessage::Drain`].
    pub draining: bool,
    pub facts: HostFacts,
    pub machines: Vec<MachineRecord>,
}

/// Why a [`HostMessage::Record`] was sent. `exited`, `oom`, `memory_pressure` and `idle` are the
/// host deciding on its own. The control plane takes `exited` and `idle` as what's wanted too;
/// a machine stopped by `oom` or `memory_pressure` didn't choose to stop, so it's brought back
/// (on a host with room).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Cause {
    /// Running this command changed the machine.
    Command { command: CommandId },
    /// The machine's processes ended on their own; it's `stopped`.
    Exited,
    /// The host ran short of memory and put the machine using the most to sleep (or stopped it,
    /// when it couldn't sleep).
    MemoryPressure,
    /// The machine ran out of its own memory: its main process (a VM's command) or its whole
    /// sandbox (a shared machine) was killed by the kernel's OOM killer. It's `stopped`, with
    /// an `out_of_memory` error saying what was killed.
    Oom,
    /// machined or the host restarted and found the machine changed (a running machine is
    /// gone, a create was cut short). The machine didn't choose this, so what's wanted stands.
    HostRestart,
    /// The host put an idle machine to sleep.
    Idle,
    /// A move's target started the machine from what its source sent (the record is the
    /// target's, under the move's generation).
    MovedIn,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Command {
    pub id: CommandId,
    #[serde(flatten)]
    pub kind: CommandKind,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CommandKind {
    /// Make the machine and start it. Creating an id the host already has is a no-op that
    /// answers its current record. A spec [`MachineSpec::validate`] refuses is `invalid_spec`.
    Create { spec: Box<MachineSpec> },
    /// Start a stopped (or failed) machine from a cold boot, its disk kept. `env`, when set,
    /// replaces the machine's env first (a rotated secret).
    ///
    /// On a running machine it's a no-op success, but a given `env` is stored and applies at
    /// the next boot, so a rotated secret isn't lost. On a sleeping machine it's
    /// `invalid_state`: use `wake`.
    Start {
        machine: MachineId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        env: Option<Env>,
        /// When set (only to hosts whose facts say [`Features::start_image`]; older ones ignore
        /// it), the machine boots this image from now on: its root filesystem and writes outside
        /// home start fresh from it; its home (and a VM's swap), env, size and network are
        /// kept, and the record's `image` says it once it booted. Pinned by digest. On a
        /// running machine with another image it's `invalid_state` (stop it first): a sleep's
        /// checkpoint never restores onto another image.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        image: Option<String>,
    },
    /// Stop the machine's processes (a sleeping machine's checkpoint is dropped); its disk
    /// stays. On a stopped machine it's a no-op success.
    Stop { machine: MachineId },
    /// Checkpoint process memory to the host's disk and stop. Waking restores it. On a sleeping
    /// machine it's a no-op success.
    Sleep { machine: MachineId },
    /// Restore a sleeping machine from its checkpoint, or cold-boot it when the checkpoint
    /// can't be restored (the reply's record says which in `last_wake`). A stopped machine
    /// cold-boots. On a running machine it's a no-op success.
    Wake { machine: MachineId },
    /// Stop the machine and erase its disk and checkpoint. Deleting an unknown id succeeds.
    /// A move's source gets this once the target holds the machine.
    Delete { machine: MachineId },
    /// Make the machine here without starting it (`incoming`): the image pulled, its volumes
    /// adopted from snapshot `from` (new, empty ones when it has none yet), its network ready.
    /// For a move's target, `incoming_move` says who'll send the rest (the source's newest
    /// snapshot and what changed since); a restore after a lost host is a `prepare` and then a
    /// `start` (a cold boot). The same id at the same generation is a no-op; at a newer
    /// generation it replaces what's held.
    ///
    /// Adopting fetches only the snapshot's root and index pages: chunks come from object
    /// storage (or this host's chunk cache) as they're read, and the machine's working set (what
    /// its last wake read first) and its memory checkpoint in the background, ahead of the rest.
    /// A machine resting in object storage, bound to no host (a wake, or a prefetch ahead of
    /// one), arrives as it rested (`arrive`): `sleeping`, its memory checkpoint in its volumes
    /// so a `wake` restores it, or `stopped` (any checkpoint dropped). The reply's `fetched`
    /// says how it went.
    ///
    /// With `run` (a resting machine's wake, in one command) the host then wakes it (`sleeping`)
    /// or starts it (`stopped`) as `wake` and `start` would, and the reply's record is the
    /// result. Once the machine is here the reply is `ok` even when running it failed: its
    /// record says how it is (its `error`, and a state that isn't `running`).
    ///
    /// A host that released this machine kept its copy (docs/lazy.md, "A released machine's
    /// copy"): when that copy is exactly snapshot `from` at this generation, untouched since,
    /// the host takes it back in place (nothing fetched; `fetched.kept`), else it adopts `from`
    /// and drops the copy.
    Prepare {
        spec: Box<MachineSpec>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<SnapshotRef>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        incoming_move: Option<IncomingMove>,
        #[serde(default, skip_serializing_if = "Arrival::is_incoming")]
        arrive: Arrival,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        run: bool,
    },
    /// Move a running, sleeping or stopped machine to `target` (the source's side; the target
    /// got a `prepare` first): send disk increments while it runs, a memory base (shared tier),
    /// then cut over at the first quiet gap, or at `deadline_secs` from now whatever it's
    /// doing. A VM migrates live. A sleeping or stopped machine sends its disk only (a sleeping
    /// one's checkpoint is on it) and ends sleeping or stopped on the target. The reply comes once the target has the machine running, or the move
    /// failed and the machine runs here again (`move_failed`). After a successful reply the
    /// machine is `moved` here (stopped, data kept) until a `delete`, or an `abort` resumes it.
    SendTo {
        machine: MachineId,
        target: MoveTarget,
        deadline_secs: u32,
    },
    /// Cancel a move. A target discards what it received; a source whose machine is `moved`
    /// resumes it (from the cut-over checkpoint, or a cold boot). Anywhere else it's a no-op.
    Abort { machine: MachineId },
    /// Let go of a sleeping or stopped machine (docs/cache.md in the machines repo): once its
    /// kept snapshot holds it whole it rests in object storage, bound to no host, and its next
    /// wake adopts that snapshot wherever there's room (here first). Its volumes and files go;
    /// its chunks stay in the host's cache until the cache needs the room. Only when its newest
    /// snapshot is `seq` and holds it as it is now (that snapshot's `resting_seq` is its
    /// record's `seq`) and nothing is written since; the control plane sends it only after it
    /// verified every pack of that snapshot in object storage. The host marks the machine as
    /// being released (durably) before it erases anything, and refuses anything but `release`,
    /// `delete` and a newer `prepare` for it from then, so a crash at any step leaves it
    /// wakeable from that snapshot. Answers `ok` without a record; an unknown id succeeds. A
    /// machine in any other state, or whose snapshot isn't current, is `invalid_state` and
    /// nothing is touched.
    Release { machine: MachineId, seq: u64 },
    /// Drop the copy this host kept of a machine it released, if that copy is of snapshot `seq`
    /// or older: the machine was adopted elsewhere (or deleted), so the copy can never be taken
    /// back. Never touches a machine the host holds (that's `delete`), so it's safe in any order
    /// with other commands. Answers `ok` without a record, whatever the host had.
    Forget { machine: MachineId, seq: u64 },
    /// Change the machine's memory, and make its disk larger. A running machine only grows, and at once: a shared
    /// machine's limit rises; a VM's memory is plugged in live (virtio-mem) up to four times
    /// what it last cold-booted with (past that it's `invalid_state`: stop it, resize, start).
    /// A stopped or failed machine takes any size at its next boot. A sleeping one is
    /// `invalid_state` (wake it). Growing past what the host can fit is `no_capacity`. The
    /// same size is a no-op success.
    ///
    /// The disk (`disk_gb`, unset: as it is) only ever grows, at once and with the machine
    /// running: what's in it stays, and nothing in the machine has to do anything. A stopped
    /// machine's is larger at its next boot.
    Resize {
        machine: MachineId,
        memory_mb: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        disk_gb: Option<u32>,
    },
}

/// What a `prepare` leaves the machine as.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Arrival {
    /// Not started, waiting for a move's source or a restore's `start`.
    #[default]
    Incoming,
    /// Asleep: a `wake` restores the memory checkpoint that came with its disks.
    Sleeping,
    /// Stopped: the next `start` or `wake` is a cold boot.
    Stopped,
}

impl Arrival {
    pub fn is_incoming(&self) -> bool {
        *self == Arrival::Incoming
    }

    /// The state a machine prepared this way is left in.
    pub fn state(self) -> MachineState {
        match self {
            Arrival::Incoming => MachineState::Incoming,
            Arrival::Sleeping => MachineState::Sleeping,
            Arrival::Stopped => MachineState::Stopped,
        }
    }
}

/// How a `prepare` adopted a snapshot from object storage. The reply comes once the machine
/// can start: the rest of its chunks come as they're read, or in the background.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FetchReport {
    /// `GET`s the adoption made (the root and the index pages).
    pub objects: u32,
    pub bytes: u64,
    /// Bytes of chunks the snapshot holds.
    #[serde(default)]
    pub stored_bytes: u64,
    /// Chunks a wake reads first: the working set its last wake read first, and its memory
    /// checkpoint.
    #[serde(default)]
    pub first_chunks: u64,
    /// Of those, how many this host's chunk cache held when it adopted the snapshot: a wake on
    /// the host it last rested on finds most of them here.
    #[serde(default)]
    pub first_cached: u64,
    /// From the first `GET` to the volumes ready.
    pub fetch_ms: u64,
    /// The whole `prepare`: the image, the adoption, the network, and with `run` the wake.
    pub total_ms: u64,
    /// Nothing was adopted: this host still had the machine exactly as snapshot `from` holds
    /// it (it kept its copy when it released it) and took it back in place.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub kept: bool,
}

/// Where a source sends a machine.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MoveTarget {
    pub host_id: String,
    /// `ip:port` of the target's move listener on the private network.
    pub addr: String,
    /// The certificate the target must present (its facts' `move_cert_sha256`).
    pub cert_sha256: String,
    /// One-use; the target checks it against `incoming_move.token_sha256`.
    pub token: Secret,
}

/// What a target expects from a move's source.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct IncomingMove {
    pub from_host: String,
    /// SHA-256 (lowercase hex) of the source's one-use token.
    pub token_sha256: String,
}

impl CommandKind {
    pub fn machine(&self) -> &str {
        match self {
            CommandKind::Create { spec } => &spec.id,
            CommandKind::Start { machine, .. }
            | CommandKind::Stop { machine }
            | CommandKind::Sleep { machine }
            | CommandKind::Wake { machine }
            | CommandKind::Delete { machine }
            | CommandKind::SendTo { machine, .. }
            | CommandKind::Abort { machine }
            | CommandKind::Release { machine, .. }
            | CommandKind::Forget { machine, .. }
            | CommandKind::Resize { machine, .. } => machine,
            CommandKind::Prepare { spec, .. } => &spec.id,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Reply {
    pub command: CommandId,
    #[serde(flatten)]
    pub outcome: Outcome,
    /// A `send_to`'s phases, whether it succeeded or not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved: Option<MoveReport>,
    /// A `prepare`'s fetch from object storage, when it fetched anything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fetched: Option<FetchReport>,
}

/// How a move went, measured on its source: what the machine noticed is `pause_ms`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct MoveReport {
    /// What the target started from: `sleep` (the machine's last sleep checkpoint), `leave_running`
    /// (a memory image taken while it ran), `live` (a VM, migrated live), or `disk` (a sleeping
    /// or stopped machine: only its disk went, a sleeping one's checkpoint on it).
    pub base: MoveBase,
    /// Disk increments sent while the machine ran, and their bytes.
    pub catch_up_rounds: u32,
    pub catch_up_bytes: u64,
    pub catch_up_ms: u64,
    /// The memory base sent while the machine ran (shared tier).
    pub base_bytes: u64,
    /// How long the source waited for a quiet gap before cutting over.
    pub gap_wait_ms: u64,
    /// Whether the cut-over started in a gap (else at the deadline).
    pub in_gap: bool,
    /// From the machine stopping (or the VM pausing) here to it running on the target.
    pub pause_ms: u64,
    /// Bytes sent during the pause: the last disk increment, and the memory diff or the VM's
    /// last dirty pages.
    pub pause_bytes: u64,
    pub total_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MoveBase {
    #[default]
    Sleep,
    LeaveRunning,
    Live,
    Disk,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    /// The machine's record after the command (absent for a delete).
    Ok {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        record: Option<MachineRecord>,
    },
    Error {
        error: HostError,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HostError {
    pub code: ErrorCode,
    /// For people; never carries an env value.
    pub message: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// The host can't fit the machine right now (memory or disk). Place it elsewhere.
    NoCapacity,
    /// The machine's disk key hasn't come ([`ServerMessage::Keys`]).
    NoKey,
    /// A move didn't complete; the machine runs where it was.
    MoveFailed,
    /// The host is draining.
    Draining,
    NotFound,
    /// The command doesn't apply to the machine's state (see [`CommandKind`] for which are
    /// no-op successes instead).
    InvalidState,
    /// The host refuses the spec ([`MachineSpec::validate`]).
    InvalidSpec,
    /// Pulling or unpacking the image failed.
    Image,
    /// The machine ran out of its own memory (a record's error with the cause `oom`).
    OutOfMemory,
    /// Anything else on the host.
    Internal,
}

// ---------------------------------------------------------------------------------------------
// Machines
// ---------------------------------------------------------------------------------------------

/// What the control plane asks for.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MachineSpec {
    pub id: MachineId,
    /// An OCI image reference, pinned by digest (`registry/repo@sha256:` and 64 lowercase hex).
    pub image: String,
    pub size: Size,
    /// Older control planes say nothing: `shared`.
    #[serde(default)]
    pub tier: Tier,
    #[serde(default)]
    pub env: Env,
    /// The process to run. Empty means the image's own entrypoint and command.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command: Vec<String>,
    /// Where the machine's persistent disk is mounted (`/home/roll` for roll's sandboxes).
    pub home: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    pub network: NetworkPolicy,
    /// The image switches users itself, and this is the uid (and gid) of the one its process
    /// drops to, which owns the home disk. The process starts as root holding only what
    /// switching takes (`CAP_SETUID`, `CAP_SETGID`, `CAP_KILL`), never more, with no new
    /// privileges. `None`: the host's one user, with no capability. For the machine's life: a
    /// home disk keeps its owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub own_users: Option<u32>,
    /// Its process is root in its guest, with everything root may do there (CI: `sudo`, package
    /// installs, loop mounts). Only for a [`Tier::Vm`], whose kernel is its own, and never with
    /// `own_users`. For the machine's life: a home disk keeps its owner.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub root: bool,
    /// It runs on what the host's other machines leave (CI beside sandboxes): last in line for a
    /// CPU, held to a rate on its disks, and the first to rest when the host runs short of
    /// memory. Only for a [`Tier::Vm`], whose VMM is what holds its disks to the rate.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub spare: bool,
    /// The machine's fleet-wide address (in `10.64.0.0/10`), kept for its life wherever it
    /// runs, so its connections and URLs survive a move. `None` (older control planes): an
    /// address from the host's slot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    /// Which placement of the machine this is: the control plane raises it for every move
    /// and every restore elsewhere. A host refuses anything for an older generation than it
    /// holds, and records carry it, so a host that comes back after its machines moved can't
    /// run them.
    #[serde(default)]
    pub generation: u64,
}

impl MachineSpec {
    /// The rules a host holds every spec to, checked by the control plane before a spec goes
    /// down and by machined before it makes anything: an id machined can put in a path, an
    /// image pinned by a valid `sha256:` digest, sizes above zero, and an absolute home that
    /// isn't `/` and has no `..`. The error is for people.
    pub fn validate(&self) -> Result<(), String> {
        let id_ok = !self.id.is_empty()
            && self.id.len() <= 64
            && self
                .id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !id_ok {
            return Err("the machine id may hold only a-z, 0-9 and _, up to 64".into());
        }
        if image_digest(&self.image).is_none() {
            return Err(format!(
                "{} isn't pinned by a sha256 digest (registry/repo@sha256:<64 hex>)",
                self.image
            ));
        }
        let Size {
            vcpus,
            memory_mb,
            disk_gb,
        } = self.size;
        if vcpus == 0 || memory_mb == 0 || disk_gb == 0 {
            return Err("vcpus, memory_mb and disk_gb must be above zero".into());
        }
        if !self.home.starts_with('/') || self.home == "/" || self.home.contains("..") {
            return Err(format!(
                "{} isn't a usable home: it must be absolute, not /, and have no ..",
                self.home
            ));
        }
        if let Some(uid) = self.own_users
            && !OWN_USERS.contains(&uid)
        {
            return Err(format!(
                "{uid} isn't a user an image can switch to: a uid from {} to {}",
                OWN_USERS.start(),
                OWN_USERS.end()
            ));
        }
        if self.root && self.tier != Tier::Vm {
            return Err("root is only for a vm: a shared machine's process has no root".into());
        }
        if self.spare && self.tier != Tier::Vm {
            return Err("spare is only for a vm: a shared machine's disk has no rate".into());
        }
        if self.root && self.own_users.is_some() {
            return Err("root and own_users don't go together: root switches users itself".into());
        }
        if let Some(address) = &self.address
            && fleet_address(address).is_none()
        {
            return Err(format!(
                "{address} isn't a machine address: an IPv4 in {FLEET_NETWORK}/{FLEET_PREFIX} \
                 past {FLEET_GATEWAY}"
            ));
        }
        Ok(())
    }
}

/// The uids [`MachineSpec::own_users`] may be: an image's ordinary users, never root or a
/// system's, nor `nobody`.
pub const OWN_USERS: std::ops::RangeInclusive<u32> = 1000..=60_000;

/// The fleet's machine addresses: [`MachineSpec::address`] is one of these.
pub const FLEET_NETWORK: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 64, 0, 0);
pub const FLEET_PREFIX: u8 = 10;
/// Every host's bridge answers on this address: it's each fleet machine's next hop, so it's
/// never a machine's. The network's own address (10.64.0.0) isn't either.
pub const FLEET_GATEWAY: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 64, 0, 1);

/// The address if it's a usable machine address: in the fleet's network, past the gateway,
/// and not its broadcast address.
pub fn fleet_address(address: &str) -> Option<std::net::Ipv4Addr> {
    let ip: std::net::Ipv4Addr = address.parse().ok()?;
    let mask = u32::MAX << (32 - u32::from(FLEET_PREFIX));
    let n = u32::from(ip);
    let inside = n & mask == u32::from(FLEET_NETWORK);
    (inside && n > u32::from(FLEET_GATEWAY) && n != u32::from(FLEET_NETWORK) | !mask).then_some(ip)
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Size {
    /// Shared vCPUs: a ceiling, not a reservation.
    pub vcpus: u32,
    /// The memory limit. The host doesn't reserve it.
    pub memory_mb: u64,
    /// The hard quota of the home disk.
    pub disk_gb: u32,
}

impl Size {
    /// What the machine's disks can grow to on its host: its home (`disk_gb`), and a VM's swap
    /// disk, the size of its memory. Sparse, but a hostile guest can fill both, so placement
    /// and a host's create check count this, not `disk_gb` alone.
    pub fn disk_bytes(&self, tier: Tier) -> u64 {
        let home = u64::from(self.disk_gb) << 30;
        match tier {
            Tier::Shared => home,
            Tier::Vm => home.saturating_add(self.memory_mb.saturating_mul(1 << 20)),
        }
    }
}

/// Outbound traffic. Private, link-local, metadata and the host's own addresses, and every other
/// machine, are always blocked whatever this says.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(tag = "egress", rename_all = "snake_case")]
pub enum NetworkPolicy {
    /// The public internet.
    #[default]
    Public,
    /// HTTPS (port 443) to these names only, checked on the TLS SNI. `*.example.com` matches
    /// one or more labels under `example.com`, never `example.com` itself.
    Allow {
        domains: Vec<String>,
    },
    None,
}

/// Environment values. Write-only: `Debug` prints names only, and nothing sends them back up.
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct Env(pub BTreeMap<String, String>);

impl fmt::Debug for Env {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

/// What the host holds. Never carries env values.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MachineRecord {
    pub id: MachineId,
    /// Increases on every change on this host; the control plane keeps the highest.
    pub seq: u64,
    pub state: MachineState,
    pub image: String,
    pub size: Size,
    #[serde(default)]
    pub tier: Tier,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_wake: Option<WakeKind>,
    /// Bytes the home disk uses now.
    pub disk_used_bytes: u64,
    /// Set when `state` is `failed`, and when the machine stopped without being asked (an
    /// exit, memory pressure, a host restart); the [`Cause`] of the record that reported it
    /// says which.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<HostError>,
    /// Why the machine last changed state, stored with it, so `hello` carries it: a stop the
    /// host made while the link was down (`exited`, `memory_pressure`, `idle`) moves what's
    /// wanted even though it arrives only in `hello`. `None` from older hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cause: Option<Cause>,
    /// The spec's generation this host holds.
    #[serde(default)]
    pub generation: u64,
    /// RFC 3339.
    pub updated_at: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum MachineState {
    Creating,
    Running,
    /// Checkpoint written; no processes; costs disk only.
    Sleeping,
    /// No processes and no checkpoint; the next start is a cold boot.
    Stopped,
    Failed,
    /// Prepared here for a move or a restore; not started.
    Incoming,
    /// Sent to a move's target, which runs it now; stopped here, data kept until `delete`
    /// (or `abort` resumes it).
    Moved,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WakeKind {
    /// Process memory restored from the checkpoint.
    Restored,
    /// The checkpoint couldn't be used; the machine booted fresh on its disk.
    ColdBoot,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Usage {
    /// RFC 3339.
    pub at: String,
    pub host: HostUsage,
    pub machines: Vec<MachineUsage>,
    /// The images ready to run here now (as [`HostFacts::warm_images`]); `None` from older
    /// hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_images: Option<Vec<String>>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub struct HostUsage {
    pub memory_used_bytes: u64,
    pub memory_available_bytes: u64,
    /// One-minute load average divided by `cpus`.
    pub cpu_load: f64,
    pub disk_free_bytes: u64,
    /// What machines' disks can use in all, used or free (a ZFS host's pool, its reserve
    /// counted as used), so the control plane sees how full the host is. Sent with each
    /// machine's disk sample (about once a minute); `None` in between and from older hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_total_bytes: Option<u64>,
    /// The chunk cache (chunks of machines' snapshots, sealed, every one in object storage):
    /// what it holds, and how much of it was fetched and served since the host started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<CacheUsage>,
    pub draining: bool,
    /// What machines' CPUs did since the previous report, when the host can tell (`None` on
    /// the first report and from older hosts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<HostCpu>,
    /// The host's swap, where shared machines' memory goes past their soft limit (`None` from
    /// older hosts). A full or missing one leaves a machine at its limit stalled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap: Option<HostSwap>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct HostSwap {
    pub total_bytes: u64,
    pub free_bytes: u64,
    /// `vm.swappiness`: 0 never swaps a machine's data.
    pub swappiness: u32,
}

/// The CPU machines run on, over one report's interval.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct HostCpu {
    /// The interval these cover, in milliseconds (each machine's `cpu_ms` too).
    pub interval_ms: u64,
    /// CPUs machines may use: the host's threads, or the quota of the cgroup machines run
    /// under when it has one.
    pub cores: f64,
    /// The share of `cores` that was busy (0–1).
    pub busy: f64,
    /// The share of the interval some runnable task waited for a CPU (PSI `cpu` `some`,
    /// 0–1): contention, whoever it hit.
    pub wait: f64,
    /// Runnable tasks at the end of it (`procs_running`).
    pub runnable: u32,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CacheUsage {
    pub bytes: u64,
    pub chunks: u64,
    /// Bytes fetched from object storage since the host started.
    pub fetched_bytes: u64,
    /// Chunks read that were here already, and that had to be fetched.
    pub hits: u64,
    pub misses: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MachineUsage {
    pub id: MachineId,
    pub memory_bytes: u64,
    /// CPU time used since the last report, in milliseconds.
    pub cpu_ms: u64,
    /// Under 2% of a vCPU and no traffic on any flow but its long-lived idle ones for the last
    /// 30 s: a move now goes unnoticed.
    #[serde(default)]
    pub quiet: bool,
    /// The newest snapshot of it the control plane kept (`snapshot_stored`), when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_seq: Option<u64>,
    /// Bytes written since that snapshot, not yet in object storage.
    #[serde(default)]
    pub dirty_bytes: u64,
    /// How the machine is doing inside its own memory, when the runtime can tell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<MemoryHealth>,
    /// Bytes its home disk uses, as the machine sees its disk (of `disk_gb`): sampled about
    /// once a minute, and in every report while it runs low ([`disk_runs_low`]); `None`
    /// otherwise. A shared machine's is the host's own reading; a VM's
    /// is what its guest wrote and didn't discard.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_used_bytes: Option<u64>,
    /// How it fared for CPU since the last report, when the host can tell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<CpuHealth>,
}

/// A machine's CPU over one report's interval, from its cgroup on the host (a VM's VMM: the
/// host's kernel, trusted). Waiting for a CPU because its neighbours have them (`wait`) is kept
/// apart from being held to its own size by `cpu.max` (`throttled`): the first is the host's
/// problem, the second is the machine using everything it bought.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct CpuHealth {
    /// The share of the interval it had work waiting for a CPU, past what its own `cpu.max`
    /// held back (0–1).
    pub wait: f64,
    /// The share of the interval its own `cpu.max` held it back (0–1).
    pub throttled: f64,
    /// It has waited at least [`STARVED_WAIT`] of the time for [`STARVED_FOR_SECS`] or more:
    /// starved by its neighbours, not by its size.
    #[serde(default)]
    pub starved: bool,
}

/// A VM's memory isn't held whole: the balloon's free page reports give back what its guest
/// frees, so the control plane counts what its VMM really holds plus [`VM_MEMORY_MARGIN`] of
/// its size, never under [`VM_MEMORY_FLOOR`] of it (and a reserved VM whole). A host takes a VM
/// when its floor share fits; one that grows back is the memory ladder's (moves, then sleep,
/// VMs last).
pub const VM_MEMORY_MARGIN: f64 = 0.15;
pub const VM_MEMORY_FLOOR: f64 = 0.5;

/// What a VM of `reservation` bytes (its memory and the VMM's overhead) counts for, given what
/// its VMM holds now: `None` (no report yet) or a reserved VM count whole.
pub fn vm_counted_bytes(reservation: u64, holds: Option<u64>, reserved: bool) -> u64 {
    let Some(holds) = holds.filter(|_| !reserved) else {
        return reservation;
    };
    let r = reservation as f64;
    (holds as f64 + VM_MEMORY_MARGIN * r)
        .max(VM_MEMORY_FLOOR * r)
        .min(r) as u64
}

/// The share of the time a machine waits for a CPU, past its own quota, that counts as starved
/// once it lasts [`STARVED_FOR_SECS`].
pub const STARVED_WAIT: f64 = 0.20;
pub const STARVED_FOR_SECS: u64 = 30;

/// A machine near or at its own memory limit: what its owner should be warned about. A shared
/// machine's comes from its cgroup on the host (the host's kernel: trusted). A VM's comes from
/// the guest itself (`from_guest`): the guest is hostile, so it's only ever shown to the
/// machine's owner, never used for placement or billing.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryHealth {
    /// Processes the OOM killer ended inside the machine since it booted.
    pub oom_kills: u64,
    /// Bytes of the machine's memory swapped out now.
    pub swap_bytes: u64,
    /// The kernel held the machine at its soft limit (`memory.high`, reclaiming and slowing it)
    /// since the last report.
    #[serde(default)]
    pub throttled: bool,
    /// The machine has been stalled on memory for a minute or more (its cgroup's PSI): it's
    /// stuck, and more memory would help. Never left silent.
    #[serde(default)]
    pub thrashing: bool,
    /// What the OOM killer last ended inside it, `name (pid N)`, at most
    /// [`MAX_KILLED`] printable characters, when known (a VM's guest says; gVisor kills nothing
    /// inside, so a shared machine has none).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub killed: Option<String>,
    /// Said by the guest (a VM's init over vsock), not seen by the host.
    #[serde(default)]
    pub from_guest: bool,
    /// What a shared machine's memory holds (`None` for a VM and from older hosts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split: Option<MemorySplit>,
}

/// What a shared machine's memory holds, as its cgroup counts it. Only `data_bytes` can run it
/// out of memory: files are read again from its disk when their memory is needed.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemorySplit {
    /// Its programs' own memory (and files in its `/tmp`, which are memory).
    pub data_bytes: u64,
    /// Files on its disks, cached.
    pub file_bytes: u64,
    /// Memory the kernel can't take back at all.
    pub locked_bytes: u64,
    /// The most it may swap: the least `memory.swap.max` of its cgroup and those above it.
    pub swap_limit_bytes: u64,
}

#[cfg(test)]
mod tests;

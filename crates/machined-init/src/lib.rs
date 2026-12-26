//! What machined and a vm machine's init agree on: the disks' serials and the config disk.
//!
//! A VM boots with four disks, found by their virtio serial (`/sys/block/vd*/serial`), never by
//! order: the image's root (read-only ext4, shared by every VM of the image), the scratch disk
//! (ext4, the overlay's upper layer, capped), the home disk (ext4, `disk_gb`), and the config
//! disk (read-only, raw: [`encode`]d [`GuestConfig`]). The config disk holds env values, so on
//! the host it lives in the state dir, 0600, and nothing prints a value: [`GuestConfig`]'s
//! `Debug` shows names only.

use std::fmt;

use serde::{Deserialize, Serialize};

pub const ROOT_SERIAL: &str = "machined-root";
pub const SCRATCH_SERIAL: &str = "machined-scratch";
pub const HOME_SERIAL: &str = "machined-home";
pub const CONFIG_SERIAL: &str = "machined-config";
/// The swap disk (raw, the size of the VM's memory): init writes its swap header at every
/// cold boot. Optional: a VM made before it had none.
pub const SWAP_SERIAL: &str = "machined-swap";

/// Docker's data root, under the machine's home: images and containers live on the disk the
/// machine pays for, and survive cold boots (the scratch disk doesn't).
pub const DOCKER_DATA: &str = ".docker-data";

const MAGIC: &[u8; 8] = b"MCHNCFG1";
const HEADER: usize = MAGIC.len() + 4;
/// The most a config disk holds; init reads no more than this, whatever the header says.
pub const MAX_CONFIG: usize = 1 << 20;
/// Disks are a whole number of sectors.
const SECTOR: usize = 512;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuestConfig {
    pub hostname: String,
    /// Where the home disk is mounted, and the command's working directory.
    pub home: String,
    pub uid: u32,
    pub gid: u32,
    /// The command starts as root to switch users itself: it holds only the capabilities that
    /// takes, and gains none.
    #[serde(default)]
    pub switches_users: bool,
    /// argv, resolved on the host from the spec or the image's entrypoint and cmd.
    pub command: Vec<String>,
    /// The command's whole environment, in order.
    pub env: Vec<(String, String)>,
}

impl fmt::Debug for GuestConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.env.iter().map(|(n, _)| n.as_str()).collect();
        f.debug_struct("GuestConfig")
            .field("hostname", &self.hostname)
            .field("home", &self.home)
            .field("uid", &self.uid)
            .field("gid", &self.gid)
            .field("switches_users", &self.switches_users)
            .field("command", &self.command)
            .field("env", &names)
            .finish()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ConfigError {
    TooLarge,
    NotAConfigDisk,
    Truncated,
    /// The JSON didn't parse; never echoes the bytes (they hold env values).
    Malformed,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ConfigError::TooLarge => "the config is larger than a config disk holds",
            ConfigError::NotAConfigDisk => "not a machined config disk",
            ConfigError::Truncated => "the config disk is truncated",
            ConfigError::Malformed => "the config disk's contents are malformed",
        })
    }
}

impl std::error::Error for ConfigError {}

/// The config disk's bytes: magic, length (u32 LE), JSON, zeros to a whole sector.
pub fn encode(config: &GuestConfig) -> Result<Vec<u8>, ConfigError> {
    let json = serde_json::to_vec(config).map_err(|_| ConfigError::Malformed)?;
    if HEADER + json.len() > MAX_CONFIG {
        return Err(ConfigError::TooLarge);
    }
    let mut disk = Vec::with_capacity((HEADER + json.len()).next_multiple_of(SECTOR));
    disk.extend_from_slice(MAGIC);
    disk.extend_from_slice(&(json.len() as u32).to_le_bytes());
    disk.extend_from_slice(&json);
    disk.resize(disk.len().next_multiple_of(SECTOR), 0);
    Ok(disk)
}

/// Reads a config disk's bytes (at most [`MAX_CONFIG`] of them were read). The length in the
/// header is checked against the bytes present, never used to allocate.
pub fn decode(disk: &[u8]) -> Result<GuestConfig, ConfigError> {
    let header = disk.get(..HEADER).ok_or(ConfigError::NotAConfigDisk)?;
    if &header[..MAGIC.len()] != MAGIC {
        return Err(ConfigError::NotAConfigDisk);
    }
    let len = u32::from_le_bytes(header[MAGIC.len()..].try_into().expect("4 bytes")) as usize;
    if len > MAX_CONFIG - HEADER {
        return Err(ConfigError::TooLarge);
    }
    let json = disk
        .get(HEADER..HEADER + len)
        .ok_or(ConfigError::Truncated)?;
    serde_json::from_slice(json).map_err(|_| ConfigError::Malformed)
}

/// The swap header for a device of `bytes` with `page` sized pages (Linux's
/// `union swap_header`, version 1): one page, the signature in its last ten bytes. `None` when
/// the device can't hold a page past the header.
pub fn swap_header(page: usize, bytes: u64) -> Option<Vec<u8>> {
    if page < 4096 || !page.is_power_of_two() {
        return None;
    }
    let pages = bytes / page as u64;
    if pages < 2 {
        return None;
    }
    let last_page = u32::try_from(pages - 1).unwrap_or(u32::MAX);
    let mut header = vec![0u8; page];
    // bootbits[1024], then version, last_page, nr_badpages.
    header[1024..1028].copy_from_slice(&1u32.to_ne_bytes());
    header[1028..1032].copy_from_slice(&last_page.to_ne_bytes());
    header[page - 10..].copy_from_slice(b"SWAPSPACE2");
    Some(header)
}

/// The vsock port the host listens on for the guest's reports (CID 2, the host).
pub const REPORT_PORT: u32 = 1024;
/// The most one report may be; the host reads no more.
pub const MAX_REPORT: usize = 512;

/// What the guest tells the host about its memory, one JSON line per connection. The guest is
/// hostile, so this is only ever shown to the machine's owner as a warning: never used for
/// placement or billing.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuestReport {
    /// `oom_kill` from `/proc/vmstat`: processes the guest's OOM killer ended since boot.
    pub oom_kills: u64,
    /// Swap in use (`SwapTotal` − `SwapFree`).
    pub swap_bytes: u64,
    /// `MemAvailable`.
    pub available_bytes: u64,
    /// Set once, when the command ended: whether the OOM killer ended it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_oom: Option<bool>,
    /// What the guest's OOM killer last ended, `name (pid N)`, from its kernel log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub killed: Option<String>,
}

/// The process in the kernel's last `Killed process <pid> (<name>)` line, as `name (pid N)`.
pub fn last_killed(log: &str) -> Option<String> {
    log.lines().rev().find_map(|line| {
        let rest = &line[line.find("Killed process ")? + "Killed process ".len()..];
        let (pid, rest) = rest.split_once(' ')?;
        let pid: u32 = pid.parse().ok()?;
        let name = rest.strip_prefix('(')?.split_once(')')?.0;
        Some(format!("{name} (pid {pid})"))
    })
}

impl GuestReport {
    pub fn encode(&self) -> Vec<u8> {
        let mut line = serde_json::to_vec(self).unwrap_or_default();
        line.push(b'\n');
        line
    }

    /// One report from at most [`MAX_REPORT`] bytes the guest sent.
    pub fn decode(bytes: &[u8]) -> Option<GuestReport> {
        let bytes = bytes.get(..bytes.len().min(MAX_REPORT))?;
        let line = bytes.split(|b| *b == b'\n').next()?;
        serde_json::from_slice(line).ok()
    }
}

/// Reads `/proc/vmstat`-style `name value` lines.
pub fn proc_value(text: &str, name: &str) -> Option<u64> {
    text.lines().find_map(|l| {
        let mut it = l.split_whitespace();
        let key = it.next()?.trim_end_matches(':');
        (key == name).then(|| it.next()?.parse().ok()).flatten()
    })
}

/// Proactive reclaim: an idle guest gives back its file cache, so the free page reports (the
/// balloon's) return it to the host. All of the cache, whichever list the kernel has it on: what
/// a build read twice is on the active one, and stays there for as long as nothing else needs the
/// room (roll's builder held 46 GB for days so). Only while the guest has been idle for
/// [`TRIM_IDLE`], a step at a time ([`trim_step`] each [`TRIM_EVERY`]), never under
/// [`trim_keep`], and never anonymous memory (`swappiness=0`): nothing is swapped and nothing is
/// lost, a page read again comes back from its disk.
pub const TRIM_EVERY: std::time::Duration = std::time::Duration::from_secs(30);
pub const TRIM_IDLE: std::time::Duration = std::time::Duration::from_secs(120);
/// Idle: under this share of the guest's CPUs busy since the last look.
pub const TRIM_IDLE_BUSY: f64 = 0.05;

/// The most given back at a time: 256 MiB, or an eighth of the guest's memory if more.
pub fn trim_step(total_bytes: u64) -> u64 {
    (256u64 << 20).max(total_bytes / 8)
}

/// The file cache an idle guest keeps: 64 MiB, or 5 % of its memory if more.
pub fn trim_keep(total_bytes: u64) -> u64 {
    (64u64 << 20).max(total_bytes / 20)
}

/// Bytes of file cache to reclaim now, from `/proc/meminfo`, once the guest has been idle for
/// `idle_for`: half of what's past [`trim_keep`], at most [`trim_step`], and nothing under 4 MiB
/// (not worth a pass).
pub fn trim_bytes(meminfo: &str, idle_for: std::time::Duration) -> Option<u64> {
    if idle_for < TRIM_IDLE {
        return None;
    }
    let kib = |name| proc_value(meminfo, name).map(|v| v * 1024);
    let (cache, total) = (
        kib("Inactive(file)")? + kib("Active(file)")?,
        kib("MemTotal")?,
    );
    let past = cache.saturating_sub(trim_keep(total));
    let step = (past / 2).min(trim_step(total));
    (step >= 4 << 20).then_some(step)
}

/// Bytes free in pieces too small to report: under 2 MiB, the free page reports' smallest block
/// (order 9 of 4 KiB pages), from `/proc/buddyinfo`. The host holds these until they join up.
pub fn free_in_pieces(buddyinfo: &str) -> u64 {
    const REPORTED_ORDER: usize = 9;
    buddyinfo
        .lines()
        .filter_map(|l| l.split_once(" zone "))
        .flat_map(|(_, zone)| {
            let counts = zone.split_whitespace().skip(1).take(REPORTED_ORDER);
            counts
                .enumerate()
                .filter_map(|(order, n)| Some(n.parse::<u64>().ok()? * (4096 << order)))
        })
        .sum()
}

/// Whether an idle guest joins its free pieces up (`vm.compact_memory`), so they're reported and
/// the host gets them back: once more than 64 MiB, or 3 % of its memory if more, is in pieces.
pub fn worth_joining(buddyinfo: &str, total_bytes: u64) -> bool {
    free_in_pieces(buddyinfo) > (64u64 << 20).max(total_bytes / 100 * 3)
}

/// Busy and total CPU time from `/proc/stat`'s first line (ticks).
pub fn cpu_ticks(stat: &str) -> Option<(u64, u64)> {
    let line = stat.lines().find(|l| l.starts_with("cpu "))?;
    let v: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .take(8)
        .filter_map(|f| f.parse().ok())
        .collect();
    if v.len() < 5 {
        return None;
    }
    let total: u64 = v.iter().sum();
    Some((total - v[3] - v[4], total))
}

/// Whether the machine runs Docker: the image has `dockerd`.
pub const DOCKERD: &[&str] = &[
    "/usr/bin/dockerd",
    "/usr/local/bin/dockerd",
    "/usr/sbin/dockerd",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_swap_header_is_one_page_with_the_signature_at_its_end() {
        let h = swap_header(4096, 4 << 30).unwrap();
        assert_eq!(h.len(), 4096);
        assert_eq!(&h[4086..], b"SWAPSPACE2");
        assert_eq!(u32::from_ne_bytes(h[1024..1028].try_into().unwrap()), 1);
        assert_eq!(
            u32::from_ne_bytes(h[1028..1032].try_into().unwrap()),
            ((4u64 << 30) / 4096 - 1) as u32
        );
        assert_eq!(swap_header(4096, 4096), None, "no room past the header");
        assert_eq!(swap_header(1000, 1 << 20), None);
    }

    #[test]
    fn guest_reports_are_bounded_lines() {
        let r = GuestReport {
            oom_kills: 2,
            swap_bytes: 1 << 20,
            available_bytes: 3 << 20,
            exit_oom: Some(true),
            killed: Some("python3 (pid 812)".into()),
        };
        assert_eq!(GuestReport::decode(&r.encode()), Some(r.clone()));
        let mut long = vec![b' '; MAX_REPORT];
        long.extend(r.encode());
        assert_eq!(GuestReport::decode(&long), None, "past the bound");
        assert_eq!(GuestReport::decode(b"{\"oom_kills\": -1}"), None);
        assert_eq!(GuestReport::decode(b"garbage"), None);
        assert_eq!(proc_value("nr_free 1\noom_kill 3\n", "oom_kill"), Some(3));
        let kmsg = "6,1,2,-;Out of memory: Killed process 77 (node) total-vm:1kB\n\
                    3,4,5,-;Out of memory: Killed process 812 (python3) total-vm:9kB, anon-rss:8kB\n\
                    6,6,7,-;oom_reaper: reaped process 812 (python3)\n";
        assert_eq!(last_killed(kmsg), Some("python3 (pid 812)".into()));
        assert_eq!(last_killed("nothing here"), None);
        assert_eq!(
            proc_value("MemAvailable:  2048 kB\n", "MemAvailable"),
            Some(2048)
        );
    }

    fn config() -> GuestConfig {
        GuestConfig {
            hostname: "m_1".into(),
            home: "/home/roll".into(),
            uid: 1000,
            gid: 1000,
            switches_users: false,
            command: vec!["/bin/sh".into(), "-c".into(), "sleep 1".into()],
            env: vec![
                ("HOME".into(), "/home/roll".into()),
                ("TOKEN".into(), "s3cr3t".into()),
            ],
        }
    }

    #[test]
    fn a_config_disk_round_trips_in_whole_sectors() {
        let disk = encode(&config()).unwrap();
        assert_eq!(disk.len() % 512, 0);
        assert_eq!(decode(&disk).unwrap(), config());
    }

    #[test]
    fn hostile_config_disks_are_refused() {
        let disk = encode(&config()).unwrap();
        assert_eq!(decode(&disk[..10]), Err(ConfigError::NotAConfigDisk));
        assert_eq!(
            decode(b"NOTMAGIC\0\0\0\0{}"),
            Err(ConfigError::NotAConfigDisk)
        );
        // A length past the bytes present, or past what a disk holds: refused, not allocated.
        let mut lying = disk.clone();
        lying[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decode(&lying), Err(ConfigError::TooLarge));
        lying[8..12].copy_from_slice(&((disk.len() as u32) + 1).to_le_bytes());
        assert_eq!(decode(&lying), Err(ConfigError::Truncated));
        let mut bad = disk;
        bad[12] = b'!';
        assert_eq!(decode(&bad), Err(ConfigError::Malformed));
    }

    #[test]
    fn debug_shows_env_names_only() {
        let printed = format!("{:?}", config());
        assert!(printed.contains("TOKEN"));
        assert!(!printed.contains("s3cr3t"), "{printed}");
    }

    #[test]
    fn an_idle_guest_gives_back_a_step_of_its_cache_and_keeps_a_floor() {
        use std::time::Duration;
        // Nearly all of it on the active list, as after a build.
        let meminfo = |total_mib: u64, cache_mib: u64| {
            format!(
                "MemTotal: {} kB\nMemFree: 1024 kB\nActive(file): {} kB\nInactive(file): 1024 kB\n",
                total_mib * 1024,
                (cache_mib - 1) * 1024
            )
        };
        let idle = Duration::from_secs(180);
        assert_eq!(
            trim_bytes(&meminfo(4096, 2048), Duration::from_secs(60)),
            None,
            "busy lately"
        );
        // 4 GiB: keeps 204.8 MiB, gives back half of the rest per step, at most 512 MiB.
        assert_eq!(trim_bytes(&meminfo(4096, 2048), idle), Some(512 << 20));
        let keep = trim_keep(4096 << 20);
        assert_eq!(
            trim_bytes(&meminfo(4096, 600), idle),
            Some(((600u64 << 20) - keep) / 2)
        );
        assert_eq!(
            trim_bytes(&meminfo(4096, 210), idle),
            None,
            "under the floor and a step"
        );
        assert_eq!(
            trim_bytes(&meminfo(512, 40), idle),
            None,
            "64 MiB kept on a small VM"
        );
    }

    #[test]
    fn an_idle_guest_joins_free_memory_left_in_small_pieces() {
        // Orders 0 to 10 per zone: 1 MiB blocks (order 8) are pieces, 2 and 4 MiB ones aren't.
        let info = "Node 0, zone      DMA      1      0      0      0      0      0      0      0      1      1      3\n\
                    Node 0, zone    DMA32    256      0      0      0      0      0      0      0    100     50    400\n";
        assert_eq!(free_in_pieces(info), (102u64 << 20) + 4096);
        assert!(worth_joining(info, 2 << 30));
        assert!(!worth_joining(info, 48 << 30), "3 % of a big VM");
        assert!(!worth_joining("", 2 << 30));
    }

    #[test]
    fn cpu_ticks_count_idle_and_iowait_as_not_busy() {
        assert_eq!(cpu_ticks("cpu  10 0 5 80 5 0 0 0 0 0\n"), Some((15, 100)));
        assert_eq!(cpu_ticks("intr 1\n"), None);
    }
}

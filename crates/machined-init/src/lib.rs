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

/// Whether the machine runs Docker: the image has `dockerd`.
pub const DOCKERD: &[&str] = &[
    "/usr/bin/dockerd",
    "/usr/local/bin/dockerd",
    "/usr/sbin/dockerd",
];

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> GuestConfig {
        GuestConfig {
            hostname: "m_1".into(),
            home: "/home/roll".into(),
            uid: 1000,
            gid: 1000,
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
}

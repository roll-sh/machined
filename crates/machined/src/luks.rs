//! The data disks: LUKS2 under the ZFS pool, opened with the host's disk key from the control
//! plane (`POST /v1/hosts/disk-key` with the host token) before machined starts. The key is
//! kept in memory only, zeroed on drop, and handed to `cryptsetup` on its stdin: it's never on
//! a disk, in an argument, a log or an error. A revoked host gets `401` and its disks stay
//! closed.

use std::time::Duration;

use anyhow::bail;
use base64::Engine;
use machined_proto::EnrollResponse;
use tracing::warn;
use zeroize::Zeroizing;

use crate::config::{Config, backoff};
use crate::enroll::base_url;

/// Where a host fetches its disk key.
pub const DISK_KEY_PATH: &str = "/v1/hosts/disk-key";
/// The answer is `{"key": "<base64 of 32 bytes>"}`.
const MAX_ANSWER: usize = 4 << 10;
const KEY_BYTES: usize = 32;

/// The disks' key: 32 random bytes, zeroed on drop. No `Debug`.
pub struct DiskKey(Zeroizing<Vec<u8>>);

impl DiskKey {
    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
}

/// The control plane refused the host's token: it's revoked (or unknown). Nothing is retried
/// and no disk is touched.
#[derive(Debug, thiserror::Error)]
#[error(
    "the control plane refused this host's token ({0}): it's revoked or unknown, so its disks stay closed"
)]
pub struct Refused(pub reqwest::StatusCode);

/// The disk key, retrying network errors and `5xx` with backoff for as long as it takes (a
/// host booting before its network or the control plane is up). [`Refused`] on `401`/`403`.
pub async fn fetch_key(config: &Config, host: &EnrollResponse) -> anyhow::Result<DiskKey> {
    let url = base_url(&config.control_plane)?.join(DISK_KEY_PATH)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut attempt = 0;
    loop {
        match ask(&client, &url, &host.host_token).await {
            Ok(key) => return Ok(key),
            Err(Attempt::Fatal(e)) => return Err(e),
            Err(Attempt::Retry(e)) => {
                let wait = backoff(config.backoff_base, config.backoff_cap, attempt);
                warn!(error = %e, retry_in = ?wait, "fetching the disk key");
                tokio::time::sleep(wait).await;
                attempt = attempt.saturating_add(1);
            }
        }
    }
}

enum Attempt {
    Retry(anyhow::Error),
    Fatal(anyhow::Error),
}

async fn ask(
    client: &reqwest::Client,
    url: &reqwest::Url,
    token: &str,
) -> Result<DiskKey, Attempt> {
    let mut response = client
        .post(url.clone())
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| Attempt::Retry(e.without_url().into()))?;
    let status = response.status();
    let mut body = Zeroizing::new(Vec::new());
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| Attempt::Retry(e.without_url().into()))?
    {
        if body.len() + chunk.len() > MAX_ANSWER {
            return Err(Attempt::Retry(anyhow::anyhow!(
                "the disk key answer is too large"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    if status.is_server_error() {
        return Err(Attempt::Retry(anyhow::anyhow!(
            "the control plane answered {status}"
        )));
    }
    if matches!(
        status,
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
    ) {
        return Err(Attempt::Fatal(Refused(status).into()));
    }
    if !status.is_success() {
        return Err(Attempt::Fatal(anyhow::anyhow!(
            "the control plane answered {status} for the disk key"
        )));
    }
    #[derive(serde::Deserialize)]
    struct Answer {
        key: String,
    }
    // Errors never quote the body: it holds the key.
    let answer: Answer = serde_json::from_slice(&body)
        .map_err(|_| Attempt::Fatal(anyhow::anyhow!("an unreadable disk key answer")))?;
    let encoded = Zeroizing::new(answer.key);
    let key = base64::engine::general_purpose::STANDARD
        .decode(encoded.as_bytes())
        .map(Zeroizing::new)
        .map_err(|_| Attempt::Fatal(anyhow::anyhow!("the disk key isn't base64")))?;
    if key.len() != KEY_BYTES {
        return Err(Attempt::Fatal(anyhow::anyhow!(
            "the disk key is {} bytes, not {KEY_BYTES}",
            key.len()
        )));
    }
    Ok(DiskKey(key))
}

/// Opens each device as `/dev/mapper/machined-<LUKS UUID>` and answers the mapped paths. With
/// `format`, a device that isn't LUKS yet (and holds no signature) is formatted first, and any
/// failure is an error. Without it (at boot), a device that's missing or won't open is skipped
/// with a warning, so a mirror with a dead disk still comes up degraded; none opening is an
/// error.
#[cfg(target_os = "linux")]
pub async fn open(
    devices: &[std::path::PathBuf],
    key: &DiskKey,
    format: bool,
) -> anyhow::Result<Vec<std::path::PathBuf>> {
    let mut mapped = vec![];
    for device in devices {
        match open_one(device, key, format).await {
            Ok(path) => mapped.push(path),
            Err(e) if !format => {
                warn!(device = %device.display(), error = %e, "a data disk didn't open")
            }
            Err(e) => return Err(e.context(format!("{}", device.display()))),
        }
    }
    if mapped.is_empty() {
        bail!("no data disk opened");
    }
    Ok(mapped)
}

#[cfg(target_os = "linux")]
async fn open_one(
    device: &std::path::Path,
    key: &DiskKey,
    format: bool,
) -> anyhow::Result<std::path::PathBuf> {
    use anyhow::Context;
    use tokio::process::Command;

    let dev = device.to_string_lossy().into_owned();
    if !device.exists() {
        bail!("no such device");
    }
    let luks = Command::new("cryptsetup")
        .args(["isLuks", &dev])
        .status()
        .await
        .context("running cryptsetup")?
        .success();
    if !luks {
        if !format {
            bail!("isn't LUKS (the installer formats it)");
        }
        // blkid exits 2 when it finds nothing: never format over a filesystem or a header. On a
        // partition, -p alone also reports its partition-table entry (and exits 0) whatever it
        // holds, so --no-part-details: only what's written inside it counts.
        let found = Command::new("blkid")
            .args(["-p", "--no-part-details", &dev])
            .output()
            .await?;
        if found.status.code() != Some(2) {
            bail!("holds a filesystem or a signature; wipe it first (install.sh --zfs-wipe)");
        }
        // The key is 32 random bytes, so stretching it (argon2id's memory and seconds at every
        // boot) buys nothing: pbkdf2 at its minimum.
        cryptsetup(
            &[
                "luksFormat",
                "--batch-mode",
                "--type",
                "luks2",
                "--cipher",
                "aes-xts-plain64",
                "--key-size",
                "512",
                "--sector-size",
                "4096",
                "--pbkdf",
                "pbkdf2",
                "--pbkdf-force-iterations",
                "1000",
                "--key-file",
                "-",
                &dev,
            ],
            Some(key),
        )
        .await?;
    }
    let uuid = Command::new("cryptsetup")
        .args(["luksUUID", &dev])
        .output()
        .await?;
    let uuid = String::from_utf8_lossy(&uuid.stdout).trim().to_string();
    if uuid.is_empty() || !uuid.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') {
        bail!("no LUKS UUID");
    }
    let name = format!("machined-{uuid}");
    let mapped = std::path::Path::new("/dev/mapper").join(&name);
    if !mapped.exists() {
        // Discards pass through so ZFS's TRIM reaches the NVMe (which blocks are in use shows;
        // their contents don't). No dm-crypt workqueues: NVMe is faster without them.
        cryptsetup(
            &[
                "open",
                "--type",
                "luks2",
                "--key-file",
                "-",
                "--allow-discards",
                "--perf-no_read_workqueue",
                "--perf-no_write_workqueue",
                &dev,
                &name,
            ],
            Some(key),
        )
        .await?;
    }
    Ok(mapped)
}

/// Runs cryptsetup with the key on its stdin (nothing else is ever there).
#[cfg(target_os = "linux")]
async fn cryptsetup(args: &[&str], key: Option<&DiskKey>) -> anyhow::Result<()> {
    use anyhow::Context;
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;

    let mut child = tokio::process::Command::new("cryptsetup")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .context("running cryptsetup")?;
    let mut stdin = child.stdin.take().context("cryptsetup's stdin")?;
    if let Some(key) = key {
        stdin.write_all(key.bytes()).await?;
    }
    drop(stdin);
    let out = child.wait_with_output().await?;
    if !out.status.success() {
        bail!(
            "cryptsetup {}: {}",
            args[0],
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub async fn open(
    _: &[std::path::PathBuf],
    _: &DiskKey,
    _: bool,
) -> anyhow::Result<Vec<std::path::PathBuf>> {
    bail!("LUKS data disks are Linux only")
}

//! First run: trade the one-use enrollment token for a host id and token, stored 0600.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use machined_proto::{ENROLL_PATH, EnrollRequest, EnrollResponse, HostFacts};
use tracing::{info, warn};

use crate::config::{Config, backoff};
use crate::files;

const MAX_RESPONSE: usize = 64 << 10;

/// Where the enrollment is kept unless `Config::host_file` says otherwise.
pub fn host_file(state_dir: &Path) -> PathBuf {
    state_dir.join("host.json")
}

/// The control plane's URL, refusing plain HTTP anywhere but loopback.
pub fn base_url(control_plane: &str) -> anyhow::Result<reqwest::Url> {
    let url = reqwest::Url::parse(control_plane).context("the control plane URL")?;
    let host = url.host_str().unwrap_or_default();
    let loopback = host == "localhost"
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    match url.scheme() {
        "https" => Ok(url),
        "http" if loopback => Ok(url),
        _ => bail!("the control plane must be https (plain http only on loopback)"),
    }
}

/// The stored enrollment, or a new one.
pub async fn ensure(config: &Config, facts: HostFacts) -> anyhow::Result<EnrollResponse> {
    let path = &config.host_file;
    if path.exists() {
        let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
        return serde_json::from_slice(&bytes).context("the stored enrollment");
    }
    let token_file = config
        .enroll_token_file
        .as_ref()
        .context("not enrolled yet, and no --enroll-token-file")?;
    let enroll_token = std::fs::read_to_string(token_file)
        .with_context(|| format!("reading {}", token_file.display()))?
        .trim()
        .to_string();
    let url = base_url(&config.control_plane)?.join(ENROLL_PATH)?;
    let request = EnrollRequest {
        enroll_token,
        facts,
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut attempt = 0;
    let response = loop {
        match post(&client, &url, &request).await {
            Ok(r) => break r,
            Err(Attempt::Fatal(e)) => return Err(e),
            Err(Attempt::Retry(e)) => {
                let wait = backoff(config.backoff_base, config.backoff_cap, attempt);
                warn!(error = %e, retry_in = ?wait, "enrolling");
                tokio::time::sleep(wait).await;
                attempt += 1;
            }
        }
    };
    files::write_private(path, &serde_json::to_vec(&response)?)
        .with_context(|| format!("storing {}", path.display()))?;
    std::fs::remove_file(token_file)
        .with_context(|| format!("removing {}", token_file.display()))?;
    info!(host_id = %response.host_id, "enrolled with the control plane");
    Ok(response)
}

enum Attempt {
    Retry(anyhow::Error),
    Fatal(anyhow::Error),
}

async fn post(
    client: &reqwest::Client,
    url: &reqwest::Url,
    request: &EnrollRequest,
) -> Result<EnrollResponse, Attempt> {
    let mut response = client
        .post(url.clone())
        .json(request)
        .send()
        .await
        .map_err(|e| Attempt::Retry(e.without_url().into()))?;
    let status = response.status();
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| Attempt::Retry(e.without_url().into()))?
    {
        if body.len() + chunk.len() > MAX_RESPONSE {
            return Err(Attempt::Retry(anyhow::anyhow!(
                "enrollment response too large"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    if status.is_server_error() {
        return Err(Attempt::Retry(anyhow::anyhow!(
            "the control plane answered {status}"
        )));
    }
    if !status.is_success() {
        return Err(Attempt::Fatal(anyhow::anyhow!(
            "the control plane refused enrollment: {status}"
        )));
    }
    serde_json::from_slice(&body)
        .map_err(|e| Attempt::Fatal(anyhow::anyhow!("an unreadable enrollment response: {e}")))
}

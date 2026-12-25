//! Cloud Hypervisor's HTTP API, on its UNIX socket (`--api-socket`): one request per
//! connection, responses bounded.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

const MAX_HEAD: usize = 16 << 10;
const MAX_BODY: usize = 1 << 20;

pub struct Api {
    socket: PathBuf,
}

/// `vm.info`'s `state`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
pub enum VmState {
    Created,
    Running,
    Shutdown,
    Paused,
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct Info {
    state: VmState,
}

/// The id `vm.info` gives the disk with `serial`.
fn disk_of(body: &[u8], serial: &str) -> Result<String, String> {
    let info: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| format!("vm.info: {e}"))?;
    info["config"]["disks"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|d| d["serial"] == serial)
        .and_then(|d| d["id"].as_str())
        .map(str::to_string)
        .ok_or_else(|| format!("the VM has no {serial} disk"))
}

/// `config.memory`'s `size` and `hotplug_size` from a `vm.info` body (no hotplug: 0).
pub fn memory_of(body: &[u8]) -> Result<(u64, u64), String> {
    let info: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| format!("vm.info: {e}"))?;
    let memory = &info["config"]["memory"];
    let size = memory["size"]
        .as_u64()
        .ok_or("vm.info has no config.memory.size")?;
    Ok((size, memory["hotplug_size"].as_u64().unwrap_or(0)))
}

impl Api {
    pub fn new(socket: &Path) -> Api {
        Api {
            socket: socket.to_path_buf(),
        }
    }

    pub async fn state(&self, timeout: Duration) -> Result<VmState, String> {
        let body = self.request("GET", "vm.info", None, timeout).await?;
        let info: Info = serde_json::from_slice(&body).map_err(|e| format!("vm.info: {e}"))?;
        Ok(info.state)
    }

    /// The VM's boot memory and how much more it can be given live (`vm.info`'s
    /// `config.memory`: `size` and `hotplug_size`, bytes).
    pub async fn memory(&self, timeout: Duration) -> Result<(u64, u64), String> {
        let body = self.request("GET", "vm.info", None, timeout).await?;
        memory_of(&body)
    }

    /// What the VMM calls the disk with `serial`.
    pub async fn disk(&self, serial: &str, timeout: Duration) -> Result<String, String> {
        let body = self.request("GET", "vm.info", None, timeout).await?;
        disk_of(&body, serial)
    }

    /// `GET /api/v1/<action>`.
    pub async fn get(&self, action: &str, timeout: Duration) -> Result<Vec<u8>, String> {
        self.request("GET", action, None, timeout).await
    }

    /// `PUT /api/v1/<action>` with an optional JSON body.
    pub async fn put(
        &self,
        action: &str,
        body: Option<&serde_json::Value>,
        timeout: Duration,
    ) -> Result<Vec<u8>, String> {
        self.request("PUT", action, body, timeout).await
    }

    async fn request(
        &self,
        method: &str,
        action: &str,
        body: Option<&serde_json::Value>,
        timeout: Duration,
    ) -> Result<Vec<u8>, String> {
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let call = async {
            let mut stream = UnixStream::connect(&self.socket)
                .await
                .map_err(|e| format!("the VMM's API socket: {e}"))?;
            let request = format!(
                "{method} /api/v1/{action} HTTP/1.1\r\nHost: localhost\r\nAccept: */*\r\n\
                 Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream
                .write_all(request.as_bytes())
                .await
                .map_err(|e| e.to_string())?;
            read_response(&mut stream).await
        };
        let (status, body) = tokio::time::timeout(timeout, call)
            .await
            .map_err(|_| format!("{action} timed out"))??;
        if !(200..300).contains(&status) {
            let text = String::from_utf8_lossy(&body);
            return Err(format!("{action}: HTTP {status}: {}", text.trim()));
        }
        Ok(body)
    }
}

/// Status and body. The head and body are bounded whatever the headers claim.
async fn read_response(stream: &mut UnixStream) -> Result<(u16, Vec<u8>), String> {
    let mut buf = Vec::with_capacity(1024);
    let head_end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > MAX_HEAD {
            return Err("the VMM's response head is too large".into());
        }
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("the VMM closed the connection".into());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or("a malformed response from the VMM")?;
    let length = head.lines().find_map(|l| {
        let (name, value) = l.split_once(':')?;
        name.eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse::<usize>().ok())
            .flatten()
    });
    let mut body = buf[head_end..].to_vec();
    if status == 204 || length == Some(0) {
        return Ok((status, Vec::new()));
    }
    let want = length.unwrap_or(MAX_BODY).min(MAX_BODY);
    while body.len() < want {
        let mut chunk = [0u8; 8192];
        let n = stream.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n.min(want - body.len())]);
    }
    if length.is_some_and(|l| body.len() < l.min(MAX_BODY)) {
        return Err("the VMM's response was cut short".into());
    }
    body.truncate(want);
    Ok((status, body))
}

#[cfg(test)]
mod tests {
    use tokio::net::UnixListener;

    use super::*;

    /// A one-shot server answering each connection with `responses` in turn; returns what it
    /// was asked.
    fn serve(dir: &Path, responses: Vec<&'static str>) -> tokio::task::JoinHandle<Vec<String>> {
        let listener = UnixListener::bind(dir.join("api.sock")).unwrap();
        tokio::spawn(async move {
            let mut asked = Vec::new();
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap();
                asked.push(String::from_utf8_lossy(&buf[..n]).into_owned());
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            asked
        })
    }

    #[tokio::test]
    async fn requests_and_responses() {
        let dir = tempfile::tempdir().unwrap();
        let server = serve(
            dir.path(),
            vec![
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 36\r\n\r\n{\"state\":\"Paused\",\"memory_actual\":1}",
                "HTTP/1.1 204 No Content\r\n\r\n",
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 21\r\n\r\nError snapshotting VM",
            ],
        );
        let api = Api::new(&dir.path().join("api.sock"));
        let t = Duration::from_secs(5);
        assert_eq!(api.state(t).await.unwrap(), VmState::Paused);
        let body = serde_json::json!({ "destination_url": "file:///srv/x" });
        assert!(
            api.put("vm.snapshot", Some(&body), t)
                .await
                .unwrap()
                .is_empty()
        );
        let e = api.put("vm.resume", None, t).await.unwrap_err();
        assert_eq!(
            memory_of(br#"{"config":{"memory":{"size":268435456,"hotplug_size":805306368,"hotplug_method":"VirtioMem"}},"state":"Running"}"#),
            Ok((256 << 20, 768 << 20))
        );
        assert_eq!(
            memory_of(br#"{"config":{"memory":{"size":1}}}"#),
            Ok((1, 0))
        );
        assert!(
            e.contains("HTTP 500") && e.contains("Error snapshotting VM"),
            "{e}"
        );
        let asked = server.await.unwrap();
        assert!(asked[0].starts_with("GET /api/v1/vm.info HTTP/1.1\r\n"));
        assert!(asked[1].starts_with("PUT /api/v1/vm.snapshot HTTP/1.1\r\n"));
        assert!(asked[1].ends_with("\r\n\r\n{\"destination_url\":\"file:///srv/x\"}"));
        assert!(asked[1].contains("Content-Length: 35\r\n"));
    }

    #[tokio::test]
    async fn a_lying_or_missing_vmm_is_an_error_not_a_hang_or_an_allocation() {
        let dir = tempfile::tempdir().unwrap();
        let api = Api::new(&dir.path().join("api.sock"));
        let t = Duration::from_secs(5);
        assert!(api.state(t).await.unwrap_err().contains("API socket"));
        let _server = serve(
            dir.path(),
            vec!["HTTP/1.1 200 OK\r\nContent-Length: 999999999999\r\n\r\n{\"state\":\"Running\"}"],
        );
        // The claimed length is far past what was sent: cut short, refused.
        let e = api.state(t).await.unwrap_err();
        assert!(e.contains("cut short"), "{e}");
    }
}

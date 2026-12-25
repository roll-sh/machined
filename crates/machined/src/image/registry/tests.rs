//! Pulls against a registry on localhost.

use std::collections::HashMap;
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::extract::{Path as UrlPath, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use sha2::{Digest, Sha256};

use super::*;

#[derive(Default)]
struct Served {
    /// By digest: manifests and blobs.
    content: Mutex<HashMap<String, Vec<u8>>>,
    /// What the registry sends instead, for a digest.
    lies: Mutex<HashMap<String, Vec<u8>>>,
    gets: Mutex<HashMap<String, usize>>,
    in_flight: AtomicUsize,
    most_in_flight: AtomicUsize,
}

fn digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

impl Served {
    fn add(&self, bytes: Vec<u8>) -> (String, u64) {
        let d = digest(&bytes);
        let size = bytes.len() as u64;
        self.content.lock().unwrap().insert(d.clone(), bytes);
        (d, size)
    }

    fn gets(&self, digest: &str) -> usize {
        self.gets.lock().unwrap().get(digest).copied().unwrap_or(0)
    }

    /// An image of these layers (gzip or not); answers its manifest's digest.
    fn image(&self, layers: &[(&Vec<u8>, bool)]) -> String {
        let (config, config_size) = self.add(br#"{"config":{"Cmd":["/bin/app"]}}"#.to_vec());
        let layers: Vec<serde_json::Value> = layers
            .iter()
            .map(|(bytes, gzip)| {
                let (d, size) = self.add((*bytes).clone());
                let media = if *gzip {
                    "application/vnd.oci.image.layer.v1.tar+gzip"
                } else {
                    "application/vnd.oci.image.layer.v1.tar"
                };
                serde_json::json!({"mediaType": media, "digest": d, "size": size})
            })
            .collect();
        let manifest = serde_json::json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "config": {"mediaType": "application/vnd.oci.image.config.v1+json",
                "digest": config, "size": config_size},
            "layers": layers,
        });
        self.add(serde_json::to_vec(&manifest).unwrap()).0
    }
}

async fn serve(
    State(served): State<Arc<Served>>,
    UrlPath(rest): UrlPath<String>,
) -> axum::response::Response {
    let Some((_, digest)) = rest.rsplit_once('/') else {
        return StatusCode::NOT_FOUND.into_response();
    };
    *served
        .gets
        .lock()
        .unwrap()
        .entry(digest.to_string())
        .or_default() += 1;
    let now = served.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    served.most_in_flight.fetch_max(now, Ordering::SeqCst);
    // Long enough that downloads overlap if they're allowed to.
    tokio::time::sleep(Duration::from_millis(60)).await;
    served.in_flight.fetch_sub(1, Ordering::SeqCst);
    let lie = served.lies.lock().unwrap().get(digest).cloned();
    match lie.or_else(|| served.content.lock().unwrap().get(digest).cloned()) {
        Some(bytes) => bytes.into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn registry() -> (Arc<Served>, String) {
    let served = Arc::new(Served::default());
    let app = axum::Router::new()
        .route("/v2/{*rest}", axum::routing::get(serve))
        .with_state(served.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(listener, app).await });
    (served, host)
}

/// A tar of these files.
fn layer(files: &[(&str, &str)]) -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    for (path, body) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(body.len() as u64);
        header.set_mode(0o644);
        header.set_uid(0);
        header.set_gid(0);
        header.set_entry_type(tar::EntryType::Regular);
        header.set_cksum();
        tar.append_data(&mut header, path, body.as_bytes()).unwrap();
    }
    tar.into_inner().unwrap()
}

fn gzip(bytes: Vec<u8>) -> Vec<u8> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gz.write_all(&bytes).unwrap();
    gz.finish().unwrap()
}

fn kept_blobs(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join("blobs"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

fn cache() -> (tempfile::TempDir, Registry) {
    crate::install_crypto();
    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::new(dir.path().to_path_buf())
        .unwrap()
        .plain_http();
    (dir, registry)
}

fn hex_of(digest: &str) -> String {
    digest.trim_start_matches("sha256:").to_string()
}

fn age(dir: &Path, digest: &str) {
    let used = std::fs::File::options()
        .write(true)
        .open(dir.join(hex_of(digest)).join("used"))
        .unwrap();
    used.set_modified(SystemTime::now() - Duration::from_secs(3600))
        .unwrap();
}

#[tokio::test]
async fn a_pull_downloads_layers_at_once_and_the_next_version_only_what_changed() {
    let (served, host) = registry().await;
    let base = gzip(layer(&[("etc/os", "base"), ("app/version", "1")]));
    let libs = gzip(layer(&[("lib/a.so", "a")]));
    let v1 = gzip(layer(&[("app/version", "v1"), ("app/main", "one")]));
    let v2 = layer(&[("app/version", "v2"), ("app/main", "two")]);
    let tail = gzip(layer(&[("app/extra", "x")]));
    let first = served.image(&[(&base, true), (&libs, true), (&v1, true), (&tail, true)]);
    let second = served.image(&[(&base, true), (&libs, true), (&v2, false), (&tail, true)]);
    let (dir, registry) = cache();

    let pulled = registry
        .pull(&format!("{host}/team/app@{first}"))
        .await
        .unwrap();
    // Unpacked in the manifest's order: the later layer's file wins.
    assert_eq!(
        std::fs::read_to_string(pulled.rootfs.join("app/version")).unwrap(),
        "v1"
    );
    assert_eq!(
        std::fs::read_to_string(pulled.rootfs.join("etc/os")).unwrap(),
        "base"
    );
    assert_eq!(pulled.config.cmd, Some(vec!["/bin/app".to_string()]));
    let most = served.most_in_flight.load(Ordering::SeqCst);
    assert!(
        (2..=IN_FLIGHT).contains(&most),
        "{most} downloads ran at once"
    );
    for l in [&base, &libs, &v1, &tail] {
        assert_eq!(served.gets(&digest(l)), 1);
    }

    let pulled = registry
        .pull(&format!("{host}/team/app@{second}"))
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(pulled.rootfs.join("app/main")).unwrap(),
        "two"
    );
    assert_eq!(
        std::fs::read_to_string(pulled.rootfs.join("app/extra")).unwrap(),
        "x"
    );
    // Only the changed layer came over the network again.
    for l in [&base, &libs, &tail] {
        assert_eq!(served.gets(&digest(l)), 1);
    }
    assert_eq!(served.gets(&digest(&v2)), 1);
    // Every layer is kept once, shared by both versions.
    assert_eq!(kept_blobs(dir.path()).len(), 5);

    // An image here is never fetched again.
    registry
        .pull(&format!("{host}/team/app@{first}"))
        .await
        .unwrap();
    assert_eq!(served.gets(&first), 1);
    assert!(registry.has(&format!("{host}/team/app@{second}")));
    assert_eq!(registry.ready().len(), 2);
}

#[tokio::test]
async fn a_layer_that_doesnt_match_its_digest_fails_the_pull_and_is_never_kept() {
    let (served, host) = registry().await;
    let good = gzip(layer(&[("a", "a")]));
    let bad = gzip(layer(&[("b", "b")]));
    let image = served.image(&[(&good, true), (&bad, true)]);
    // Same length, other bytes.
    let mut lie = bad.clone();
    *lie.last_mut().unwrap() ^= 0xff;
    served.lies.lock().unwrap().insert(digest(&bad), lie);
    let (dir, registry) = cache();
    let reference = format!("{host}/team/app@{image}");

    let err = registry.pull(&reference).await.err().unwrap();
    assert_eq!(err.code, ErrorCode::Image);
    assert!(!registry.has(&reference));
    assert!(!kept_blobs(dir.path()).contains(&hex_of(&digest(&bad))));
    let staging = std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".tmp")
        })
        .count();
    assert_eq!(staging, 0);

    served.lies.lock().unwrap().clear();
    registry.pull(&reference).await.unwrap();
    assert!(registry.has(&reference));
}

#[tokio::test]
async fn a_kept_layer_that_rotted_is_dropped_and_downloaded_again() {
    let (served, host) = registry().await;
    let shared = gzip(layer(&[("shared", "s")]));
    let one = served.image(&[(&shared, true), (&gzip(layer(&[("one", "1")])), true)]);
    let two = served.image(&[(&shared, true), (&gzip(layer(&[("two", "2")])), true)]);
    let (dir, registry) = cache();
    registry
        .pull(&format!("{host}/team/app@{one}"))
        .await
        .unwrap();

    let kept = dir.path().join("blobs").join(hex_of(&digest(&shared)));
    let mut rotted = std::fs::read(&kept).unwrap();
    *rotted.last_mut().unwrap() ^= 0xff;
    std::fs::write(&kept, rotted).unwrap();
    let reference = format!("{host}/team/app@{two}");
    assert!(registry.pull(&reference).await.is_err());
    assert!(!kept.exists());
    registry.pull(&reference).await.unwrap();
    assert_eq!(served.gets(&digest(&shared)), 2);
}

#[tokio::test]
async fn eviction_goes_least_recently_used_and_keeps_what_machines_need() {
    let (served, host) = registry().await;
    let base = gzip(layer(&[("base", "b")]));
    let only_old = gzip(layer(&[("old", "o")]));
    let only_kept = gzip(layer(&[("kept", "k")]));
    let only_recent = gzip(layer(&[("recent", "r")]));
    let old = served.image(&[(&base, true), (&only_old, true)]);
    let kept = served.image(&[(&base, true), (&only_kept, true)]);
    let recent = served.image(&[(&base, true), (&only_recent, true)]);
    let (dir, registry) = cache();
    for image in [&old, &kept, &recent] {
        registry
            .pull(&format!("{host}/team/app@{image}"))
            .await
            .unwrap();
    }
    age(dir.path(), &old);
    age(dir.path(), &kept);

    // One cold image may stay while the disk has room: the most recently used.
    let keep = || HashSet::from([kept.clone()]);
    assert_eq!(registry.evict(keep, 1, false).await, 0);
    // Pressed, every cold one goes but those machines need and those just used.
    assert_eq!(registry.evict(keep, 1, true).await, 1);
    assert!(!registry.has(&format!("{host}/team/app@{old}")));
    assert!(registry.has(&format!("{host}/team/app@{kept}")));
    assert!(registry.has(&format!("{host}/team/app@{recent}")));
    let blobs = kept_blobs(dir.path());
    assert!(!blobs.contains(&hex_of(&digest(&only_old))));
    for l in [&base, &only_kept, &only_recent] {
        assert!(blobs.contains(&hex_of(&digest(l))));
    }
    assert_eq!(registry.ready().len(), 2);
}

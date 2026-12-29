//! machined replacing itself with another build ([`machined_proto::ServerMessage::Update`]):
//! there's no SSH on hosts, so a new machined comes down the link.
//!
//! The installer bundle (`deploy/bundle.sh`) is downloaded to the state dir, bounded by
//! [`MAX_BUNDLE`] and hashed as it comes; nothing else is touched until its SHA-256 is the one
//! the control plane named. Then `machined`, `machined-init` and the guest kernel (when the
//! bundle has one) are unpacked next to the files they replace (so the swap is a `rename` on one filesystem), the new `machined --version` must
//! run and name the build asked for, and only then is each old file kept as `<name>.prev` and
//! the new one renamed over it. Any failure before the swap leaves every file as it was.
//!
//! The URL is presigned: a credential, never logged (`Secret`), and never in an error.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use machined_proto::{Secret, same_version};
use sha2::{Digest, Sha256};

/// The largest bundle downloaded (a release build of machined and machined-init, packed, is
/// tens of MiB).
pub const MAX_BUNDLE: u64 = 512 << 20;
/// The largest file unpacked from it.
pub const MAX_FILE: u64 = 256 << 20;
/// What the bundle may unpack to in all (a gzip bomb stops here).
const MAX_UNPACKED: u64 = 2 << 30;
/// How long the whole download may take.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(600);
/// How long the new binary may take to say its version.
const VERSION_TIMEOUT: Duration = Duration::from_secs(20);

/// Where the files an update replaces live.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Paths {
    /// `/usr/local/bin/machined`: the binary systemd runs.
    pub binary: PathBuf,
    /// `/usr/local/lib/machined/machined-init`: a VM's PID 1.
    pub init: PathBuf,
    /// `/usr/local/lib/machined/vmlinux`: a VM's kernel. A VM that runs or sleeps keeps the one it
    /// booted, which is in its memory.
    pub kernel: PathBuf,
}

impl Default for Paths {
    fn default() -> Paths {
        Paths {
            binary: PathBuf::from("/usr/local/bin/machined"),
            init: PathBuf::from("/usr/local/lib/machined/machined-init"),
            kernel: PathBuf::from("/usr/local/lib/machined/vmlinux"),
        }
    }
}

impl Paths {
    /// The files, each with where its new version is staged (beside it) and its old one kept
    /// (`.prev`), in the order they're replaced. A bundle may have no kernel: the host keeps its.
    fn files(&self) -> [File; 3] {
        [
            File::of(&self.kernel, "vmlinux"),
            File::of(&self.init, "machined-init"),
            File::of(&self.binary, "machined"),
        ]
    }
}

struct File {
    /// Its name in the bundle.
    name: &'static str,
    optional: bool,
    dest: PathBuf,
    staged: PathBuf,
    prev: PathBuf,
}

impl File {
    fn of(dest: &Path, name: &'static str) -> File {
        let file = dest
            .file_name()
            .map(|f| f.to_string_lossy().into_owned())
            .unwrap_or_else(|| name.to_string());
        File {
            name,
            optional: name == "vmlinux",
            dest: dest.to_path_buf(),
            staged: dest.with_file_name(format!(".{file}.update")),
            prev: dest.with_file_name(format!("{file}.prev")),
        }
    }
}

/// The file that `staged` was put beside to replace; `None` for a file that isn't staged.
pub fn replaces(staged: &Path) -> Option<PathBuf> {
    let name = staged.file_name()?.to_str()?;
    let dest = name.strip_prefix('.')?.strip_suffix(".update")?;
    Some(staged.with_file_name(dest))
}

/// What failed, for the control plane and the log. Never carries the URL.
pub type Error = String;

/// Downloads the bundle to `to`, at most [`MAX_BUNDLE`], and checks its SHA-256 against
/// `sha256` (lowercase hex). On any failure `to` is removed.
pub async fn download(
    http: &reqwest::Client,
    url: &Secret,
    sha256: &str,
    to: &Path,
) -> Result<(), Error> {
    if sha256.len() != 64
        || !sha256
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err("the update's SHA-256 isn't 64 lowercase hex digits".into());
    }
    let result = fetch(http, url, sha256, to).await;
    if result.is_err() {
        let _ = tokio::fs::remove_file(to).await;
    }
    result
}

async fn fetch(http: &reqwest::Client, url: &Secret, sha256: &str, to: &Path) -> Result<(), Error> {
    use tokio::io::AsyncWriteExt;
    if let Some(dir) = to.parent() {
        crate::files::private_dir(dir).map_err(|e| format!("making {}: {e}", dir.display()))?;
    }
    // reqwest's errors can name the URL: only what kind of failure it was goes out.
    let fail = |what: &str, e: reqwest::Error| {
        let kind = if e.is_timeout() {
            "timed out"
        } else if e.is_connect() {
            "couldn't connect"
        } else {
            "failed"
        };
        format!("downloading the bundle: {what} {kind}")
    };
    let mut resp = http
        .get(&url.0)
        .timeout(DOWNLOAD_TIMEOUT)
        .send()
        .await
        .map_err(|e| fail("the request", e))?;
    if !resp.status().is_success() {
        return Err(format!(
            "downloading the bundle: object storage answered {}",
            resp.status().as_u16()
        ));
    }
    if resp.content_length().is_some_and(|n| n > MAX_BUNDLE) {
        return Err(format!(
            "the bundle is {} bytes, past the {MAX_BUNDLE} machined takes",
            resp.content_length().unwrap_or_default()
        ));
    }
    let mut file = tokio::fs::File::create(to)
        .await
        .map_err(|e| format!("writing the bundle: {e}"))?;
    let mut hash = Sha256::new();
    let mut got: u64 = 0;
    while let Some(chunk) = resp.chunk().await.map_err(|e| fail("the body", e))? {
        got += chunk.len() as u64;
        if got > MAX_BUNDLE {
            return Err(format!(
                "the bundle is past the {MAX_BUNDLE} bytes machined takes"
            ));
        }
        hash.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|e| format!("writing the bundle: {e}"))?;
    }
    file.sync_all()
        .await
        .map_err(|e| format!("writing the bundle: {e}"))?;
    let have = hex::encode(hash.finalize());
    if have != sha256 {
        return Err(format!(
            "the bundle's SHA-256 is {have}, not the {sha256} asked for: nothing was replaced"
        ));
    }
    Ok(())
}

/// Unpacks `machined`, `machined-init` and `vmlinux` from the bundle beside the files they replace, as
/// `.<name>.update` (0755). Nothing else in the bundle is read past its header; links, devices
/// and paths other than those names are refused or skipped.
pub fn unpack(bundle: &Path, paths: &Paths) -> Result<(), Error> {
    let result = unpack_to(bundle, paths);
    if result.is_err() {
        discard(paths);
    }
    result
}

fn unpack_to(bundle: &Path, paths: &Paths) -> Result<(), Error> {
    let files = paths.files();
    let f = std::fs::File::open(bundle).map_err(|e| format!("reading the bundle: {e}"))?;
    let gz = flate2::read::GzDecoder::new(f).take(MAX_UNPACKED);
    let mut archive = tar::Archive::new(gz);
    let mut found = [false; 3];
    let entries = archive
        .entries()
        .map_err(|e| format!("reading the bundle: {e}"))?;
    for entry in entries {
        let mut entry = entry.map_err(|e| format!("reading the bundle: {e}"))?;
        let path = entry
            .path()
            .map_err(|e| format!("reading the bundle: {e}"))?
            .into_owned();
        let name = path.strip_prefix(".").unwrap_or(&path);
        let Some(i) = files.iter().position(|f| name == Path::new(f.name)) else {
            continue;
        };
        if !entry.header().entry_type().is_file() {
            return Err(format!("the bundle's {} isn't a plain file", files[i].name));
        }
        if found[i] {
            return Err(format!("the bundle holds {} twice", files[i].name));
        }
        if entry.size() > MAX_FILE {
            return Err(format!(
                "the bundle's {} is past the {MAX_FILE} bytes machined takes",
                files[i].name
            ));
        }
        found[i] = true;
        let staged = &files[i].staged;
        if let Some(dir) = staged.parent() {
            std::fs::create_dir_all(dir).map_err(|e| format!("making {}: {e}", dir.display()))?;
        }
        let mut out = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode_0755()
            .open(staged)
            .map_err(|e| format!("writing {}: {e}", staged.display()))?;
        let copied = std::io::copy(&mut (&mut entry).take(MAX_FILE + 1), &mut out)
            .map_err(|e| format!("unpacking {}: {e}", files[i].name))?;
        if copied > MAX_FILE {
            return Err(format!("the bundle's {} is too large", files[i].name));
        }
        out.flush()
            .and_then(|()| out.sync_all())
            .map_err(|e| format!("writing {}: {e}", staged.display()))?;
        set_executable(staged)?;
    }
    for (f, found) in files.iter().zip(found) {
        if !found && !f.optional {
            return Err(format!("the bundle has no {}", f.name));
        }
    }
    Ok(())
}

/// Opening a file executable from the start (Unix), so it's never briefly writable by others.
trait Mode {
    fn mode_0755(&mut self) -> &mut Self;
}

impl Mode for std::fs::OpenOptions {
    #[cfg(unix)]
    fn mode_0755(&mut self) -> &mut Self {
        use std::os::unix::fs::OpenOptionsExt;
        self.mode(0o755)
    }
    #[cfg(not(unix))]
    fn mode_0755(&mut self) -> &mut Self {
        self
    }
}

fn set_executable(path: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
            .map_err(|e| format!("chmod {}: {e}", path.display()))?;
    }
    let _ = path;
    Ok(())
}

/// Runs the staged `machined --version`: it must start and name `version`. On a host, that's where
/// it takes over from this process (`takeover.rs`), which this then doesn't return to.
/// On any failure nothing stays staged.
pub async fn check_version(paths: &Paths, version: &str) -> Result<(), Error> {
    let result = says(paths, version).await;
    if result.is_err() {
        discard(paths);
    }
    result
}

async fn says(paths: &Paths, version: &str) -> Result<(), Error> {
    let [_, _, File { staged, .. }] = &paths.files();
    let run = crate::child::tokio(staged)
        .arg("--version")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = match tokio::time::timeout(VERSION_TIMEOUT, run).await {
        Ok(Ok(out)) => out,
        Ok(Err(e)) => return Err(format!("the new machined doesn't run: {e}")),
        Err(_) => return Err("the new machined --version didn't answer in time".into()),
    };
    if !out.status.success() {
        // Its last line is why (`main`'s error).
        let said = String::from_utf8_lossy(&out.stderr);
        let why = said.trim_end().lines().last().unwrap_or_default();
        return Err(format!(
            "the new machined --version exited with {}: {}",
            out.status,
            machined_proto::bounded_text(why, 300)
        ));
    }
    let said = String::from_utf8_lossy(&out.stdout);
    let said = said.split_whitespace().last().unwrap_or_default();
    if !same_version(said, version) {
        return Err(format!(
            "the new machined says it's {:?}, not {version}",
            machined_proto::bounded_text(said, 80)
        ));
    }
    Ok(())
}

/// Everything that needs no quiet host: the bundle downloaded into `work` and checked, and the
/// files staged beside the ones they replace. On any failure nothing stays staged.
pub async fn prepare(
    http: &reqwest::Client,
    update: &machined_proto::Update,
    work: &Path,
    paths: &Paths,
) -> Result<(), Error> {
    let bundle = work.join("bundle.tar.gz");
    download(http, &update.url, &update.sha256, &bundle).await?;
    let (from, to) = (bundle.clone(), paths.clone());
    let unpacked = tokio::task::spawn_blocking(move || unpack(&from, &to))
        .await
        .unwrap_or_else(|e| Err(format!("unpacking the bundle: {e}")));
    let _ = tokio::fs::remove_file(&bundle).await;
    unpacked
}

/// Puts the staged files in place: each old file is kept as `<name>.prev` (a hard link, or a
/// copy), then the new one is renamed over it, which is atomic: whoever opens the path gets the
/// old file or the new one, never part of either. `machined` goes last; when one can't follow,
/// those before it are put back.
pub fn swap(paths: &Paths) -> Result<(), Error> {
    let files = paths.files();
    let mut done: Vec<&File> = Vec::new();
    for f in &files {
        if f.optional && !f.staged.exists() {
            // What an earlier update kept isn't this one's to put back.
            let _ = std::fs::remove_file(&f.prev);
            continue;
        }
        if let Err(e) = replace(f) {
            for f in done.iter().rev().filter(|f| f.prev.exists()) {
                if let Err(back) = restore(f) {
                    tracing::warn!(error = %back, "putting {} back", f.name);
                }
            }
            discard(paths);
            return Err(e);
        }
        done.push(f);
    }
    Ok(())
}

fn replace(f: &File) -> Result<(), Error> {
    if std::fs::symlink_metadata(&f.dest).is_ok() {
        keep(&f.dest, &f.prev)?;
    }
    std::fs::rename(&f.staged, &f.dest)
        .map_err(|e| format!("replacing {}: {e}", f.dest.display()))?;
    sync_dir(&f.dest);
    Ok(())
}

/// `dest` stays as it is; `prev` becomes the same file.
fn keep(dest: &Path, prev: &Path) -> Result<(), Error> {
    let tmp = prev.with_extension("prev.tmp");
    let _ = std::fs::remove_file(&tmp);
    if std::fs::hard_link(dest, &tmp).is_err() {
        std::fs::copy(dest, &tmp).map_err(|e| format!("keeping {}: {e}", dest.display()))?;
    }
    std::fs::rename(&tmp, prev).map_err(|e| format!("keeping {}: {e}", dest.display()))
}

/// Puts the `.prev` files back: the new machined doesn't work. `machined` goes first, whatever
/// happens to the others, which may not have been there before.
#[cfg(target_os = "linux")]
pub fn undo(paths: &Paths) -> Result<(), Error> {
    let [kernel, init, binary] = paths.files();
    restore(&binary)?;
    for f in [init, kernel] {
        if f.prev.exists() {
            restore(&f)?;
        }
    }
    Ok(())
}

/// Puts `.prev` back as the file.
fn restore(f: &File) -> Result<(), Error> {
    let tmp = f.dest.with_file_name(format!(
        ".{}.restore",
        f.dest.file_name().unwrap_or_default().to_string_lossy()
    ));
    if std::fs::hard_link(&f.prev, &tmp).is_err() {
        std::fs::copy(&f.prev, &tmp).map_err(|e| e.to_string())?;
    }
    std::fs::rename(&tmp, &f.dest).map_err(|e| e.to_string())?;
    sync_dir(&f.dest);
    Ok(())
}

/// Removes whatever was staged.
pub fn discard(paths: &Paths) {
    for f in paths.files() {
        let _ = std::fs::remove_file(&f.staged);
    }
}

fn sync_dir(path: &Path) {
    if let Some(dir) = path.parent()
        && let Ok(d) = std::fs::File::open(dir)
    {
        let _ = d.sync_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use machined_proto::Update;

    #[test]
    fn a_staged_file_names_what_it_replaces() {
        let paths = Paths::default();
        for file in paths.files() {
            assert_eq!(replaces(&file.staged), Some(file.dest.clone()));
            assert_eq!(replaces(&file.dest), None);
            assert_eq!(replaces(&file.prev), None);
        }
    }

    /// A bundle as `deploy/bundle.sh` packs one.
    fn bundle(machined: &[u8], init: &[u8]) -> Vec<u8> {
        let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        let mut tar = tar::Builder::new(gz);
        for (name, bytes) in [
            ("machined", machined),
            ("machined-init", init),
            ("install.sh", b"#!/bin/sh\n" as &[u8]),
        ] {
            let mut h = tar::Header::new_gnu();
            h.set_size(bytes.len() as u64);
            h.set_mode(0o755);
            h.set_cksum();
            tar.append_data(&mut h, name, bytes).unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap()
    }

    /// A machined that says it's `version`.
    fn machined(version: &str) -> Vec<u8> {
        format!("#!/bin/sh\necho machined {version}\n").into_bytes()
    }

    /// Serves `body` as object storage would, at a presigned-looking URL.
    async fn serve(body: Vec<u8>) -> Secret {
        crate::install_crypto();
        let app = axum::Router::new().route(
            "/installer/machined.tar.gz",
            axum::routing::get(move || {
                let body = body.clone();
                async move { body }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Secret(format!(
            "http://{addr}/installer/machined.tar.gz?X-Amz-Signature=sekrit"
        ))
    }

    /// A host's two files as they are before an update.
    fn host(dir: &Path) -> Paths {
        let p = Paths {
            binary: dir.join("bin/machined"),
            init: dir.join("lib/machined/machined-init"),
            kernel: dir.join("lib/machined/vmlinux"),
        };
        std::fs::create_dir_all(p.binary.parent().unwrap()).unwrap();
        std::fs::create_dir_all(p.init.parent().unwrap()).unwrap();
        std::fs::write(&p.binary, "old machined").unwrap();
        std::fs::write(&p.init, "old init").unwrap();
        p
    }

    fn sha256(bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(bytes))
    }

    fn prev(f: &Path) -> PathBuf {
        f.with_file_name(format!("{}.prev", f.file_name().unwrap().to_string_lossy()))
    }

    /// What's in a directory, by name.
    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn an_update_replaces_both_files_at_once_and_keeps_the_old_ones() {
        let dir = tempfile::tempdir().unwrap();
        let p = host(dir.path());
        let new = machined("0123456789ab");
        let bytes = bundle(&new, b"new init");
        let update = Update {
            id: "upd_1".into(),
            url: serve(bytes.clone()).await,
            sha256: sha256(&bytes),
            version: "0123456789ab".into(),
        };
        let work = dir.path().join("state/update");
        prepare(&reqwest::Client::new(), &update, &work, &p)
            .await
            .unwrap();
        check_version(&p, "0123456789ab").await.unwrap();
        // Staged beside the files, which are still the old ones; the bundle is gone.
        assert_eq!(std::fs::read_to_string(&p.binary).unwrap(), "old machined");
        assert_eq!(
            names(p.binary.parent().unwrap()),
            [".machined.update", "machined"]
        );
        assert!(names(&work).is_empty());

        swap(&p).unwrap();
        assert_eq!(std::fs::read(&p.binary).unwrap(), new);
        assert_eq!(std::fs::read_to_string(&p.init).unwrap(), "new init");
        assert_eq!(
            std::fs::read_to_string(prev(&p.binary)).unwrap(),
            "old machined"
        );
        assert_eq!(std::fs::read_to_string(prev(&p.init)).unwrap(), "old init");
        assert_eq!(
            names(p.binary.parent().unwrap()),
            ["machined", "machined.prev"]
        );
        assert_eq!(
            names(p.init.parent().unwrap()),
            ["machined-init", "machined-init.prev"]
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&p.binary).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o755);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_update_that_doesnt_work_is_undone_with_or_without_an_older_machined_init() {
        for had_init in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let p = host(dir.path());
            if !had_init {
                std::fs::remove_file(&p.init).unwrap();
            }
            for f in p.files().iter().filter(|f| !f.optional) {
                std::fs::write(&f.staged, "new").unwrap();
            }
            swap(&p).unwrap();
            assert_eq!(std::fs::read_to_string(&p.binary).unwrap(), "new");
            undo(&p).unwrap();
            assert_eq!(std::fs::read_to_string(&p.binary).unwrap(), "old machined");
            let init = if had_init { "old init" } else { "new" };
            assert_eq!(std::fs::read_to_string(&p.init).unwrap(), init);
        }
    }

    /// A bundle's kernel replaces the host's, and is put back with the rest; without one the
    /// host's stays, and an undo leaves it alone.
    #[test]
    fn a_bundle_may_bring_a_guest_kernel() {
        let dir = tempfile::tempdir().unwrap();
        let p = host(dir.path());
        let stage = |kernel: bool| {
            std::fs::write(&p.kernel, "old kernel").unwrap();
            for f in p.files().iter().filter(|f| kernel || !f.optional) {
                std::fs::write(&f.staged, "new").unwrap();
            }
        };
        let read = |f: &Path| std::fs::read_to_string(f).unwrap();
        stage(true);
        swap(&p).unwrap();
        assert_eq!(read(&p.kernel), "new");
        assert_eq!(read(&prev(&p.kernel)), "old kernel");
        // machined can't be replaced: the others are back.
        stage(true);
        std::fs::write(&p.init, "old init").unwrap();
        std::fs::remove_file(&p.binary).unwrap();
        std::fs::create_dir(&p.binary).unwrap();
        swap(&p).unwrap_err();
        assert_eq!(
            (read(&p.kernel), read(&p.init)),
            ("old kernel".into(), "old init".into())
        );
        std::fs::remove_dir(&p.binary).unwrap();
        std::fs::write(&p.binary, "old machined").unwrap();
        stage(false);
        swap(&p).unwrap();
        assert_eq!(read(&p.kernel), "old kernel");
        assert!(!prev(&p.kernel).exists());
    }

    #[tokio::test]
    async fn a_bundle_that_isnt_the_one_named_replaces_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let p = host(dir.path());
        let bytes = bundle(&machined("0123456789ab"), b"new init");
        let work = dir.path().join("state/update");
        let http = reqwest::Client::new();
        let url = serve(bytes.clone()).await;
        let mut update = Update {
            id: "upd_1".into(),
            url,
            sha256: sha256(b"another bundle"),
            version: "0123456789ab".into(),
        };
        let err = prepare(&http, &update, &work, &p).await.unwrap_err();
        assert!(err.contains("nothing was replaced"), "{err}");
        assert!(!err.contains("sekrit"), "{err}");

        // The right bundle, but its machined isn't the build asked for.
        update.sha256 = sha256(&bytes);
        prepare(&http, &update, &work, &p).await.unwrap();
        let err = check_version(&p, "fedcba987654").await.unwrap_err();
        assert!(err.contains("not fedcba987654"), "{err}");

        for (f, old, name) in [
            (&p.binary, "old machined", "machined"),
            (&p.init, "old init", "machined-init"),
        ] {
            assert_eq!(std::fs::read_to_string(f).unwrap(), old);
            let there = names(f.parent().unwrap());
            assert_eq!(there, [name], "nothing staged or kept");
        }
        assert!(names(&work).is_empty());
    }

    #[test]
    fn only_plain_files_named_in_a_bundle_are_unpacked() {
        let dir = tempfile::tempdir().unwrap();
        let p = host(dir.path());
        let path = dir.path().join("b.tar.gz");
        let gz = flate2::write::GzEncoder::new(
            std::fs::File::create(&path).unwrap(),
            flate2::Compression::fast(),
        );
        let mut tar = tar::Builder::new(gz);
        let mut h = tar::Header::new_gnu();
        h.set_size(3);
        h.set_cksum();
        tar.append_data(&mut h, "machined", &b"new"[..]).unwrap();
        // A link named like the other file is refused, never followed.
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(tar::EntryType::Symlink);
        h.set_size(0);
        h.set_cksum();
        tar.append_link(&mut h, "machined-init", "/etc/shadow")
            .unwrap();
        tar.into_inner().unwrap().finish().unwrap();
        let err = unpack(&path, &p).unwrap_err();
        assert!(err.contains("isn't a plain file"), "{err}");
        assert_eq!(names(p.binary.parent().unwrap()), ["machined"]);
    }
}

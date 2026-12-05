//! Unpacks one OCI layer (a tar stream) onto a rootfs, applying whiteouts. Layers are hostile:
//! an entry that climbs out (`..`, an absolute path), writes through a symlink, or makes a
//! device is refused, and the total size is bounded.

use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use tar::EntryType;

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Bytes of file content across every layer of the image.
    pub max_bytes: u64,
    /// Entries across every layer of the image.
    pub max_entries: u64,
}

/// What an image has unpacked so far, checked against [`Limits`].
#[derive(Clone, Copy, Debug, Default)]
pub struct Used {
    pub bytes: u64,
    pub entries: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum UnpackError {
    #[error("refused layer entry {path:?}: {why}")]
    Refused { path: String, why: &'static str },
    #[error("the image unpacks to more than {0} bytes")]
    TooLarge(u64),
    #[error("the image has more than {0} entries")]
    TooManyEntries(u64),
    #[error("unpacking: {0}")]
    Io(#[from] io::Error),
}

const WHITEOUT: &str = ".wh.";
const OPAQUE: &str = ".wh..wh..opq";

fn refuse<T>(path: &Path, why: &'static str) -> Result<T, UnpackError> {
    Err(UnpackError::Refused {
        path: path.display().to_string(),
        why,
    })
}

/// A layer's path as plain names under the root: no `..`, no root, no prefix.
fn relative(raw: &[u8]) -> Result<PathBuf, UnpackError> {
    let path = Path::new(OsStr::from_bytes(raw));
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(name) => out.push(name),
            Component::CurDir => {}
            Component::ParentDir => return refuse(path, "climbs out with .."),
            Component::RootDir | Component::Prefix(_) => return refuse(path, "is absolute"),
        }
    }
    Ok(out)
}

/// Makes every parent of `rel` a real directory under `root`, never following a symlink.
fn parents(root: &Path, rel: &Path) -> Result<(), UnpackError> {
    let mut dir = root.to_path_buf();
    let Some(parent) = rel.parent() else {
        return Ok(());
    };
    for name in parent.components() {
        dir.push(name);
        match fs::symlink_metadata(&dir) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return refuse(rel, "writes through a symlink");
            }
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                fs::remove_file(&dir)?;
                fs::create_dir(&dir)?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => fs::create_dir(&dir)?,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Removes whatever is at `path` without following it.
fn remove(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => fs::remove_dir_all(path),
        Ok(_) => fs::remove_file(path),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Unpacks one layer onto `root`, which holds the layers below it.
pub fn unpack_layer(
    layer: impl Read,
    root: &Path,
    limits: Limits,
    used: &mut Used,
) -> Result<(), UnpackError> {
    let mut archive = tar::Archive::new(layer);
    // Paths this layer made: an opaque whiteout hides only the layers below.
    let mut made: HashSet<PathBuf> = HashSet::new();
    let as_root = nix::unistd::geteuid().is_root();
    for entry in archive.entries()? {
        let mut entry = entry?;
        used.entries += 1;
        if used.entries > limits.max_entries {
            return Err(UnpackError::TooManyEntries(limits.max_entries));
        }
        let rel = relative(&entry.path_bytes())?;
        let Some(name) = rel.file_name().map(|n| n.to_string_lossy().into_owned()) else {
            continue; // The root itself.
        };
        parents(root, &rel)?;
        let path = root.join(&rel);

        if name == OPAQUE {
            let dir = path.parent().unwrap_or(root);
            for child in fs::read_dir(dir)? {
                let child = child?.path();
                let child_rel = child.strip_prefix(root).unwrap_or(&child).to_path_buf();
                if !made.contains(&child_rel) {
                    remove(&child)?;
                }
            }
            continue;
        }
        if let Some(hidden) = name.strip_prefix(WHITEOUT) {
            if hidden.is_empty() || hidden == "." || hidden == ".." {
                return refuse(&rel, "whites out something that isn't a name");
            }
            remove(&path.with_file_name(hidden))?;
            continue;
        }

        let kind = entry.header().entry_type();
        let mode = entry.header().mode()? & 0o1777; // No setuid or setgid.
        let existing = fs::symlink_metadata(&path).ok();
        if !(kind == EntryType::Directory && existing.as_ref().is_some_and(|m| m.is_dir())) {
            remove(&path)?;
        }
        match kind {
            EntryType::Regular | EntryType::Continuous => {
                let size = entry.header().size()?;
                used.bytes = used.bytes.saturating_add(size);
                if used.bytes > limits.max_bytes {
                    return Err(UnpackError::TooLarge(limits.max_bytes));
                }
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .custom_flags(nix::libc::O_NOFOLLOW)
                    .mode(0o600)
                    .open(&path)?;
                // `take` keeps a lying header from writing more than it counted.
                io::copy(&mut (&mut entry).take(size), &mut file)?;
                file.set_permissions(fs::Permissions::from_mode(mode))?;
            }
            EntryType::Directory => {
                if existing.as_ref().is_none_or(|m| !m.is_dir()) {
                    fs::create_dir(&path)?;
                }
                fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
            }
            EntryType::Symlink => {
                // The target is only ever resolved inside the sandbox; unpacking never follows it.
                let target = entry
                    .link_name_bytes()
                    .ok_or_else(|| io::Error::other("a symlink without a target"))?;
                std::os::unix::fs::symlink(OsStr::from_bytes(&target), &path)?;
            }
            EntryType::Link => {
                let target = entry
                    .link_name_bytes()
                    .ok_or_else(|| io::Error::other("a hard link without a target"))?;
                let target_rel = relative(&target)?;
                parents(root, &target_rel)?;
                let target = root.join(&target_rel);
                match fs::symlink_metadata(&target) {
                    Ok(meta) if meta.is_file() => fs::hard_link(&target, &path)?,
                    _ => return refuse(&rel, "hard-links to something that isn't a file"),
                }
            }
            EntryType::Fifo => {
                nix::unistd::mkfifo(
                    &path,
                    nix::sys::stat::Mode::from_bits_truncate(mode as nix::libc::mode_t),
                )
                .map_err(io::Error::from)?;
            }
            EntryType::Char | EntryType::Block => return refuse(&rel, "is a device node"),
            _ => continue, // Metadata entries (pax, GNU long names) are read by `tar` itself.
        }
        if as_root {
            let (uid, gid) = (entry.header().uid()?, entry.header().gid()?);
            std::os::unix::fs::lchown(&path, Some(uid as u32), Some(gid as u32))?;
            if kind == EntryType::Regular || kind == EntryType::Directory {
                // chown clears setuid-like bits; set the mode again after it.
                fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
            }
        }
        made.insert(rel);
    }
    Ok(())
}

#[cfg(test)]
mod tests;

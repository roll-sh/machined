//! OCI images: references, the parts of an image's config a machine runs with, and unpacking.

#[cfg(target_os = "linux")]
pub mod registry;
pub mod unpack;

use serde::{Deserialize, Serialize};

/// The image config's fields a machine's process uses.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ImageConfig {
    #[serde(default, rename = "Entrypoint")]
    pub entrypoint: Option<Vec<String>>,
    #[serde(default, rename = "Cmd")]
    pub cmd: Option<Vec<String>>,
    #[serde(default, rename = "Env")]
    pub env: Option<Vec<String>>,
}

/// `[registry/]repository@sha256:<hex>`. Tags aren't accepted: a machine runs exactly what the
/// control plane pinned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reference {
    pub registry: String,
    pub repository: String,
    pub digest: String,
}

impl Reference {
    pub fn parse(image: &str) -> Result<Reference, String> {
        let (name, digest) = image
            .split_once('@')
            .ok_or_else(|| format!("{image} isn't pinned by digest"))?;
        let hex = digest
            .strip_prefix("sha256:")
            .ok_or_else(|| format!("{image}: only sha256 digests"))?;
        if hex.len() != 64
            || !hex
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(format!("{image}: a malformed digest"));
        }
        // A tag next to the digest is ignored, as Docker does.
        let name = match name.rsplit_once(':') {
            Some((n, tag)) if !tag.contains('/') => n,
            _ => name,
        };
        let (registry, repository) = match name.split_once('/') {
            Some((first, rest))
                if first.contains('.') || first.contains(':') || first == "localhost" =>
            {
                (first.to_string(), rest.to_string())
            }
            _ => ("docker.io".to_string(), name.to_string()),
        };
        let repository = if registry == "docker.io" && !repository.contains('/') {
            format!("library/{repository}")
        } else {
            repository
        };
        let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "._-/".contains(c);
        if repository.is_empty() || !repository.chars().all(ok) {
            return Err(format!("{image}: a malformed repository"));
        }
        Ok(Reference {
            registry,
            repository,
            digest: digest.to_string(),
        })
    }

    /// The host to talk to: Docker Hub's registry isn't at docker.io.
    pub fn endpoint(&self) -> &str {
        if self.registry == "docker.io" {
            "registry-1.docker.io"
        } else {
            &self.registry
        }
    }
}

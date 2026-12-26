//! The `product.lock` `create pipeline` writes: the release and the schemas of this binary, and
//! the SHA-256 of each manifest the project took, by its path, or by `official:<id>@<version>`
//! for a published one.
use super::super::install;
use super::{Problem, refused};
use crate::commands::assets;
use clyote_core::digest::{BodyDigest, sha256_hex};
use serde_json::{Value, json};
use std::path::Path;

/// The file with the digest of `manifest` under `key` added to what the project holds, and
/// whether the project was made by an earlier release.
pub(super) fn with_manifest(
    dir: &Path,
    force: bool,
    key: &str,
    manifest: &[u8],
) -> Result<(Vec<u8>, bool), Vec<Problem>> {
    let mut digest = BodyDigest::new();
    for (name, bytes) in assets::SCHEMAS {
        digest.update(name.as_bytes());
        digest.update(b"\0");
        digest.update(bytes);
    }
    let mut lock = json!({"api_version": clyote_core::product::document::API_VERSION, "clyote_version": env!("CARGO_PKG_VERSION"), "schemas_sha256": digest.finalize_hex(), "manifests": {}});
    let lock_path = dir.join(clyote_core::official::LOCK_FILE);
    let mut upgraded = false;
    install::check_path(dir, Path::new(clyote_core::official::LOCK_FILE)).map_err(refused)?;
    if lock_path.exists() {
        let bytes =
            std::fs::read(&lock_path).map_err(|_| refused("product.lock could not be read"))?;
        let existing: Value =
            serde_json::from_slice(&bytes).map_err(|_| refused("product.lock is invalid"))?;
        upgraded = install::from_an_earlier_release(&existing, &lock);
        if !force
            && !upgraded
            && ["api_version", install::RELEASE, "schemas_sha256"]
                .iter()
                .any(|key| existing[key] != lock[key])
        {
            return Err(refused(
                "product.lock differs from this binary; use --force to replace generated files",
            ));
        }
        lock["manifests"] = existing
            .get("manifests")
            .filter(|value| value.is_object())
            .cloned()
            .ok_or_else(|| refused("product.lock has no manifests map"))?;
    }
    lock["manifests"][key] = json!(sha256_hex(manifest));
    let text = format!(
        "{}\n",
        serde_json::to_string_pretty(&lock).expect("a lock serializes")
    );
    Ok((text.into_bytes(), upgraded))
}

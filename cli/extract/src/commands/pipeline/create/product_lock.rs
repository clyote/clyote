//! The `product.lock` `create pipeline` writes: the release and the schemas of this binary, and
//! the SHA-256 of each manifest the project took, by its path, or by `official:<id>@<version>`
//! for a published one.
use super::super::install;
use super::{Problem, refused};
use clyote_core::digest::sha256_hex;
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
    let mut lock = crate::commands::official::new_lock();
    let mut upgraded = false;
    install::check_path(dir, Path::new(clyote_core::official::LOCK_FILE)).map_err(refused)?;
    let held = clyote_core::official::lock(dir).map_err(|unread| refused(unread.message))?;
    if let Some(existing) = held {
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
        lock["manifests"] = existing["manifests"].clone();
        // The digests of the files of each published version.
        if let Some(files) = existing.get("files") {
            lock["files"] = files.clone();
        }
    }
    lock["manifests"][key] = json!(sha256_hex(manifest));
    let text = format!(
        "{}\n",
        serde_json::to_string_pretty(&lock).expect("a lock serializes")
    );
    Ok((text.into_bytes(), upgraded))
}

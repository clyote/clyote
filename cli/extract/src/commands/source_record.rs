//! What the registry says of a source manifest a project holds. A downloaded manifest has
//! `registry.json` beside it: the entry of its id in the index it came from. A project made by
//! 0.1.0 or 0.1.1 holds a manifest that release shipped and no such file, so the versions those
//! releases shipped are listed in `earlier_releases.json`: ids, digests and what is experimental.
use super::source_index::{Index, MANIFEST_FILE, RECORD_FILE, Version};
use clyote_core::digest::sha256_hex;
use std::path::Path;

const EARLIER: &[u8] = include_bytes!("earlier_releases.json");

/// What 0.1.0 and 0.1.1 shipped.
pub(crate) fn earlier() -> Index {
    Index::parse(EARLIER).expect("earlier_releases.json is an index")
}

/// What is known of `id` without a network: the record in `folder`, the folder of its manifest,
/// else what the earlier releases shipped. A record that is not readable, or of another id, counts
/// as none.
pub(crate) fn of(folder: Option<&Path>, id: &str) -> Index {
    folder
        .and_then(|folder| clyote_core::candidate::read(&folder.join(RECORD_FILE)).ok())
        .and_then(|bytes| Index::parse(&bytes).ok())
        .filter(|record| record.knows(id))
        .unwrap_or_else(earlier)
}

/// `experimental` or `stable` for the manifest `bytes` under `id`: they are a published version,
/// or a later version of an experimental id (see [`is_later_version`]), which keeps that word.
/// `None` for any other manifest of the project's own.
pub(crate) fn stability(record: &Index, id: &str, bytes: &[u8]) -> Option<&'static str> {
    record.stability(id).filter(|stability| {
        is_published(record, id, bytes)
            || (*stability == "experimental"
                && (record.is_copy(id) || is_later_version(record, id, bytes)))
    })
}

/// The notice of an experimental source, for the manifest `bytes` under `id`; `None` when `id` is
/// not experimental, or the manifest is no copy of it and the bytes are no published or later
/// version of it.
pub(crate) fn experimental_notice(record: &Index, id: &str, bytes: &[u8]) -> Option<String> {
    let reason = record.experimental_reason(id)?;
    let holds = record.is_copy(id)
        || is_published(record, id, bytes)
        || is_later_version(record, id, bytes);
    holds.then(|| format!("source {id} is experimental: {reason}"))
}

/// The published version of `id` that `bytes` are the manifest of.
pub(crate) fn published_version<'a>(record: &'a Index, id: &str, bytes: &[u8]) -> Option<&'a str> {
    let digest = sha256_hex(bytes);
    let entry = record.versions(id).iter().rev().find(|entry| {
        entry
            .files
            .iter()
            .any(|file| file.name == MANIFEST_FILE && file.sha256 == digest)
    });
    entry.map(|entry| entry.version.as_str())
}

/// Whether `bytes` are the manifest of a published version of `id`.
fn is_published(record: &Index, id: &str, bytes: &[u8]) -> bool {
    published_version(record, id, bytes).is_some()
}

/// Whether `bytes` say they are a version of `id` later than every one `record` lists. Nothing
/// proves where such a file came from, so this keeps a warning and nothing more: it is never a
/// reason to call the file `stable`.
fn is_later_version(record: &Index, id: &str, bytes: &[u8]) -> bool {
    clyote_core::parse_config_yaml(bytes)
        .ok()
        .is_some_and(|document| {
            document["id"].as_str() == Some(id)
                && document["version"]
                    .as_str()
                    .and_then(Version::parse)
                    .is_some_and(|version| record.is_newer(id, version))
        })
}

#[cfg(test)]
#[path = "../../tests/unit/commands/source_record/tests.rs"]
mod tests;

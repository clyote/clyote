//! Data of a newer output contract than the build's: every command that would read, write or
//! delete it is refused, and the store stays as it was.

use std::path::Path;

use clyote_core::commit::VERSION_NEWER;
use clyote_core::output_contract::CONTRACT_VERSION;

use super::Bundle;
use super::query::files;

const PIPELINE: &str = "pipelines/items/pipeline.yaml";

/// Leaves the record of the next contract version beside each record of this one, and returns the
/// names of the new objects. An object file of the local store holds the object's name before its
/// bytes and is named by the SHA-256 of that name.
fn record_a_newer_version(data: &Path) -> Vec<String> {
    let current = format!("/output-contract/v{CONTRACT_VERSION}.json");
    let newer = format!("/output-contract/v{}.json", CONTRACT_VERSION + 1);
    assert_eq!(current.len(), newer.len(), "the header holds the length");
    let mut written = Vec::new();
    for (path, mut bytes) in files(data) {
        let find = |text: &[u8]| bytes.windows(text.len()).position(|part| part == text);
        let (Some(start), Some(end)) = (find(b"pipelines/"), find(current.as_bytes())) else {
            continue;
        };
        bytes[end..end + newer.len()].copy_from_slice(newer.as_bytes());
        let name = String::from_utf8(bytes[start..end + newer.len()].to_vec()).expect("a name");
        let file = path.with_file_name(clyote_core::digest::sha256_hex(&name));
        std::fs::write(file, &bytes).expect("a record");
        written.push(name);
    }
    written
}

#[test]
fn data_of_a_newer_contract_is_refused_and_left_byte_for_byte() {
    let bundle = Bundle::new("newer", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.typed(&["run", "items"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");

    // What a later version leaves beside the records of this one.
    let data = bundle.dir.join("data");
    let records = record_a_newer_version(&data);
    // The pipeline, and what its stage wrote.
    assert!(records.len() >= 2, "{records:?}");
    let before = files(&data);

    let stage = ["run", "--stage", "species-stage", "--pipeline", PIPELINE];
    let query = ["query", PIPELINE, "SELECT count(*) AS n FROM species"];
    for args in [
        &["run", "items"][..],
        &stage,
        &query,
        &["ops", "clean", "items", "--yes"],
        &["ops", "history", "index", "items"],
        &["export", "items", "--jsonl"],
    ] {
        let (code, stdout, stderr) = bundle.typed(args);
        assert_ne!(code, Some(0), "{args:?}: {stdout} {stderr}");
        assert!(
            format!("{stdout}{stderr}").contains(VERSION_NEWER),
            "{args:?}: {stdout} {stderr}"
        );
        assert_eq!(files(&data), before, "{args:?} wrote to the store");
    }
}

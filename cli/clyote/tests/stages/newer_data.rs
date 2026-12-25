//! Data of a newer output contract than the build's: every command that would read, write or
//! delete it is refused, and the store stays as it was.

use std::time::Duration;

use clyote_core::commit::{VERSION_NEWER, record_version};
use clyote_core::output_contract::CONTRACT_VERSION;

use super::Bundle;
use super::query::files;

const PIPELINE: &str = "pipelines/items/pipeline.yaml";

#[test]
fn data_of_a_newer_contract_is_refused_and_left_byte_for_byte() {
    let bundle = Bundle::new("newer", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.typed(&["run", "items"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");

    // What a later version leaves beside the records of this one.
    let data = bundle.dir.join("data");
    let mut store = clyote_local::LocalObjectStore::new(data.clone()).expect("the store");
    for pipeline in ["items", "species-stage", "species-stage--species"] {
        record_version(
            &mut store,
            pipeline,
            CONTRACT_VERSION + 1,
            Duration::from_secs(10),
        )
        .expect("a record");
    }
    drop(store);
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

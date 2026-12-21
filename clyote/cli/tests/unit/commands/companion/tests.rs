use std::path::PathBuf;

use clyote_runtime::companion::{Located, LocationSource};

use super::*;

#[test]
fn moved_message_suggests_direct_invocation_and_notes_location_or_install() {
    let args = vec![
        "run".to_owned(),
        "--pipeline".to_owned(),
        "c.yaml".to_owned(),
    ];
    let beside = moved_message(
        &TRANSFORM,
        &args,
        Ok(Located {
            path: PathBuf::from("/usr/bin/clyote-transform"),
            source: LocationSource::Beside,
        }),
    );
    assert_eq!(
        beside,
        "CLY-COMMAND-MOVED: clyote-transform is its own executable. Run 'clyote-transform run --pipeline c.yaml' (found beside clyote)."
    );

    let implicit = vec!["--pipeline".to_owned(), "c.yaml".to_owned()];
    let via_env = moved_message(
        &ENRICH,
        &implicit,
        Ok(Located {
            path: PathBuf::from("/opt/clyote-enrich"),
            source: LocationSource::Env,
        }),
    );
    assert_eq!(
        via_env,
        "CLY-COMMAND-MOVED: clyote-enrich is its own executable. Run 'clyote-enrich run --pipeline c.yaml' (found via CLYOTE_ENRICH_BIN)."
    );

    let missing = moved_message(&TRANSFORM, &[], Err("not found".to_owned()));
    assert!(missing.contains("CLY-COMMAND-MOVED: clyote-transform is its own executable."));
    assert!(missing.contains("clyote-transform run --pipeline ..."));
    assert!(missing.contains("CLYOTE_TRANSFORM_BIN"));
}

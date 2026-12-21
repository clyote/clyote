//! The command trees of the four binaries, as the `help` tools return them, against the output
//! schema the server lists. Every binary prints its tree with `help --json`, so each tool is
//! called for real.

use serde_json::json;

use super::super::{Session, companion_binary, scenario_dir};
use super::Shapes;

/// The tools whose result a test of this file takes from the real command.
pub(super) const CHECKED: &[&str] = &["help", "transform_help", "enrich_help", "ops_help"];

#[test]
fn the_command_trees_match_their_output_schema() {
    let dir = scenario_dir("shapes-help");
    let transform = companion_binary("clyote-transform");
    let enrich = companion_binary("clyote-enrich");
    let mut session = Session::start(
        &dir,
        &[],
        &[
            ("CLYOTE_TRANSFORM_BIN", transform.to_str().expect("a path")),
            ("CLYOTE_ENRICH_BIN", enrich.to_str().expect("a path")),
        ],
    );
    let shapes = Shapes::of(&mut session);
    for (tool, binary) in [
        ("help", "clyote"),
        ("transform_help", "clyote-transform"),
        ("enrich_help", "clyote-enrich"),
        ("ops_help", "clyote-ops"),
    ] {
        let tree = session.call(tool, json!({}));
        shapes.assert_success(CHECKED, tool, &tree);
        assert_eq!(
            tree["structuredContent"]["output"]["binary"], binary,
            "{tree}"
        );
    }
    session.finish();
}

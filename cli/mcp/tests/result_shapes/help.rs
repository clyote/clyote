//! The command tree as the `help` tool cuts it, against its output schema. Every surface prints
//! its tree with `help --json`, so each is asked for real.

use serde_json::json;

use super::super::{Session, companion_binary, scenario_dir};
use super::Shapes;

/// The tools whose result a test of this file takes from the real command.
pub(super) const CHECKED: &[&str] = &["help"];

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
    for (arguments, first) in [
        (json!({}), "clyote "),
        (json!({"command": "transform"}), "clyote transform "),
        (json!({"command": "enrich"}), "clyote enrich "),
    ] {
        let listed = session.call("help", arguments);
        shapes.assert_success(CHECKED, "help", &listed);
        let command = listed["structuredContent"]["output"]["commands"][0]["command"]
            .as_str()
            .expect("a command");
        assert!(command.starts_with(first), "{listed}");
    }
    let run = session.call("help", json!({"command": "transform run"}));
    shapes.assert_success(CHECKED, "help", &run);
    assert!(
        run["structuredContent"]["output"]["arguments"].is_array(),
        "{run}"
    );
    session.finish();
}

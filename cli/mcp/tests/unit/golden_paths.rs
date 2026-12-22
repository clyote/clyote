use clap::CommandFactory;

use crate::{COMMAND_ANNOTATIONS, Cli};

/// The grammar of `clyote` is proven on the golden of this surface, so the golden lists the
/// commands the parser shows, whatever the features of the build.
#[test]
fn the_golden_lists_the_commands_the_parser_shows() {
    let tree = clyote_runtime::help::verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
        .unwrap_or_else(|errors| panic!("{}", errors.join("\n")));
    let golden: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/help/clyote-mcp-help.golden.json"))
            .expect("the golden parses");
    let listed: Vec<Vec<String>> = golden["commands"]
        .as_array()
        .expect("commands")
        .iter()
        .map(|command| serde_json::from_value(command["path"].clone()).expect("a path"))
        .collect();
    let shown: Vec<Vec<String>> = tree
        .commands
        .into_iter()
        .map(|command| command.path)
        .collect();
    assert_eq!(shown, listed);
}

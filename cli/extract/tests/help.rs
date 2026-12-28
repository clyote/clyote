//! Integration tests for `clyote help`, `clyote help --json`, group listings, completions
//! generated from the parser, and usage refusals naming the help path to run.
use std::collections::BTreeSet;
use std::process::{Command, Output};

use serde_json::Value;

#[path = "support/registry.rs"]
mod registry;

fn clyote(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(args)
        // An unknown word is looked for among the published manifests.
        .env(registry::VARIABLE, registry::url())
        .output()
        .expect("clyote binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

#[test]
fn help_text_matches_dash_dash_help_and_completions_stay_in_sync() {
    for path in [
        &[][..],
        &["list"][..],
        &["check"][..],
        &["create"][..],
        &["create", "source"][..],
        &["reset"][..],
        &["reset", "state"][..],
        &["validate"][..],
        &["validate", "pipeline"][..],
        &["validate", "source"][..],
        &["help"][..],
    ] {
        let mut help_args = vec!["help"];
        help_args.extend_from_slice(path);
        let via_help = clyote(&help_args);
        assert_eq!(
            via_help.status.code(),
            Some(0),
            "clyote {help_args:?} failed: {}",
            stderr(&via_help)
        );

        let mut flag_args = path.to_vec();
        flag_args.push("--help");
        let via_flag = clyote(&flag_args);
        assert_eq!(via_flag.status.code(), Some(0));

        if path.is_empty() {
            assert!(
                stdout(&via_help).starts_with(&stdout(&via_flag)),
                "`clyote help` must begin with `clyote --help`"
            );
            assert!(
                stdout(&via_help).contains("Companion tools (same release):"),
                "`clyote help` must list companion tools:\n{}",
                stdout(&via_help)
            );
        } else {
            assert_eq!(
                stdout(&via_help),
                stdout(&via_flag),
                "`clyote help {}` must print the same text as `--help`",
                path.join(" ")
            );
        }
    }

    // Completions come from the same parser walk as `help --json`: every visible top-level
    // subcommand appears in `completions` and no hidden stub does.
    let help_json = clyote(&["help", "--json"]);
    assert_eq!(
        help_json.status.code(),
        Some(0),
        "help --json failed: {}",
        stderr(&help_json)
    );
    let tree: Value = serde_json::from_str(&stdout(&help_json)).expect("valid JSON");
    let expected_top: BTreeSet<String> = tree["commands"]
        .as_array()
        .expect("commands array")
        .iter()
        .map(|cmd| {
            cmd["path"]
                .as_array()
                .expect("path array")
                .first()
                .expect("non-empty path")
                .as_str()
                .expect("path segment string")
                .to_owned()
        })
        .collect();

    let bash = clyote(&["completions", "bash"]);
    assert_eq!(bash.status.code(), Some(0));
    let bash_out = stdout(&bash);
    for top in &expected_top {
        assert!(
            bash_out.contains(&format!("{top} ")) || bash_out.contains(&format!("\"{top}")),
            "bash completions missing `{top}`: {bash_out}"
        );
    }
    for global in [
        "--log-level",
        "--log-format",
        "--verbose",
        "--dotenv",
        "--config-location",
    ] {
        assert!(
            bash_out.contains(global),
            "bash completions missing `{global}`: {bash_out}"
        );
    }
    for hidden in ["history", "gc", "repartition", "attachments"] {
        assert!(
            !bash_out.contains(hidden),
            "bash completions must omit hidden stub `{hidden}`: {bash_out}"
        );
    }
    for forwarded in ["enrich", "ops", "mcp"] {
        assert!(
            expected_top.contains(forwarded),
            "`{forwarded}` is a visible command: {expected_top:?}"
        );
        assert!(
            bash_out.contains(&format!("{forwarded} "))
                || bash_out.contains(&format!("\"{forwarded}")),
            "bash completions missing `{forwarded}`: {bash_out}"
        );
    }
    assert!(
        expected_top.contains("list") && expected_top.contains("show"),
        "top-level commands must include list and show: {expected_top:?}"
    );
}

#[test]
fn help_json_subtree_filtering_and_unknown_help_path() {
    let group = clyote(&["help", "create", "--json"]);
    assert_eq!(group.status.code(), Some(0), "stderr: {}", stderr(&group));
    let tree: Value = serde_json::from_str(&stdout(&group)).expect("valid JSON");
    let paths: Vec<Vec<&str>> = tree["commands"]
        .as_array()
        .expect("commands array")
        .iter()
        .map(|cmd| {
            cmd["path"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap())
                .collect()
        })
        .collect();
    assert_eq!(
        paths,
        vec![
            vec!["create", "pipeline"],
            vec!["create", "source"],
            vec!["create", "stage"]
        ]
    );

    let leaf = clyote(&["help", "show", "destination", "--json"]);
    assert_eq!(leaf.status.code(), Some(0), "stderr: {}", stderr(&leaf));
    let leaf_tree: Value = serde_json::from_str(&stdout(&leaf)).expect("valid JSON");
    let leaf_commands = leaf_tree["commands"].as_array().unwrap();
    assert_eq!(leaf_commands.len(), 1);
    assert_eq!(
        leaf_commands[0]["path"],
        serde_json::json!(["show", "destination"])
    );

    // Unknown path in `clyote help` exits 64 and names the deepest valid help path.
    let unknown_root = clyote(&["help", "no-such-command"]);
    assert_eq!(unknown_root.status.code(), Some(64));
    assert!(
        stderr(&unknown_root).contains("Run 'clyote help' for its arguments."),
        "stderr: {}",
        stderr(&unknown_root)
    );

    let unknown_verb = clyote(&["help", "show", "no-such-verb"]);
    assert_eq!(unknown_verb.status.code(), Some(64));
    assert!(
        stderr(&unknown_verb).contains("Run 'clyote help show' for its arguments."),
        "stderr: {}",
        stderr(&unknown_verb)
    );
}

#[test]
fn golden_help_json() {
    let output = clyote(&["help", "--json"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "help --json failed: {}",
        stderr(&output)
    );
    let actual: Value = serde_json::from_str(&stdout(&output)).expect("valid JSON");
    assert_eq!(actual["schema_version"], 1);
    assert_eq!(actual["binary"], "clyote");
    assert_eq!(actual["version"], env!("CARGO_PKG_VERSION"));

    {
        let mut actual_commands = actual.clone();
        actual_commands
            .as_object_mut()
            .unwrap()
            .remove("companions");
        let expected: Value =
            serde_json::from_str(include_str!("fixtures/help/clyote-help.golden.json"))
                .expect("golden help JSON parses");
        assert_eq!(
            actual_commands, expected,
            "`clyote help --json` drifted from tests/fixtures/help/clyote-help.golden.json"
        );
    }

    let commands = actual["commands"].as_array().expect("commands array");
    assert!(!commands.is_empty());

    // Hidden commands must not appear.
    for cmd in commands {
        let first = cmd["path"][0].as_str().unwrap();
        assert!(
            !matches!(first, "history" | "gc" | "repartition" | "attachments"),
            "hidden command leaked into help --json: {first}"
        );
        assert!(cmd["about"].is_string());
        assert!(cmd["takes_documents"].is_array());
        assert!(cmd["effect"].is_string());
        assert!(cmd["arguments"].is_array());
    }

    // Spot-check key entries for exact shape: annotations, arguments, possible_values, defaults, conflicts.
    let find = |path: &[&str]| -> &Value {
        commands
            .iter()
            .find(|c| {
                c["path"].as_array().is_some_and(|p| {
                    p.iter()
                        .map(|v| v.as_str().unwrap())
                        .eq(path.iter().copied())
                })
            })
            .unwrap_or_else(|| panic!("missing command {path:?} in help --json"))
    };

    let create = find(&["create", "pipeline"]);
    assert_eq!(create["effect"], "writes_files");
    let create_conflicts = create["conflicts"]
        .as_array()
        .expect("create pipeline has conflicts");
    assert!(
        create_conflicts.contains(&serde_json::json!(["--interactive", "--yes"])),
        "create pipeline conflicts should include [--interactive, --yes]: {create_conflicts:?}"
    );
    let create_args = create["arguments"].as_array().unwrap();
    let mode = create_args
        .iter()
        .find(|a| a["long"] == "--mode")
        .expect("create pipeline --mode");
    assert_eq!(mode["value_type"], "string");
    // No default: it follows the source, and the help says which.
    assert_eq!(mode["default"], Value::Null);
    assert_eq!(
        mode["possible_values"],
        serde_json::json!(["full_refresh", "incremental"])
    );
    let value = create_args
        .iter()
        .find(|a| a["long"] == "--source-value")
        .expect("create pipeline --source-value");
    assert_eq!(value["value_name"], "NAME=VALUE");
    assert_eq!(value["value_type"], "key_value");
    assert_eq!(value["repeatable"], true);
    let dir = create_args
        .iter()
        .find(|a| a["long"] == "--dir")
        .expect("create pipeline --dir");
    // No default: it follows the folder one is in.
    assert_eq!(dir["default"], Value::Null);

    let import = find(&["create", "source"]);
    assert_eq!(import["effect"], "writes_files");

    let run = find(&["run", "pipeline"]);
    assert_eq!(run["effect"], "writes_destination");
    assert_eq!(
        run["takes_documents"],
        serde_json::json!(["pipeline:reads"])
    );

    // The three commands of the other surfaces take the rest of the line as one repeatable
    // positional, and carry the strongest effect of the surface they select.
    for (word, effect) in [("enrich", "spends"), ("ops", "deletes"), ("mcp", "none")] {
        let forwarding = find(&[word]);
        assert_eq!(forwarding["effect"], effect, "{word}");
        let arguments = forwarding["arguments"].as_array().unwrap();
        assert_eq!(arguments.len(), 1, "{word}");
        assert_eq!(arguments[0]["positional"], "args", "{word}");
        assert_eq!(arguments[0]["repeatable"], true, "{word}");
        assert_eq!(arguments[0]["required"], false, "{word}");
        assert!(
            arguments[0]["help"]
                .as_str()
                .unwrap()
                .contains(&format!("`clyote {word}`")),
            "{word}"
        );
    }

    let state_reset = find(&["reset", "state", "pipeline"]);
    assert_eq!(state_reset["effect"], "changes_state");

    let show_state = find(&["show", "state", "pipeline"]);
    assert!(
        show_state["conflicts"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(["--select", "name"]))
    );

    // `validate` takes the kind as a word: its own position is out of the help.
    for (path, value_name) in [
        (&["validate", "pipeline"][..], "PIPELINE"),
        (&["validate", "source"][..], "SOURCE"),
        (&["validate", "project"][..], "FILE"),
    ] {
        let word = find(path);
        assert_eq!(word["effect"], "none", "{path:?}");
        assert_eq!(word["arguments"][0]["value_name"], value_name, "{path:?}");
    }
    // Of its own, `validate` takes no name: a name has its kind in front of it.
    let validate = find(&["validate"]);
    let positions: Vec<&str> = validate["arguments"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|argument| !argument["positional"].is_null())
        .filter_map(|argument| argument["value_name"].as_str())
        .collect();
    assert!(positions.is_empty(), "{positions:?}");
}

#[test]
fn missing_argument_unknown_argument_and_missing_verb_name_the_help_path() {
    // Missing required argument on nested and top-level commands.
    for (args, expected_path) in [
        (&["show", "destination"][..], "show destination"),
        (&["show", "manifest"][..], "show source"),
        (&["reset", "state"][..], "reset state pipeline"),
        (&["create", "manifest"][..], "create source"),
        (&["explain"][..], "explain"),
    ] {
        let out = clyote(args);
        assert_eq!(out.status.code(), Some(64), "{args:?}");
        let err = stderr(&out);
        let expected_line = format!("Run 'clyote help {expected_path}' for its arguments.");
        assert!(
            err.trim_end().ends_with(&expected_line),
            "expected `{expected_line}` at end of stderr for {args:?}, got:\n{err}"
        );
        assert!(
            !err.contains("try '--help'"),
            "must replace Clap's try '--help' line for {args:?}, got:\n{err}"
        );
    }

    // Unknown argument on root, leaf, and nested command.
    for (args, expected_cmd) in [
        (&["--definitely-invalid"][..], "clyote help"),
        (&["validate", "--no-such-flag"][..], "clyote help validate"),
        (
            &["check", "--no-such-flag"][..],
            "clyote help check pipeline",
        ),
    ] {
        let out = clyote(args);
        assert_eq!(out.status.code(), Some(64), "{args:?}");
        let err = stderr(&out);
        let expected_line = format!("Run '{expected_cmd}' for its arguments.");
        assert!(
            err.trim_end().ends_with(&expected_line),
            "expected `{expected_line}` at end of stderr for {args:?}, got:\n{err}"
        );
        assert!(
            !err.contains("try '--help'"),
            "must replace Clap's try '--help' line for {args:?}, got:\n{err}"
        );
    }

    // Unknown command at root and under a group.
    for (args, expected_cmd) in [
        (&["no-such-command"][..], "clyote help"),
        (&["show", "no-such-verb"][..], "clyote help show"),
    ] {
        let out = clyote(args);
        assert_eq!(out.status.code(), Some(64), "{args:?}");
        let err = stderr(&out);
        let expected_line = format!("Run '{expected_cmd}' for its arguments.");
        assert!(
            err.trim_end().ends_with(&expected_line),
            "expected `{expected_line}` at end of stderr for {args:?}, got:\n{err}"
        );
    }

    // Missing verb on every group prints its verbs with one line each, exits 64, and names help.
    for (group, verbs) in [
        ("create", &["pipeline", "source", "stage"][..]),
        (
            "list",
            &[
                "pipelines",
                "sources",
                "samples",
                "destinations",
                "streams",
                "runs",
                "repairs",
            ][..],
        ),
        (
            "show",
            &["pipeline", "source", "destination", "state", "run"][..],
        ),
        ("detect", &["pagination"][..]),
        ("infer", &["schema"][..]),
        ("reset", &["state"][..]),
    ] {
        let out = clyote(&[group]);
        assert_eq!(out.status.code(), Some(64), "group `{group}`");
        let err = stderr(&out);
        for verb in verbs {
            assert!(
                err.contains(verb),
                "group `{group}` without a verb must list `{verb}`, got:\n{err}"
            );
        }
        let expected_line = format!("Run 'clyote help {group}' for its arguments.");
        assert!(
            err.trim_end().ends_with(&expected_line),
            "group `{group}` without a verb must end with `{expected_line}`, got:\n{err}"
        );
    }

    // JSON refusals include `"help": [...]` with the command path.
    for (args, expected_help) in [
        (
            &["--json", "show", "destination"][..],
            serde_json::json!(["show", "destination"]),
        ),
        (
            &["check", "--no-such-flag", "--json"][..],
            serde_json::json!(["check", "pipeline"]),
        ),
        (&["--json", "show"][..], serde_json::json!(["show"])),
        (&["--json", "no-such-command"][..], serde_json::json!([])),
    ] {
        let out = clyote(args);
        assert_eq!(out.status.code(), Some(64), "{args:?}");
        let err = stderr(&out);
        let parsed: Value = serde_json::from_str(&err)
            .unwrap_or_else(|e| panic!("expected JSON on stderr for {args:?}, got `{err}`: {e}"));
        assert_eq!(parsed["help"], expected_help, "{args:?}: {parsed}");
    }
}

#[test]
fn companions_section_lists_found_commands_and_missing_install_hint() {
    let dir = std::env::temp_dir().join(format!(
        "clyote-help-companions-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let fake_transform = dir.join("clyote-transform");
    let version = env!("CARGO_PKG_VERSION");
    std::fs::write(
        &fake_transform,
        format!(
            "#!/bin/sh\nif [ \"$*\" = '--version --json' ]; then echo '{{\"product\":\"clyote transform\",\"version\":\"{version}\"}}'; exit 0; fi\nif [ \"$*\" = 'help --json' ]; then echo '{{\"schema_version\":1,\"binary\":\"clyote transform\",\"version\":\"{version}\",\"commands\":[{{\"path\":[\"run\"],\"about\":\"\",\"takes_documents\":[],\"effect\":\"writes_destination\",\"arguments\":[]}},{{\"path\":[\"validate\"],\"about\":\"\",\"takes_documents\":[],\"effect\":\"none\",\"arguments\":[]}}]}}'; exit 0; fi\nexit 0\n"
        ),
    )
    .unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(
        &fake_transform,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let missing_enrich = dir.join("absent-enrich");

    let text_out = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .arg("help")
        .env("CLYOTE_TRANSFORM_BIN", &fake_transform)
        .env("CLYOTE_ENRICH_BIN", &missing_enrich)
        .output()
        .unwrap();
    assert_eq!(text_out.status.code(), Some(0));
    let text = stdout(&text_out);
    assert!(text.contains("Companion tools (same release):"), "{text}");
    assert!(
        text.contains("transform")
            && text.contains("commands: run, validate")
            && !text.contains("clyote transform"),
        "{text}"
    );
    assert!(
        text.contains("enrich")
            && text.contains("not found:")
            && text.contains("CLYOTE_ENRICH_BIN"),
        "{text}"
    );

    let json_out = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["help", "--json"])
        .env("CLYOTE_TRANSFORM_BIN", &fake_transform)
        .env("CLYOTE_ENRICH_BIN", &missing_enrich)
        .output()
        .unwrap();
    assert_eq!(json_out.status.code(), Some(0));
    let tree: Value = serde_json::from_str(&stdout(&json_out)).expect("valid JSON");
    let companions = tree["companions"].as_array().expect("companions array");
    assert_eq!(companions.len(), 2);
    assert_eq!(companions[0]["binary"], "clyote transform");
    assert_eq!(companions[0]["available"], true);
    assert_eq!(companions[0]["version"], version);
    assert_eq!(companions[0]["path"], fake_transform.display().to_string());
    assert_eq!(companions[1]["binary"], "clyote enrich");
    assert_eq!(companions[1]["available"], false);
    assert!(
        companions[1]["install"]
            .as_str()
            .unwrap()
            .contains("CLYOTE_ENRICH_BIN")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn exported_argument_ranges_match_the_parser_boundaries() {
    let output = clyote(&["help", "--json"]);
    assert!(output.status.success());
    let tree: Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut checked = BTreeSet::new();
    for command in tree["commands"].as_array().unwrap() {
        let path: Vec<_> = command["path"]
            .as_array()
            .unwrap()
            .iter()
            .map(|part| part.as_str().unwrap())
            .collect();
        for argument in command["arguments"].as_array().unwrap() {
            let Some(minimum) = argument["minimum"].as_u64() else {
                continue;
            };
            let maximum = argument["maximum"].as_u64();
            let flag = argument["long"].as_str().unwrap();
            let minimum = i128::from(minimum);
            let mut values = vec![(minimum, 0), (minimum - 1, 64)];
            // A 64-bit value with no upper bound of its own has no maximum.
            if let Some(maximum) = maximum.map(i128::from) {
                values.extend([(maximum, 0), (maximum + 1, 64)]);
            }
            for (value, status) in values {
                let option = format!("{flag}={value}");
                let mut args = path.clone();
                args.extend([option.as_str(), "--help"]);
                let output = clyote(&args);
                assert_eq!(
                    output.status.code(),
                    Some(status),
                    "{args:?}: {}",
                    stderr(&output)
                );
            }
            checked.insert((path.clone(), flag));
        }
    }
    assert!(checked.contains(&(vec!["serve", "pipeline"], "--max-active-runs")));
}

/// Every argument a person can give to any of the five binaries says what it is for. The goldens
/// are what each binary's own tests compare its parser with.
#[test]
fn every_argument_of_every_binary_is_explained() {
    let cli = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut unexplained = Vec::new();
    for golden in [
        "extract/tests/fixtures/help/clyote-help.golden.json",
        "transform/tests/fixtures/help/transform-help.golden.json",
        "enrich/tests/fixtures/help/enrich-help.golden.json",
        "ops/tests/fixtures/help/clyote-ops-help.golden.json",
        "mcp/tests/fixtures/help/clyote-mcp-help.golden.json",
    ] {
        let tree: Value =
            serde_json::from_slice(&std::fs::read(cli.join(golden)).expect(golden)).expect(golden);
        for command in tree["commands"].as_array().expect("commands") {
            for argument in command["arguments"].as_array().into_iter().flatten() {
                let explained = argument["help"]
                    .as_str()
                    .is_some_and(|help| !help.is_empty());
                if !explained {
                    let name = argument["long"]
                        .as_str()
                        .or_else(|| argument["positional"].as_str())
                        .unwrap_or_default();
                    unexplained.push(format!("{golden}: {} {name}", command["path"]));
                }
            }
        }
    }
    assert!(unexplained.is_empty(), "{}", unexplained.join("\n"));
}

#[test]
fn clyote_alone_says_where_to_start_and_a_word_people_reach_for_names_its_command() {
    let alone = clyote(&[]);
    assert_eq!(alone.status.code(), Some(64));
    let said = stderr(&alone);
    for line in [
        "clyote run source pokeapi --sample",
        "clyote create pipeline <name>",
        "clyote run pipeline <name>",
        "All commands: clyote --help",
        "https://clyote.com/docs/",
    ] {
        assert!(said.contains(line), "{said}");
    }
    assert!(said.lines().count() < 12, "{said}");

    for (args, meant) in [
        (&["sources"][..], "clyote list sources"),
        (&["load", "orders"][..], "clyote run pipeline"),
        (&["init"][..], "clyote create pipeline"),
    ] {
        let refused = clyote(args);
        assert_eq!(refused.status.code(), Some(64), "{args:?}");
        assert!(
            stderr(&refused).contains(&format!("tip: that is `{meant}`")),
            "{args:?}: {}",
            stderr(&refused)
        );
    }

    let help = stdout(&clyote(&["create", "pipeline", "--help"]));
    let global = help.find("Global options:").expect("the heading");
    assert!(help.find("--source ").expect("its own") < global, "{help}");
    assert!(help.find("--log-level").expect("global") > global, "{help}");
    assert!(
        help.contains("Examples:\n  clyote create pipeline orders\n"),
        "{help}"
    );
}

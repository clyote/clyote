//! The `clyote` executable, run: each command surface in the one binary, by its word.

#[path = "documentation_commands.rs"]
mod documentation_commands;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

#[path = "location_messages.rs"]
mod location_messages;

#[cfg(all(feature = "transform", feature = "enrich"))]
#[path = "stages.rs"]
mod stages;

// The page on preparing web pages for search, run as it is written.
#[cfg(all(feature = "transform", feature = "http", feature = "localfs"))]
#[path = "web_pages.rs"]
mod web_pages;

// The rows of a DuckDB destination, read by the commands that read a `local` one. Skips itself in a
// build without DuckDB.
#[cfg(all(
    feature = "transform",
    feature = "enrich",
    feature = "ops",
    feature = "localfs"
))]
#[path = "duckdb_rows.rs"]
mod duckdb_rows;

#[cfg(all(feature = "ops", feature = "files", feature = "localfs"))]
#[path = "history_index_remove.rs"]
mod history_index_remove;

#[cfg(all(feature = "ops", feature = "files", feature = "localfs"))]
#[path = "large_numbers.rs"]
mod large_numbers;

#[cfg(all(feature = "ops", feature = "localfs"))]
#[path = "argument_refusals.rs"]
mod argument_refusals;

#[cfg(feature = "localfs")]
#[path = "unreachable_host.rs"]
mod unreachable_host;

// A service downloads no published source.
#[cfg(all(feature = "http", feature = "localfs", feature = "transform"))]
#[path = "published_serve.rs"]
mod published_serve;

// `clyote list updates` and the daily line, through the binary.
#[cfg(feature = "http")]
#[path = "update.rs"]
mod update;

// The database sources, read through the binary and read back with `export`.
#[cfg(all(
    feature = "localfs",
    feature = "ops",
    any(
        feature = "mysql",
        feature = "mssql",
        all(feature = "postgres", feature = "transform")
    )
))]
#[path = "database_sources.rs"]
mod database_sources;

// A topic whose control records are kept in PostgreSQL, run through the binary.
#[cfg(all(
    unix,
    feature = "localfs",
    feature = "ops",
    feature = "pubsub",
    feature = "postgres-destination"
))]
#[path = "control_postgres.rs"]
mod control_postgres;

// A project published to PostgreSQL and run from there, through the binary.
#[cfg(all(unix, feature = "http", feature = "postgres-destination"))]
#[path = "config_postgres.rs"]
mod config_postgres;

// A PostgreSQL destination loaded and read back through the binary.
#[cfg(all(
    unix,
    feature = "http",
    feature = "localfs",
    feature = "ops",
    feature = "transform",
    feature = "postgres-destination"
))]
#[path = "query_postgres.rs"]
mod query_postgres;

// A bucket Pipeline whose control records are in another bucket, walked through the binary.
#[cfg(all(
    unix,
    feature = "gcs",
    feature = "localfs",
    feature = "ops",
    feature = "transform"
))]
#[path = "control_elsewhere.rs"]
mod control_elsewhere;

// A DuckDB table loaded into a ClickHouse server by a chain of runs, through the binary.
#[cfg(all(
    unix,
    feature = "http",
    feature = "clickhouse",
    feature = "duckdb",
    feature = "files"
))]
#[path = "clickhouse_chain.rs"]
mod clickhouse_chain;

// A source of files and the jobs of an API, refused through the binary for a destination that keeps
// no record of them.
#[cfg(all(
    unix,
    feature = "http",
    feature = "clickhouse",
    feature = "files",
    feature = "localfs"
))]
#[path = "source_records.rs"]
mod source_records;

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");
const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Every variable that could name another executable for a surface.
const OVERRIDES: [&str; 5] = [
    "CLYOTE_BIN",
    "CLYOTE_OPS_BIN",
    "CLYOTE_MCP_BIN",
    "CLYOTE_TRANSFORM_BIN",
    "CLYOTE_ENRICH_BIN",
];

fn run(program: &Path, args: &[&str], environment: &[(&str, &str)]) -> Output {
    let mut command = Command::new(program);
    command.args(args).stdin(Stdio::null());
    for name in OVERRIDES {
        command.env_remove(name);
    }
    command.envs(environment.iter().copied());
    command.output().expect("the binary starts")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// A directory of its own under the target directory, on the same file system as the binary.
fn scratch(name: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("dispatch-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a scratch directory");
    directory
}

/// The surfaces this build holds, each by its word.
fn held() -> Vec<&'static str> {
    [
        ("transform", cfg!(feature = "transform")),
        ("enrich", cfg!(feature = "enrich")),
        ("ops", cfg!(feature = "ops")),
        ("mcp", cfg!(feature = "mcp")),
    ]
    .into_iter()
    .filter_map(|(word, held)| held.then_some(word))
    .collect()
}

/// A binary that no other executable is beside: the same file under `name`, linked, not copied.
fn alone(directory: &Path, name: &str) -> PathBuf {
    let path = directory.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    std::fs::hard_link(BINARY, &path).expect("a hard link to the binary");
    path
}

#[test]
fn each_word_runs_its_surface_with_no_other_executable_beside() {
    let directory = scratch("words");
    let clyote = alone(&directory, "clyote");
    assert_eq!(
        text(&run(&clyote, &["--version"], &[]).stdout),
        format!("clyote {VERSION}\n")
    );
    // `transform` is not a word a person types: the verbs of `clyote` run a transform stage.
    for word in held().into_iter().filter(|word| *word != "transform") {
        let output = run(&clyote, &[word, "--version"], &[]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{word}: {}",
            text(&output.stderr)
        );
        assert_eq!(
            text(&output.stdout),
            format!("clyote {word} {VERSION}\n"),
            "{word}"
        );
        // A usage refusal names the command as it is typed, not the file that was started.
        let refused = run(&clyote, &[word, "--no-such-flag"], &[]);
        assert_eq!(refused.status.code(), Some(64), "{word}");
        assert!(
            text(&refused.stderr).contains(&format!("Run 'clyote {word} help'")),
            "{word}: {}",
            text(&refused.stderr)
        );
    }
}

#[test]
fn a_file_named_after_a_surface_is_still_the_whole_command() {
    let directory = scratch("names");
    let renamed = alone(&directory, "clyote-ops");
    let output = run(&renamed, &["--version"], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), format!("clyote {VERSION}\n"));
}

#[test]
fn a_command_only_a_child_runs_is_unknown_when_typed() {
    let directory = scratch("child-only");
    let clyote = alone(&directory, "clyote");
    for (line, word) in [
        (&["ops", "export"][..], "export"),
        (&["enrich", "plan"][..], "plan"),
    ] {
        let output = run(&clyote, line, &[]);
        assert_eq!(output.status.code(), Some(64), "{line:?}");
        assert!(
            text(&output.stderr).contains(&format!("unrecognized subcommand '{word}'")),
            "{}",
            text(&output.stderr)
        );
    }
}

#[test]
fn a_variable_still_names_another_executable_for_a_word() {
    let directory = scratch("override");
    let clyote = alone(&directory, "clyote");
    let absent = directory.join("absent-ops");
    let output = run(
        &clyote,
        &["ops", "help"],
        &[("CLYOTE_OPS_BIN", &absent.display().to_string())],
    );
    assert_eq!(output.status.code(), Some(2));
    assert!(
        text(&output.stderr).starts_with("CLY-COMPANION-NOT-FOUND: CLYOTE_OPS_BIN names"),
        "{}",
        text(&output.stderr)
    );
}

// Only a build that holds every surface has no companion to speak of.
#[cfg(all(feature = "transform", feature = "enrich"))]
#[test]
fn help_lists_one_command_tree_with_no_companion_section() {
    let directory = scratch("help");
    let clyote = alone(&directory, "clyote");
    let output = run(&clyote, &["help"], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let printed = text(&output.stdout);
    assert!(!printed.contains("Companion tools"), "{printed}");
    for word in ["create", "run", "enrich", "ops", "mcp"] {
        assert!(
            printed
                .lines()
                .any(|line| line.split_whitespace().next() == Some(word)),
            "{word}:\n{printed}"
        );
    }
}

/// The server runs `clyote` as a child, the file it is itself: it needs no other executable.
#[cfg(feature = "mcp")]
#[test]
fn the_mcp_server_finds_every_command_in_its_own_executable() {
    let directory = scratch("mcp");
    let clyote = alone(&directory, "clyote");
    let workdir = directory.join("work");
    std::fs::create_dir(&workdir).expect("a working directory");
    let output = run(
        &clyote,
        &["mcp", "--workdir", &workdir.display().to_string()],
        &[],
    );
    // The client's end of input ends the server.
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let line = text(&output.stderr);
    assert!(line.contains("; clyote built in;"), "{line}");
    // The transform stages have no command a person types, so the line does not name one.
    for (part, held) in [
        ("transform stage", cfg!(feature = "transform")),
        ("clyote enrich", cfg!(feature = "enrich")),
        ("clyote ops", cfg!(feature = "ops")),
    ] {
        let expected = if held { "built in" } else { "not found" };
        assert!(line.contains(&format!("; {part} {expected};")), "{line}");
    }
}

/// `help --json` is the complete list: the commands of each surface the binary holds are in it,
/// under the surface's word, and not only the forwarding command.
#[cfg(all(feature = "transform", feature = "enrich", feature = "ops"))]
#[test]
fn help_json_lists_the_commands_of_every_surface() {
    let directory = scratch("help-json");
    let clyote = alone(&directory, "clyote");
    let output = run(&clyote, &["help", "--json"], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let tree: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    let commands: Vec<(String, bool)> = tree["commands"]
        .as_array()
        .expect("commands")
        .iter()
        .map(|entry| {
            let words: Vec<&str> = entry["path"]
                .as_array()
                .expect("path")
                .iter()
                .filter_map(serde_json::Value::as_str)
                .collect();
            (words.join(" "), entry["experimental"] == true)
        })
        .collect();
    for (command, experimental) in [
        ("run pipeline", false),
        ("serve token-digest", false),
        ("export pipeline", false),
        ("enrich evaluate pipeline", true),
        ("ops clean pipeline", false),
        ("ops expire snapshots pipeline", false),
    ] {
        assert!(
            commands.contains(&(command.to_owned(), experimental)),
            "{command}: {commands:?}"
        );
    }

    assert!(
        !commands
            .iter()
            .any(|(command, _)| command.starts_with("transform") || command == "enrich run"),
        "{commands:?}"
    );

    let one = run(&clyote, &["help", "ops", "clean", "--json"], &[]);
    assert_eq!(one.status.code(), Some(0), "{}", text(&one.stderr));
    let one: serde_json::Value = serde_json::from_slice(&one.stdout).expect("JSON");
    assert_eq!(one["commands"].as_array().expect("commands").len(), 1);

    // The global options a surface does not take are named on its commands, and on no other.
    let refused = |words: &[&str]| {
        tree["commands"]
            .as_array()
            .expect("commands")
            .iter()
            .find(|entry| entry["path"] == serde_json::json!(words))
            .unwrap_or_else(|| panic!("no command {words:?}"))["refused_global_arguments"]
            .clone()
    };
    assert_eq!(
        refused(&["ops", "clean", "pipeline"]),
        serde_json::json!(["--log-format", "--verbose", "--config-location"])
    );
    assert_eq!(refused(&["run", "pipeline"]), serde_json::Value::Null);
}

/// `help <surface> …` prints what `<surface> … --help` prints, at every depth.
#[cfg(all(feature = "enrich", feature = "ops", feature = "mcp"))]
#[test]
fn help_of_a_surface_command_is_its_own_help() {
    let directory = scratch("surface-help");
    let clyote = alone(&directory, "clyote");
    for words in [
        &["ops"][..],
        &["ops", "clean"],
        &["ops", "audit", "history"],
        &["enrich"],
        &["enrich", "evaluate"],
        &["enrich", "release", "budget"],
        &["mcp"],
        &["mcp", "install"],
    ] {
        let asked = run(&clyote, &[&["help"][..], words].concat(), &[]);
        assert_eq!(
            asked.status.code(),
            Some(0),
            "{words:?}: {}",
            text(&asked.stderr)
        );
        let own = run(&clyote, &[words, &["--help"][..]].concat(), &[]);
        assert_eq!(text(&asked.stdout), text(&own.stdout), "{words:?}");
    }
}

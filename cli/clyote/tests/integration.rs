//! The `clyote` executable, run: each command surface in the one binary, by its word and by the
//! name the binary is run under.

#[path = "documentation_commands.rs"]
mod documentation_commands;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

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
    for word in held() {
        let output = run(&clyote, &[word, "--version"], &[]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{word}: {}",
            text(&output.stderr)
        );
        assert_eq!(
            text(&output.stdout),
            format!("clyote-{word} {VERSION}\n"),
            "{word}"
        );
    }
}

#[test]
fn the_name_of_a_companion_runs_that_surface() {
    let directory = scratch("names");
    for word in held() {
        let name = format!("clyote-{word}");
        let alias = alone(&directory, &name);
        let output = run(&alias, &["--version"], &[]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{word}: {}",
            text(&output.stderr)
        );
        assert_eq!(
            text(&output.stdout),
            format!("{name} {VERSION}\n"),
            "{word}"
        );
        // A usage line names the surface, not the file the process was started from.
        let refused = run(&alias, &["--no-such-flag"], &[]);
        assert_eq!(refused.status.code(), Some(64), "{word}");
        assert!(
            text(&refused.stderr).contains(&format!("Run '{name} help'")),
            "{word}: {}",
            text(&refused.stderr)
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

#[cfg(all(feature = "transform", feature = "enrich"))]
#[test]
fn help_lists_the_companions_as_built_in() {
    let directory = scratch("help");
    let clyote = alone(&directory, "clyote");
    let output = run(&clyote, &["help"], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let printed = text(&output.stdout);
    for word in ["transform", "enrich"] {
        assert!(
            printed.lines().any(|line| {
                line.contains(&format!("clyote-{word}"))
                    && line.contains("built into clyote")
                    && line.contains(&format!("run `clyote {word} help`"))
            }),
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
    for (word, held) in [
        ("transform", cfg!(feature = "transform")),
        ("enrich", cfg!(feature = "enrich")),
        ("ops", cfg!(feature = "ops")),
    ] {
        let expected = if held { "built in" } else { "not found" };
        assert!(
            line.contains(&format!("clyote-{word} {expected};")),
            "{line}"
        );
    }
}

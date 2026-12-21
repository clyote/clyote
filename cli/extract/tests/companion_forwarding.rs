//! A `clyote` that does not hold a command surface hands `clyote transform`, `clyote enrich`,
//! `clyote ops` and `clyote mcp` to the executable of the same name beside it: the arguments after the
//! word, the standard streams, the environment and the exit code are the sibling's. A sibling that is
//! missing or of another release is refused before it runs, and `PATH` is never searched.
//!
//! Each test installs, as `clyote`, a copy of the extractor's own executable, which holds no other
//! surface, in a folder of its own with fake siblings beside it: shell scripts that answer the identity
//! probe and then print what they were given. The product binary, which holds the surfaces, is
//! covered by the tests of `cli/clyote`.
#![cfg(unix)]

use std::fs;
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

/// The four words, and the executable each one starts.
const WORDS: [(&str, &str, &str); 4] = [
    ("transform", "clyote-transform", "CLYOTE_TRANSFORM_BIN"),
    ("enrich", "clyote-enrich", "CLYOTE_ENRICH_BIN"),
    ("ops", "clyote-ops", "CLYOTE_OPS_BIN"),
    ("mcp", "clyote-mcp", "CLYOTE_MCP_BIN"),
];

/// What a fake sibling does after it has answered the identity probe: it prints the number of
/// arguments, each argument, the serve token it inherited and a marker variable, copies standard
/// input and prints a line on standard error, then exits with the code in `FAKE_EXIT`.
const ECHO: &str = r#"printf 'args:%s\n' "$#"
for argument in "$@"; do printf 'arg:%s\n' "$argument"; done
printf 'token:%s\n' "$CLYOTE_SERVE_AUTH_TOKEN"
printf 'marker:%s\n' "$FAKE_MARKER"
while IFS= read -r line; do printf 'stdin:%s\n' "$line"; done
echo 'sibling-stderr' >&2
exit "${FAKE_EXIT:-0}"
"#;

/// Runs `program`, which writes a file that a test then executes, with `input` as its standard
/// input. The writing is left to a process of its own so that the test process never holds such a
/// file open for writing: the tests run on threads that start processes, a child forked while the
/// descriptor was open would keep it until it execs, and executing the file in that window fails
/// with "text file busy".
fn write_apart(mut program: Command, input: &str) {
    program.stdin(Stdio::piped());
    let mut child = program.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success(), "{program:?}");
}

/// The command the executable `name` runs, which it reports as its product: `clyote ops` for
/// `clyote-ops`.
fn command_of(name: &str) -> String {
    name.replacen('-', " ", 1)
}

struct Install(PathBuf);

impl Install {
    /// A new folder with a `clyote` without the other surfaces in `bin/`.
    fn new(name: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "forwarding-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        fs::create_dir_all(dir.join("bin")).unwrap();
        // `current_exe` is the path with every link resolved, and a test compares paths with it.
        let dir = fs::canonicalize(dir).unwrap();
        let copy = dir.join("bin/clyote");
        let binary = env!("CARGO_BIN_EXE_clyote-extract");
        // A hard link costs nothing and still runs as `bin/clyote`; a folder on another device copies.
        if fs::hard_link(binary, &copy).is_err() {
            let mut cp = Command::new("cp");
            cp.arg(binary).arg(&copy);
            write_apart(cp, "");
        }
        Self(dir)
    }

    fn bin(&self) -> PathBuf {
        self.0.join("bin")
    }

    /// A sibling named `name` in `dir` that reports `product` at `version`, then runs `body`.
    fn script(&self, dir: &Path, name: &str, product: &str, version: &str, body: &str) -> PathBuf {
        fs::create_dir_all(dir).unwrap();
        let path = dir.join(name);
        let mut shell = Command::new("/bin/sh");
        shell
            .args(["-c", r#"cat > "$1" && chmod 755 "$1""#, "sh"])
            .arg(&path);
        write_apart(
            shell,
            &format!(
                "#!/bin/sh\nif [ \"$1\" = '--version' ] && [ \"$2\" = '--json' ]; then echo '{{\"product\":\"{product}\",\"version\":\"{version}\"}}'; exit 0; fi\nif [ \"$1\" = '--version' ]; then echo '{product} {version}'; exit 0; fi\n{body}"
            ),
        );
        path
    }

    /// The sibling `name` beside `clyote`, of this release, running `body`.
    fn sibling(&self, name: &str, body: &str) -> PathBuf {
        self.script(
            &self.bin(),
            name,
            &command_of(name),
            env!("CARGO_PKG_VERSION"),
            body,
        )
    }

    /// `clyote` of this install with an empty `PATH` and none of the override variables.
    fn clyote(&self, args: &[&str]) -> Command {
        let mut command = Command::new(self.bin().join("clyote"));
        command.args(args).env("PATH", "");
        for (_, _, variable) in WORDS {
            command.env_remove(variable);
        }
        command
    }
}

impl Drop for Install {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn run_with_input(mut command: Command, input: &str) -> Output {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn each_word_starts_the_sibling_beside_clyote_with_the_arguments_after_it() {
    let install = Install::new("beside");
    for (word, binary, _) in WORDS {
        install.sibling(binary, ECHO);
        let output = install
            .clyote(&[word, "run", "--pipeline", "p.yaml"])
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(0),
            "{word}: {}",
            text(&output.stderr)
        );
        assert_eq!(
            text(&output.stdout),
            "args:3\narg:run\narg:--pipeline\narg:p.yaml\ntoken:\nmarker:\n",
            "{word}"
        );
    }
}

#[test]
fn a_word_with_no_arguments_starts_the_sibling_with_none() {
    let install = Install::new("bare");
    for (word, binary, _) in WORDS {
        install.sibling(binary, ECHO);
        let output = install.clyote(&[word]).output().unwrap();
        assert_eq!(output.status.code(), Some(0), "{word}");
        assert!(text(&output.stdout).starts_with("args:0\n"), "{word}");
    }
}

#[test]
fn arguments_streams_and_environment_reach_the_sibling_untouched() {
    let install = Install::new("passthrough");
    install.sibling("clyote-transform", ECHO);
    // Options, an empty argument, spaces, quotes and `--help` all travel as written: the sibling, not
    // `clyote`, reads them.
    let arguments = [
        "transform",
        "--json",
        "--log-level=debug",
        "",
        "two words",
        "it's \"quoted\"",
        "--help",
        "-q",
        "--",
        "--version",
    ];
    let mut command = install.clyote(&arguments);
    command
        .env("CLYOTE_SERVE_AUTH_TOKEN", "a-token-the-sibling-must-see")
        .env("FAKE_MARKER", "set-by-the-caller");
    let output = run_with_input(command, "first\nsecond\n");
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let mut expected = format!("args:{}\n", arguments.len() - 1);
    for argument in &arguments[1..] {
        expected.push_str(&format!("arg:{argument}\n"));
    }
    expected.push_str(
        "token:a-token-the-sibling-must-see\nmarker:set-by-the-caller\nstdin:first\nstdin:second\n",
    );
    assert_eq!(text(&output.stdout), expected);
    // Standard error is the sibling's alone: `clyote` wrote nothing before it.
    assert_eq!(text(&output.stderr), "sibling-stderr\n");
}

#[test]
fn the_exit_code_of_the_sibling_is_the_exit_code_of_the_command() {
    let install = Install::new("exit-codes");
    for (word, binary, _) in WORDS {
        install.sibling(binary, ECHO);
        for code in [0, 1, 2, 3, 4, 64, 75, 101] {
            let output = install
                .clyote(&[word, "run"])
                .env("FAKE_EXIT", code.to_string())
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(code), "{word} {code}");
        }
    }
}

#[test]
fn a_signal_that_ends_the_sibling_ends_the_command_the_same_way() {
    // The process is replaced, not waited for: nothing of `clyote` stays to turn the signal into an
    // exit code.
    let install = Install::new("signal");
    install.sibling("clyote-ops", "kill -TERM $$\nsleep 5\n");
    let output = install.clyote(&["ops", "gc"]).output().unwrap();
    assert_eq!(output.status.signal(), Some(15), "{:?}", output.status);
    assert_eq!(output.status.code(), None);
}

#[test]
fn the_override_variable_names_the_only_candidate() {
    let install = Install::new("override");
    install.sibling("clyote-transform", "echo beside\n");
    let pinned = install.script(
        &install.0.join("elsewhere"),
        "pinned-transform",
        "clyote-transform",
        env!("CARGO_PKG_VERSION"),
        "echo pinned\n",
    );
    let output = install
        .clyote(&["transform", "run"])
        .env("CLYOTE_TRANSFORM_BIN", &pinned)
        .output()
        .unwrap();
    assert_eq!(text(&output.stdout), "pinned\n");

    // A variable that names no executable file does not fall back to the file beside `clyote`.
    let absent = install.0.join("elsewhere/absent");
    let refused = install
        .clyote(&["transform", "run"])
        .env("CLYOTE_TRANSFORM_BIN", &absent)
        .output()
        .unwrap();
    assert_eq!(refused.status.code(), Some(2));
    assert!(refused.stdout.is_empty(), "{}", text(&refused.stdout));
    let stderr = text(&refused.stderr);
    assert!(stderr.starts_with("CLY-COMPANION-NOT-FOUND: "), "{stderr}");
    assert!(stderr.contains("CLYOTE_TRANSFORM_BIN names"), "{stderr}");

    let relative = install
        .clyote(&["transform", "run"])
        .env("CLYOTE_TRANSFORM_BIN", "clyote-transform")
        .output()
        .unwrap();
    assert_eq!(relative.status.code(), Some(2));
    assert!(text(&relative.stderr).contains("not an absolute path"));
}

#[test]
fn a_missing_sibling_is_refused_with_where_it_looked_and_how_to_override() {
    let install = Install::new("missing");
    // A decoy of the right name on `PATH` must not run: the lookup never reads it.
    let decoy = install.script(
        &install.0.join("decoy"),
        "clyote-ops",
        "clyote-ops",
        env!("CARGO_PKG_VERSION"),
        "echo decoy-ran\n",
    );
    for (word, binary, variable) in WORDS {
        let output = install
            .clyote(&[word, "run"])
            .env("PATH", decoy.parent().unwrap())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{word}");
        assert!(output.stdout.is_empty(), "{word}: {}", text(&output.stdout));
        let stderr = text(&output.stderr);
        assert!(stderr.starts_with("CLY-COMPANION-NOT-FOUND: "), "{stderr}");
        assert!(stderr.contains(&format!("{variable}: not set")), "{stderr}");
        assert!(
            stderr.contains(&format!(
                "beside caller: {}",
                install.bin().join(binary).display()
            )),
            "{stderr}"
        );
        assert!(!stderr.contains("decoy-ran"), "{stderr}");
        // The hint is one line of at most 160 characters that says what to install and what to set.
        let hint = stderr.lines().last().unwrap();
        assert!(hint.chars().count() <= 160, "{hint}");
        assert!(
            hint.contains(&command_of(binary)) && hint.contains(variable),
            "{hint}"
        );
    }
}

#[test]
fn a_sibling_of_another_release_is_refused_before_it_runs() {
    let install = Install::new("skew");
    for (word, binary, variable) in WORDS {
        install.script(
            &install.bin(),
            binary,
            &command_of(binary),
            "0.0.1-other",
            "echo sibling-ran\n",
        );
        let output = install.clyote(&[word, "run"]).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{word}");
        assert!(output.stdout.is_empty(), "{word}: {}", text(&output.stdout));
        let stderr = text(&output.stderr);
        assert!(
            stderr.starts_with("CLY-COMPANION-INCOMPATIBLE: "),
            "{stderr}"
        );
        assert!(
            stderr.contains(&format!("reported {binary} 0.0.1-other")),
            "{stderr}"
        );
        assert!(stderr.contains(variable), "{stderr}");
    }
}

#[test]
fn an_option_before_the_word_is_a_usage_error_and_starts_nothing() {
    let install = Install::new("option-first");
    install.sibling("clyote-transform", "echo sibling-ran\n");
    let output = install
        .clyote(&["--quiet", "transform", "run"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(64));
    assert!(output.stdout.is_empty(), "{}", text(&output.stdout));
    assert!(
        text(&output.stderr).contains(
            "error: options written before `transform` are not passed to clyote transform; write them after the word, as in `clyote transform --json`\n"
        ),
        "{}",
        text(&output.stderr)
    );

    let json = install
        .clyote(&["--json", "mcp", "--workdir", "."])
        .output()
        .unwrap();
    assert_eq!(json.status.code(), Some(64));
    let refusal: serde_json::Value = serde_json::from_str(&text(&json.stderr)).unwrap();
    assert_eq!(refusal["error"], "usage");
    assert_eq!(refusal["help"], serde_json::json!(["mcp"]));
}

#[test]
fn the_four_commands_are_listed_in_the_help_without_a_sibling() {
    let install = Install::new("help");
    let top = install.clyote(&["--help"]).output().unwrap();
    assert_eq!(top.status.code(), Some(0));
    let stdout = text(&top.stdout);
    let commands: Vec<&str> = stdout
        .lines()
        .skip_while(|line| *line != "Commands:")
        .skip(1)
        .take_while(|line| line.starts_with("  "))
        .collect();
    for (word, binary, _) in WORDS {
        assert!(
            commands
                .iter()
                .any(|line| line.split_whitespace().next() == Some(word)),
            "`{word}` is not listed:\n{stdout}"
        );
        assert!(
            stdout.contains(&format!("`{binary}`")),
            "{binary}:\n{stdout}"
        );
    }
    // `help <word>` describes the forwarding command itself, and needs no sibling.
    let described = install.clyote(&["help", "transform"]).output().unwrap();
    assert_eq!(
        described.status.code(),
        Some(0),
        "{}",
        text(&described.stderr)
    );
    assert!(text(&described.stdout).contains("Usage: clyote transform"));
}

#[test]
fn help_of_the_word_is_the_help_of_the_sibling() {
    let install = Install::new("sibling-help");
    install.sibling("clyote-enrich", ECHO);
    let output = install.clyote(&["enrich", "--help"]).output().unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(text(&output.stdout).starts_with("args:1\narg:--help\n"));
}

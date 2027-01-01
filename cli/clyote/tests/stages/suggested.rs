//! The commands a run suggests, typed as they are printed: from another folder than the project's,
//! which `--config-location` names, and of a Pipeline whose stage has the name of a stream.

use std::process::Stdio;

use super::{BINARY, Bundle};

/// The bundle as the Pipeline `pokes`, with its stage `renamed` called `items`, as its stream is.
fn ambiguous(name: &str, sql: &str, name_type: &str, renamed: &str) -> Bundle {
    let bundle = Bundle::new(name, sql, name_type, "");
    let folder = bundle.dir.join("pipelines");
    std::fs::rename(folder.join("items"), folder.join("pokes")).expect("rename");
    let path = folder.join("pokes/pipeline.yaml");
    let text = std::fs::read_to_string(&path).expect("the pipeline");
    let text = text
        .replace("\nid: items\n", "\nid: pokes\n")
        .replace(&format!("\n  {renamed}:\n"), "\n  items:\n")
        .replace(&format!("{{pipeline: {renamed}--"), "{pipeline: items--");
    std::fs::write(&path, text).expect("write");
    std::fs::create_dir_all(bundle.dir.join("else where")).expect("a folder");
    bundle
}

/// Types `line` in a shell in a folder that is no project, and returns the exit code and what it
/// printed.
fn paste(bundle: &Bundle, line: &str) -> (Option<i32>, String) {
    let script = format!("clyote() {{ '{BINARY}' \"$@\"; }}\n{line}");
    let mut shell = std::process::Command::new("sh");
    shell
        .args(["-c", &script])
        .current_dir(bundle.dir.join("else where"))
        .env("HOME", &bundle.dir)
        .stdin(Stdio::null());
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("CLYOTE_") {
            shell.env_remove(name);
        }
    }
    let output = shell.output().expect("a shell");
    let said =
        [output.stdout, output.stderr].map(|text| String::from_utf8_lossy(&text).into_owned());
    (output.status.code(), said.concat())
}

/// The command `said` has after `before`: up to the backtick that ends it, or the end of the line.
fn after<'a>(said: &'a str, before: &str) -> &'a str {
    let (_, rest) = said
        .split_once(before)
        .unwrap_or_else(|| panic!("no `{before}` in {said}"));
    let line = rest.lines().next().unwrap_or_default();
    let command = line.split('`').next().unwrap_or_default().trim();
    assert!(command.starts_with("clyote "), "{command}: {said}");
    command
}

const RUN: &str = "clyote run pipeline pokes --config-location=..";

#[test]
fn the_commands_a_run_suggests_work_when_they_are_pasted() {
    let bundle = ambiguous(
        "suggested",
        "SELECT id, name FROM items",
        "string",
        "species-stage",
    );
    let (code, said) = paste(&bundle, RUN);
    assert_eq!(code, Some(0), "{said}");
    // What the calls of the stage that waits cost.
    let command = after(&said, "the cost with `");
    let (code, planned) = paste(&bundle, command);
    assert_eq!(code, Some(0), "{command}: {planned}");
    assert!(planned.contains("2 model call(s)"), "{command}: {planned}");

    // A stage alone that finds nothing new names the step before it.
    let (code, said) = paste(
        &bundle,
        "clyote run pipeline pokes.transform.items --config-location=..",
    );
    assert_eq!(code, Some(0), "{said}");
    let command = after(&said, "run it first: ");
    let (code, extracted) = paste(&bundle, command);
    assert_eq!(code, Some(0), "{command}: {extracted}");
}

#[test]
fn the_commands_of_a_sample_work_when_they_are_pasted() {
    let bundle = ambiguous(
        "suggested-sample",
        "SELECT id, name FROM items",
        "string",
        "species-stage",
    );
    let (code, said) = paste(
        &bundle,
        "clyote query pipeline pokes --sample --config-location=.. 'SELECT 1'",
    );
    assert_eq!(code, Some(2), "{said}");
    let command = after(&said, "Make one: `");
    let (code, said) = paste(&bundle, command);
    assert_eq!(code, Some(0), "{command}: {said}");
    let query = after(&said, "Next: ");
    let (code, rows) = paste(&bundle, query);
    assert_eq!(code, Some(0), "{query}: {rows}");
    assert!(rows.contains("bulbasaur"), "{query}: {rows}");
    let line = said
        .lines()
        .find(|line| line.starts_with("These rows are kept"))
        .unwrap_or_else(|| panic!("no line on what is kept: {said}"));
    let remove = after(line, "`");
    let (code, removed) = paste(&bundle, &format!("{remove} --yes"));
    assert_eq!(code, Some(0), "{remove}: {removed}");
}

/// The stage that failed is run again by its step and its name, which alone is the stream too.
#[test]
fn the_command_that_runs_a_failed_stage_again_names_the_stage() {
    let bundle = ambiguous(
        "suggested-failed",
        "SELECT id, CAST(name AS BIGINT) AS name FROM items",
        "integer",
        "species-stage",
    );
    let (code, said) = paste(&bundle, RUN);
    assert_eq!(code, Some(3), "{said}");
    let command = after(&said, "then run the stage: ");
    let sql = bundle.dir.join("pipelines/pokes/sql/species.sql");
    std::fs::write(sql, "SELECT id, CAST(id AS BIGINT) AS name FROM items").expect("write");
    let (code, said) = paste(&bundle, command);
    assert_eq!(code, Some(0), "{command}: {said}");
    assert!(
        said.contains("Stage items (transform): succeeded"),
        "{command}: {said}"
    );
}

/// An enrich stage called as the stream is: what its calls cost, and how to let it run.
#[test]
fn the_commands_of_an_enrich_stage_name_the_stage() {
    let bundle = ambiguous(
        "suggested-enrich",
        "SELECT id, name FROM items",
        "string",
        "species-notes",
    );
    let (code, said) = paste(&bundle, RUN);
    assert_eq!(code, Some(0), "{said}");
    let command = after(&said, "the cost with `");
    let (code, planned) = paste(&bundle, command);
    assert_eq!(code, Some(0), "{command}: {planned}");
    assert!(planned.contains("2 model call(s)"), "{command}: {planned}");

    let alone = "clyote run pipeline pokes.enrich.items --config-location=..";
    let (code, said) = paste(&bundle, &format!("{alone} --yes"));
    assert_eq!(code, Some(64), "{said}");
    let command = after(&said, "with `--with-enrich`: ");
    let (code, said) = paste(&bundle, command);
    assert_eq!(code, Some(0), "{command}: {said}");
    assert!(
        said.contains("Stage items (enrich): succeeded"),
        "{command}: {said}"
    );
}

/// The draft of a taxonomy is a file of the project: `enrich propose` looks no name up in a config
/// location, so the command names the file.
#[test]
fn the_command_that_drafts_the_labels_finds_the_pipeline() {
    let bundle = ambiguous(
        "suggested-labels",
        "SELECT id, name FROM items",
        "string",
        "species-notes",
    );
    let path = bundle.dir.join("pipelines/pokes/pipeline.yaml");
    let text = std::fs::read_to_string(&path).expect("the pipeline");
    let (before, rest) = text
        .split_once("            taxonomy: {")
        .expect("a taxonomy");
    let (_, after_it) = rest
        .split_once("            on_version_change")
        .expect("what follows");
    let open = format!(
        "{before}            taxonomy: {{file: taxonomies/kind.yaml}}\n            on_version_change{after_it}"
    );
    std::fs::write(&path, open).expect("write");
    let (code, said) = paste(&bundle, RUN);
    assert_eq!(code, Some(0), "{said}");
    let command = after(&said, "needs approved labels for kind: ");
    let (command, _) = command.split_once(" (").expect("the end of the command");
    let (_, planned) = paste(&bundle, &format!("{command} --plan"));
    assert!(
        !planned.contains("no pipeline named"),
        "{command}: {planned}"
    );
    assert!(
        !planned.contains("is a stage and a stream"),
        "{command}: {planned}"
    );
}

/// The one word of a secret that every address below holds in a form of its own.
const SECRET: &str = "SECRETPW";

/// Runs `line` with `location` as the option, then as the variable that a command gives the ones it
/// starts, and returns what each said.
fn said_with(bundle: &Bundle, line: &str, location: &str) -> [(Option<i32>, String); 2] {
    [
        paste(bundle, &format!("{line} --config-location='{location}'")),
        paste(
            bundle,
            &format!("export CLYOTE_CONFIG_LOCATION_OPTION='{location}'\n{line}"),
        ),
    ]
}

/// A Pipeline given as a file asks nothing of the location, so an address that would be refused is
/// met only where a command is suggested.
#[test]
fn a_suggested_command_never_holds_the_secret_of_a_location() {
    let bundle = ambiguous(
        "suggested-secret",
        "SELECT id, name FROM items",
        "string",
        "species-stage",
    );
    let sample = "clyote run pipeline ../pipelines/pokes/pipeline.yaml --sample";
    for location in [
        "postgres://me:SECRETPW@db.example/x",
        "postgres://db.example/x?username=me&password_secret=SECRETPW",
        "s3://bucket/x?X-Amz-Signature=SECRETPW",
        "me:SECRETPW@db.example/x",
    ] {
        for (code, said) in said_with(&bundle, sample, location) {
            assert_eq!(code, Some(0), "{location}: {said}");
            assert!(!said.contains(SECRET), "{location}: {said}");
            let query = after(&said, "Next: ");
            let (code, rows) = paste(&bundle, query);
            assert_eq!(code, Some(0), "{query}: {rows}");
        }
    }
    // The run itself, with its stages and as a program reads it.
    let location = "postgres://me:SECRETPW@db.example/x";
    for line in [
        "clyote run pipeline ../pipelines/pokes/pipeline.yaml",
        "clyote run pipeline ../pipelines/pokes/pipeline.yaml --plan",
        "clyote run pipeline ../pipelines/pokes/pipeline.yaml --json",
        "clyote query pipeline ../pipelines/pokes/pipeline.yaml",
    ] {
        for (code, said) in said_with(&bundle, line, location) {
            assert_eq!(code, Some(0), "{line}: {said}");
            assert!(!said.contains(SECRET), "{line}: {said}");
        }
    }
    for (code, said) in said_with(&bundle, sample, "..") {
        assert_eq!(code, Some(0), "{said}");
        let query = after(&said, "Next: ");
        assert!(query.contains(" --config-location=.."), "{query}");
    }
}

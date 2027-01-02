use std::ffi::OsString;

use clap::{Arg, ArgAction, Command};

use super::{CLYOTE, full_form, rewrite, written};

/// A tree of the shape of the program's: enough of it to read options by their arity.
fn tree() -> Command {
    let flag = |name: &'static str| Arg::new(name).long(name).action(ArgAction::SetTrue);
    let value = |name: &'static str| Arg::new(name).long(name).action(ArgAction::Set);
    let select = || {
        Arg::new("select")
            .short('s')
            .long("select")
            .num_args(1..)
            .action(ArgAction::Append)
    };
    let kind = |name: &'static str| {
        let command = Command::new(name)
            .arg(Arg::new("name"))
            .arg(select())
            .arg(flag("sample"))
            .arg(flag("all"))
            .arg(value("show"))
            .arg(value("limit"))
            .arg(value("stage"))
            .arg(value("pipeline"))
            .arg(value("memory-limit-bytes"));
        if name == "source" {
            command.alias("manifest")
        } else {
            command
        }
    };
    let verb = |name: &'static str, kinds: &[&'static str]| {
        Command::new(name).subcommands(kinds.iter().map(|name| kind(name)))
    };
    Command::new("clyote")
        .arg(flag("json").global(true))
        .arg(value("log-level").global(true))
        .subcommand(verb("run", &["pipeline", "source"]))
        .subcommand(verb("sample", &["pipeline", "source"]))
        .subcommand(verb("query", &["pipeline", "source"]))
        .subcommand(verb("status", &["pipeline"]))
        .subcommand(verb("validate", &["pipeline", "source", "project"]).arg(value("pipeline")))
        .subcommand(
            verb("detect", &[])
                .subcommand(verb("pagination", &["source"]))
                .subcommand(
                    verb("schema", &["source"])
                        .arg(value("pages"))
                        .arg(value("stream")),
                ),
        )
        .subcommand(verb("list", &[]).subcommand(Command::new("updates")))
        .subcommand(Command::new("help").arg(Arg::new("command").num_args(0..)))
        .subcommand(
            verb("serve", &["pipeline", "project"]).subcommand(Command::new("token-digest")),
        )
}

fn words(line: &str) -> Vec<OsString> {
    line.split(' ').map(OsString::from).collect()
}

fn of(line: &str, pipelines: &[&str]) -> Result<(String, bool), String> {
    let named = |name: &str| pipelines.contains(&name);
    rewrite(&words(line), "clyote", &tree(), &CLYOTE, &named).map(|found| {
        let line: Vec<String> = found
            .args
            .iter()
            .map(|word| word.to_string_lossy().into_owned())
            .collect();
        (line.join(" "), found.old)
    })
}

fn new(line: &str) {
    assert_eq!(of(line, &[]), Ok((line.to_owned(), false)), "{line}");
}

fn old(line: &str, full: &str) {
    assert_eq!(of(line, &[]), Ok((full.to_owned(), true)), "{line}");
}

#[test]
fn the_new_form_stays_as_written() {
    for line in [
        "clyote run pipeline orders",
        "clyote run source pokeapi --sample",
        "clyote --json run pipeline orders",
        "clyote sample source pokeapi",
        "clyote query pipeline orders SELECT",
        "clyote validate",
        "clyote validate --json",
        "clyote validate source pokeapi",
        "clyote validate manifest pokeapi",
        "clyote detect pagination source pokeapi",
        "clyote serve token-digest",
        "clyote serve project serve.yaml",
        "clyote run --help",
        "clyote run -h --json",
        "clyote validate --pipeline pipeline.yaml",
        "clyote validate --json --pipeline=pipeline.yaml",
    ] {
        new(line);
    }
}

#[test]
fn a_name_without_a_kind_means_what_it_meant() {
    old("clyote run orders", "clyote run pipeline orders");
    old(
        "clyote run --sample orders",
        "clyote run pipeline --sample orders",
    );
    old("clyote run -s a b", "clyote run pipeline -s a b");
    old("clyote run a b", "clyote run pipeline -s a b");
    old(
        "clyote --log-level debug run orders.transform",
        "clyote --log-level debug run pipeline orders.transform",
    );
    old("clyote run", "clyote run pipeline");
    old("clyote status", "clyote status pipeline");
    old("clyote validate orders", "clyote validate pipeline orders");
    old(
        "clyote validate -s orders",
        "clyote validate pipeline -s orders",
    );
    old(
        "clyote detect pagination pokeapi",
        "clyote detect pagination source pokeapi",
    );
    old("clyote serve", "clyote serve pipeline");
    old(
        "clyote run --memory-limit-bytes 1 --help",
        "clyote run pipeline --memory-limit-bytes 1 --help",
    );
}

#[test]
fn the_option_that_named_a_source_names_it_after_its_kind() {
    old(
        "clyote run --source pokeapi --sample",
        "clyote run source pokeapi --sample",
    );
    old(
        "clyote run --sample --source=pokeapi",
        "clyote run source pokeapi --sample",
    );
    old(
        "clyote sample --source pokeapi",
        "clyote sample source pokeapi --no-keep",
    );
    old(
        "clyote sample orders",
        "clyote sample pipeline orders --no-keep",
    );
    old(
        "clyote serve --serve-project serve.yaml",
        "clyote serve project serve.yaml",
    );
}

#[test]
fn a_kind_written_after_an_option_moves_to_its_place() {
    assert_eq!(
        of("clyote run --sample source pokeapi", &[]),
        Ok(("clyote run source --sample pokeapi".to_owned(), false))
    );
}

#[test]
fn several_names_of_a_run_are_one_selection() {
    assert_eq!(
        of("clyote run pipeline a b --sample", &[]),
        Ok(("clyote run pipeline --sample -s a b".to_owned(), false))
    );
}

#[test]
fn a_pipeline_named_like_a_kind_is_still_reached() {
    assert_eq!(
        of("clyote run source", &["source"]),
        Ok(("clyote run pipeline source".to_owned(), true))
    );
    assert_eq!(
        of("clyote status source", &["source"]),
        Ok(("clyote status pipeline source".to_owned(), true))
    );
    new("clyote run source");
    // `validate` had its words before there was any other.
    assert_eq!(
        of("clyote validate pipeline", &["pipeline"]),
        Ok(("clyote validate pipeline".to_owned(), false))
    );
    // Beside an option that names the pipeline, or asks for every one, the word stays the kind.
    for line in [
        "clyote run pipeline --pipeline pipelines/pipeline.yaml",
        "clyote run pipeline --all",
    ] {
        assert_eq!(
            of(line, &["pipeline"]),
            Ok((line.to_owned(), false)),
            "{line}"
        );
    }
}

#[test]
fn a_kind_a_command_does_not_take_is_refused_with_a_line_that_works() {
    let said = of("clyote status source orders", &["orders"]).unwrap_err();
    assert!(said.contains("`clyote status pipeline orders`"), "{said}");
    let said = of("clyote status source pokeapi", &[]).unwrap_err();
    assert!(said.contains("`clyote list pipelines`"), "{said}");
}

#[test]
fn sql_is_one_word() {
    let said = of("clyote query pipeline orders SELECT a FROM b", &["orders"]).unwrap_err();
    assert!(said.contains("`clyote query pipeline orders`"), "{said}");
    let line: Vec<OsString> = ["clyote", "query", "pipeline", "SELECT 1"]
        .map(OsString::from)
        .to_vec();
    let said = rewrite(&line, "clyote", &tree(), &CLYOTE, &|_| false).unwrap_err();
    assert!(said.contains("name the pipeline"), "{said}");
    // With no SQL the tables are listed, and a path with a space is still a path.
    let line: Vec<OsString> = ["clyote", "query", "pipeline", "My Data/pipeline.yaml"]
        .map(OsString::from)
        .to_vec();
    let found = rewrite(&line, "clyote", &tree(), &CLYOTE, &|_| false).unwrap();
    assert_eq!(found.args, line);
}

#[test]
fn a_command_that_takes_a_kind_says_which_when_none_is_written() {
    assert_eq!(written("run"), "run pipeline");
    assert_eq!(written("reset state"), "reset state pipeline");
    assert_eq!(written("show pipeline"), "show pipeline");
}

#[test]
fn the_full_form_of_a_sample_is_a_run() {
    let said = |line: &str| full_form("clyote", &words(line));
    assert_eq!(
        said("clyote sample source pokeapi"),
        "clyote run source pokeapi --sample"
    );
    assert_eq!(
        said("clyote sample pipeline orders --all"),
        "clyote run pipeline orders --all-records --sample"
    );
    assert_eq!(
        said("clyote sample pipeline orders --no-keep"),
        "clyote run pipeline orders --sample --no-keep"
    );
    // The samples that are removed are the noun.
    assert_eq!(
        said("clyote remove sample pipeline orders"),
        "clyote remove sample pipeline orders"
    );
}

#[test]
fn a_command_that_had_other_words_is_read_as_todays() {
    old("clyote update", "clyote list updates");
    old("clyote --json update", "clyote --json list updates");
    old("clyote help update", "clyote help list updates");
    old(
        "clyote help ops history audit",
        "clyote help ops audit history",
    );
    old(
        "clyote infer schema github",
        "clyote detect schema source github",
    );
    old(
        "clyote infer --json schema github --max-pages 2",
        "clyote detect schema source --json github --pages 2",
    );
    // Words that no release had are not taken.
    new("clyote infer schema source github");
}

#[test]
fn an_option_that_had_another_name_is_read_as_todays() {
    old(
        "clyote sample source pokeapi --show 3",
        "clyote sample source pokeapi --limit 3",
    );
    old(
        "clyote query pipeline orders SELECT --show=3",
        "clyote query pipeline orders SELECT --limit=3",
    );
    // On a command where the name never changed, it stays.
    new("clyote status pipeline orders --show 3");
}

#[test]
fn the_value_of_a_subcommands_option_is_no_word_of_a_former_command() {
    old(
        "clyote infer schema --stream source github",
        "clyote detect schema source --stream source github",
    );
    old(
        "clyote infer --stream source schema github",
        "clyote detect schema source --stream source github",
    );
}

#[test]
fn a_word_after_the_separator_is_no_kind() {
    old(
        "clyote status -- source",
        "clyote status pipeline -- source",
    );
    old("clyote run -- source", "clyote run pipeline -- source");
}

#[test]
fn a_kind_is_the_kind_beside_help() {
    let written = |line: &str| of(line, &["source"]);
    for line in ["clyote run source --help", "clyote run source -h"] {
        assert_eq!(written(line), Ok((line.to_owned(), false)), "{line}");
    }
}

#[test]
fn a_sample_is_said_not_to_be_kept_once() {
    old(
        "clyote sample orders --no-keep",
        "clyote sample pipeline orders --no-keep",
    );
    old(
        "clyote sample --source pokeapi --no-keep",
        "clyote sample source pokeapi --no-keep",
    );
}

#[test]
fn a_line_said_again_has_a_placeholder_where_a_credential_can_be() {
    for (typed, said) in [
        (
            "create source x --from https://me:key@example.test/openapi.yaml",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --from=https://me@example.test",
            "create source x --from=ADDRESS",
        ),
        (
            "create source x --from https://example.test/a?v=1&access_token=key",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --header Authorization=key --json",
            "create source x --header Authorization=VALUE --json",
        ),
        (
            "create source x --header key==",
            "create source x --header NAME=VALUE",
        ),
        (
            "create source x --header=key",
            "create source x --header=NAME=VALUE",
        ),
        (
            "run source x --source-value=token=key --sample",
            "run source x --source-value=token=VALUE --sample",
        ),
        (
            "run source x --source-secret token=key",
            "run source x --source-secret token=REFERENCE",
        ),
        (
            "run pipeline x --config-location postgres://me:key@db/x",
            "run pipeline x --config-location LOCATION",
        ),
        (
            "run pipeline x --config-location=s3://bucket/a?sig=key",
            "run pipeline x --config-location=LOCATION",
        ),
        (
            "publish config --to postgres://db/x?password_secret=key",
            "publish config --to LOCATION",
        ),
        // The same without a scheme, after any option and as a name.
        (
            "create source x --from me:key@example.test/openapi.yaml",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --from=me%3Akey%40example.test",
            "create source x --from=ADDRESS",
        ),
        (
            "create source x --from key@example.test/openapi.yaml",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --from example.test/a?v=1&access_token=key",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --from host=db;password=key",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --from AccountName=shop;AccountKey=a2V5==",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --dir me:key@example.test/x",
            "create source x --dir ADDRESS",
        ),
        ("run pipeline me:key@db/x", "run pipeline ADDRESS"),
        // A password with a character that should have been escaped.
        (
            "create source x --from https://me:k/e?y@example.test/openapi.yaml",
            "create source x --from ADDRESS",
        ),
        // A `://` further on is not the one of a scheme.
        (
            "create source x --from me:key@example.test/app?next=http://p.test",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --from me:key@x://p.test/a",
            "create source x --from ADDRESS",
        ),
        // One letter and a `:` is a user here, and no drive.
        (
            "create source x --from a:/key@example.test/x",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --from me%253Akey%2540example.test",
            "create source x --from ADDRESS",
        ),
        (
            "create source x --from Host=db;User=me;PW=key",
            "create source x --from ADDRESS",
        ),
        // Only a version of a published source is one.
        (
            "show source official:key@example.test",
            "show source ADDRESS",
        ),
        ("show source official:github@0.1.0/x", "show source ADDRESS"),
    ] {
        assert_eq!(
            full_form("clyote", &words(&format!("clyote {typed}"))),
            format!("clyote {said}")
        );
    }
    for line in [
        "clyote create source x --from https://example.test/a@b",
        "clyote create source x --from http://localhost:8080/openapi.yaml?version=2",
        "clyote create source x --from localhost:8080/openapi.yaml",
        "clyote create source x --from ./specs/a@b/shop.yaml",
        r"clyote create source x --from C:\specs\a@b",
        "clyote create source x --from C:/specs/shop.yaml",
        "clyote create source x --from https://example.test/a?next=http://p.test",
        "clyote create source shop@1.2",
        "clyote show source official:github@0.1.0",
        "clyote create source x --from=official:github@0.1.0",
        "clyote run source x --source-secret token=env:TOKEN",
        "clyote run pipeline orders --config-location=.",
        "clyote run pipeline orders --config-location gs://bucket/shop",
        "clyote publish config --to gs://bucket/shop",
        "clyote repair pipeline orders --to 2027-01-01T00:00:00Z",
        "clyote run pipeline orders --config-location --json",
    ] {
        // A word with a `?` or a `\` is quoted for a shell.
        assert_eq!(full_form("clyote", &words(line)).replace('\'', ""), line);
    }
}

#[test]
fn a_former_sample_that_names_its_pipeline_by_option_is_of_a_pipeline() {
    old(
        "clyote sample --pages 1 --pipeline p.yaml",
        "clyote sample pipeline --pages 1 --pipeline p.yaml --no-keep",
    );
}

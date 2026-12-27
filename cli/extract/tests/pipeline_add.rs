//! Stage insertion: `clyote create stage` inserts one stage into a Pipeline file that exists, keeps
//! every byte outside the inserted lines, and refuses before it writes anything.
#![cfg(all(unix, feature = "http", feature = "localfs", feature = "gcs"))]
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Bundle(PathBuf);

impl Bundle {
    /// A copy of the `pipeline-create-pokeapi` fixture, the Pipeline `pokemon` over a static source.
    fn new() -> Self {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/pipeline-add-tests")
            .join(format!(
                "{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
        std::fs::create_dir_all(&path).unwrap();
        let path = path.canonicalize().unwrap();
        copy(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/pipeline-create-pokeapi"),
            &path,
        );
        Self(path)
    }

    fn pipeline(&self) -> PathBuf {
        self.0.join("pipelines/pokemon/pipeline.yaml")
    }

    fn text(&self) -> String {
        std::fs::read_to_string(self.pipeline()).unwrap()
    }

    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        fn visit(root: &Path, dir: &Path, found: &mut BTreeMap<PathBuf, Vec<u8>>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    visit(root, &path, found);
                } else {
                    found.insert(
                        path.strip_prefix(root).unwrap().to_owned(),
                        std::fs::read(path).unwrap(),
                    );
                }
            }
        }
        let mut found = BTreeMap::new();
        visit(&self.0, &self.0, &mut found);
        found
    }

    fn add(&self, extra: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["--json", "create", "stage", "-s"])
            .arg(self.pipeline())
            .args(extra)
            // No companion tool is installed for these tests: the stage's own check is skipped.
            .env("CLYOTE_TRANSFORM_BIN", "/nonexistent/clyote-transform")
            .env("CLYOTE_ENRICH_BIN", "/nonexistent/clyote-enrich")
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .output()
            .unwrap()
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn output_text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The codes of the refusals a failed run printed on stderr.
fn refusals(output: &Output) -> Vec<String> {
    assert_eq!(output.status.code(), Some(2), "{}", output_text(output));
    let value: Value = serde_json::from_slice(&output.stderr)
        .unwrap_or_else(|_| panic!("stderr is not a JSON array: {}", output_text(output)));
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|found| found["code"].as_str().unwrap().to_owned())
        .collect()
}

/// `clyote validate` accepts the Pipeline with its new stage. The stage's own check is a fake
/// companion's: these tests are of what `pipeline add` wrote into the Pipeline.
fn validates(bundle: &Bundle) {
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "--pipeline"])
        .arg(bundle.pipeline())
        .env(
            "CLYOTE_TRANSFORM_BIN",
            accepting(bundle, clyote_core::product::command::TRANSFORM),
        )
        .env(
            "CLYOTE_ENRICH_BIN",
            accepting(bundle, clyote_core::product::command::ENRICH),
        )
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
}

/// A companion that answers its identity and accepts every `validate`, outside the bundle.
#[cfg(unix)]
fn accepting(bundle: &Bundle, product: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let name = bundle.0.file_name().unwrap().to_string_lossy();
    let companion = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}-{product}.sh"));
    std::fs::write(
        &companion,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n  --version) printf '{{\"product\":\"{product}\",\"version\":\"{}\"}}\\n' ;;\n  validate) exit 0 ;;\n  *) exit 64 ;;\nesac\n",
            env!("CARGO_PKG_VERSION")
        ),
    )
    .unwrap();
    std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o755)).unwrap();
    companion
}

fn succeeded(output: &Output) {
    assert!(output.status.success(), "{}", output_text(output));
}

const CLYOTE_ENRICH_FLAGS: [&str; 10] = [
    "--kind",
    "enrich",
    "--enrich-input",
    "text:name",
    "--enrich-model",
    "my-project/us-central1/gemini-2.5-flash",
    "--enrich-max-tokens",
    "5000000",
    "--enrich-key",
    "name",
];

#[test]
fn a_transform_stage_is_added_and_is_the_stage_the_pipeline_loads() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&["--kind", "transform"]));
    let text = bundle.text();
    assert!(
        text.contains("\ntransform:\n  pokemon-transform:\n"),
        "{text}"
    );
    // The stream is written with overwrite, so the stage replaces its tables.
    assert!(text.contains("\n      write_mode: overwrite\n"), "{text}");
    let stage = &text[text.find("\ntransform:\n").unwrap()..];
    assert!(
        stage.find("\n    outputs:\n") < stage.find("\n    output:\n"),
        "{stage}"
    );
    let sql = bundle.0.join("pipelines/pokemon/sql/pokemon_clean.sql");
    assert!(sql.is_file());
    // The Pipeline with the stage is a Pipeline `validate` accepts.
    validates(&bundle);
}

/// The stages of `text` that replace their tables.
fn replacing_stages(text: &str) -> usize {
    text.split("\ntransform:\n")
        .nth(1)
        .map_or(0, |stages| stages.matches("write_mode: overwrite").count())
}

/// A stream that is appended keeps its rows, so a stage over it merges: the key is not written.
#[test]
fn a_stage_over_an_appended_stream_has_no_write_mode() {
    let bundle = Bundle::new();
    let appended = bundle.text().replace(
        "sync_mode: full_refresh\n",
        "sync_mode: full_refresh\n      write_mode: append\n",
    );
    assert!(appended.contains("write_mode: append"), "{appended}");
    std::fs::write(bundle.pipeline(), appended).unwrap();
    succeeded(&bundle.add(&["--kind", "transform"]));
    let text = bundle.text();
    assert_eq!(replacing_stages(&text), 0, "{text}");
    assert!(!text.contains("\n    output:\n"), "{text}");
    validates(&bundle);
}

/// The line that says so is printed with and without `--plan`.
#[test]
fn the_command_says_that_the_tables_are_replaced() {
    let bundle = Bundle::new();
    for extra in [&["--plan"][..], &[]] {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["create", "stage", "--kind", "transform", "-s"])
            .arg(bundle.pipeline())
            .args(extra)
            .env("CLYOTE_TRANSFORM_BIN", "/nonexistent/clyote-transform")
            .output()
            .unwrap();
        succeeded(&output);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("The stage's tables are replaced in each run."),
            "{stdout}"
        );
    }
}

/// A `files` or `view` source is read as it is: a stage over it never replaces its tables. A `view`
/// declares no columns and such a stage reads no stage's table, so the new stage is over files.
#[cfg(feature = "files")]
#[test]
fn a_stage_over_a_source_read_as_it_is_has_no_write_mode() {
    let bundle = Bundle::new();
    let manifest = bundle.0.join("manifests/origin/manifest.yaml");
    std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
    std::fs::write(
        &manifest,
        "api_version: clyote/v1\nkind: files\nformat: parquet\nstreams:\n  - name: surveys\n    path: gs://raw-bucket/surveys/\n    primary_key:\n      - leg_id\n    columns:\n      - name: leg_id\n        type: string\n        nullable: false\n",
    )
    .unwrap();
    std::fs::write(
        bundle.pipeline(),
        "api_version: clyote/v1\nkind: pipeline\nid: pokemon\nsource:\n  manifest: origin\ndestination:\n  manifest: gcs\n  config:\n    bucket: derived-bucket\n    format: parquet\nstreams:\n  - name: surveys\n    sync_mode: incremental\ntransform:\n  first:\n    inputs:\n      - stream: surveys\n    outputs:\n      readings:\n        sql: sql/readings.sql\n        primary_key:\n          - leg_id\n        schema:\n          type: object\n          properties:\n            leg_id:\n              type: string\n          required:\n            - leg_id\n",
    )
    .unwrap();
    let sql = bundle.0.join("pipelines/pokemon/sql/readings.sql");
    std::fs::create_dir_all(sql.parent().unwrap()).unwrap();
    std::fs::write(sql, "SELECT leg_id FROM surveys\n").unwrap();
    succeeded(&bundle.add(&["--kind", "transform", "second", "--stream", "surveys"]));
    let text = bundle.text();
    assert!(text.contains("\n  second:\n"), "{text}");
    assert_eq!(replacing_stages(&text), 0, "{text}");
}

/// A stage reads the table another stage writes, and the file says which stage and which table.
#[test]
fn a_transform_stage_reads_the_table_of_another_stage() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&["--kind", "transform"]));
    succeeded(&bundle.add(&[
        "--kind",
        "transform",
        "second",
        "--stream",
        "pokemon",
        "--stream",
        "pokemon-transform:pokemon_clean=first_pokemon",
        "--transform-table",
        "pokemon_two=pokemon",
    ]));
    let text = bundle.text();
    assert!(
        text.contains(
            "\n      - stage: pokemon-transform\n        table: pokemon_clean\n        as: first_pokemon\n"
        ),
        "{text}"
    );
    assert!(!text.contains("pokemon-transform--pokemon"), "{text}");
    // The first stage reads the stream and replaces; the second reads a stage and does not.
    assert_eq!(replacing_stages(&text), 1, "{text}");
    validates(&bundle);
}

#[test]
fn an_enrich_stage_is_added_with_the_default_id_and_table() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&CLYOTE_ENRICH_FLAGS));
    let text = bundle.text();
    assert!(text.contains("\nenrich:\n  pokemon-enrich:\n"), "{text}");
    assert!(text.contains("pokemon_enriched"), "{text}");
    assert!(text.contains("\n      max_tokens: 5000000\n"), "{text}");
    assert!(!text.contains("_clyote_enrich_"), "{text}");
    validates(&bundle);
}

/// Raw, then transformed, then enriched: each stage is added by naming the table it reads, and a
/// transform can read the table of a stage alone.
#[test]
fn a_stage_of_each_kind_reads_the_table_of_a_transform_stage() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&["--kind", "transform"]));
    succeeded(&bundle.add(&[
        "--kind",
        "enrich",
        "--stream",
        "pokemon-transform:pokemon_clean",
        "--enrich-input",
        "text:name",
        "--enrich-model",
        "my-project/us-central1/gemini-2.5-flash",
        "--enrich-max-tokens",
        "5000000",
        "--enrich-key",
        "name",
    ]));
    succeeded(&bundle.add(&[
        "--kind",
        "transform",
        "second",
        "--stream",
        "pokemon-transform:pokemon_clean",
    ]));
    let text = bundle.text();
    assert!(
        text.contains("\n    input:\n      stage: pokemon-transform\n      table: pokemon_clean\n"),
        "{text}"
    );
    assert!(
        text.contains("\n      - stage: pokemon-transform\n        table: pokemon_clean\n"),
        "{text}"
    );
    assert!(text.contains("\n      pokemon_clean_2:\n"), "{text}");
    assert!(
        bundle
            .0
            .join("pipelines/pokemon/sql/pokemon_clean_2.sql")
            .is_file()
    );
    validates(&bundle);

    let before = bundle.files();
    let output = bundle.add(&[
        "--kind",
        "enrich",
        "third",
        "--stream",
        "pokemon-transform:nothing",
        "--enrich-input",
        "text:name",
        "--enrich-model",
        "p/l/n",
        "--enrich-max-tokens",
        "10",
    ]);
    assert_eq!(refusals(&output), ["CLY-STAGE-INPUT-INVALID"]);
    assert!(
        output_text(&output).contains("pokemon-transform:pokemon"),
        "{}",
        output_text(&output)
    );
    assert_eq!(bundle.files(), before);
}

/// A Pipeline with its keys at the top takes a stage of each kind too, as a project of 0.1.x
/// wrote it: the manifest is the project's, under its plain id.
#[test]
fn a_stage_is_added_to_a_pipeline_with_its_keys_at_the_top() {
    let bundle = Bundle::new();
    std::fs::create_dir_all(bundle.0.join("manifests/pokeapi")).unwrap();
    std::fs::copy(
        bundle
            .0
            .join("manifests/official/pokeapi/0.1.0/manifest.yaml"),
        bundle.0.join("manifests/pokeapi/manifest.yaml"),
    )
    .unwrap();
    let old = "api_version: clyote/v1\nkind: pipeline\nid: pokemon\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: gcs\n  config:\n    bucket: example-bucket\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n";
    std::fs::write(bundle.pipeline(), old).unwrap();
    succeeded(&bundle.add(&["--kind", "transform"]));
    succeeded(&bundle.add(&CLYOTE_ENRICH_FLAGS));
    let text = bundle.text();
    assert!(text.starts_with(old), "{text}");
    assert!(
        text[old.len()..].starts_with("\ntransform:\n  pokemon-transform:\n"),
        "{text}"
    );
    assert!(text.contains("\n\nenrich:\n  pokemon-enrich:\n"), "{text}");
    // The keys at the top say overwrite too; an enrich stage never takes the key.
    let (transform, enrich) = text[old.len()..].split_once("\nenrich:\n").unwrap();
    assert!(transform.contains("write_mode: overwrite"), "{transform}");
    assert!(!enrich.contains("write_mode"), "{enrich}");
    validates(&bundle);
}

#[test]
fn every_byte_outside_the_inserted_lines_is_kept() {
    let bundle = Bundle::new();
    let original = bundle.text();
    let commented = format!("# a note the owner wrote\n{original}# a closing note\n");
    std::fs::write(bundle.pipeline(), &commented).unwrap();
    succeeded(&bundle.add(&["--kind", "transform"]));
    let after = bundle.text();
    assert!(
        after.starts_with(&commented),
        "the original bytes are kept in place"
    );
    let inserted = &after[commented.len()..];
    assert!(
        inserted.starts_with("\ntransform:\n  pokemon-transform:\n"),
        "{inserted}"
    );
    // A second stage lands inside the key that exists, and the bytes after it stay.
    succeeded(&bundle.add(&[
        "--kind",
        "transform",
        "second",
        "--transform-table",
        "pokemon_two=pokemon",
    ]));
    let twice = bundle.text();
    assert!(twice.starts_with(&commented));
    assert_eq!(twice.matches("\ntransform:\n").count(), 1);
    assert!(twice.contains("\n  second:\n"));
    assert!(twice.ends_with('\n'));
}

#[test]
fn flow_style_is_refused_and_the_file_is_unchanged() {
    let bundle = Bundle::new();
    // A map of stages in flow style cannot be extended.
    let flow = format!(
        "{}transform: {{existing: {{inputs: [{{stream: pokemon}}], outputs: {{pokemon: {{sql: sql/pokemon.sql, primary_key: [name]}}}}}}}}\n",
        bundle.text()
    );
    std::fs::write(bundle.pipeline(), &flow).unwrap();
    let before = bundle.files();
    let output = bundle.add(&["--kind", "transform", "other"]);
    assert_eq!(refusals(&output), ["CLY-PIPELINE-ADD-FLOW-STYLE"]);
    assert_eq!(bundle.files(), before);
}

#[test]
fn a_stage_id_that_is_taken_changes_nothing() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&["--kind", "transform"]));
    let before = bundle.files();
    let output = bundle.add(&["--kind", "transform"]);
    assert_eq!(refusals(&output), ["CLY-STAGE-ID-TAKEN"]);
    assert_eq!(bundle.files(), before);
}

#[test]
fn each_refusal_comes_before_any_write() {
    let cases: Vec<(Vec<&str>, &str)> = vec![
        (
            vec![
                "--kind",
                "enrich",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
            ],
            "CLY-PIPELINE-ADD-REFUSED",
        ),
        (
            vec![
                "--kind",
                "enrich",
                "--enrich-input",
                "text:name",
                "--enrich-model",
                "p/l/n",
                "--enrich-key",
                "name",
            ],
            "ENR-TOKEN-LIMIT-REQUIRED",
        ),
        (
            vec![
                "--kind",
                "enrich",
                "--enrich-input",
                "text:nothing",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
                "--enrich-key",
                "name",
            ],
            "CLY-PIPELINE-ADD-REFUSED",
        ),
        (
            vec![
                "--kind",
                "enrich",
                "--enrich-input",
                "text:name",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
                "--enrich-key",
                "name",
                "--enrich-taxonomy",
                "missing.yaml",
            ],
            "ENR-TAXONOMY-DRAFT",
        ),
        (
            vec![
                "--kind",
                "enrich",
                "--enrich-input",
                "text:name",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
                "--enrich-key",
                "name",
                "--stream",
                "nope",
            ],
            "CLY-STAGE-INPUT-INVALID",
        ),
        (
            vec![
                "--kind",
                "enrich",
                "--enrich-input",
                "text:name",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
                "--enrich-key",
                "name",
                "--stream",
                "other:pokemon",
            ],
            "CLY-STAGE-INPUT-ELSEWHERE",
        ),
        (
            vec!["--kind", "transform", "--stream", "nope"],
            "CLY-STAGE-INPUT-INVALID",
        ),
        (
            vec!["--kind", "transform", "--enrich-input", "file"],
            "CLY-PIPELINE-ADD-REFUSED",
        ),
        (
            // A stream of a Pipeline that is not in the bundle.
            vec![
                "--kind",
                "transform",
                "--stream",
                "pokemon",
                "--stream",
                "battles:moves=battle_moves",
            ],
            "CLY-STAGE-INPUT-ELSEWHERE",
        ),
        (
            vec!["--kind", "transform", "Not Valid"],
            "CLY-STAGE-ID-INVALID",
        ),
        (vec!["--kind", "transform", "pokemon"], "CLY-STAGE-ID-TAKEN"),
    ];
    for (flags, code) in cases {
        let bundle = Bundle::new();
        let before = bundle.files();
        let output = bundle.add(&flags);
        let found = refusals(&output);
        assert_eq!(
            found.first().map(String::as_str),
            Some(code),
            "{flags:?}: {found:?}"
        );
        assert_eq!(bundle.files(), before, "{flags:?} wrote");
    }
}

#[test]
fn a_chat_completions_stage_is_added_with_its_endpoint_and_model() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&[
        "--kind",
        "enrich",
        "--enrich-input",
        "text:name",
        "--enrich-provider",
        "chat_completions",
        "--enrich-endpoint",
        "http://127.0.0.1:8000/v1",
        "--enrich-model",
        "org/local-model",
        "--enrich-api-key-secret",
        "env:MODEL_KEY",
        "--enrich-max-tokens",
        "5000000",
        "--enrich-key",
        "name",
    ]));
    let text = bundle.text();
    for written in [
        "chat_completions",
        "http://127.0.0.1:8000/v1",
        "org/local-model",
        "env:MODEL_KEY",
    ] {
        assert!(text.contains(written), "{written}: {text}");
    }
    let other = Bundle::new();
    let before = other.files();
    let output = other.add(&[
        "--kind",
        "enrich",
        "--enrich-input",
        "text:name",
        "--enrich-model",
        "p/l/n",
        "--enrich-endpoint",
        "http://127.0.0.1:8000/v1",
        "--enrich-max-tokens",
        "10",
        "--enrich-key",
        "name",
    ]);
    assert_eq!(refusals(&output), ["CLY-PIPELINE-ADD-REFUSED"]);
    assert_eq!(other.files(), before);
}

#[test]
fn a_planned_stage_shows_its_lines_and_writes_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let bundle = Bundle::new();
    let before = bundle.files();
    let folder = bundle.pipeline().parent().unwrap().to_path_buf();
    let set_mode = |mode| {
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    set_mode(0o555);
    let output = bundle.add(&["--kind", "transform", "--plan"]);
    set_mode(0o755);
    succeeded(&output);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["plan"], true);
    assert!(
        report["content"]
            .as_str()
            .unwrap()
            .contains("pokemon-transform:"),
        "{report}"
    );
    assert_eq!(bundle.files(), before, "--plan wrote");
    assert!(!bundle.0.join("pipelines/pokemon/sql").exists());
}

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
            .args(["--json", "create", "stage", "--pipeline"])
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
fn t49_a_transform_stage_is_added_and_is_the_stage_the_pipeline_loads() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&["--kind", "transform"]));
    let text = bundle.text();
    assert!(
        text.contains("\ntransform:\n  pokemon-transform:\n"),
        "{text}"
    );
    let sql = bundle.0.join("pipelines/pokemon/sql/pokemon.sql");
    assert!(sql.is_file());
    // The Pipeline with the stage is a Pipeline `validate` accepts.
    validates(&bundle);
}

#[test]
fn t49_an_enrich_stage_is_added_with_the_default_id_and_table() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&CLYOTE_ENRICH_FLAGS));
    let text = bundle.text();
    assert!(text.contains("\nenrich:\n  pokemon-enrich:\n"), "{text}");
    assert!(text.contains("pokemon_enriched"), "{text}");
    assert!(text.contains("\n      max_tokens: 5000000\n"), "{text}");
    assert!(!text.contains("_clyote_enrich_"), "{text}");
    validates(&bundle);
}

#[test]
fn t50_every_byte_outside_the_inserted_lines_is_kept() {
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
        inserted.starts_with("transform:\n  pokemon-transform:\n"),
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
fn t50_flow_style_is_refused_and_the_file_is_unchanged() {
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
fn t50_a_stage_id_that_is_taken_changes_nothing() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&["--kind", "transform"]));
    let before = bundle.files();
    let output = bundle.add(&["--kind", "transform"]);
    assert_eq!(refusals(&output), ["CLY-STAGE-ID-TAKEN"]);
    assert_eq!(bundle.files(), before);
}

#[test]
fn t51_each_refusal_comes_before_any_write() {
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
            vec!["--kind", "transform", "--transform-input", "nope"],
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
                "--transform-input",
                "pokemon",
                "--transform-input",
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

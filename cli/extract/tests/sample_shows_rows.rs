//! `clyote sample` hands the rows it read to whoever asked to see them: `--show`, its JSON form
//! (`shown_records`) and so the MCP tool. The source is the recorded PokeAPI page, so nothing is
//! requested.
#![cfg(all(unix, feature = "local"))]

use std::fs;
use std::path::PathBuf;
use std::process::Command;

/// The stored first page of the PokeAPI list and the Pipeline that read it.
fn first_page() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../core/core/tests/fixtures/pokeapi/recordings/first-page")
}

#[test]
fn sample_show_prints_the_rows_it_read() {
    let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let recording = first_page();
    let root = std::env::temp_dir().join(format!("clyote-sample-rows-{}", uuid::Uuid::new_v4()));
    let manifests = root.join("manifests/pokeapi");
    let pipelines = root.join("pipelines");
    fs::create_dir_all(&manifests).unwrap();
    fs::create_dir_all(&pipelines).unwrap();
    fs::copy(
        repository.join("core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"),
        manifests.join("manifest.yaml"),
    )
    .unwrap();
    fs::copy(
        recording.join("pipeline.yaml"),
        pipelines.join("pipeline.yaml"),
    )
    .unwrap();

    let sample = |extra: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .current_dir(&pipelines)
            .args(["sample", "pipeline.yaml", "--show", "2", "--replay"])
            .arg(&recording)
            .args(extra)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };

    let text = sample(&[]);
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines[0].contains("bulbasaur"), "{text}");
    assert!(lines[1].contains("ivysaur"), "{text}");
    assert!(lines[2].starts_with("Read 3 records"), "{text}");

    let value: serde_json::Value = serde_json::from_str(&sample(&["--json"])).unwrap();
    assert_eq!(value["shown_records"].as_array().unwrap().len(), 2);
    assert_eq!(value["shown_records"][0]["record"]["name"], "bulbasaur");

    // One stream alone, and a name the Pipeline does not select is refused, not ignored.
    assert!(sample(&["--stream", "pokemon"]).contains("bulbasaur"));
    let refused = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .current_dir(&pipelines)
        .args(["sample", "pipeline.yaml", "--stream", "berries", "--replay"])
        .arg(&recording)
        .output()
        .unwrap();
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(
        said.contains("selects no stream `berries`. It selects: pokemon."),
        "{said}"
    );
    let _ = fs::remove_dir_all(&root);
}

/// A replay needs no credential, for a source that takes one too: the variable is not set, and the
/// recorded page is served.
#[test]
fn sample_replays_a_source_with_a_secret_whose_variable_is_not_set() {
    let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let recording = first_page();
    let root = std::env::temp_dir().join(format!("clyote-sample-keyed-{}", uuid::Uuid::new_v4()));
    let manifests = root.join("manifests/pokeapi");
    let pipelines = root.join("pipelines");
    fs::create_dir_all(&manifests).unwrap();
    fs::create_dir_all(&pipelines).unwrap();
    let edited = |path: PathBuf, old: &str, new: &str| {
        let text = fs::read_to_string(path).unwrap();
        assert!(text.contains(old), "{old:?} is not in {text}");
        text.replacen(old, new, 1)
    };
    fs::write(
        manifests.join("manifest.yaml"),
        edited(
            repository.join("core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"),
            "  properties:\n",
            "  properties:\n    token: {type: string, secret: true}\n",
        )
        .replacen(
            "  type: none\n",
            "  type: bearer\n  token: \"{{ config.token }}\"\n",
            1,
        ),
    )
    .unwrap();
    fs::write(
        pipelines.join("pipeline.yaml"),
        edited(
            recording.join("pipeline.yaml"),
            "  manifest: pokeapi\n",
            "  manifest: pokeapi\n  secrets:\n    token: env:REPLAY_UNSET_TOKEN\n",
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .current_dir(&pipelines)
        .env_remove("REPLAY_UNSET_TOKEN")
        .args(["sample", "pipeline.yaml", "--show", "1", "--replay"])
        .arg(&recording)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("bulbasaur"), "{text}");
    let _ = fs::remove_dir_all(&root);
}

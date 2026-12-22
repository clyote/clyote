//! `clyote sample` hands the rows it read to whoever asked to see them: `--show`, its JSON form
//! (`shown_records`) and so the MCP tool. The source is the recorded PokeAPI page, so nothing is
//! requested.
#![cfg(all(feature = "http", feature = "local"))]

use std::fs;
use std::path::PathBuf;
use std::process::Command;

#[test]
fn sample_show_prints_the_rows_it_read() {
    let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let recording = repository.join("sources/pokeapi/recordings/first-page");
    let root = std::env::temp_dir().join(format!("clyote-sample-rows-{}", uuid::Uuid::new_v4()));
    let manifests = root.join("manifests/pokeapi");
    let pipelines = root.join("pipelines");
    fs::create_dir_all(&manifests).unwrap();
    fs::create_dir_all(&pipelines).unwrap();
    fs::copy(
        repository.join("sources/pokeapi/0.1.0/manifest.yaml"),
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
    let _ = fs::remove_dir_all(&root);
}

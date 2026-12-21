//! What crates.io needs of the crates that make up the `clyote` command, checked without packaging
//! them; the `Packages` workflow runs `cargo package` for the whole set.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The workspace members by name, as `cargo metadata` describes them.
fn members() -> BTreeMap<String, Value> {
    let output = Command::new(env!("CARGO"))
        .args(["metadata", "--locked", "--no-deps", "--format-version", "1"])
        .current_dir(root())
        .output()
        .expect("cargo metadata runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).expect("metadata is JSON");
    metadata["packages"]
        .as_array()
        .expect("packages")
        .iter()
        .map(|package| {
            (
                package["name"].as_str().unwrap().to_owned(),
                package.clone(),
            )
        })
        .collect()
}

/// `clyote` and every workspace crate it needs to build, in any feature.
fn closure(members: &BTreeMap<String, Value>) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut next = vec!["clyote".to_owned()];
    while let Some(name) = next.pop() {
        if !found.insert(name.clone()) {
            continue;
        }
        for dependency in members[&name]["dependencies"].as_array().unwrap() {
            let name = dependency["name"].as_str().unwrap();
            if dependency["kind"].as_str() != Some("dev") && members.contains_key(name) {
                next.push(name.to_owned());
            }
        }
    }
    found
}

#[test]
fn every_crate_of_the_command_has_what_the_registry_asks_for() {
    let members = members();
    let closure = closure(&members);
    assert!(closure.len() > 30, "{closure:?}");
    let mut wrong = Vec::new();
    for name in &closure {
        let package = &members[name];
        if !package["publish"].is_null() {
            wrong.push(format!("{name}: `publish` keeps it off the registry"));
        }
        for key in ["description", "license", "repository", "readme"] {
            if package[key].as_str().is_none_or(str::is_empty) {
                wrong.push(format!("{name}: no {key}"));
            }
        }
        let version = format!("={}", package["version"].as_str().unwrap());
        for dependency in package["dependencies"].as_array().unwrap() {
            let other = dependency["name"].as_str().unwrap();
            if !members.contains_key(other) {
                continue;
            }
            let requirement = dependency["req"].as_str().unwrap();
            // A published manifest names the version of a workspace crate it needs; a
            // dev-dependency names none, so that cargo leaves it out.
            let expected = if dependency["kind"].as_str() == Some("dev") {
                "*"
            } else {
                &version
            };
            if requirement != expected {
                wrong.push(format!(
                    "{name}: the dependency on {other} asks for `{requirement}`, not `{expected}`"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn the_packaged_copies_match_the_repository() {
    let output = Command::new("python3")
        .args(["dev/scripts/sync-packaged-files.py", "--check"])
        .current_dir(root())
        .output()
        .expect("python3 runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

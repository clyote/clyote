//! `clyote query` over the tables one Pipeline committed: the stream `items` of the extraction,
//! the table `species` of its transform stage and the table of an enrich stage that did not run.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::Bundle;

const PIPELINE: &str = "pipelines/items/pipeline.yaml";

/// Every file under `dir`, with its bytes.
pub(super) fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut folders = vec![dir.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).expect("a folder") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                folders.push(path);
            } else {
                let bytes = std::fs::read(&path).expect("a file");
                found.insert(path, bytes);
            }
        }
    }
    found
}

/// The one document a query prints in a pipe.
fn answer(bundle: &Bundle, sql: &str) -> Value {
    let (code, stdout, stderr) = bundle.typed(&["query", PIPELINE, sql]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    serde_json::from_str(stdout.trim()).unwrap_or_else(|error| panic!("{error}: {stdout}"))
}

/// The exit code and standard error of a query that gives no result.
fn refused(bundle: &Bundle, sql: &str) -> (Option<i32>, String) {
    let (code, stdout, stderr) = bundle.typed(&["query", PIPELINE, sql]);
    assert!(stdout.is_empty(), "{stdout} {stderr}");
    (code, stderr)
}

#[test]
fn a_query_answers_from_every_committed_row_and_writes_nothing() {
    let bundle = Bundle::new("query", "SELECT id, name FROM items", "string", "");
    let (code, stderr) = refused(&bundle, "SELECT count(*) AS n FROM items");
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("CLY-QUERY-TABLE-NOT-COMMITTED"), "{stderr}");
    assert!(stderr.contains("`clyote run items`"), "{stderr}");

    // The command as the message prints it.
    let (code, stdout, stderr) = bundle.typed(&["run", "items"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let before = files(&bundle.dir);

    assert_eq!(
        answer(&bundle, "SELECT count(*) AS n FROM items"),
        json!({"columns": ["n"], "rows": 1, "records": [{"n": 2}], "truncated": false})
    );
    assert_eq!(
        answer(
            &bundle,
            "SELECT name, count(*) AS n FROM species GROUP BY name ORDER BY name"
        )["records"],
        json!([{"name": "bulbasaur", "n": 1}, {"name": "ivysaur", "n": 1}])
    );
    assert_eq!(
        answer(
            &bundle,
            "SELECT items.name AS raw, species.name AS modelled FROM items \
             JOIN species ON items.id = species.id ORDER BY raw"
        )["records"],
        json!([
            {"raw": "bulbasaur", "modelled": "bulbasaur"},
            {"raw": "ivysaur", "modelled": "ivysaur"},
        ])
    );
    let (code, stdout, stderr) =
        bundle.typed(&["query", PIPELINE, "SELECT id FROM items", "--show", "1"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let first: Value = serde_json::from_str(stdout.trim()).expect("a result");
    assert_eq!(first["rows"], 2, "{first}");
    assert_eq!(
        first["records"].as_array().map(Vec::len),
        Some(1),
        "{first}"
    );
    assert_eq!(first["truncated"], true, "{first}");

    // The parts of the Pipeline are the schemas of the SQL.
    assert_eq!(
        answer(
            &bundle,
            "SELECT count(*) AS n FROM raw.items JOIN transformed.species USING (id)"
        )["records"],
        json!([{"n": 2}])
    );
    let (code, stderr) = refused(&bundle, "SELECT * FROM transform.species");
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("SELECT * FROM transformed.species LIMIT 10"),
        "{stderr}"
    );

    // With no SELECT the tables are listed, each with its folder.
    let (code, stdout, stderr) = bundle.typed(&["query", PIPELINE]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let list: Value = serde_json::from_str(stdout.trim()).expect("one document");
    let tables = list["tables"].as_array().expect("tables");
    let names: Vec<&str> = tables.iter().filter_map(|t| t["name"].as_str()).collect();
    assert_eq!(
        names,
        ["raw.items", "transformed.species", "enriched.species_notes"],
        "{list}"
    );
    assert_eq!(tables[0]["rows"], 2, "{list}");
    assert_eq!(tables[1]["rows"], 2, "{list}");
    assert!(tables[2]["rows"].is_null(), "{list}");
    for table in &tables[..2] {
        let folder = table["folder"].as_str().expect("a folder");
        assert!(Path::new(folder).is_dir(), "{list}");
    }

    let (code, stderr) = refused(&bundle, "SELECT * FROM species_notes");
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("CLY-QUERY-TABLE-NOT-COMMITTED") && stderr.contains("--with-enrich"),
        "{stderr}"
    );
    let (code, stderr) = refused(&bundle, "SELECT * FROM nothing_of_this_name");
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("CLY-QUERY-TABLE-UNKNOWN"), "{stderr}");
    for not_a_select in ["DELETE FROM items", "SELECT 1; SELECT 2"] {
        let (code, stderr) = refused(&bundle, not_a_select);
        assert_eq!(code, Some(2), "{not_a_select}: {stderr}");
        assert!(stderr.contains("CLY-QUERY-SQL-INVALID"), "{stderr}");
    }

    // 16 777 216 rows of the two committed ones, kept to be printed, pass the memory of the
    // smallest instance: the query is refused and prints none of them.
    let many = "WITH a AS (SELECT x.id FROM items x, items y, items z, items w), \
                b AS (SELECT x.id FROM a x, a y, a z) SELECT x.id FROM b x, b y";
    let output = bundle
        .command(&["query", PIPELINE, many, "--show", "20000000"])
        .env("CLYOTE_INSTANCE_MEMORY_BYTES", "67108864")
        .output()
        .expect("the binary starts");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(3), "{stderr}");
    assert!(stderr.contains("CLY-QUERY-LIMIT-EXCEEDED"), "{stderr}");
    assert!(output.stdout.is_empty(), "no part of a result is printed");

    assert_eq!(files(&bundle.dir), before, "a query writes nothing");
}

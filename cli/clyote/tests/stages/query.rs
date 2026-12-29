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
    assert!(stderr.contains("`clyote run pipeline items`"), "{stderr}");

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

/// `export pipeline NAME.transformed` writes the tables of the transform stages, and an export
/// of the name alone prints the command that does, run here as printed.
#[test]
fn the_tables_of_a_part_are_exported_by_the_pipelines_name() {
    let bundle = Bundle::new("export-part", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.typed(&["run", "pipeline", "items"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");

    let (code, tables, stderr) =
        bundle.typed(&["export", "pipeline", "items.transformed", "--jsonl"]);
    assert_eq!(code, Some(0), "{tables} {stderr}");
    let rows: Vec<Value> = tables
        .lines()
        .map(|line| serde_json::from_str(line).expect("one row"))
        .collect();
    assert_eq!(rows.len(), 2, "{tables}");

    let (code, raw, stderr) = bundle.typed(&["export", "pipeline", "items", "--jsonl"]);
    assert_eq!(code, Some(0), "{raw} {stderr}");
    let words = stderr
        .split_once("Add them with clyote ")
        .and_then(|(_, rest)| rest.split_once(" --jsonl"))
        .map(|(words, _)| format!("{words} --jsonl"))
        .unwrap_or_else(|| panic!("no command: {stderr}"));
    let words: Vec<&str> = words.split(' ').collect();
    let (code, printed, stderr) = bundle.typed(&words);
    assert_eq!(code, Some(0), "{words:?}: {printed} {stderr}");
    assert_eq!(printed, tables, "{words:?}");
}

/// Two stages of one kind that write one table are refused: SQL could not tell which is asked.
#[test]
fn a_pipeline_whose_stages_write_one_table_is_refused() {
    let bundle = Bundle::new("table-taken", "SELECT id, name FROM items", "string", "");
    let file = bundle.dir.join(PIPELINE);
    let text = std::fs::read_to_string(&file).expect("the Pipeline");
    assert!(text.contains("\nenrich:\n"), "{text}");
    let other = "
  species-again:
    inputs: [{stream: items}]
    outputs:
      species:
        sql: sql/species.sql
        primary_key: [id]
        schema:
          type: object
          required: [id, name]
          properties:
            id: {type: integer}
            name: {type: string}
enrich:
";
    std::fs::write(&file, text.replace("\nenrich:\n", other)).expect("write");

    let (code, stdout, stderr) = bundle.typed(&["validate", "pipeline", "items"]);
    assert_eq!(code, Some(2), "{stdout} {stderr}");
    assert!(stderr.contains("CLY-STAGE-TABLE-TAKEN"), "{stderr}");
}

/// What `clyote` with `args` writes where standard output is a terminal.
#[cfg(unix)]
fn at_a_terminal(bundle: &Bundle, args: &[&str]) -> String {
    use std::io::Read;
    use std::process::Stdio;

    let terminal = nix::pty::openpty(None, None).expect("a terminal");
    let mut command = bundle.command(args);
    let child = command
        .env("CLYOTE_NO_UPDATE_CHECK", "1")
        .stdout(Stdio::from(terminal.slave))
        .stderr(Stdio::piped())
        .spawn()
        .expect("the binary starts");
    // The command holds the terminal too: the child alone keeps it, so that reading ends.
    drop(command);
    let mut said = Vec::new();
    // A terminal whose other side is gone answers with an error, after all that was written.
    let _ = std::fs::File::from(terminal.master).read_to_end(&mut said);
    let output = child.wait_with_output().expect("the binary ends");
    let said = String::from_utf8_lossy(&said).replace('\r', "");
    assert!(
        output.status.success(),
        "{said}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    said
}

/// `query pipeline NAME` with no SQL lists the tables of a sample, and the command it offers
/// asks one of them, run here as printed.
#[cfg(unix)]
#[test]
fn the_command_a_list_of_tables_offers_asks_the_sample() {
    let bundle = Bundle::new("listed-sample", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.typed(&["sample", "pipeline", "items"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");

    let listed = at_a_terminal(&bundle, &["query", "pipeline", "items", "--sample"]);
    let command = listed
        .lines()
        .find_map(|line| line.trim().strip_prefix("Ask: clyote "))
        .unwrap_or_else(|| panic!("no command: {listed}"));
    let (words, sql) = command
        .strip_suffix('"')
        .and_then(|command| command.split_once(" \""))
        .unwrap_or_else(|| panic!("not a query command: {command}"));
    let mut words: Vec<&str> = words.split(' ').collect();
    words.push(sql);

    let (code, stdout, stderr) = bundle.typed(&words);
    assert_eq!(code, Some(0), "{command}: {stdout} {stderr}");
    let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(
        answer["records"].as_array().map(Vec::len),
        Some(2),
        "{command}: {answer}"
    );
}

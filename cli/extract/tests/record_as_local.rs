//! `destination.record_as` through the binary, into a local directory: what each value writes,
//! read back from the committed rows.
#![cfg(all(feature = "localfs", any(feature = "http", feature = "files")))]

#[cfg(feature = "http")]
#[path = "support/companion_binary.rs"]
mod companion_binary;
#[path = "support/record_as.rs"]
mod support;

use std::{path::Path, time::Duration};

use clyote_core::commit::{CommitControlPort, ObjectRef, ViewCursor, read_view_increment};
use clyote_core::execution::DestinationFormat;
use clyote_local::LocalObjectStore;
use serde_json::Value;
use support::{Workspace, record_as_line};

const TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(feature = "http")]
const APPEND: &str = "    write_mode: append\n";

/// The destination block that writes `word` into the directory `store` of the workspace.
fn local(workspace: &Workspace, word: &str, store: &str) -> String {
    format!(
        "    manifest: local\n{}    config:\n      path: {}\n      format: jsonl\n",
        record_as_line(word),
        workspace.0.join(store).display()
    )
}

/// The committed rows of the stream under `root`, by their `id`.
fn committed(root: &Path) -> Vec<Value> {
    committed_of(root, "orders", "orders", DestinationFormat::Jsonl)
}

/// The committed rows of `stream` of the pipeline `pipeline` under `root`, by their `id`.
fn committed_of(
    root: &Path,
    pipeline: &str,
    stream: &str,
    format: DestinationFormat,
) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(None::<&str>, stream)).unwrap();
    let mut rows: Vec<Value> = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        pipeline,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = clyote_core::commit::read_schema_document(
                store,
                pipeline,
                &identity.schema,
                TIMEOUT,
            )
            .map_err(|e| format!("{e:?}"))?
            .ok_or("no schema document")?;
            for object in batch {
                let bytes = store
                    .read_output(object, 64 << 20, TIMEOUT)
                    .map_err(|e| format!("{e:?}"))?;
                rows.extend(
                    clyote_formats::decode_committed_records(
                        format,
                        &bytes,
                        &schema,
                        identity,
                        64 << 20,
                        1_000_000,
                        512 << 20,
                    )
                    .map_err(|e| format!("{e:?}"))?,
                );
            }
            Ok::<(), String>(())
        },
        |e| format!("{e:?}"),
    )
    .unwrap();
    rows.sort_by_key(|row| row["id"].as_i64());
    rows
}

fn payloads(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .map(|row| row["_clyote_record_json"].as_str().unwrap().to_owned())
        .collect()
}

#[cfg(feature = "http")]
mod api {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use serde_json::Value;

    use super::support::{Api, Workspace, rendered};
    use super::{APPEND, committed, committed_of, companion_binary, local, payloads};
    use clyote_core::execution::DestinationFormat;

    #[test]
    fn a_transform_stage_reads_the_opened_column() {
        let workspace = Workspace::new("stage");
        let api = Api::start(&workspace);
        let destination = local(&workspace, "flat", "store").replace("jsonl", "parquet");
        let stage = "transform:
  names-stage:
    inputs: [{stream: orders}]
    outputs:
      names:
        sql: names.sql
        primary_key: [id]
        schema:
          type: object
          properties:
            id: {type: integer}
            customer_name: {type: [string, \"null\"]}
";
        workspace.write(
            "pipelines/names.sql",
            "SELECT id, customer_name FROM orders",
        );
        workspace.pipeline(
            &api.source(),
            &destination,
            "incremental",
            &format!("{APPEND}{stage}"),
        );
        let transform =
            companion_binary::companion_binary("clyote-transform-cli", "clyote-transform");
        let output = workspace.run_with(
            "stage-1",
            "CLYOTE_TRANSFORM_BIN",
            transform.to_str().unwrap(),
        );
        assert!(output.status.success(), "{}", rendered(&output));

        let rows = committed_of(
            &workspace.0.join("store"),
            "names-stage--names",
            "names",
            DestinationFormat::Parquet,
        );
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[0]["customer_name"], "Ana");
        assert!(rows[1]["customer_name"].is_null(), "{rows:?}");
    }

    #[test]
    fn each_value_writes_its_columns_and_the_same_payload() {
        let workspace = Workspace::new("api");
        let api = Api::start(&workspace);
        let written = ["fields", "json", "flat"].map(|word| {
            workspace.pipeline(
                &api.source(),
                &local(&workspace, word, word),
                "incremental",
                APPEND,
            );
            let output = workspace.run(word);
            assert!(output.status.success(), "{word}: {}", rendered(&output));
            let rows = committed(&workspace.0.join(word));
            assert_eq!(rows.len(), 2, "{word}: {rows:?}");
            rows
        });
        let [fields, json, flat] = written;

        assert!(fields[0].get("customer").is_some(), "{fields:?}");
        assert!(fields[0].get("customer_name").is_none(), "{fields:?}");

        for row in &json {
            for column in ["customer", "customer_name", "items"] {
                assert!(row.get(column).is_none(), "{column}: {row}");
            }
        }

        assert!(flat[0].get("customer").is_none(), "{flat:?}");
        assert_eq!(flat[0]["customer_name"], "Ana");
        assert_eq!(flat[0]["customer_address_city"], "Recife");
        assert!(flat[1]["customer_name"].is_null(), "{flat:?}");
        assert!(flat[1]["customer_address_city"].is_null(), "{flat:?}");

        assert_eq!(payloads(&json), payloads(&fields));
        assert_eq!(payloads(&flat), payloads(&fields));
    }

    #[test]
    fn changing_record_as_follows_the_drift_policy() {
        let workspace = Workspace::new("drift");
        let api = Api::start(&workspace);
        let run = |word: &str, policy: &str, attempt: &str| {
            workspace.pipeline(
                &api.source(),
                &local(&workspace, word, "store"),
                "full_refresh",
                &format!("{APPEND}{policy}"),
            );
            workspace.run(attempt)
        };

        let first = run("fields", "", "drift-1");
        assert!(first.status.success(), "{}", rendered(&first));

        // The object's column goes away, which this policy refuses.
        let refused = run("flat", "    schema_drift: {removal: refuse}\n", "drift-2");
        assert!(!refused.status.success(), "{}", rendered(&refused));
        assert!(
            rendered(&refused).contains("CLY-SCHEMA-DRIFT-REMOVAL"),
            "{}",
            rendered(&refused)
        );
        assert_eq!(committed(&workspace.0.join("store")).len(), 2);

        // By default the run adds the new columns and keeps the old rows.
        let applied = run("flat", "", "drift-3");
        assert!(applied.status.success(), "{}", rendered(&applied));
        let rows = committed(&workspace.0.join("store"));
        assert!(
            rows.iter().any(|row| row["customer_name"] == "Ana"),
            "{rows:?}"
        );
    }

    #[test]
    fn a_stopped_run_resumes_with_another_record_as() {
        let workspace = Workspace::new("resume");
        let stopped = Arc::new(AtomicBool::new(true));
        let api = Api::windowed(&workspace, stopped.clone());
        let run = |word: &str, attempt: &str| {
            workspace.pipeline(
                &api.source(),
                &local(&workspace, word, "store"),
                "incremental",
                &format!("{APPEND}  commit_granularity: window\n  limits:\n    max_retries: 0\n"),
            );
            workspace.run(attempt)
        };

        // The first window is committed; the second one fails.
        let first = run("fields", "resume-1");
        assert!(!first.status.success(), "{}", rendered(&first));
        let rows = committed(&workspace.0.join("store"));
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0]["id"], 1);

        stopped.store(false, Ordering::SeqCst);
        let second = run("flat", "resume-2");
        assert!(second.status.success(), "{}", rendered(&second));
        let rows = committed(&workspace.0.join("store"));
        for (id, name) in [(2, "Bia"), (3, "Caio")] {
            let held: Vec<&Value> = rows.iter().filter(|row| row["id"] == id).collect();
            assert_eq!(held.len(), 1, "{id}: {rows:?}");
            assert_eq!(held[0]["customer_name"], name, "{rows:?}");
        }
        assert!(rows.iter().any(|row| row["id"] == 1), "{rows:?}");
    }
}

#[cfg(feature = "files")]
mod files {
    use super::support::{Workspace, rendered};
    use super::{committed, local, payloads};

    const SOURCE: &str = "    manifest: orders-files";
    /// `maxLength` makes the file give the object as the text it shows, so the payload depends on
    /// the declaration of a column that `json` removes.
    const OUTPUT: &str = "    write_mode: append\n    schema: {type: object, properties: {id: {type: integer}, customer: {type: string, maxLength: 200}}}\n";

    fn workspace(name: &str) -> Workspace {
        let workspace = Workspace::new(name);
        workspace.write(
            "inbox/orders.jsonl",
            "{\"id\":1,\"customer\":{\"name\":\"Ana\"}}\n{\"id\":2,\"customer\":{\"name\":\"Bia\"}}\n",
        );
        workspace.write(
            "manifests/orders-files/manifest.yaml",
            &format!(
                "api_version: clyote/v1
kind: files
format: jsonl
streams:
  - name: orders
    path: file://{}/
",
                workspace.0.join("inbox").display()
            ),
        );
        workspace
    }

    #[test]
    fn a_file_gives_the_same_payload_in_json_and_fields() {
        let workspace = workspace("files");
        let [fields, json] = ["fields", "json"].map(|word| {
            workspace.pipeline(
                SOURCE,
                &local(&workspace, word, word),
                "incremental",
                OUTPUT,
            );
            let output = workspace.run(word);
            assert!(output.status.success(), "{word}: {}", rendered(&output));
            committed(&workspace.0.join(word))
        });
        assert_eq!(fields.len(), 2, "{fields:?}");
        assert!(json[0].get("customer").is_none(), "{json:?}");
        assert_eq!(payloads(&json), payloads(&fields));
    }

    #[test]
    fn a_files_source_refuses_flat() {
        let workspace = workspace("files-flat");
        workspace.pipeline(
            SOURCE,
            &local(&workspace, "flat", "store"),
            "incremental",
            OUTPUT,
        );
        let output = workspace.clyote(&["validate"]);
        assert!(!output.status.success(), "{}", rendered(&output));
        assert!(
            rendered(&output).contains("CLY-RECORD-AS-UNSUPPORTED"),
            "{}",
            rendered(&output)
        );
    }
}

//! The commands that list and show manifests, destinations and pipelines (`list manifests`,
//! `show manifest`, `list destinations`, `show destination`, `list pipelines`), and the old names
//! that are refused with the new one. Golden text and `--json` of each reading command.
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn clyote(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(args)
        .current_dir(dir)
        .env_remove("CLYOTE_CONFIG_DIR")
        .output()
        .expect("clyote binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

/// A scratch directory, removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-noun-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const TICKETS: &str = "\
api_version: clyote/v1
kind: manifest
id: tickets
version: 0.2.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_key, start_date]
  properties:
    api_key: {type: string, secret: true, description: API key sent in the X-Api-Key header.}
    start_date: {type: string, format: date, description: First day to read.}
    page_size: {type: integer, minimum: 1, maximum: 500, default: 100}
base_url: https://api.example.com/v1/
auth:
  type: api_key
  header: X-Api-Key
  token: \"{{ config.api_key }}\"
streams:
  - name: tickets
    path: tickets
    records_path: [data]
    primary_key: [id]
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%d\"
      start: \"{{ config.start_date }}\"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: {type: integer}
        updated_at: {type: string, format: date-time}
";

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn shipped_pokeapi() -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/pokeapi/0.1.1/manifest.yaml"),
    )
    .unwrap()
}

/// A bundle with a local manifest of its own and a local manifest that shadows the shipped one.
fn bundle() -> Scratch {
    let scratch = Scratch::new("bundle");
    write(&scratch.0, "manifests/tickets/manifest.yaml", TICKETS);
    write(
        &scratch.0,
        "manifests/pokeapi/manifest.yaml",
        &format!("{}# edited locally\n", shipped_pokeapi()),
    );
    scratch
}

/// The `versions` of `pokeapi` that the index of this release lists.
fn pokeapi_versions() -> Value {
    json!([
        {"version": "0.1.0", "min_clyote": "0.2.0", "date": "2026-12-18", "supported": true},
        {"version": "0.1.1", "min_clyote": "0.2.0", "date": "2026-12-22", "supported": true}
    ])
}

fn json_of(output: &Output) -> Value {
    serde_json::from_str(&stdout(output))
        .unwrap_or_else(|error| panic!("{error}: {} / {}", stdout(output), stderr(output)))
}

/// The source types whose manifest this build ships, beside the APIs: those it reads.
fn built_types() -> Vec<&'static str> {
    [
        ("bigquery", cfg!(feature = "bigquery")),
        ("duckdb", cfg!(feature = "duckdb")),
        ("files", clyote_destinations::READS_FILES),
        ("mssql", cfg!(feature = "mssql")),
        ("mysql", cfg!(feature = "mysql")),
        ("postgres", cfg!(feature = "postgres")),
        ("sheets", cfg!(feature = "sheets")),
    ]
    .into_iter()
    .filter(|(_, built)| *built)
    .map(|(id, _)| id)
    .collect()
}

/// A shipped API manifest that no bundle of these tests changes: its id, the version this build
/// ships, and the `(version, date)` of each version the index of this release lists. All are
/// experimental. `pokeapi` is stable and has rows of its own.
type Shipped = (
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
);

const SHIPPED: &[Shipped] = &[
    ("github", "0.1.0", &[("0.1.0", "2026-12-22")]),
    ("google-ads", "0.1.0", &[("0.1.0", "2026-12-25")]),
    ("google-analytics", "0.1.0", &[("0.1.0", "2026-12-25")]),
    (
        "hubspot",
        "0.1.2",
        &[
            ("0.1.0", "2026-12-22"),
            ("0.1.1", "2026-12-25"),
            ("0.1.2", "2026-12-25"),
        ],
    ),
    (
        "jira",
        "0.1.1",
        &[("0.1.0", "2026-12-25"), ("0.1.1", "2026-12-25")],
    ),
    ("meta-ads", "0.1.0", &[("0.1.0", "2026-12-25")]),
    ("notion", "0.1.0", &[("0.1.0", "2026-12-25")]),
    (
        "salesforce",
        "0.1.1",
        &[("0.1.0", "2026-12-22"), ("0.1.1", "2026-12-25")],
    ),
    ("shopify", "0.1.0", &[("0.1.0", "2026-12-25")]),
    ("slack", "0.1.0", &[("0.1.0", "2026-12-25")]),
    (
        "stripe",
        "0.1.1",
        &[("0.1.0", "2026-12-22"), ("0.1.1", "2026-12-25")],
    ),
    ("zendesk", "0.1.0", &[("0.1.0", "2026-12-25")]),
];

/// Every id `list manifests` has in a bundle that holds the manifests `local`, in its order.
fn listed(local: &[&'static str]) -> Vec<&'static str> {
    let mut ids = built_types();
    ids.extend(SHIPPED.iter().map(|(id, ..)| *id));
    ids.push("pokeapi");
    ids.extend(local);
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// The text row of a [`SHIPPED`] manifest.
fn shipped_row((id, version, published): &Shipped) -> String {
    let available: Vec<&str> = published.iter().map(|(version, _)| *version).collect();
    format!(
        "{id}\t{version}\tmanifest\tshipped\t-\t{}\texperimental\n",
        available.join(",")
    )
}

/// The same for `--json`.
fn shipped_json((id, version, published): &Shipped) -> Value {
    let min_clyote = match *id {
        // They sign in with `oauth2_jwt_bearer`, which came with 0.4.4.
        "google-ads" | "google-analytics" => "0.4.4",
        "meta-ads" | "notion" | "zendesk" => "0.4.2",
        _ => "0.3.1",
    };
    let versions: Vec<Value> = published
        .iter()
        .map(|(version, date)| {
            json!({"version": version, "min_clyote": min_clyote, "date": date, "supported": true})
        })
        .collect();
    json!({"id": id, "version": version, "kind": "manifest", "origin": "shipped", "path": null,
           "shadows_shipped": false, "stability": "experimental", "versions": versions})
}

/// The text of `list manifests`: the header, `rows` for the manifests it names, the rows of the
/// [`SHIPPED`] ones, and a row of a shipped source type for every other id.
fn listing(rows: &[(&str, &str)], local: &[&'static str]) -> String {
    let mut text = "ID\tVERSION\tKIND\tORIGIN\tPATH\tAVAILABLE\tSTABILITY\n".to_owned();
    for id in listed(local) {
        let given = rows.iter().find(|(known, _)| *known == id);
        match (given, SHIPPED.iter().find(|(known, ..)| *known == id)) {
            (Some((_, row)), _) => text.push_str(row),
            (None, Some(shipped)) => text.push_str(&shipped_row(shipped)),
            (None, None) => text.push_str(&format!("{id}\t-\t{id}\tshipped\t-\t-\t-\n")),
        }
    }
    text
}

/// The same for `--json`.
fn sources_json(rows: &[(&str, Value)], local: &[&'static str]) -> Value {
    listed(local)
        .into_iter()
        .map(|id| {
            rows.iter().find(|(known, _)| *known == id).map_or_else(
                || {
                    if let Some(shipped) = SHIPPED.iter().find(|(known, ..)| *known == id) {
                        return shipped_json(shipped);
                    }
                    json!({"id": id, "version": null, "kind": id, "origin": "shipped",
                           "path": null, "shadows_shipped": false, "versions": [],
                           "stability": null})
                },
                |(_, row)| row.clone(),
            )
        })
        .collect()
}

#[test]
fn source_list_text_and_json() {
    let empty = Scratch::new("empty");
    let output = clyote(&empty.0, &["list", "manifests"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        listing(
            &[(
                "pokeapi",
                "pokeapi\t0.1.1\tmanifest\tshipped\t-\t0.1.0,0.1.1\tstable\n"
            )],
            &[]
        )
    );
    let output = clyote(&empty.0, &["--json", "list", "manifests"]);
    let pokeapi = json!({"id": "pokeapi", "version": "0.1.1", "kind": "manifest",
        "origin": "shipped", "path": null, "shadows_shipped": false,
        "versions": pokeapi_versions(), "stability": "stable"});
    assert_eq!(
        json_of(&output),
        json!({"schema_version": 1, "sources": sources_json(&[("pokeapi", pokeapi)], &[])})
    );

    let bundle = bundle();
    let output = clyote(&bundle.0, &["list", "manifests"]);
    assert_eq!(
        stdout(&output),
        listing(
            &[
                (
                    "pokeapi",
                    "pokeapi\t0.1.1\tmanifest\tlocal (shadows shipped)\tmanifests/pokeapi/manifest.yaml\t0.1.0,0.1.1\t-\n"
                ),
                (
                    "tickets",
                    "tickets\t0.2.0\tmanifest\tlocal\tmanifests/tickets/manifest.yaml\t-\t-\n"
                ),
            ],
            &["tickets"]
        )
    );
    let output = clyote(&bundle.0, &["--json", "list", "manifests"]);
    let pokeapi = json!({"id": "pokeapi", "version": "0.1.1", "kind": "manifest",
        "origin": "local", "path": "manifests/pokeapi/manifest.yaml", "shadows_shipped": true,
        "versions": pokeapi_versions(), "stability": null});
    let tickets = json!({"id": "tickets", "version": "0.2.0", "kind": "manifest",
        "origin": "local", "path": "manifests/tickets/manifest.yaml", "shadows_shipped": false,
        "versions": [], "stability": null});
    let rows = [("pokeapi", pokeapi), ("tickets", tickets)];
    assert_eq!(
        json_of(&output),
        json!({"schema_version": 1, "sources": sources_json(&rows, &["tickets"])})
    );
}

#[test]
fn a_local_copy_of_the_shipped_manifest_does_not_shadow_it() {
    let scratch = Scratch::new("copy");
    write(
        &scratch.0,
        "manifests/pokeapi/manifest.yaml",
        &shipped_pokeapi(),
    );
    let output = clyote(&scratch.0, &["--json", "list", "manifests"]);
    let pokeapi = json!({"id": "pokeapi", "version": "0.1.1", "kind": "manifest",
        "origin": "local", "path": "manifests/pokeapi/manifest.yaml", "shadows_shipped": false,
        "versions": pokeapi_versions(), "stability": "stable"});
    assert_eq!(
        json_of(&output)["sources"],
        sources_json(&[("pokeapi", pokeapi)], &[])
    );
}

#[test]
fn a_later_version_of_an_experimental_id_keeps_the_word_and_no_other_edit_does() {
    let github = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/github/0.1.0/manifest.yaml"),
    )
    .unwrap();
    let later = |text: &str, version: &str| {
        let line = format!("\nversion: {version}\n");
        assert!(text.contains(&line));
        text.replacen(&line, "\nversion: 9.0.0\n", 1)
    };
    let stability = |id: &str, manifest: &str| {
        let scratch = Scratch::new("later");
        write(
            &scratch.0,
            &format!("manifests/{id}/manifest.yaml"),
            manifest,
        );
        let output = clyote(&scratch.0, &["--json", "list", "manifests"]);
        let listed = json_of(&output);
        listed["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|source| source["id"] == id)
            .unwrap()["stability"]
            .clone()
    };
    assert_eq!(
        stability("github", &later(&github, "0.1.0")),
        "experimental"
    );
    assert_eq!(
        stability("github", &format!("{github}# edited locally\n")),
        Value::Null
    );
    assert_eq!(
        stability("pokeapi", &later(&shipped_pokeapi(), "0.1.1")),
        Value::Null
    );
}

#[test]
fn a_local_copy_of_an_earlier_published_version_does_not_shadow() {
    let scratch = Scratch::new("earlier");
    let earlier = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/pokeapi/0.1.0/manifest.yaml"),
    )
    .unwrap();
    write(&scratch.0, "manifests/pokeapi/manifest.yaml", &earlier);
    let output = clyote(&scratch.0, &["--json", "list", "manifests"]);
    let pokeapi = json!({"id": "pokeapi", "version": "0.1.0", "kind": "manifest",
        "origin": "local", "path": "manifests/pokeapi/manifest.yaml", "shadows_shipped": false,
        "versions": pokeapi_versions(), "stability": "stable"});
    assert_eq!(
        json_of(&output)["sources"],
        sources_json(&[("pokeapi", pokeapi)], &[])
    );
}

#[test]
fn source_list_reads_the_bundle_that_dir_names() {
    let bundle = bundle();
    let elsewhere = Scratch::new("elsewhere");
    let output = clyote(
        &elsewhere.0,
        &[
            "--json",
            "list",
            "manifests",
            "--dir",
            bundle.0.to_str().unwrap(),
        ],
    );
    let ids: Vec<String> = json_of(&output)["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|source| source["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids, listed(&["tickets"]));
}

#[test]
fn source_describe_json_names_the_values_the_schema_asks_for() {
    let bundle = bundle();
    let output = clyote(&bundle.0, &["--json", "show", "manifest", "tickets"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(
        json_of(&output),
        json!({
            "schema_version": 1,
            "role": "source",
            "id": "tickets",
            "version": "0.2.0",
            "kind": "manifest",
            "origin": "local",
            "path": "manifests/tickets/manifest.yaml",
            "stability": null,
            "streams": [{"name": "tickets", "namespace": null,
                         "sync_modes": ["full_refresh", "incremental"],
                         "primary_key": ["id"], "cursor_field": "updated_at",
                         "schema_declared": true}],
            "values": [
                {"name": "api_key", "path": "/extract/source/secrets/api_key", "type": "string",
                 "required": true, "secret": true, "default": null, "rules": {},
                 "description": "API key sent in the X-Api-Key header.",
                 "flag": "--source-secret api_key=REFERENCE"},
                {"name": "start_date", "path": "/extract/source/config/start_date", "type": "string",
                 "required": true, "secret": false, "default": null, "rules": {"format": "date"},
                 "description": "First day to read.",
                 "flag": "--source-value start_date=VALUE"},
                {"name": "page_size", "path": "/extract/source/config/page_size", "type": "integer",
                 "required": false, "secret": false, "default": 100,
                 "rules": {"minimum": 1, "maximum": 500}, "description": null,
                 "flag": "--source-value page_size=VALUE"}
            ]
        })
    );
}

#[test]
fn source_describe_text() {
    let bundle = bundle();
    let output = clyote(&bundle.0, &["show", "manifest", "tickets"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(
        stdout(&output),
        "source tickets (version 0.2.0, kind manifest, local manifests/tickets/manifest.yaml)\n\
         \n\
         streams:\n\
         \x20 tickets  sync modes: full_refresh, incremental  primary key: id  cursor field: updated_at  schema: declared\n\
         \n\
         values:\n\
         \x20 api_key  string  required  secret  --source-secret api_key=REFERENCE\n\
         \x20   API key sent in the X-Api-Key header.\n\
         \x20 start_date  string  required  --source-value start_date=VALUE  format=date\n\
         \x20   First day to read.\n\
         \x20 page_size  integer  optional  default 100  --source-value page_size=VALUE  minimum=1 maximum=500\n"
    );
}

#[test]
fn a_shipped_source_describes_offline() {
    let empty = Scratch::new("shipped");
    let output = clyote(&empty.0, &["--json", "show", "manifest", "pokeapi"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let described = json_of(&output);
    assert_eq!(described["origin"], "shipped");
    assert_eq!(described["path"], Value::Null);
    assert_eq!(described["streams"][0]["name"], "pokemon");
    assert_eq!(described["values"][0]["name"], "page_size");
    assert_eq!(
        described["values"][0]["flag"],
        "--source-value page_size=VALUE"
    );
    assert!(
        !empty.0.join("manifests").exists(),
        "describe writes nothing"
    );
}

#[test]
fn an_unknown_source_id_is_refused_with_the_code() {
    let empty = Scratch::new("unknown");
    let output = clyote(&empty.0, &["show", "manifest", "nothing"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("CLY-MANIFEST-NOT-FOUND"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn destination_list_and_describe() {
    let empty = Scratch::new("destinations");
    let output = clyote(&empty.0, &["--json", "list", "destinations"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let listed = json_of(&output);
    assert_eq!(listed["schema_version"], 1);
    let ids: Vec<&str> = listed["destinations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    let mut expected: Vec<String> =
        std::fs::read_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../destinations"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
    expected.sort();
    assert_eq!(ids, expected.iter().map(String::as_str).collect::<Vec<_>>());
    for entry in listed["destinations"].as_array().unwrap() {
        assert!(entry["available"].is_boolean(), "{entry}");
        assert!(entry["destination_type"].is_string(), "{entry}");
        assert!(
            ["stable", "experimental"].contains(&entry["stability"].as_str().unwrap()),
            "{entry}"
        );
        if entry["available"] == json!(false) {
            assert!(
                entry["feature"].is_string() || entry.get("feature").is_none(),
                "{entry}"
            );
        }
    }
    let text = clyote(&empty.0, &["list", "destinations"]);
    assert!(
        stdout(&text).starts_with("ID\tDESTINATION TYPE\tAVAILABLE\tSTABILITY\n"),
        "{}",
        stdout(&text)
    );
    assert!(
        stdout(&text).contains("\tpubsub\t") && stdout(&text).contains("\texperimental\n"),
        "{}",
        stdout(&text)
    );
    assert!(stdout(&text).contains("\tstable\n"), "{}", stdout(&text));

    let output = clyote(&empty.0, &["--json", "show", "destination", "local"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let described = json_of(&output);
    assert_eq!(described["role"], "destination");
    assert_eq!(described["id"], "local");
    assert_eq!(described["destination_type"], "local");
    assert_eq!(described["stability"], "stable");
    assert_eq!(
        described["write_modes"],
        json!(["append", "overwrite", "append_deduped", "overwrite_deduped"])
    );
    assert_eq!(
        described["formats"],
        json!(["parquet", "avro", "csv", "orc", "jsonl"])
    );
    assert!(described["dual_source"].is_boolean());
    assert!(described["cdc_supported"].is_boolean());
    assert!(described["available"].is_boolean());
    let values = described["values"].as_array().unwrap();
    let path = values.iter().find(|value| value["name"] == "path").unwrap();
    assert_eq!(path["path"], "/extract/destination/config/path");
    assert_eq!(path["required"], false);
    assert_eq!(path["flag"], "--destination-value path=VALUE");
    assert_eq!(path["type"], "string");
    // Required values come first.
    let first_optional = values
        .iter()
        .position(|value| value["required"] == false)
        .unwrap();
    assert!(
        values[..first_optional]
            .iter()
            .all(|value| value["required"] == true)
    );
    assert!(
        values[first_optional..]
            .iter()
            .all(|value| value["required"] == false)
    );
}

#[test]
fn a_destination_secret_has_its_own_flag_and_pointer() {
    let empty = Scratch::new("postgres");
    let output = clyote(&empty.0, &["--json", "show", "destination", "postgres"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let described = json_of(&output);
    let password = described["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|value| value["name"] == "password_secret")
        .unwrap();
    assert_eq!(password["secret"], true);
    assert_eq!(
        password["path"],
        "/extract/destination/secrets/password_secret"
    );
    assert_eq!(
        password["flag"],
        "--destination-secret password_secret=REFERENCE"
    );
}

#[test]
fn an_unknown_destination_id_is_refused_with_the_code() {
    let empty = Scratch::new("no-destination");
    let output = clyote(&empty.0, &["show", "destination", "nothing"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("CLY-MANIFEST-NOT-FOUND"),
        "{}",
        stderr(&output)
    );
}

/// One refusal test per removed command: exit 64 and the new name, with nothing run.
#[test]
fn removed_commands_leave_a_stub_that_names_the_new_path() {
    let empty = Scratch::new("removed");
    let cases: &[(&[&str], &str, &str, &str)] = &[
        (
            &["destination", "spec", "--type", "gcs"],
            "destination spec",
            "show destination",
            "show destination",
        ),
        (
            &["manifest", "config-schema", "--source", "manifest.yaml"],
            "manifest config-schema",
            "show manifest",
            "show manifest",
        ),
        (
            &["init", "--source", "pokeapi", "--destination", "local"],
            "init",
            "create pipeline",
            "create pipeline",
        ),
        (
            &["read", "--source", "manifest.yaml", "--stream", "items"],
            "read",
            "sample --all",
            "sample",
        ),
        (
            &["read", "--source", "official:pokeapi"],
            "read",
            "sample --all",
            "sample",
        ),
        (
            &["destination", "check", "--destination", "destination.yaml"],
            "destination check",
            "check",
            "check",
        ),
        (
            &["init", "--list-sources"],
            "init",
            "create pipeline",
            "create pipeline",
        ),
    ];
    for (args, old, new, help) in cases {
        let output = clyote(&empty.0, args);
        assert_eq!(output.status.code(), Some(64), "{args:?}");
        assert_eq!(
            stderr(&output),
            format!(
                "error: `{old}` is now `{new}`\n\nRun 'clyote help {help}' for its arguments.\n"
            ),
            "{args:?}"
        );
        assert_eq!(stdout(&output), "", "{args:?}");
    }
}

/// A bundle with one Pipeline that parses and one that does not.
fn pipelines_bundle() -> Scratch {
    let scratch = Scratch::new("pipelines");
    write(
        &scratch.0,
        "pipelines/pokemon/pipeline.yaml",
        "api_version: clyote/v1\nkind: pipeline\nid: pokemon\nsource: {\"manifest\":\"pokeapi\"}\ndestination: {\"manifest\":\"local\"}\nstreams: [{\"name\":\"pokemon\",\"sync_mode\":\"full_refresh\"}]\n",
    );
    write(
        &scratch.0,
        "pipelines/broken/pipeline.yaml",
        "api_version: [\n",
    );
    write(&scratch.0, "pipelines/notes/readme.txt", "not a pipeline\n");
    scratch
}

#[test]
fn pipeline_list_text_and_json() {
    let empty = Scratch::new("no-pipelines");
    let output = clyote(&empty.0, &["list", "pipelines"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(stdout(&output), "ID\tSOURCE\tDESTINATION\tSTREAMS\tPATH\n");

    let scratch = pipelines_bundle();
    let output = clyote(&scratch.0, &["list", "pipelines"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let text = stdout(&output);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "ID\tSOURCE\tDESTINATION\tSTREAMS\tPATH");
    assert!(
        lines[1].starts_with("broken\t-\t-\t-\tpipelines/broken/pipeline.yaml\tCLY-"),
        "{text}"
    );
    assert_eq!(
        lines[2],
        "pokemon\tpokeapi\tlocal\tpokemon\tpipelines/pokemon/pipeline.yaml"
    );
    assert_eq!(
        lines.len(),
        3,
        "a folder with no pipeline.yaml is not listed: {text}"
    );

    let output = clyote(&scratch.0, &["--json", "list", "pipelines"]);
    let listed = json_of(&output);
    assert_eq!(listed["schema_version"], 1);
    let pipelines = listed["pipelines"].as_array().unwrap();
    assert_eq!(pipelines.len(), 2);
    assert_eq!(pipelines[0]["id"], "broken");
    assert!(
        pipelines[0]["problem"]
            .as_str()
            .unwrap()
            .starts_with("CLY-")
    );
    assert_eq!(
        pipelines[1],
        json!({
            "id": "pokemon", "source": "pokeapi", "destination": "local",
            "streams": ["pokemon"], "path": "pipelines/pokemon/pipeline.yaml",
            "problem": null
        })
    );
}

#[test]
fn pipeline_list_reads_the_bundle_that_dir_names() {
    let scratch = pipelines_bundle();
    let elsewhere = Scratch::new("elsewhere");
    let dir = scratch.0.to_str().unwrap();
    let output = clyote(&elsewhere.0, &["list", "pipelines", "--dir", dir]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert!(stdout(&output).contains("pokemon\tpokeapi\tlocal"));
}

/// A source type's manifest in the bundle is the operator's to edit: it shadows the shipped one
/// only when it is of another kind.
#[test]
fn a_local_manifest_of_a_source_type_shadows_it_only_with_another_kind() {
    let scratch = Scratch::new("types");
    let shipped = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/files/manifest.yaml"),
    )
    .unwrap();
    let shadows = |manifest: &str| {
        write(&scratch.0, "manifests/files/manifest.yaml", manifest);
        let output = clyote(&scratch.0, &["--json", "list", "manifests"]);
        json_of(&output)["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|source| source["id"] == "files")
            .unwrap()["shadows_shipped"]
            .clone()
    };
    assert_eq!(
        shadows(&shipped.replace("orders", "invoices")),
        json!(false)
    );
    // A build without the files source ships no `files` manifest to shadow.
    assert_eq!(shadows(TICKETS), json!(clyote_destinations::READS_FILES));
}

/// A command starts with what to do; started with a kind, the command to write is the answer.
#[test]
fn a_kind_is_no_command_and_help_of_it_lists_the_commands() {
    let empty = Scratch::new("kinds");
    let output = clyote(&empty.0, &["pipeline", "run", "orders"]);
    assert_eq!(output.status.code(), Some(64));
    assert_eq!(stdout(&output), "");
    assert_eq!(
        stderr(&output),
        "error: `pipeline run` is no command. Write `clyote run orders`.\n"
    );
    let output = clyote(&empty.0, &["manifest"]);
    assert_eq!(output.status.code(), Some(64));
    assert_eq!(
        stderr(&output),
        "error: `manifest` is no command: `clyote help manifest` lists what works on a manifest.\n"
    );
    let output = clyote(&empty.0, &["--json", "pipeline", "validate", "orders"]);
    assert_eq!(output.status.code(), Some(64));
    let refusal: Value = serde_json::from_str(&stderr(&output)).unwrap();
    assert_eq!(
        refusal["message"],
        "`pipeline validate` is no command. Write `clyote validate pipeline orders`."
    );

    for (kind, line) in [
        ("pipeline", "  clyote run PIPELINE"),
        ("manifest", "  clyote validate manifest MANIFEST"),
        ("stage", "  clyote run PIPELINE.STAGE"),
        ("destination", "  clyote show destination DESTINATION"),
    ] {
        let output = clyote(&empty.0, &["help", kind]);
        assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
        assert!(
            stdout(&output).starts_with(&format!("Commands that work on a {kind}:\n\n")),
            "{}",
            stdout(&output)
        );
        assert!(stdout(&output).contains(line), "{}", stdout(&output));
        let output = clyote(&empty.0, &["help", "--json", kind]);
        assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
        let tree = json_of(&output);
        assert_eq!(tree["schema_version"], 1);
        assert!(
            tree["commands"]
                .as_array()
                .is_some_and(|commands| !commands.is_empty()),
            "{tree}"
        );
    }
}

//! `--source` through the binary: a source read with no Pipeline, from a published manifest, an
//! address, a manifest of the folder and a database. The registry and the API are loopback
//! servers, and the user's own folder is one of the test.
#![cfg(all(feature = "http", feature = "localfs"))]
#[path = "support/registry.rs"]
mod registry;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use registry::{Registry, digest};
use serde_json::{Value, json};

/// An HTTPS server on loopback that answers every request with one page of two orders, and the
/// file of its certificate.
struct Api {
    port: u16,
    certificate: PathBuf,
}

impl Api {
    fn start(directory: &Path) -> Self {
        let made = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let certificate = directory.join("ca.pem");
        std::fs::write(&certificate, made.cert.pem()).unwrap();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(made.signing_key.serialize_der());
        let config = std::sync::Arc::new(
            rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![made.cert.der().clone()], key.into())
            .unwrap(),
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        // The thread ends with the test process.
        std::thread::spawn(move || {
            for socket in listener.incoming().flatten() {
                let mut tls = rustls::StreamOwned::new(
                    rustls::ServerConnection::new(config.clone()).unwrap(),
                    socket,
                );
                let mut request = Vec::new();
                let mut byte = [0; 1];
                while !request.ends_with(b"\r\n\r\n") && request.len() < 16_384 {
                    if tls.read_exact(&mut byte).is_err() {
                        break;
                    }
                    request.push(byte[0]);
                }
                let body = r#"{"data":[{"id":1,"status":"open"},{"id":2,"status":"paid"}]}"#;
                let _ = write!(
                    tls,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tls.flush();
            }
        });
        Self { port, certificate }
    }

    fn base(&self) -> String {
        format!("https://localhost:{}/v1/", self.port)
    }
}

/// A current folder that starts empty, and a user's own folder beside it.
struct World(PathBuf);

impl World {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("clyote-source-sample-{}", uuid::Uuid::new_v4()));
        for folder in ["here", "own", "home"] {
            std::fs::create_dir_all(path.join(folder)).unwrap();
        }
        Self(path.canonicalize().unwrap())
    }

    fn here(&self) -> PathBuf {
        self.0.join("here")
    }

    fn write(&self, relative: &str, contents: &str) {
        let path = self.here().join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
        command.args(arguments).current_dir(self.here());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        command
            .env("HOME", self.0.join("home"))
            .env("CLYOTE_OWN_FOLDER", self.0.join("own"))
            .env("CLYOTE_SOURCES_URL", registry::unreachable())
            .stdin(Stdio::null());
        command
    }

    /// Every file of the current folder, by its path in it.
    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        files_below(&self.here())
    }
}

impl Drop for World {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn files_below(folder: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let Ok(entries) = std::fs::read_dir(folder) else {
        return found;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files_below(&path));
        } else if path.is_file() {
            found.insert(path.clone(), std::fs::read(path).unwrap());
        }
    }
    found
}

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn done(mut command: Command) -> Output {
    let output = command.output().expect("clyote starts");
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    output
}

fn refused(mut command: Command, exit: i32, code: &str) -> String {
    let output = command.output().expect("clyote starts");
    assert_eq!(output.status.code(), Some(exit), "{}", said(&output));
    assert!(said(&output).contains(code), "{code}: {}", said(&output));
    said(&output)
}

/// The object of the run: the last line of standard output that is one.
fn result(output: &Output) -> Value {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<Value>(line).ok())
        .unwrap_or_else(|| panic!("no object: {}", said(output)))
}

/// A registry that publishes `items` 0.1.0, one list of orders of the API at `base`.
fn publishes(base: &str) -> Registry {
    let manifest = format!(
        "api_version: clyote/v1
kind: manifest
id: items
version: 0.1.0
base_url: {base}
streams:
  - name: orders
    path: orders
    records_path: [data]
    primary_key: [id]
    schema: {{type: object, properties: {{id: {{type: integer}}, status: {{type: string}}}}}}
"
    );
    let registry = Registry::empty();
    let index = json!({"schema_version": 1, "sources": {
        "items": {"versions": [{
            "version": "0.1.0",
            "min_clyote": "0.1.0",
            "date": registry::DATE,
            "files": [{
                "path": "items/0.1.0/manifest.yaml",
                "sha256": digest(manifest.as_bytes()),
            }],
        }]},
    }});
    registry.put("/sources/index.json", 200, &index.to_string());
    registry.put("/sources/items/0.1.0/manifest.yaml", 200, &manifest);
    registry
}

#[test]
fn a_published_source_is_sampled_from_a_folder_that_stays_empty() {
    let world = World::new();
    let api = Api::start(&world.0);
    let registry = publishes(&api.base());
    let run = |sources: &str| {
        let mut command = world.command(&["run", "--source", "items", "--sample", "--json"]);
        command
            .env("CLYOTE_SOURCES_URL", sources)
            .env("CLYOTE_TEST_CA_CERT", &api.certificate);
        command
    };
    let output = done(run(&registry.url()));
    let stream = &result(&output)["sample"]["streams"][0];
    assert_eq!(stream["name"], "orders", "{}", said(&output));
    assert_eq!(stream["rows"], 2, "{}", said(&output));
    assert!(std::fs::read_dir(world.here()).unwrap().next().is_none());
    let cache = world.0.join("own/cache");
    assert!(
        cache
            .join("manifests/official/items/0.1.0/manifest.yaml")
            .is_file()
    );
    assert!(cache.join("product.lock").is_file());

    // With no network the cached version is read, and said to be.
    let output = done(run(&registry::unreachable()));
    assert!(
        said(&output).contains("could not be reached"),
        "{}",
        said(&output)
    );
    // With downloads off the cache still serves, and nothing else does.
    let mut command = run(&registry.url());
    command.env("CLYOTE_SOURCES_DOWNLOAD", "off");
    done(command);
    let mut command = world.command(&["run", "--source", "customers", "--sample"]);
    command.env("CLYOTE_SOURCES_DOWNLOAD", "off");
    refused(command, 2, "CLY-SOURCE-PULL-OFFLINE");

    // A source with no sample is not read, and nothing is asked of the registry for it.
    let asked = registry.requests().len();
    let mut command = world.command(&["query", "--source", "customers", "--sample", "SELECT 1"]);
    command.env("CLYOTE_SOURCES_URL", registry.url());
    let text = refused(command, 2, "CLY-SAMPLE-NOT-FOUND");
    assert!(
        text.contains("clyote run source customers --sample"),
        "{text}"
    );
    let mut command = world.command(&["export", "--source", "items@0.2.0", "--sample", "--jsonl"]);
    command.env("CLYOTE_SOURCES_URL", registry.url());
    refused(command, 2, "CLY-SAMPLE-NOT-FOUND");
    assert_eq!(registry.requests().len(), asked);

    done(world.command(&["remove", "sample", "--source", "items", "--yes"]));
    let command = world.command(&["query", "--source", "items", "--sample", "SELECT 1"]);
    refused(command, 2, "CLY-SAMPLE-NOT-FOUND");
}

#[test]
fn the_address_of_a_list_is_looked_at_and_sampled_with_no_pipeline() {
    let world = World::new();
    let api = Api::start(&world.0);
    let address = format!("{}orders", api.base());
    let with_certificate = |arguments: &[&str]| {
        let mut command = world.command(arguments);
        command.env("CLYOTE_TEST_CA_CERT", &api.certificate);
        command
    };
    let output = done(with_certificate(&[
        "sample", "--source", &address, "--show", "2", "--json",
    ]));
    assert!(said(&output).contains("paid"), "{}", said(&output));
    assert!(world.files().is_empty());
    // The recording takes the document that was read, which no file holds.
    for (folder, command) in [
        ("checked", &["check", "source", &address][..]),
        ("sampled", &["run", "source", &address, "--sample"]),
    ] {
        let recording = world.0.join(folder);
        let mut command = command.to_vec();
        command.extend(["--record", recording.to_str().unwrap()]);
        done(with_certificate(&command));
        assert!(recording.join("pipeline.yaml").is_file(), "{folder}");
    }
    assert!(world.files().is_empty());
    // Looking writes no sample.
    refused(
        with_certificate(&["query", "--source", &address, "--sample", "SELECT 1"]),
        2,
        "CLY-SAMPLE-NOT-FOUND",
    );

    let output = done(with_certificate(&["run", "--source", &address, "--sample"]));
    let text = said(&output);
    assert!(text.contains("query source "), "{text}");
    assert!(text.contains("No destination was written to."), "{text}");
    assert!(world.files().is_empty());

    let held = address.replace("https://", "https://someone:hunter2@");
    refused(
        with_certificate(&["run", "--source", &held, "--sample"]),
        2,
        "CLY-VALUE-INVALID",
    );
    let own = files_below(&world.0.join("own"));
    assert!(
        !own.values()
            .any(|bytes| String::from_utf8_lossy(bytes).contains("hunter2")),
        "a password was written"
    );
}

#[test]
fn a_secret_reaches_a_source_of_the_folder_and_no_file() {
    const KEY: &str = "sk-test-4815162342-never-written";
    let world = World::new();
    let api = Api::start(&world.0);
    world.write(
        "manifests/tickets/manifest.yaml",
        &format!(
            "api_version: clyote/v1
kind: manifest
id: tickets
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_key]
  properties:
    api_key: {{type: string, secret: true}}
base_url: {}
auth:
  type: api_key
  header: X-Api-Key
  token: \"{{{{ config.api_key }}}}\"
streams:
  - name: tickets
    path: tickets
    records_path: [data]
    schema: {{type: object, properties: {{id: {{type: integer}}}}}}
",
            api.base()
        ),
    );
    world.write(".env", &format!("TICKETS_API_KEY={KEY}\n"));
    let before = world.files();
    let mut command = world.command(&["run", "--source", "tickets", "--sample", "--yes"]);
    command.env("CLYOTE_TEST_CA_CERT", &api.certificate);
    let output = done(command);
    assert!(!said(&output).contains(KEY), "{}", said(&output));
    assert!(world.files() == before, "the folder changed");
    let written = files_below(&world.0.join("own"));
    assert!(
        written
            .keys()
            .any(|path| path.file_name().is_some_and(|name| name == "sample.json")),
        "{:?}",
        written.keys()
    );
    for (path, bytes) in written {
        assert!(
            !String::from_utf8_lossy(&bytes).contains(KEY),
            "{}",
            path.display()
        );
    }
}

#[test]
fn source_alone_goes_only_with_a_sample_and_takes_no_pipeline() {
    let world = World::new();
    for (arguments, command) in [
        (&["run", "--source", "items"][..], "clyote run source items"),
        (
            &["query", "source", "items", "SELECT 1"],
            "clyote query source items --sample",
        ),
        (
            &["export", "--source", "items", "--jsonl"],
            "clyote export source items --sample",
        ),
    ] {
        let text = refused(world.command(arguments), 2, "CLY-SOURCE-NEEDS-PIPELINE");
        assert!(text.contains(command), "{text}");
    }
    for arguments in [
        &["run", "orders", "--source", "items", "--sample"][..],
        &["sample", "orders", "--source", "items"],
        &["run", "--source", "items", "--sample", "--plan"],
        &["run", "orders", "--yes"],
        &["run", "orders", "--stream", "orders"],
    ] {
        let output = world.command(arguments).output().expect("clyote starts");
        assert_eq!(
            output.status.code(),
            Some(64),
            "{arguments:?}: {}",
            said(&output)
        );
    }
    assert!(world.files().is_empty());
    assert!(!world.0.join("own/samples").exists());
}

/// A database declares no tables, so its sample names them, and a relative file is one of the
/// current folder.
#[cfg(feature = "duckdb")]
#[test]
fn a_database_is_sampled_by_the_tables_named() {
    let world = World::new();
    // A database that Clyote did not write: one it loaded holds its own columns.
    let file = world.here().join("warehouse.duckdb");
    let database = clyote_duckdb::open(&file).unwrap();
    database
        .execute_batch(
            "CREATE TABLE orders (id INTEGER, amount INTEGER); INSERT INTO orders VALUES (1, 10), (2, 20)",
        )
        .unwrap();
    drop(database);
    let database = "path=warehouse.duckdb";
    let asked = [
        "run",
        "--source",
        "duckdb",
        "--sample",
        "--source-value",
        database,
        "--yes",
    ];
    let text = said(&world.command(&asked).output().expect("clyote starts"));
    assert!(text.contains("--stream"), "{text}");
    let mut command = world.command(&asked);
    command.args(["--stream", "orders", "--json"]);
    let output = done(command);
    assert_eq!(
        result(&output)["sample"]["streams"][0]["rows"],
        2,
        "{}",
        said(&output)
    );
}

#[test]
fn a_password_in_an_address_is_printed_by_no_command() {
    let world = World::new();
    let address = "https://me:hunter2@api.invalid/v1/orders";
    for arguments in [
        &["run", "--source", address][..],
        &["run", "--source", address, "--sample", "--json"],
        &["query", "--source", address, "SELECT 1"],
        &[
            "query", "--source", address, "--sample", "SELECT 1", "--json",
        ],
        &["export", "--source", address, "--jsonl"],
        &["export", "--source", address, "--sample", "--jsonl"],
        &["remove", "sample", "--source", address, "--yes"],
    ] {
        let text = refused(world.command(arguments), 2, "CLY-VALUE-INVALID");
        assert!(!text.contains("hunter2"), "{arguments:?}: {text}");
    }
}

// What a person types first, in a folder with no project.

/// The command line `arguments` in the empty folder of `world`, with `sources` as the registry:
/// the exit code and both outputs.
fn typed(world: &World, sources: &str, arguments: &[&str]) -> (Option<i32>, String) {
    let mut command = world.command(arguments);
    command.env("CLYOTE_SOURCES_URL", sources);
    let output = command.output().expect("clyote starts");
    (output.status.code(), said(&output))
}

#[test]
fn a_source_typed_where_a_pipeline_goes_is_answered_with_its_commands() {
    let world = World::new();
    let registry = publishes("https://api.example.com/v1/");
    let url = registry.url();
    for arguments in [&["run", "items"][..], &["run", "items", "--sample"]] {
        let (code, text) = typed(&world, &url, arguments);
        assert_eq!(code, Some(64), "{arguments:?}: {text}");
        for part in [
            "write what `items` is: a source or a pipeline.",
            "clyote run source items --sample\n",
            "clyote run source items\n",
            "There is no pipeline named `items`",
        ] {
            assert!(text.contains(part), "{arguments:?}: {part}: {text}");
        }
    }

    let (code, text) = typed(&world, &url, &["run", "--source", "items"]);
    assert_eq!(code, Some(2), "{text}");
    assert_eq!(
        text.matches("CLY-SOURCE-NEEDS-PIPELINE").count(),
        1,
        "{text}"
    );
    assert_eq!(text.matches("run source items\n").count(), 1, "{text}");
    assert!(
        text.contains("clyote run source items --sample\n"),
        "{text}"
    );

    let (code, text) = typed(&world, &url, &["sample"]);
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("CLY-CLI-PIPELINE-REQUIRED"), "{text}");
    assert!(
        text.contains("clyote run source pokeapi --sample"),
        "{text}"
    );
    assert!(text.contains("clyote list sources"), "{text}");

    let (code, text) = typed(&world, &url, &["manifest", "items"]);
    assert_eq!(code, Some(64), "{text}");
    assert!(text.contains("`items` is a source."), "{text}");
    assert!(text.contains("clyote show source items\n"), "{text}");

    let (code, text) = typed(&world, registry::url(), &["pokeapi", "--sample"]);
    assert_eq!(code, Some(64), "{text}");
    assert!(text.contains("unrecognized subcommand 'pokeapi'"), "{text}");
    assert!(text.contains("`pokeapi` is a source."), "{text}");
    assert!(
        text.contains("clyote run source pokeapi --sample\n"),
        "{text}"
    );

    let (code, text) = typed(&world, &url, &["list", "sources"]);
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("items"), "{text}");

    let (code, text) = typed(&world, &url, &["query", "items"]);
    assert_eq!(code, Some(64), "{text}");
    assert!(text.contains("write what `items` is"), "{text}");

    assert!(world.files().is_empty(), "a refusal writes nothing");
    assert!(!world.0.join("own/samples").exists());
}

#[test]
fn with_no_registry_a_name_is_not_claimed_to_be_a_source() {
    let world = World::new();
    let (code, text) = typed(&world, &registry::unreachable(), &["run", "items"]);
    assert_eq!(code, Some(64), "{text}");
    assert!(text.contains("If `items` is a source:"), "{text}");
    assert!(!text.contains("`items` is a source."), "{text}");
}

/// The commands of `world` where the user's own folder is `~/.clyote`, with `sources` as the
/// registry.
fn at_home(world: &World, sources: &str, arguments: &[&str]) -> Command {
    let mut command = world.command(arguments);
    command
        .env_remove("CLYOTE_OWN_FOLDER")
        .env("CLYOTE_SOURCES_URL", sources);
    command
}

#[test]
fn create_outside_a_project_writes_in_ones_own_folder_and_run_works_from_there() {
    let world = World::new();
    let api = Api::start(&world.0);
    let registry = publishes(&api.base());
    let url = registry.url();
    let create = [
        "create",
        "pipeline",
        "orders",
        "--source",
        "items",
        "--destination",
        "local",
        "--yes",
    ];
    let text = said(&done(at_home(&world, &url, &create)));
    assert!(
        text.starts_with(
            "Created in ~/.clyote (no project here). For a project in this folder, add --dir ."
        ),
        "{text}"
    );
    assert!(world.files().is_empty(), "{:?}", world.files().keys());
    let own = world.0.join("home/.clyote");
    assert!(own.join("config/pipelines/orders/pipeline.yaml").is_file());
    for file in ["README.md", ".gitignore", ".gitattributes"] {
        assert!(!own.join("config").join(file).exists(), "{file}");
        assert!(!own.join(file).exists(), "{file}");
    }

    let mut run = at_home(&world, &url, &["run", "orders"]);
    run.env("CLYOTE_TEST_CA_CERT", &api.certificate);
    done(run);
    let text = said(&done(at_home(&world, &url, &["list", "pipelines"])));
    assert!(text.contains("orders"), "{text}");
    assert!(world.files().is_empty(), "{:?}", world.files().keys());
    assert!(own.join("_clyote/control/orders/objects").is_dir());
    assert!(own.join("data/raw/items").is_dir());

    // 0.1.3 with `--dir ~/.clyote` wrote at the top of the folder: that Pipeline is still found,
    // by name and in the list, and a new one does not take its name.
    for entry in std::fs::read_dir(own.join("config")).unwrap() {
        let entry = entry.unwrap();
        std::fs::rename(entry.path(), own.join(entry.file_name())).unwrap();
    }
    // As an upgrade finds it: the state knows the Pipeline where it is, so this one starts anew.
    std::fs::remove_dir_all(own.join("_clyote")).unwrap();
    std::fs::remove_dir_all(own.join("data")).unwrap();
    let text = said(&done(at_home(&world, &url, &["list", "pipelines"])));
    assert!(text.contains("orders"), "{text}");
    let mut run = at_home(&world, &url, &["run", "orders"]);
    run.env("CLYOTE_TEST_CA_CERT", &api.certificate);
    done(run);
    let text = refused(at_home(&world, &url, &create), 2, "already exists");
    assert!(!own.join("config/pipelines/orders").exists(), "{text}");

    // `--dir .` makes the project here, and from then on this folder is the one written.
    let create = [
        "create",
        "pipeline",
        "here",
        "--source",
        "items",
        "--destination",
        "local",
        "--dir",
        ".",
        "--yes",
    ];
    done(at_home(&world, &url, &create));
    assert!(world.here().join("pipelines/here/pipeline.yaml").is_file());
    let text = said(&done(at_home(&world, &url, &["list", "pipelines"])));
    // The first column names the Pipeline; `orders` is also the stream of this one.
    assert!(
        text.contains("here") && !text.lines().any(|line| line.starts_with("orders")),
        "{text}"
    );
}

#[test]
fn a_pipeline_with_no_destination_is_sampled_and_says_how_to_load_it() {
    let world = World::new();
    let api = Api::start(&world.0);
    let registry = publishes(&api.base());
    let url = registry.url();
    let create = [
        "create",
        "pipeline",
        "orders",
        "--source",
        "items",
        "--destination",
        "none",
        "--yes",
    ];
    let text = said(&done(at_home(&world, &url, &create)));
    let (_, load) = text
        .split_once("To load it, give it a destination:")
        .expect("the way to a destination is said");
    let load = load
        .lines()
        .find_map(|line| line.trim().strip_prefix("clyote "))
        .expect("a command to copy");

    let mut sample = at_home(&world, &url, &["run", "orders", "--sample"]);
    sample.env("CLYOTE_TEST_CA_CERT", &api.certificate);
    done(sample);

    // The command as printed gives it a destination, from the same folder.
    let words: Vec<&str> = load.split_whitespace().collect();
    done(at_home(&world, &url, &words));
    let mut run = at_home(&world, &url, &["run", "orders"]);
    run.env("CLYOTE_TEST_CA_CERT", &api.certificate);
    done(run);
}

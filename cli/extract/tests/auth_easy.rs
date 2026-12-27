//! A Pipeline's keys, as a person gives them: the reference `create pipeline` writes, the `.env`
//! of the project, what a refused request says, and no request at all while a secret is missing.
//! The API is a plain HTTP server on loopback that counts what reaches it.
#![cfg(all(feature = "http", feature = "localfs"))]

use std::{
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Output},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use serde_json::{Value, json};

/// The one key the API takes. It reaches the commands through `.env` or the environment only.
const KEY: &str = "made-up-orders-key-5521";
const WRONG_KEY: &str = "made-up-wrong-key-8830";
/// `<MANIFEST>_<FIELD>` of the manifest `orders-api` and its secret `api_token`.
const VARIABLE: &str = "ORDERS_API_API_TOKEN";
const PIPELINE: &str = "pipelines/orders/pipeline.yaml";

/// A server that answers 200 to the right bearer token and `refusal` to anything else.
struct Api {
    port: u16,
    requests: Arc<AtomicUsize>,
}

impl Api {
    fn start(refusal: u16) -> Self {
        Self::refusing(refusal, r#"{"error":"refused"}"#)
    }

    /// [`Api::start`] with what a refusal says.
    fn refusing(refusal: u16, said: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        // The thread ends with the test process.
        thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { continue };
                // The whole request, a body included: closing on unread bytes resets the answer.
                let request = whole_request(&mut socket);
                counted.fetch_add(1, Ordering::SeqCst);
                // The token endpoint of an OAuth grant hands the key out as the access token.
                let granted = format!(r#"{{"access_token":"{KEY}","expires_in":3600}}"#);
                let (status, body) = if request.starts_with("POST /oauth/token ") {
                    (200, granted.as_str())
                } else if request.contains(&format!("Bearer {KEY}")) {
                    (
                        200,
                        r#"{"data":{"items":[{"order_id":1,"status":"open","updated_at":"2026-02-01T00:00:00Z"}]}}"#,
                    )
                } else {
                    (refusal, said)
                };
                let response = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes());
            }
        });
        Self { port, requests }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

/// The request on `socket`: its head, and as much body as its `Content-Length` says.
fn whole_request(socket: &mut std::net::TcpStream) -> String {
    let mut held = Vec::new();
    let mut buffer = [0u8; 8192];
    loop {
        let read = socket.read(&mut buffer).unwrap_or(0);
        held.extend_from_slice(&buffer[..read]);
        let text = String::from_utf8_lossy(&held);
        let complete = text.split_once("\r\n\r\n").is_some_and(|(head, body)| {
            let length = head.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())?
            });
            body.len() >= length.unwrap_or(0)
        });
        if complete || read == 0 {
            return text.into_owned();
        }
    }
}

struct Project(PathBuf);

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Project {
    /// A project whose Pipeline `orders` reads `api`, made with the commands: no flag names the
    /// secret. `auth` is what `create manifest` is told of the API's authentication.
    fn new(api: &Api, auth: &str) -> (Self, String) {
        Self::with(api, auth, &[])
    }

    /// [`Self::new`] with more flags for `create pipeline`.
    fn with(api: &Api, auth: &str, flags: &[&str]) -> (Self, String) {
        let path = std::env::temp_dir().join(format!(
            "clyote-auth-easy-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        let project = Self(path.canonicalize().unwrap());
        let manifest = "manifests/orders-api/manifest.yaml";
        succeeded(&project.run(
            &[
                "create",
                "manifest",
                "--dir",
                ".",
                "--offline",
                "orders-api",
                "--url",
                "https://api.example.test/v1/",
                "--auth",
                auth,
                "--stream",
                "orders=orders",
                "--records-path",
                "orders=data.items",
                "--documentation",
                "https://docs.example.test/orders-api",
                "--out",
                manifest,
            ],
            &[],
        ));
        let store = format!("path={}", project.0.join("data").display());
        let mut create = vec![
            "create",
            "pipeline",
            "orders",
            "--source",
            "orders-api",
            "--destination",
            "local",
            "--destination-value",
            &store,
            "--destination-value",
            "format=jsonl",
            "--yes",
        ];
        create.extend_from_slice(flags);
        let created = succeeded(&project.run(&create, &[]));
        // The test API is plain HTTP on loopback: the manifest names it, the Pipeline lists it.
        let text = std::fs::read_to_string(project.0.join(manifest)).unwrap();
        let local = format!("http://127.0.0.1:{}/v1/", api.port);
        std::fs::write(
            project.0.join(manifest),
            text.replace("https://api.example.test/v1/", &local),
        )
        .unwrap();
        let mut document: Value =
            serde_saphyr::from_str(&std::fs::read_to_string(project.0.join(PIPELINE)).unwrap())
                .unwrap();
        document["extract"]["source"]["network"] = json!({
            "allow_hosts": ["127.0.0.1"],
            "insecure_http_hosts": [format!("127.0.0.1:{}", api.port)],
        });
        std::fs::write(
            project.0.join(PIPELINE),
            serde_saphyr::to_string(&document).unwrap(),
        )
        .unwrap();
        (project, created)
    }

    /// Writes the `settings.yaml` of the project, with `blocks` under its head.
    fn settings(&self, blocks: &str) {
        let text = format!("api_version: clyote/v1\nkind: settings\n{blocks}");
        std::fs::write(self.0.join("settings.yaml"), text).unwrap();
    }

    fn dot_env(&self, text: &str) {
        std::fs::write(self.0.join(".env"), text).unwrap();
    }

    fn run(&self, arguments: &[&str], environment: &[(&str, &str)]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(arguments)
            .current_dir(&self.0)
            .env("CLYOTE_CONFIG_DIR", self.0.join("config-root"))
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost")
            .env_remove("CLYOTE_DOTENV")
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_TEST_TODAY")
            .env_remove("CLYOTE_LOG_LEVEL")
            .env_remove("CLYOTE_QUIET")
            .env_remove(VARIABLE)
            .envs(environment.iter().copied())
            .output()
            .expect("clyote starts")
    }
}

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn succeeded(output: &Output) -> String {
    assert_eq!(output.status.code(), Some(0), "{}", said(output));
    said(output)
}

fn failed(output: &Output) -> String {
    assert_ne!(output.status.code(), Some(0), "{}", said(output));
    said(output)
}

fn no_key_in(text: &str) {
    assert!(!text.contains(KEY) && !text.contains(WRONG_KEY), "{text}");
}

#[test]
fn a_secret_nobody_gave_is_written_as_a_reference_and_no_request_leaves_without_it() {
    let api = Api::start(401);
    let (project, created) = Project::new(&api, "bearer");
    assert!(
        created.contains(&format!("  {VARIABLE}  (source api_token)")),
        "{created}"
    );
    let pipeline = std::fs::read_to_string(project.0.join(PIPELINE)).unwrap();
    assert!(
        pipeline.contains(&format!("api_token: env:{VARIABLE}")),
        "{pipeline}"
    );
    let ignored = std::fs::read_to_string(project.0.join(".gitignore")).unwrap();
    assert!(ignored.lines().any(|line| line == ".env"), "{ignored}");

    let naming: [&[&str]; 3] = [
        &["check", "orders"],
        &["sample", "orders"],
        &["run", "orders"],
    ];
    for arguments in naming {
        let text = failed(&project.run(arguments, &[]));
        assert!(text.contains(VARIABLE), "{arguments:?}: {text}");
        assert!(text.contains("`.env`"), "{arguments:?}: {text}");
    }
    let others: [&[&str]; 4] = [
        &["sample", "orders", "--all"],
        &["list", "streams", "orders"],
        &[
            "detect",
            "pagination",
            "--pipeline",
            PIPELINE,
            "--stream",
            "orders",
        ],
        &["infer", "schema", "--pipeline", PIPELINE],
    ];
    for arguments in others {
        let text = failed(&project.run(arguments, &[]));
        assert!(text.contains(VARIABLE), "{arguments:?}: {text}");
        assert!(text.contains("`.env`"), "{arguments:?}: {text}");
        assert_eq!(api.requests(), 0, "{arguments:?}: {text}");
    }
    assert_eq!(api.requests(), 0);
}

/// Changes the Pipeline `orders` as `edit` says.
fn edit_pipeline(project: &Project, edit: impl FnOnce(&mut Value)) {
    let path = project.0.join(PIPELINE);
    let mut document: Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    edit(&mut document);
    std::fs::write(path, serde_saphyr::to_string(&document).unwrap()).unwrap();
}

#[test]
fn every_secret_with_no_value_is_named_at_once_and_nothing_is_sent() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    edit_pipeline(&project, |document| {
        document["notify"] = json!([{"url": "env:MADE_UP_HOOK_URL", "on": ["failure"]}]);
    });
    let text = failed(&project.run(&["check", "orders", "--notify"], &[]));
    for named in [
        "`secrets.api_token` of the source",
        &format!("env:{VARIABLE}"),
        "`notify[0].url`",
        "env:MADE_UP_HOOK_URL",
    ] {
        assert!(text.contains(named), "{named}: {text}");
    }
    assert_eq!(api.requests(), 0, "{text}");
}

#[test]
fn a_destination_with_no_access_check_does_not_fail_check() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    edit_pipeline(&project, |document| {
        document["extract"]["destination"] = json!({"manifest": "devnull"});
    });
    let key = [(VARIABLE, KEY)];
    let text = succeeded(&project.run(&["check", "orders"], &key));
    assert!(text.contains("Destination: not checked"), "{text}");
    assert!(!text.contains("Destination: reachable"), "{text}");
    let output = project.run(&["check", "orders", "--json"], &key);
    succeeded(&output);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["destination"]["status"], "not_checked", "{report}");
    // The source is still checked, and its failure still fails the command.
    let text = failed(&project.run(&["check", "orders"], &[(VARIABLE, WRONG_KEY)]));
    assert!(text.contains("401"), "{text}");
}

/// A destination secret is named like a source secret, before the source is asked; `sample`
/// writes to no destination and asks for none of its secrets.
#[cfg(feature = "azure")]
#[test]
fn a_missing_destination_secret_is_named_before_any_request() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    edit_pipeline(&project, |document| {
        document["extract"]["destination"] = json!({
            "manifest": "azure_blob",
            "config": {"account": "madeupaccount", "container": "made-up", "format": "jsonl"},
            "secrets": {"secret": "env:MADE_UP_ACCOUNT_KEY"},
        });
    });
    let key = [(VARIABLE, KEY)];
    for arguments in [&["check", "orders"][..], &["run", "orders"]] {
        let text = failed(&project.run(arguments, &key));
        assert!(
            text.contains("`secrets.secret` of the destination reads env:MADE_UP_ACCOUNT_KEY"),
            "{arguments:?}: {text}"
        );
        assert_eq!(api.requests(), 0, "{arguments:?}: {text}");
        // With the source key missing as well, one message names both.
        let text = failed(&project.run(arguments, &[]));
        assert!(text.contains(VARIABLE), "{arguments:?}: {text}");
        assert!(
            text.contains("MADE_UP_ACCOUNT_KEY"),
            "{arguments:?}: {text}"
        );
        assert_eq!(api.requests(), 0, "{arguments:?}: {text}");
    }
    succeeded(&project.run(&["sample", "orders"], &key));
    assert!(api.requests() > 0);
}

#[test]
fn the_env_file_of_the_project_gives_the_key_and_a_variable_that_is_set_wins() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    project.dot_env(&format!(
        "# the shop\nCLYOTE_CONTROL_BUCKET=not-read\n{VARIABLE}=\"{KEY}\"\nhalf a line made-up-canary\n"
    ));
    for arguments in [
        &["check", "orders"][..],
        &["sample", "orders"],
        &["sample", "orders", "--all"],
        &["run", "orders"],
    ] {
        let before = api.requests();
        let text = succeeded(&project.run(arguments, &[]));
        assert!(api.requests() > before, "{arguments:?}");
        no_key_in(&text);
        // A bad line is named by its number, never by what it holds.
        assert!(text.contains("line 4 of "), "{arguments:?}: {text}");
        assert!(!text.contains("made-up-canary"), "{arguments:?}: {text}");
    }
    // The variable of the process wins over the file.
    let text = failed(&project.run(&["check", "orders"], &[(VARIABLE, WRONG_KEY)]));
    assert!(
        text.contains("Source HTTP authentication failed."),
        "{text}"
    );
    no_key_in(&text);
    // Where the file is not to be read, the variable is missing.
    let before = api.requests();
    let text = failed(&project.run(&["check", "orders"], &[("CLYOTE_DOTENV", "off")]));
    assert!(text.contains(VARIABLE), "{text}");
    assert_eq!(api.requests(), before);
}

#[test]
fn a_401_names_the_secrets_used_and_their_references() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    let used = format!("Secrets the source used: `api_token` (env:{VARIABLE}).");
    for arguments in [
        &["check", "orders"][..],
        &["check", "orders", "--json"],
        &["sample", "orders"],
        &["run", "orders"],
        &["run", "orders", "--json"],
    ] {
        let text = failed(&project.run(arguments, &[(VARIABLE, WRONG_KEY)]));
        assert!(text.contains("401"), "{arguments:?}: {text}");
        assert!(text.contains(&used), "{arguments:?}: {text}");
        no_key_in(&text);
    }
}

#[test]
fn a_401_and_a_403_say_what_the_source_answered() {
    for refusal in [401, 403] {
        let api = Api::refusing(refusal, r#"{"message":"the key was revoked yesterday"}"#);
        let (project, _) = Project::new(&api, "bearer");
        for arguments in [&["sample", "orders"][..], &["run", "orders", "--json"]] {
            let text = failed(&project.run(arguments, &[(VARIABLE, WRONG_KEY)]));
            assert!(
                text.contains("the key was revoked yesterday"),
                "{refusal} {arguments:?}: {text}"
            );
            no_key_in(&text);
        }
    }
}

#[test]
fn a_403_of_a_source_with_no_key_says_how_to_register_one() {
    let api = Api::start(403);
    let (project, _) = Project::new(&api, "none");
    for arguments in [&["check", "orders"][..], &["run", "orders"]] {
        let text = failed(&project.run(arguments, &[]));
        assert!(text.contains("403"), "{arguments:?}: {text}");
        assert!(
            text.contains("This source has no key registered, and the API seems to ask for one (a 403 can have other reasons)."),
            "{arguments:?}: {text}"
        );
    }
}

#[test]
fn a_secret_that_expires_is_warned_about_from_fourteen_days_before_and_the_command_goes_on() {
    let api = Api::start(401);
    let (project, _) = Project::with(
        &api,
        "bearer",
        &["--source-secret-expires", "api_token=2031-03-15"],
    );
    let document: Value =
        serde_saphyr::from_str(&std::fs::read_to_string(project.0.join(PIPELINE)).unwrap())
            .unwrap();
    assert_eq!(
        document["extract"]["source"]["secrets"]["api_token"],
        json!({"from": format!("env:{VARIABLE}"), "expires_on": "2031-03-15"})
    );
    let event = "\"event\":\"clyote_secret_expiring\"";
    let near: &[(&str, &str)] = &[(VARIABLE, KEY), ("CLYOTE_TEST_TODAY", "2031-03-06")];
    for arguments in [
        &["validate", "pipeline", "orders"][..],
        &["check", "orders"],
        &["sample", "orders"],
        &["sample", "orders", "--all"],
        &["run", "orders"],
    ] {
        let text = succeeded(&project.run(arguments, near));
        assert_eq!(text.matches(event).count(), 1, "{arguments:?}: {text}");
        assert!(
            text.contains("\"severity\":\"WARNING\""),
            "{arguments:?}: {text}"
        );
        assert!(text.contains("\"days_left\":9"), "{arguments:?}: {text}");
        no_key_in(&text);
    }
    let text = succeeded(&project.run(
        &["validate", "pipeline", "orders", "--log-format", "human"],
        near,
    ));
    assert!(
        text.contains("Warning: api_token expires in 9 days (pipeline orders)"),
        "{text}"
    );
    // `validate` alone goes through every pipeline of the project.
    let mut copy: Value =
        serde_saphyr::from_str(&std::fs::read_to_string(project.0.join(PIPELINE)).unwrap())
            .unwrap();
    copy["id"] = json!("again");
    std::fs::create_dir_all(project.0.join("pipelines/again")).unwrap();
    std::fs::write(
        project.0.join("pipelines/again/pipeline.yaml"),
        serde_saphyr::to_string(&copy).unwrap(),
    )
    .unwrap();
    let text = succeeded(&project.run(&["validate"], near));
    assert_eq!(text.matches(event).count(), 2, "{text}");
    std::fs::remove_dir_all(project.0.join("pipelines/again")).unwrap();
    let early = [("CLYOTE_TEST_TODAY", "2031-02-28")];
    let text = succeeded(&project.run(&["validate", "pipeline", "orders"], &early));
    assert!(!text.contains(event), "{text}");

    // After the date the run still tries.
    let past = [(VARIABLE, KEY), ("CLYOTE_TEST_TODAY", "2031-03-20")];
    let before = api.requests();
    let text = succeeded(&project.run(&["run", "orders", "--log-format", "human"], &past));
    assert!(api.requests() > before, "{text}");
    assert!(
        text.contains("Warning: api_token expired 5 days ago"),
        "{text}"
    );
    let probably = "`api_token` has `expires_on` 2031-03-15: the key has probably expired.";
    let refused = [(VARIABLE, WRONG_KEY), ("CLYOTE_TEST_TODAY", "2031-03-20")];
    for arguments in [&["check", "orders"][..], &["run", "orders"]] {
        let text = failed(&project.run(arguments, &refused));
        assert!(text.contains(probably), "{arguments:?}: {text}");
        no_key_in(&text);
    }
    let refused = [(VARIABLE, WRONG_KEY), ("CLYOTE_TEST_TODAY", "2031-03-06")];
    let text = failed(&project.run(&["check", "orders"], &refused));
    assert!(!text.contains("probably expired"), "{text}");

    let shown = succeeded(&project.run(&["show", "pipeline", "orders"], &[]));
    assert!(
        shown.contains("expires: api_token (source) on 2031-03-15"),
        "{shown}"
    );
    let shown = succeeded(&project.run(&["show", "pipeline", "orders", "--json"], &[]));
    assert!(shown.contains("\"secret_expiry\""), "{shown}");
}

#[test]
fn settings_yaml_says_how_many_days_ahead_an_expiry_is_warned_about() {
    let api = Api::start(401);
    let (project, _) = Project::with(
        &api,
        "bearer",
        &["--source-secret-expires", "api_token=2031-03-15"],
    );
    let event = "\"event\":\"clyote_secret_expiring\"";
    // Twenty days before the date: farther than the 14 days a command takes on its own.
    let today = [("CLYOTE_TEST_TODAY", "2031-02-23")];
    let text = succeeded(&project.run(&["validate", "pipeline", "orders"], &today));
    assert!(!text.contains(event), "{text}");

    project.settings("secrets:\n  expiry_notice_days: 30\n");
    let text = succeeded(&project.run(&["validate", "pipeline", "orders"], &today));
    assert_eq!(text.matches(event).count(), 1, "{text}");
    assert!(text.contains("\"days_left\":20"), "{text}");
}

#[test]
fn the_log_level_of_settings_yaml_holds_until_a_flag_names_another() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    project.settings("log:\n  level: error\n  format: json\n");
    let key = [(VARIABLE, KEY)];
    let severity = |name: &str| format!("\"severity\":\"{name}\"");

    let output = project.run(&["run", "orders"], &key);
    let text = succeeded(&output);
    let stderr = String::from_utf8_lossy(&output.stderr);
    for below in ["DEBUG", "INFO", "WARNING"] {
        assert!(!stderr.contains(&severity(below)), "{text}");
    }

    // The same folder with a flag: the lifecycle of the run, and the warning of plain HTTP.
    let output = project.run(&["--log-level", "info", "run", "orders"], &key);
    let text = succeeded(&output);
    let stderr = String::from_utf8_lossy(&output.stderr);
    for written in ["INFO", "WARNING"] {
        assert!(stderr.contains(&severity(written)), "{text}");
    }
}

#[test]
fn validate_names_settings_yaml_as_the_source_of_the_log_level() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    project.settings("log:\n  level: error\n");

    let output = project.run(&["validate", "pipeline", "orders", "--json"], &[]);
    let text = succeeded(&output);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        report["settings"]["values"]["log.level"], "settings.yaml",
        "{text}"
    );
}

#[test]
fn an_expiry_of_a_secret_that_is_not_there_is_refused() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    for given in ["nothing=2031-03-15", "api_token=15/03/2031"] {
        let text = failed(&project.run(
            &[
                "create",
                "pipeline",
                "again",
                "--source",
                "orders-api",
                "--source-secret-expires",
                given,
                "--yes",
            ],
            &[],
        ));
        assert!(text.contains("CLY-VALUE-INVALID"), "{given}: {text}");
    }
}

/// `repair` says of a refused key what `run` says, and does not offer itself as the way on.
#[test]
fn a_repair_with_a_refused_key_names_the_secret_and_is_not_retryable() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    // The stream gets a datetime cursor, which a repair ranges over.
    let manifest = project.0.join("manifests/orders-api/manifest.yaml");
    let mut document: Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&manifest).unwrap()).unwrap();
    let stream = &mut document["streams"][0];
    stream["primary_key"] = json!(["order_id"]);
    stream["incremental"] = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%SZ",
        "start": "2026-01-01T00:00:00Z",
        "end": "{{ now_utc() }}",
        "start_param": "since",
        "end_param": "until",
        "inject_into": "request_parameter",
    });
    stream["schema"] = json!({"type": "object", "properties": {
        "order_id": {"type": "integer"},
        "updated_at": {"type": "string", "format": "date-time"},
    }});
    std::fs::write(&manifest, serde_saphyr::to_string(&document).unwrap()).unwrap();
    edit_pipeline(&project, |document| {
        document["extract"]["streams"] = json!([{"name": "orders", "sync_mode": "incremental"}]);
        document["extract"]["output"] = json!({"write_mode": "append"});
    });
    succeeded(&project.run(&["run", "orders"], &[(VARIABLE, KEY)]));

    let repair = [
        "repair",
        "orders.orders",
        "--yes",
        "--dedup",
        "replace",
        "--step",
        "P1D",
        "--from",
        "2026-01-01T00:00:00Z",
        "--to",
        "2026-01-02T00:00:00Z",
    ];
    let used = format!("Secrets the source used: `api_token` (env:{VARIABLE}).");
    let before = api.requests();
    let text = failed(&project.run(&repair, &[(VARIABLE, WRONG_KEY)]));
    assert_eq!(api.requests(), before + 1, "{text}");
    assert!(text.contains("status=401"), "{text}");
    assert!(text.contains(&used), "{text}");
    assert!(text.contains("Fix the key or its access first"), "{text}");
    assert!(!text.contains("\nContinue with:"), "{text}");
    no_key_in(&text);

    let mut json_repair = repair.to_vec();
    json_repair.push("--json");
    let output = project.run(&json_repair, &[(VARIABLE, WRONG_KEY)]);
    let text = failed(&output);
    no_key_in(&text);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["http_error"]["status"], 401, "{report}");
    assert_eq!(report["retryable"], false, "{report}");
    assert_eq!(report["retry_class"], "config", "{report}");
    assert!(
        report["credentials"].as_str().unwrap().contains(&used),
        "{report}"
    );
}

/// A key that no header can carry is refused at once, by the name of its secret.
#[test]
fn a_key_with_a_character_no_header_carries_sends_nothing() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    for broken in ["made-up-chavé-31", "made-up-🔑-31", "made-up-31\n"] {
        for arguments in [
            &["check", "orders"][..],
            &["sample", "orders"],
            &["run", "orders"],
        ] {
            let text = failed(&project.run(arguments, &[(VARIABLE, broken)]));
            assert!(
                text.contains("holds a character that a header cannot carry"),
                "{arguments:?}: {text}"
            );
            assert!(text.contains("`api_token`"), "{arguments:?}: {text}");
            assert!(!text.contains("made-up"), "{arguments:?}: {text}");
            assert_eq!(api.requests(), 0, "{arguments:?}: {text}");
        }
    }
}

/// The token of an OAuth grant is asked for with a POST, which the GET-only probe lets through.
#[test]
fn detect_pagination_takes_an_oauth_grant() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    let manifest = project.0.join("manifests/orders-api/manifest.yaml");
    let mut document: Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&manifest).unwrap()).unwrap();
    document["auth"] = json!({
        "type": "oauth2_client_credentials",
        "token_url": format!("http://127.0.0.1:{}/oauth/token", api.port),
        "client_id": "{{ config.client_id }}",
        "client_secret": "{{ config.api_token }}",
    });
    document["config_schema"]["properties"]["client_id"] = json!({"type": "string"});
    std::fs::write(&manifest, serde_saphyr::to_string(&document).unwrap()).unwrap();
    edit_pipeline(&project, |document| {
        document["extract"]["source"]["config"] = json!({"client_id": "made-up-client"});
    });
    let text = succeeded(&project.run(
        &[
            "detect",
            "pagination",
            "--pipeline",
            PIPELINE,
            "--stream",
            "orders",
        ],
        &[(VARIABLE, "made-up-client-secret")],
    ));
    assert!(!text.contains("CLY-EXECUTION-CONFIGURATION"), "{text}");
    assert!(api.requests() >= 2, "{text}");
    no_key_in(&text);
}

/// The commands `create manifest` ends by naming: a manifest with no Pipeline, and the key in
/// `.env`.
#[test]
fn a_manifest_alone_takes_its_key_from_the_env_file() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    std::fs::remove_dir_all(project.0.join("pipelines")).unwrap();
    let secret = format!("api_token=env:{VARIABLE}");
    for command in [["detect", "pagination"], ["infer", "schema"]] {
        let arguments = [
            command[0],
            command[1],
            "orders-api",
            "--source-secret",
            &secret,
        ];
        let _ = std::fs::remove_file(project.0.join(".env"));
        let text = failed(&project.run(&arguments, &[]));
        assert!(text.contains("CLY-EXECUTION-SECRET"), "{text}");
        project.dot_env(&format!("{VARIABLE}={KEY}\n"));
        let output = project.run(&arguments, &[]);
        let text = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!text.contains("CLY-EXECUTION-SECRET"), "{text}");
        no_key_in(&text);
    }
}

/// Replaces the list of streams of the manifest by one stream that a request resolves.
#[cfg(all(feature = "pubsub", feature = "sheets"))]
fn resolve_streams_by_request(project: &Project, api: &Api) {
    let path = project.0.join("manifests/orders-api/manifest.yaml");
    let mut document: Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    document["streams"] = json!([]);
    document["dynamic_streams"] = json!([{
        "name": "resolved",
        "check": {"stream_count": 1},
        "instances": {"request": {
            "url": format!("http://127.0.0.1:{}/v1/catalog", api.port),
            "records_path": [],
        }},
        "template": {
            "name": "{{ instance.id }}",
            "path": "orders",
            "records_path": ["data", "items"],
            "schema": {"type": "object", "properties": {"order_id": {"type": "integer"}}},
        },
    }]);
    // JSON is YAML too, and it writes a number of any precision as a number.
    std::fs::write(path, document.to_string()).unwrap();
}

/// A destination that takes records as they come is asked for its secret before the source is
/// read, and also when a request says which streams there are.
#[cfg(all(feature = "pubsub", feature = "sheets"))]
#[test]
fn a_record_destination_with_no_secret_is_refused_before_the_source_is_read() {
    for (manifest, mut config) in [
        ("pubsub", json!({"project": "made-up", "topic": "made-up"})),
        ("sheets", json!({"spreadsheet_id": "made-up"})),
    ] {
        for resolved in [false, true] {
            let api = Api::start(401);
            let (project, _) = Project::new(&api, "bearer");
            if resolved {
                resolve_streams_by_request(&project, &api);
            }
            config["endpoint"] = json!(format!("http://127.0.0.1:{}", api.port));
            edit_pipeline(&project, |document| {
                document["extract"]["destination"] = json!({
                    "manifest": manifest,
                    "config": config,
                    "secrets": {"access_token_secret": "env:MADE_UP_SINK_TOKEN"},
                });
                document["extract"]["output"]["write_mode"] = json!("append");
            });
            let text = failed(&project.run(&["run", "orders"], &[(VARIABLE, KEY)]));
            assert!(
                text.contains("MADE_UP_SINK_TOKEN"),
                "{manifest} {resolved}: {text}"
            );
            assert_eq!(api.requests(), 0, "{manifest} {resolved}: {text}");
        }
    }
}

/// A `basic` password the manifest declares is not sent empty because nobody registered it.
#[test]
fn a_declared_basic_password_with_no_secret_sends_nothing() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    let manifest = project.0.join("manifests/orders-api/manifest.yaml");
    let mut document: Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&manifest).unwrap()).unwrap();
    document["auth"] = json!({
        "type": "basic",
        "username": "{{ config.username }}",
        "password": "{{ config.password }}",
    });
    document["config_schema"]["properties"]["username"] = json!({"type": "string"});
    document["config_schema"]["properties"]["password"] = json!({"type": "string", "secret": true});
    std::fs::write(&manifest, serde_saphyr::to_string(&document).unwrap()).unwrap();
    edit_pipeline(&project, |document| {
        document["extract"]["source"]["config"] = json!({"username": "made-up-user"});
    });
    let text = failed(&project.run(&["run", "orders"], &[(VARIABLE, KEY)]));
    assert!(text.contains("CLY-SECRET-REFERENCE-REQUIRED"), "{text}");
    assert!(text.contains("password: env:NAME"), "{text}");
    assert_eq!(api.requests(), 0, "{text}");
}

#[test]
fn a_value_of_only_spaces_counts_as_missing() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    for blank in ["   ", "\n", " \t "] {
        let text = failed(&project.run(&["sample", "orders"], &[(VARIABLE, blank)]));
        assert!(text.contains(VARIABLE), "{blank:?}: {text}");
        assert_eq!(api.requests(), 0, "{blank:?}: {text}");
    }
    project.dot_env(&format!("{VARIABLE}=\"   \"\n"));
    let text = failed(&project.run(&["sample", "orders"], &[]));
    assert!(text.contains(VARIABLE), "{text}");
    assert_eq!(api.requests(), 0, "{text}");
}

/// A server's child takes no value it could not mask, and says that this is why.
#[test]
fn a_value_too_short_for_the_mcp_server_is_said_to_be_so() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    project.dot_env(&format!("{VARIABLE}=abc\n"));
    let text = failed(&project.run(&["sample", "orders"], &[("CLYOTE_DOTENV_NAMES", VARIABLE)]));
    assert!(text.contains("fewer than 6 bytes"), "{text}");
    assert_eq!(api.requests(), 0, "{text}");
}

/// With the state elsewhere `.env` is read all the same, so a missing key is said as anywhere.
#[cfg(feature = "gcs")]
#[test]
fn a_missing_key_names_the_env_file_also_when_the_state_is_elsewhere() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    edit_pipeline(&project, |document| {
        document["extract"]["destination"] = json!({
            "manifest": "gcs",
            "config": {"bucket": "made-up-bucket", "format": "jsonl"},
        });
    });
    let text = failed(&project.run(&["run", "orders"], &[]));
    assert!(text.contains(VARIABLE), "{text}");
    assert!(text.contains("in the project's `.env`"), "{text}");
    assert!(!text.contains("--dotenv"), "{text}");
    assert_eq!(api.requests(), 0, "{text}");
}

/// A secret that `.env` holds is read whatever the destination, and the command says which names it
/// took from the file, never their values.
#[cfg(feature = "gcs")]
#[test]
fn a_secret_of_the_env_file_is_read_for_a_remote_destination_and_said() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    project.dot_env(&format!("{VARIABLE}={KEY}\n"));
    // `create pipeline` writes no list of plain-HTTP hosts: it reads the manifest with `https`.
    let manifest = project.0.join("manifests/orders-api/manifest.yaml");
    let local = std::fs::read_to_string(&manifest).unwrap();
    let https = local.replace(
        &format!("http://127.0.0.1:{}/v1/", api.port),
        "https://api.example.test/v1/",
    );
    std::fs::write(&manifest, https).unwrap();
    let created = succeeded(&project.run(
        &[
            "create",
            "pipeline",
            "shared",
            "--source",
            "orders-api",
            "--destination",
            "gcs",
            "--destination-value",
            "bucket=made-up-bucket",
            "--destination-value",
            "format=jsonl",
            "--yes",
        ],
        &[],
    ));
    assert!(
        created.contains("clyote run shared")
            && !created.contains("--dotenv")
            && !created.contains(KEY),
        "{created}"
    );
    std::fs::write(&manifest, local).unwrap();
    edit_pipeline(&project, |document| {
        document["extract"]["destination"] = json!({
            "manifest": "gcs",
            "config": {"bucket": "made-up-bucket", "format": "jsonl"},
        });
    });
    // `sample` reads the source alone: the destination is not reached.
    let before = api.requests();
    let text = failed(&project.run(&["sample", "orders"], &[]));
    assert!(text.contains(&format!("From .env: {VARIABLE} (")), "{text}");
    no_key_in(&text);
    assert!(api.requests() > before, "{text}");
    // Nothing of the file is said when the level leaves it out, or the variable is set.
    for (arguments, environment) in [
        (&["sample", "orders", "--quiet"][..], &[][..]),
        (&["sample", "orders"][..], &[(VARIABLE, KEY)][..]),
    ] {
        let text = failed(&project.run(arguments, environment));
        assert!(!text.contains("From .env"), "{arguments:?}: {text}");
    }
}

/// A command with a person: standard input and standard error are a terminal of this test.
#[cfg(unix)]
struct AtATerminal {
    child: std::process::Child,
    terminal: std::fs::File,
    said: Vec<u8>,
}

#[cfg(unix)]
impl AtATerminal {
    fn new(project: &Project, arguments: &[&str], environment: &[(&str, &str)]) -> Self {
        use nix::sys::signal::{Signal, kill};
        use std::process::Stdio;
        let terminal = nix::pty::openpty(None, None).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(arguments)
            .current_dir(&project.0)
            .env("CLYOTE_CONFIG_DIR", project.0.join("config-root"))
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost")
            .env_remove("CI")
            .env_remove("CLYOTE_DOTENV")
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_LOG_LEVEL")
            .env_remove("CLYOTE_QUIET")
            .env_remove(VARIABLE)
            .envs(environment.iter().copied())
            .stdin(Stdio::from(terminal.slave.try_clone().unwrap()))
            .stdout(Stdio::null())
            .stderr(Stdio::from(terminal.slave.try_clone().unwrap()))
            .spawn()
            .unwrap();
        // The child alone holds the terminal, so that reading ends when it does.
        drop(terminal.slave);
        // A command that asks something else would wait for an answer that never comes.
        let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).unwrap());
        thread::spawn(move || {
            thread::sleep(std::time::Duration::from_secs(60));
            let _ = kill(pid, Signal::SIGKILL);
        });
        Self {
            child,
            terminal: std::fs::File::from(terminal.master),
            said: Vec::new(),
        }
    }

    /// Waits for `words`, then types `answer`.
    fn answer(&mut self, words: &str, answer: &str) {
        let mut byte = [0];
        while !String::from_utf8_lossy(&self.said).contains(words) {
            assert!(
                matches!(self.terminal.read(&mut byte), Ok(1)),
                "{}",
                String::from_utf8_lossy(&self.said)
            );
            self.said.push(byte[0]);
        }
        self.terminal
            .write_all(format!("{answer}\n").as_bytes())
            .unwrap();
    }

    /// Everything said, and whether the command succeeded.
    fn end(mut self) -> (String, bool) {
        let mut byte = [0];
        while matches!(self.terminal.read(&mut byte), Ok(1)) {
            self.said.push(byte[0]);
        }
        let succeeded = self.child.wait().unwrap().success();
        (String::from_utf8_lossy(&self.said).into_owned(), succeeded)
    }
}

/// A missing key is asked for, used, and saved in the `.env` of the project only on a yes.
#[cfg(unix)]
#[test]
fn a_missing_key_is_asked_for_at_a_terminal_and_saved_on_a_yes() {
    use std::os::unix::fs::PermissionsExt;
    for (save, kept) in [("n", false), ("y", true)] {
        let api = Api::start(401);
        let (project, _) = Project::new(&api, "bearer");
        let mut at = AtATerminal::new(&project, &["sample", "orders"], &[]);
        at.answer("Paste it here (it is not shown):", KEY);
        at.answer("for next time? [y/N]", save);
        let (said, succeeded) = at.end();
        assert!(succeeded, "{said}");
        assert!(
            said.contains(&format!("orders-api needs a key: {VARIABLE}")),
            "{said}"
        );
        no_key_in(&said);
        assert!(api.requests() > 0, "{said}");
        let file = project.0.join(".env");
        assert_eq!(file.exists(), kept, "{said}");
        if kept {
            assert_eq!(
                std::fs::read_to_string(&file).unwrap(),
                format!("{VARIABLE}={KEY}\n")
            );
            let mode = std::fs::metadata(&file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
            let ignored = std::fs::read_to_string(project.0.join(".gitignore")).unwrap();
            assert!(ignored.lines().any(|line| line == ".env"), "{ignored}");
        }
    }
}

/// In a job, and with `--json`, nothing is asked: the variable is named as before.
#[cfg(unix)]
#[test]
fn nothing_is_asked_in_a_job_or_for_json() {
    let api = Api::start(401);
    let (project, _) = Project::new(&api, "bearer");
    for (arguments, environment) in [
        (&["sample", "orders"][..], &[("CI", "true")][..]),
        (&["sample", "orders", "--json"][..], &[][..]),
        (&["sample", "orders", "--quiet"][..], &[][..]),
    ] {
        let (said, succeeded) = AtATerminal::new(&project, arguments, environment).end();
        assert!(!succeeded, "{arguments:?}: {said}");
        assert!(said.contains(VARIABLE), "{arguments:?}: {said}");
        assert!(!said.contains("needs a key"), "{arguments:?}: {said}");
        assert_eq!(api.requests(), 0, "{arguments:?}: {said}");
    }
}

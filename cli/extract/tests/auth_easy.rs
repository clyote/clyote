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
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        // The thread ends with the test process.
        thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { continue };
                let mut buffer = [0u8; 8192];
                let read = socket.read(&mut buffer).unwrap_or(0);
                let request = String::from_utf8_lossy(&buffer[..read]).into_owned();
                counted.fetch_add(1, Ordering::SeqCst);
                let (status, body) = if request.contains(&format!("Bearer {KEY}")) {
                    (
                        200,
                        r#"{"data":{"items":[{"order_id":1,"status":"open"}]}}"#,
                    )
                } else {
                    (refusal, r#"{"error":"refused"}"#)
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
        let output = project.run(arguments, &[]);
        assert_eq!(api.requests(), 0, "{arguments:?}: {}", said(&output));
    }
    assert_eq!(api.requests(), 0);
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
        text.contains("Warning: api_token expires in 9 days"),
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

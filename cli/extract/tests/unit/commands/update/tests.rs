//! What `clyote list updates` reads and says: the two requests, how the program was installed, and the
//! published sources of a project. The server is one of this machine.
use super::*;
use crate::commands::source_index::Index;

#[path = "../../../support/registry.rs"]
mod registry;

/// The version of this build.
const OWN: &str = env!("CARGO_PKG_VERSION");

/// A scratch folder, removed on drop.
struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("clyote-update-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn put(&self, relative: &str, text: &str) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn pipeline(&self, name: &str, manifest: &str) {
        self.put(
            &format!("pipelines/{name}/pipeline.yaml"),
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: {name}\nsource:\n  manifest: {manifest}\ndestination:\n  manifest: local\n"
            ),
        );
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The text of the copy of `items` 0.1.0 a project of 0.1.x holds.
const COPY: &str = "api_version: clyote/v1\nkind: manifest\nid: items\nversion: 0.1.0\n";

/// An index where `items`, `stripe` and `hubspot` have versions; the last of `stripe` needs a
/// later program.
fn index_text() -> String {
    let entry = |id: &str, version: &str, minimum: &str, manifest: &str| {
        json!({
            "version": version,
            "min_clyote": minimum,
            "date": "2026-12-26",
            "files": [{
                "path": format!("{id}/{version}/manifest.yaml"),
                "sha256": registry::digest(manifest.as_bytes()),
            }],
        })
    };
    json!({"schema_version": 1, "sources": {
        "hubspot": {"versions": [entry("hubspot", "0.3.0", "0.1.0", "h")]},
        "items": {"versions": [
            entry("items", "0.1.0", "0.1.0", COPY),
            entry("items", "0.2.0", "0.1.0", "i2"),
        ]},
        "stripe": {"versions": [
            entry("stripe", "0.1.0", "0.1.0", "s1"),
            entry("stripe", "0.2.0", "0.1.0", "s2"),
            entry("stripe", "0.3.0", "999.0.0", "s3"),
        ]},
    }})
    .to_string()
}

fn found(release: Result<&str, LookError>) -> Found {
    let text = index_text();
    Found {
        release: release.map(|text| Version::parse(text).unwrap()),
        index: Ok((Index::parse(text.as_bytes()).unwrap(), text)),
    }
}

/// A project with two Pipelines on published sources, one on a copy of 0.1.x and two on manifests
/// of its own.
fn project() -> Folder {
    let folder = Folder::new();
    folder.pipeline("pay", "official:stripe@0.1.0");
    folder.pipeline("crm", "official:hubspot@0.3.0");
    folder.pipeline("old", "items");
    folder.put("manifests/items/manifest.yaml", COPY);
    folder.put("manifests/items/registry.json", &index_text());
    folder.pipeline("mine", "items_changed");
    folder.put(
        "manifests/items_changed/manifest.yaml",
        "id: items_changed\n",
    );
    folder.pipeline("database", "postgres");
    folder
}

/// `create manifest <id> --from-registry` of 0.1.1 wrote no record, and the id may be one no
/// release shipped: the index says what the file is.
#[test]
fn a_downloaded_manifest_with_no_record_is_found_in_the_index() {
    let folder = Folder::new();
    folder.pipeline("old", "items");
    folder.put("manifests/items/manifest.yaml", COPY);
    let report = Report::new(&folder.0, found(Ok(OWN)), Installed::Homebrew);
    assert_eq!(report.project.newer(), 1, "{}", report.text());
    assert!(
        report.text().contains("`manifest: official:items@0.2.0`"),
        "{}",
        report.text()
    );
}

#[test]
fn the_report_says_what_is_newer_and_what_to_write() {
    let folder = project();
    let report = Report::new(&folder.0, found(Ok("999.0.0")), Installed::Homebrew);
    assert_eq!(report.exit(), 0, "something newer is no failure");
    assert_eq!(
        report.text(),
        format!(
            "Clyote 999.0.0 is out (this is {OWN}).
Update: brew upgrade clyote

Published sources of the project ({}):
  crm: official:hubspot@0.3.0, the newest
  old: manifests/items/ is the published items 0.1.0, newer: 0.2.0
    to follow the published source, write `manifest: official:items@0.2.0` in pipelines/old/pipeline.yaml
  pay: official:stripe@0.1.0, newer: 0.2.0
    write `manifest: official:stripe@0.2.0` in pipelines/pay/pipeline.yaml
    stripe 0.3.0 needs Clyote 999.0.0 or later

`clyote list updates` only looks: nothing was changed.",
            folder.0.display()
        )
    );
    assert_eq!(report.project.newer(), 2);
}

#[test]
fn json_has_all_of_it() {
    let folder = project();
    let report = Report::new(&folder.0, found(Ok("999.0.0")), Installed::Cargo);
    let value = report.to_json();
    assert_eq!(value["schema_version"], 1);
    assert_eq!(value["changed"], false);
    assert_eq!(
        value["program"],
        json!({
            "version": OWN,
            "newest": "999.0.0",
            "newer": true,
            "installed_with": "cargo",
            "command": "cargo install --locked clyote@999.0.0",
            "guide": release::UPGRADING_URL,
        })
    );
    assert_eq!(
        value["sources"][2],
        json!({
            "pipeline": "pay",
            "path": "pipelines/pay/pipeline.yaml",
            "manifest": "official:stripe@0.1.0",
            "id": "stripe",
            "version": "0.1.0",
            "origin": "official",
            "newest": "0.2.0",
            "newer": true,
            "write": "manifest: official:stripe@0.2.0",
            "needs_program": {"version": "0.3.0", "min_clyote": "999.0.0"},
        })
    );
    assert_eq!(value["sources"][1]["origin"], "project");
    assert_eq!(value["sources"][1]["manifest"], "items");
    assert_eq!(value["sources"][0]["write"], Value::Null);
    assert_eq!(value["unavailable"], json!([]));
}

#[test]
fn a_manifest_the_person_copied_is_theirs() {
    let folder = Folder::new();
    folder.pipeline("old", "items");
    folder.put("manifests/items/manifest.yaml", COPY);
    let mut record: Value = serde_json::from_str(&index_text()).unwrap();
    record["sources"]["items"]["copied_from"] = json!("official:items@0.1.0");
    folder.put("manifests/items/registry.json", &record.to_string());
    let report = Report::new(&folder.0, found(Ok(OWN)), Installed::Unknown);
    assert_eq!(report.project.sources, []);
    assert_eq!(
        report.text(),
        format!(
            "Clyote {OWN} is the newest release.

No Pipeline of the project ({}) names a published source.

`clyote list updates` only looks: nothing was changed.",
            folder.0.display()
        )
    );
}

#[test]
fn an_unknown_way_of_installing_names_the_table() {
    let folder = Folder::new();
    let report = Report::new(&folder.0, found(Ok("999.0.0")), Installed::Unknown);
    assert!(
        report.text().starts_with(&format!(
            "Clyote 999.0.0 is out (this is {OWN}).\nUpdate the way you installed it: https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#upgrade\n"
        )),
        "{}",
        report.text()
    );
}

#[test]
fn what_cannot_be_read_is_said_and_fails_the_command() {
    let folder = project();
    let unread = Found {
        release: Err(LookError::Status(403)),
        index: Err(LookError::Unreachable),
    };
    let report = Report::new(&folder.0, unread, Installed::Homebrew);
    assert_eq!(report.exit(), 1);
    let text = report.text();
    assert!(
        text.starts_with(&format!(
            "The newest release could not be read: the server answered 403. This is Clyote {OWN}.\n\nThe published sources could not be read: the server could not be reached.\n"
        )),
        "{text}"
    );
    assert!(text.contains("\n  pay: official:stripe@0.1.0\n"), "{text}");
    assert_eq!(
        report.to_json()["unavailable"],
        json!([
            {"what": "release", "message": "the server answered 403"},
            {"what": "sources", "message": "the server could not be reached"},
        ])
    );

    // Without a Pipeline on a published source, the index is not needed.
    let empty = Folder::new();
    let unread = Found {
        release: Ok(Version::running()),
        index: Err(LookError::Unreachable),
    };
    let report = Report::new(&empty.0, unread, Installed::Homebrew);
    assert_eq!(report.exit(), 0);
    assert!(
        !report.text().contains("could not be read"),
        "{}",
        report.text()
    );
}

#[test]
fn the_project_is_the_configuration_folder_when_only_it_has_pipelines() {
    let (here, config) = (Folder::new(), Folder::new());
    let at = || project_folder(here.0.clone(), &config.0);
    assert_eq!(at(), here.0);
    std::fs::create_dir(config.0.join("pipelines")).unwrap();
    assert_eq!(at(), config.0);
    std::fs::create_dir(here.0.join("pipelines")).unwrap();
    assert_eq!(at(), here.0);
}

#[test]
fn a_look_is_two_requests_of_public_files() {
    let server = registry::published();
    server.release("999.0.0");
    let addresses = Addresses {
        release: server.release_url(),
        registry: server.url(),
        own_release: true,
        own_registry: true,
    };
    let found = look::look(&addresses, &look::client_within(Duration::from_secs(20)));
    assert_eq!(found.release, Ok(Version::parse("999.0.0").unwrap()));
    assert!(found.index.is_ok());
    let mut requests = server.requests();
    requests.sort();
    assert_eq!(requests, ["/releases/latest", "/sources/index.json"]);
}

/// Nothing of the machine or the project goes with a request: its headers name the server, this
/// program and its version, and what kind of answer is taken.
#[test]
fn a_request_carries_no_identifier() {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let url = format!(
        "http://{}/releases/latest",
        server.server_addr().to_ip().unwrap()
    );
    let seen = std::thread::spawn(move || {
        let request = server
            .recv_timeout(Duration::from_secs(20))
            .unwrap()
            .expect("a request");
        let method = request.method().to_string();
        let headers: Vec<(String, String)> = request
            .headers()
            .iter()
            .map(|header| {
                (
                    header.field.as_str().as_str().to_ascii_lowercase(),
                    header.value.as_str().to_owned(),
                )
            })
            .collect();
        request
            .respond(tiny_http::Response::from_string("{}"))
            .unwrap();
        (method, headers)
    });
    let get = look::client_within(Duration::from_secs(20));
    assert_eq!(get(&url, 1024, true), Ok(b"{}".to_vec()));
    let (method, headers) = seen.join().unwrap();
    assert_eq!(method, "GET");
    for (name, value) in &headers {
        assert!(
            ["host", "user-agent", "accept"].contains(&name.as_str()),
            "{name}: {value}"
        );
    }
    let agent = headers.iter().find(|(name, _)| name == "user-agent");
    assert_eq!(
        agent.map(|(_, value)| value.as_str()),
        Some(format!("clyote/{OWN}").as_str())
    );
}

#[test]
fn a_server_that_does_not_answer_is_not_waited_for() {
    // Accepts the connection in the queue of the system and never reads it.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/releases/latest", listener.local_addr().unwrap());
    let started = std::time::Instant::now();
    let get = look::client_within(Duration::from_millis(200));
    assert_eq!(
        get(&url, 1024, true),
        Err(crate::commands::source_pull::FetchFault::Unreachable)
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn how_the_program_was_installed_is_told_from_its_path() {
    let home = Path::new("/srv/ana");
    let check = |exe: &str, there: &[&str]| {
        installed::installed(Path::new(exe), Some(home), None, |path| {
            there.iter().any(|one| path == Path::new(one))
        })
    };
    let script = check(
        "/srv/ana/.local/bin/clyote",
        &["/srv/ana/.local/bin/.clyote-install"],
    );
    assert_eq!(script.name(), "install.sh");
    assert_eq!(
        script.command("999.0.0").as_deref(),
        Some("curl -fsSL https://clyote.com/install.sh | sh")
    );
    assert_eq!(
        check("/opt/my tools/clyote", &["/opt/my tools/.clyote-install"])
            .command("999.0.0")
            .as_deref(),
        Some("curl -fsSL https://clyote.com/install.sh | CLYOTE_INSTALL_DIR='/opt/my tools' sh")
    );
    for brew in [
        "/opt/homebrew/Cellar/clyote/0.1.1/bin/clyote",
        "/srv/linuxbrew/.linuxbrew/Cellar/clyote/0.1.1/bin/clyote",
    ] {
        let found = check(brew, &[]);
        assert_eq!(found, Installed::Homebrew, "{brew}");
        assert_eq!(
            found.command("999.0.0").as_deref(),
            Some("brew upgrade clyote")
        );
    }
    let cargo = check("/srv/ana/.cargo/bin/clyote", &[]);
    assert_eq!(
        cargo.command("999.0.0").as_deref(),
        Some("cargo install --locked clyote@999.0.0")
    );
    let image = check(
        "/usr/local/bin/clyote",
        &["/usr/share/doc/clyote/THIRD_PARTY_NOTICES"],
    );
    assert_eq!(image, Installed::Image);
    assert_eq!(
        image.command("999.0.0").as_deref(),
        Some("deploy/resolve-image.sh 999.0.0")
    );
    // Not sure: a copy somewhere, and `/usr/local/bin` without what the image holds beside it.
    for exe in ["/usr/bin/clyote", "/usr/local/bin/clyote"] {
        let found = check(exe, &[]);
        assert_eq!(found, Installed::Unknown, "{exe}");
        assert_eq!(found.command("999.0.0"), None);
    }
}

/// The signs of the container image are the ones `deploy/Dockerfile` leaves.
#[test]
fn the_image_holds_what_tells_it() {
    let dockerfile = include_str!("../../../../../../deploy/Dockerfile");
    assert!(dockerfile.contains("COPY --from=compiled /out/bin/ /usr/local/bin/"));
    assert!(dockerfile.contains("COPY --from=compiled /out/docs/ /usr/share/doc/clyote/"));
    assert!(dockerfile.contains("THIRD_PARTY_NOTICES"));
}

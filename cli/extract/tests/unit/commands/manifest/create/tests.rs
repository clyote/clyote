//! The manifest `create manifest` writes for each authentication choice, and each refusal.
use super::*;
use clap::Parser;

#[derive(Parser)]
struct Wrapper {
    #[command(flatten)]
    args: CreateArgs,
}

fn parse(extra: &[&str]) -> CreateArgs {
    let mut argv = vec![
        "create",
        "orders-api",
        "--url",
        "https://api.example.test/v1",
    ];
    argv.extend_from_slice(extra);
    Wrapper::try_parse_from(argv).expect("the flags parse").args
}

fn made(extra: &[&str]) -> Value {
    build(&parse(extra)).unwrap_or_else(|problems| {
        panic!(
            "refused: {}",
            problems
                .iter()
                .map(Problem::text)
                .collect::<Vec<_>>()
                .join("; ")
        )
    })
}

fn refused(extra: &[&str]) -> Vec<Problem> {
    match build(&parse(extra)) {
        Ok(manifest) => panic!("accepted: {manifest}"),
        Err(problems) => problems,
    }
}

/// The manifest is accepted by the schema and the loader's lowering, which is what `validate` runs
/// on it, and holds only keys of the native manifest.
fn assert_native(manifest: &Value) {
    clyote_core::native_manifest::lower(manifest).expect("the native manifest lowers");
    assert!(manifest.get("pagination").is_none());
    assert!(
        manifest["streams"]
            .as_array()
            .unwrap()
            .iter()
            .all(|stream| stream.get("pagination").is_none())
    );
    assert!(manifest.get("type").is_none() && manifest.get("version").is_some());
}

#[test]
fn no_authentication_writes_a_minimal_manifest() {
    let manifest = made(&["--stream", "orders=orders"]);
    assert_native(&manifest);
    assert_eq!(manifest["api_version"], "clyote/v1");
    assert_eq!(manifest["kind"], "manifest");
    assert_eq!(manifest["id"], "orders-api");
    assert_eq!(manifest["base_url"], "https://api.example.test/v1/");
    assert_eq!(manifest["auth"], json!({"type": "none"}));
    assert!(manifest.get("config_schema").is_none());
    assert_eq!(manifest["check"], json!({"stream_names": ["orders"]}));
    assert_eq!(
        manifest["streams"],
        json!([{"name": "orders", "path": "orders", "method": "GET", "schema": {"type": "object"}}])
    );
}

#[test]
fn bearer_makes_one_secret_entry() {
    let manifest = made(&["--stream", "orders=orders", "--auth", "bearer"]);
    assert_native(&manifest);
    assert_eq!(
        manifest["auth"],
        json!({"type": "bearer", "token": "{{ config.api_token }}"})
    );
    assert_eq!(secret_names(&manifest), ["api_token"]);
    assert_eq!(manifest["config_schema"]["required"], json!(["api_token"]));
}

#[test]
fn api_key_in_a_header_makes_one_secret_entry() {
    let manifest = made(&[
        "--stream",
        "orders=orders",
        "--auth",
        "api_key",
        "--auth-header",
        "X-Api-Key",
    ]);
    assert_native(&manifest);
    assert_eq!(
        manifest["auth"],
        json!({"type": "api_key", "header": "X-Api-Key", "token": "{{ config.api_key }}"})
    );
    assert_eq!(secret_names(&manifest), ["api_key"]);
}

#[test]
fn api_key_in_a_query_parameter_makes_one_secret_entry() {
    let manifest = made(&[
        "--stream",
        "orders=orders",
        "--auth",
        "api_key",
        "--auth-param",
        "key",
    ]);
    assert_native(&manifest);
    assert_eq!(
        manifest["auth"],
        json!({"type": "api_key", "param": "key", "token": "{{ config.api_key }}"})
    );
    assert_eq!(secret_names(&manifest), ["api_key"]);
}

#[test]
fn basic_keeps_the_password_secret_and_the_user_name_plain() {
    let manifest = made(&["--stream", "orders=orders", "--auth", "basic"]);
    assert_native(&manifest);
    assert_eq!(manifest["auth"]["type"], "basic");
    assert_eq!(secret_names(&manifest), ["password"]);
    assert_eq!(
        manifest["config_schema"]["required"],
        json!(["username", "password"])
    );
    assert!(
        manifest["config_schema"]["properties"]["username"]
            .get("secret")
            .is_none()
    );
}

#[test]
fn streams_carry_their_records_path_and_primary_key() {
    let manifest = made(&[
        "--stream",
        "orders=/orders/open",
        "--stream",
        "refunds=refunds",
        "--records-path",
        "orders=data.items",
        "--primary-key",
        "orders=id",
        "--primary-key",
        "refunds=order_id,line",
    ]);
    assert_native(&manifest);
    let streams = &manifest["streams"];
    assert_eq!(streams[0]["path"], "orders/open");
    assert_eq!(streams[0]["records_path"], json!(["data", "items"]));
    assert_eq!(streams[0]["primary_key"], json!(["id"]));
    assert!(streams[1].get("records_path").is_none());
    assert_eq!(streams[1]["primary_key"], json!(["order_id", "line"]));
}

#[test]
fn the_yaml_round_trips_and_holds_no_credential_value() {
    let manifest = made(&["--stream", "orders=orders", "--auth", "bearer"]);
    let yaml = manifest_yaml(&manifest);
    assert_eq!(
        clyote_core::parse_config_yaml(yaml.as_bytes()).unwrap(),
        manifest
    );
    assert!(yaml.contains("secret: true"));
}

#[test]
fn a_bad_id_is_refused_with_its_pointer() {
    for id in ["Orders", "1orders", "", "orders api", &"a".repeat(65)] {
        let args = Wrapper::try_parse_from([
            "create",
            id,
            "--url",
            "https://api.example.test/",
            "--stream",
            "orders=orders",
        ])
        .unwrap()
        .args;
        let problems = build(&args).unwrap_err();
        assert_eq!(problems.len(), 1, "{id}");
        assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-ID-INVALID");
        assert_eq!(problems[0].document, "manifest");
        assert_eq!(problems[0].path, "/id");
    }
}

#[test]
fn a_base_url_that_is_not_plain_https_is_refused() {
    for url in [
        "http://api.example.test/",
        "ftp://api.example.test/",
        "api.example.test",
        "https://",
        "https://user:pass@api.example.test/",
        "https://api.example.test/?key=1",
        "https://api.example.test/#top",
        "https://api.example.test:0/",
        "https://api.example.test:port/",
        "https://api example.test/",
        "https://{{ config.host }}/",
    ] {
        let args = Wrapper::try_parse_from([
            "create",
            "orders-api",
            "--url",
            url,
            "--stream",
            "orders=orders",
        ])
        .unwrap()
        .args;
        let problems = build(&args).unwrap_err();
        assert_eq!(
            problems[0].code, "CLY-MANIFEST-CREATE-BASE-URL-INVALID",
            "{url}"
        );
        assert_eq!(problems[0].path, "/base_url");
    }
}

#[test]
fn a_base_url_with_a_port_a_path_or_an_address_is_accepted() {
    for url in [
        "https://api.example.test:8443/v2/",
        "https://api.example.test",
        "https://[::1]:8443/",
    ] {
        let args = Wrapper::try_parse_from([
            "create",
            "orders-api",
            "--url",
            url,
            "--stream",
            "orders=orders",
        ])
        .unwrap()
        .args;
        let manifest = build(&args).unwrap();
        assert!(manifest["base_url"].as_str().unwrap().ends_with('/'));
        assert_native(&manifest);
    }
}

#[test]
fn a_duplicate_stream_name_is_refused() {
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--stream",
        "orders=orders/open",
    ]);
    assert_eq!(problems.len(), 1);
    assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-STREAM-INVALID");
    assert_eq!(problems[0].path, "/streams/1/name");
}

#[test]
fn an_empty_or_unsafe_path_is_refused() {
    for path in [
        "",
        "/",
        "https://other.example.test/x",
        "orders#top",
        "../orders",
        "orders/{{ id }}",
    ] {
        let spec = format!("orders={path}");
        let problems = refused(&["--stream", &spec]);
        assert_eq!(
            problems[0].code, "CLY-MANIFEST-CREATE-STREAM-INVALID",
            "{path}"
        );
        assert_eq!(problems[0].path, "/streams/0/path", "{path}");
    }
}

#[test]
fn a_stream_flag_without_a_name_and_path_is_refused() {
    let problems = refused(&["--stream", "orders"]);
    assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-STREAM-INVALID");
    assert_eq!(problems[0].path, "/streams/0");
    let problems = refused(&["--stream", "=orders"]);
    assert_eq!(problems[0].path, "/streams/0/name");
}

#[test]
fn a_records_path_or_key_for_an_unknown_stream_is_refused() {
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--records-path",
        "refunds=data",
    ]);
    assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-STREAM-INVALID");
    let problems = refused(&["--stream", "orders=orders", "--primary-key", "refunds=id"]);
    assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-STREAM-INVALID");
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--records-path",
        "orders=data..items",
    ]);
    assert_eq!(problems[0].path, "/streams/0/records_path");
}

#[test]
fn an_api_key_without_a_place_is_refused() {
    let problems = refused(&["--stream", "orders=orders", "--auth", "api_key"]);
    assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-AUTH-INVALID");
    assert_eq!(problems[0].path, "/auth/header");
}

#[test]
fn an_api_key_in_two_places_or_a_bad_name_is_refused() {
    let both = refused(&[
        "--stream",
        "orders=orders",
        "--auth",
        "api_key",
        "--auth-header",
        "X-Key",
        "--auth-param",
        "key",
    ]);
    assert_eq!(both[0].code, "CLY-MANIFEST-CREATE-AUTH-INVALID");
    for header in ["Bad Header", "Host", "Content-Type", "x:y"] {
        let problems = refused(&[
            "--stream",
            "orders=orders",
            "--auth",
            "api_key",
            "--auth-header",
            header,
        ]);
        assert_eq!(problems[0].path, "/auth/header", "{header}");
    }
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--auth",
        "api_key",
        "--auth-param",
        "a b",
    ]);
    assert_eq!(problems[0].path, "/auth/param");
}

#[test]
fn a_header_or_parameter_without_an_api_key_is_refused() {
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--auth",
        "bearer",
        "--auth-header",
        "X-Key",
    ]);
    assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-AUTH-INVALID");
}

#[test]
fn documentation_is_recorded_in_the_description() {
    let manifest = made(&[
        "--stream",
        "orders=orders",
        "--documentation",
        "https://docs.example.test/orders-api/openapi.yaml",
        "--documentation",
        "docs/orders-notes.md",
        "--documentation",
        "docs/orders-notes.md",
    ]);
    assert_native(&manifest);
    assert_eq!(
        manifest["description"],
        "Documentation: https://docs.example.test/orders-api/openapi.yaml\nDocumentation: docs/orders-notes.md"
    );
    assert!(
        made(&["--stream", "orders=orders"])
            .get("description")
            .is_none()
    );
}

#[test]
fn documentation_in_other_forms_is_refused() {
    for reference in [
        "http://docs.example.test/api",
        "https://user:pass@docs.example.test/api",
        "https://",
        "ftp://docs.example.test/api",
        "file:///etc/passwd",
        "/etc/passwd",
        "../outside.yaml",
        "docs/../../outside.yaml",
        "~/notes.md",
        "C:\\notes.md",
        "docs/my notes.md",
        "docs/{{ config.x }}.md",
        "",
    ] {
        let problems = refused(&["--stream", "orders=orders", "--documentation", reference]);
        assert_eq!(
            problems[0].code, "CLY-MANIFEST-CREATE-DOCUMENTATION-INVALID",
            "{reference}"
        );
        assert_eq!(problems[0].path, "/description/0");
    }
}

#[test]
fn every_refusal_is_reported_together() {
    let args = Wrapper::try_parse_from([
        "create",
        "Bad",
        "--url",
        "http://api.example.test",
        "--stream",
        "orders=",
        "--auth",
        "api_key",
    ])
    .unwrap()
    .args;
    let problems = build(&args).unwrap_err();
    let codes: Vec<&str> = problems.iter().map(|problem| problem.code).collect();
    assert_eq!(
        codes,
        [
            "CLY-MANIFEST-CREATE-ID-INVALID",
            "CLY-MANIFEST-CREATE-BASE-URL-INVALID",
            "CLY-MANIFEST-CREATE-STREAM-INVALID",
            "CLY-MANIFEST-CREATE-AUTH-INVALID",
        ]
    );
}

const CANARY: &str = "secret-canary-91";

fn shown(problems: &[Problem]) -> String {
    problems
        .iter()
        .map(|problem| format!("{} {}", problem.text(), problem.to_json()))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn documentation_with_a_query_a_fragment_or_user_information_is_refused_unrepeated() {
    for reference in [
        "https://docs.example.test/a?token=secret-canary-91",
        "https://docs.example.test/a#access_token=secret-canary-91",
        "https://docs.example.test/a?",
        "https://docs.example.test/a#",
        "https://docs.example.test?sig=secret-canary-91",
        "https://secret-canary-91@docs.example.test/a",
        "https://user:secret-canary-91@docs.example.test/a",
        "docs/a.md?token=secret-canary-91",
        "docs/a.md#secret-canary-91",
    ] {
        let problems = refused(&["--stream", "orders=orders", "--documentation", reference]);
        assert_eq!(
            problems[0].code, "CLY-MANIFEST-CREATE-DOCUMENTATION-INVALID",
            "{reference}"
        );
        assert_eq!(problems[0].path, "/description/0");
        assert!(!shown(&problems).contains(CANARY), "{reference}");
    }
}

#[test]
fn a_documentation_url_with_a_port_and_a_path_is_still_recorded() {
    let manifest = made(&[
        "--stream",
        "orders=orders",
        "--documentation",
        "https://docs.example.test:8443/orders/openapi.yaml",
    ]);
    assert_eq!(
        manifest["description"],
        "Documentation: https://docs.example.test:8443/orders/openapi.yaml"
    );
}

#[test]
fn a_stream_path_that_leaves_the_base_path_or_the_origin_is_refused() {
    for path in [
        "%2e%2e/orders",
        "%2E%2E/orders",
        ".%2e/orders",
        "a/%2e%2e/%2e%2e/orders",
        "a/%2e/b",
        "./orders",
        "orders:archive",
        "mailto:ops",
        "orders/..",
    ] {
        let spec = format!("orders={path}");
        let problems = refused(&["--stream", &spec]);
        assert_eq!(
            problems[0].code, "CLY-MANIFEST-CREATE-STREAM-INVALID",
            "{path}"
        );
        assert_eq!(problems[0].path, "/streams/0/path", "{path}");
    }
}

#[test]
fn ordinary_stream_paths_still_join_below_the_base_path() {
    for path in [
        "orders/open",
        "/orders",
        "orders.json",
        "v2/items-2024_01",
        "a%20b/c",
    ] {
        let spec = format!("orders={path}");
        let manifest = made(&["--stream", &spec]);
        assert_native(&manifest);
    }
}

#[test]
fn a_malformed_bracketed_authority_is_refused() {
    for url in [
        "https://[a]/",
        "https://[abcd]/",
        "https://[::1]x/",
        "https://[:]/",
    ] {
        let args = Wrapper::try_parse_from([
            "create",
            "orders-api",
            "--url",
            url,
            "--stream",
            "orders=orders",
        ])
        .unwrap()
        .args;
        let problems = build(&args).unwrap_err();
        assert_eq!(
            problems[0].code, "CLY-MANIFEST-CREATE-BASE-URL-INVALID",
            "{url}"
        );
    }
}

#[test]
fn a_primary_key_that_names_a_field_twice_is_refused() {
    for key in ["orders=id,id", "orders=a,b,a"] {
        let problems = refused(&["--stream", "orders=orders", "--primary-key", key]);
        assert_eq!(
            problems[0].code, "CLY-MANIFEST-CREATE-STREAM-INVALID",
            "{key}"
        );
        assert_eq!(problems[0].path, "/streams/0/primary_key", "{key}");
    }
}

#[test]
fn the_most_streams_are_declared_and_one_more_is_refused() {
    let many = |count: usize| -> Vec<String> {
        (0..count)
            .flat_map(|n| ["--stream".to_owned(), format!("s{n}=items/{n}")])
            .collect()
    };
    let flags = many(256);
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    assert_eq!(made(&flags)["streams"].as_array().unwrap().len(), 256);
    let flags = many(257);
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    assert_eq!(refused(&flags)[0].path, "/streams");
}

/// Several creations race for one output path without `--force`: one publishes, every other is
/// refused with the documented diagnostic, and the file holds the winner's bytes.
#[test]
fn concurrent_creates_to_one_path_publish_exactly_one_manifest() {
    use std::sync::{Arc, Barrier};
    let dir = std::env::temp_dir().join(format!(
        "clyote-create-race-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    const CALLERS: usize = 8;
    for round in 0..40 {
        let out = dir.join(format!("manifest-{round}.yaml"));
        let barrier = Arc::new(Barrier::new(CALLERS));
        let handles: Vec<_> = (0..CALLERS)
            .map(|caller| {
                let out = out.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let id = format!("api-{caller}");
                    let args = Wrapper::try_parse_from([
                        "create",
                        id.as_str(),
                        "--url",
                        "https://api.example.test/",
                        "--stream",
                        "orders=orders",
                        "--out",
                        out.to_str().unwrap(),
                    ])
                    .unwrap()
                    .args;
                    barrier.wait();
                    let api = Api {
                        offline: true,
                        ..Api::default()
                    };
                    (caller, run(args, std::path::Path::new("."), false, &api))
                })
            })
            .collect();
        let results: Vec<(usize, Result<(), String>)> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        let winners: Vec<usize> = results
            .iter()
            .filter(|(_, result)| result.is_ok())
            .map(|(caller, _)| *caller)
            .collect();
        assert_eq!(winners.len(), 1, "round {round}: {results:?}");
        for (_, result) in &results {
            if let Err(message) = result {
                assert!(
                    message.contains("CLY-MANIFEST-CREATE-FILE-EXISTS"),
                    "{message}"
                );
            }
        }
        let written = std::fs::read_to_string(&out).unwrap();
        assert!(
            written.contains(&format!("id: api-{}\n", winners[0])),
            "round {round}: {written}"
        );
    }
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_query_in_the_path_and_params_and_headers_are_written_as_literals() {
    let manifest = made(&[
        "--stream",
        "orders=v1/orders?status=open&q=two+words",
        "--stream",
        "users=users",
        "--param",
        "limit=100",
        "--header",
        "Accept=application/vnd.example+json",
    ]);
    assert_native(&manifest);
    assert_eq!(manifest["streams"][0]["path"], "v1/orders");
    assert_eq!(
        manifest["streams"][0]["params"],
        serde_json::json!({"status": "open", "q": "two words", "limit": "100"})
    );
    assert_eq!(
        manifest["streams"][1]["params"],
        serde_json::json!({"limit": "100"})
    );
    assert_eq!(
        manifest["headers"],
        serde_json::json!({"Accept": "application/vnd.example+json"})
    );
}

#[test]
fn a_credential_a_template_or_a_repeated_name_is_refused_as_a_parameter_or_header() {
    for (flags, code, path) in [
        (
            vec!["--param", "api_key=abc"],
            "CLY-MANIFEST-CREATE-AUTH-INVALID",
            "/streams/0/params/api_key",
        ),
        (
            vec!["--header", "Authorization=Bearer abc"],
            "CLY-MANIFEST-CREATE-AUTH-INVALID",
            "/headers/Authorization",
        ),
        (
            vec!["--param", "since={{ now }}"],
            "CLY-MANIFEST-CREATE-REQUEST-INVALID",
            "/streams/0/params/since",
        ),
        (
            vec!["--param", "a=1", "--param", "a=2"],
            "CLY-MANIFEST-CREATE-REQUEST-INVALID",
            "/streams/0/params/a",
        ),
        (
            vec!["--header", "Host=example.test"],
            "CLY-MANIFEST-CREATE-REQUEST-INVALID",
            "/headers/Host",
        ),
    ] {
        let mut extra = vec!["--stream", "orders=orders"];
        extra.extend(flags);
        let problems = refused(&extra);
        assert_eq!(
            (problems[0].code, problems[0].path.as_str()),
            (code, path),
            "{extra:?}"
        );
        assert!(!problems[0].text().contains("abc"), "no value is repeated");
    }
    // A page token is a position, not a credential.
    assert!(build(&parse(&["--stream", "a=a", "--param", "page_token=1"])).is_ok());
}

#[test]
fn a_download_of_a_published_manifest_takes_no_flag_it_would_ignore() {
    #[derive(Parser)]
    struct Command {
        #[command(flatten)]
        args: crate::commands::create::ManifestArgs,
    }
    for flag in [
        &["--url", "https://api.example.test/"][..],
        &["--from-openapi", "api.json"],
        &["--stream", "a=a"],
        &["--records-path", "a=b"],
        &["--param", "a=b"],
        &["--header", "a=b"],
        &["--primary-key", "a=b"],
        &["--auth", "bearer"],
        &["--auth-header", "X-Key"],
        &["--auth-param", "key"],
        &["--documentation", "docs.md"],
        &["--out", "manifest.yaml"],
    ] {
        let argv = ["create", "orders", "--from-registry"].iter().chain(flag);
        let Err(error) = Command::try_parse_from(argv) else {
            panic!("accepted: {flag:?}");
        };
        assert!(error.to_string().contains(flag[0]), "{flag:?}: {error}");
    }
}

/// The keys stand in the order a person reads them, and a list is indented under its key. The
/// names of the columns are data: they keep their order, and one may be called `properties`.
#[test]
fn a_manifest_is_written_in_the_order_it_is_read() {
    let mut manifest = made(&[
        "--stream",
        "orders=orders?status=open",
        "--records-path",
        "orders=data",
        "--primary-key",
        "orders=id",
        "--auth",
        "bearer",
    ]);
    manifest["streams"][0]["pagination"] =
        json!({"type": "page_number", "page_param": "page", "start_page": 1});
    manifest["streams"][0]["schema"] = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "additionalProperties": true,
        "properties": {
            "id": {"type": "integer"},
            "properties": {
                "type": "object",
                "additionalProperties": true,
                "properties": {"name": {"type": ["string", "null"]}},
            },
        },
    });
    assert_eq!(
        manifest_yaml(&manifest),
        r##"api_version: clyote/v1
kind: manifest
id: orders-api
version: "0.1.0"
base_url: https://api.example.test/v1/
auth:
  type: bearer
  token: "{{ config.api_token }}"
config_schema:
  type: object
  required:
    - api_token
  additionalProperties: false
  properties:
    api_token:
      type: string
      description: "The bearer token."
      secret: true
check:
  stream_names:
    - orders
streams:
  - name: orders
    path: orders
    method: GET
    params:
      status: open
    records_path:
      - data
    primary_key:
      - id
    pagination:
      type: page_number
      page_param: page
      start_page: 1
    schema:
      $schema: "http://json-schema.org/draft-07/schema#"
      type: object
      additionalProperties: true
      properties:
        id:
          type: integer
        properties:
          type: object
          additionalProperties: true
          properties:
            name:
              type:
                - string
                - "null"
"##
    );
}

/// Whatever a manifest holds, the YAML written reads back as that value.
#[test]
fn hard_values_read_back_as_they_were() {
    let texts = [
        "",
        " ",
        " led",
        "trailed ",
        "123",
        "0123",
        "-1",
        "+1",
        "1.5",
        "1e5",
        "0x1F",
        "1_000",
        ".inf",
        "inf",
        "nan",
        "true",
        "False",
        "No",
        "on",
        "y",
        "null",
        "Null",
        "~",
        "2026-01-01",
        "0.1.0",
        "- a",
        "a: b",
        "a #b",
        "#/definitions/a",
        "*a",
        "&a",
        "{{ config.a }}",
        "[a]",
        "@a",
        "`a",
        "%a",
        "!a",
        "|",
        ">",
        "'a'",
        "\"a\"",
        "a\\b",
        "a/b",
        "\\/",
        "trailing:",
        "a:b",
        "---",
        "...",
        "<<",
        "$ref",
        "$schema",
        "$other",
        "two\nlines\n",
        "tab\there",
        "cr\r\nlf",
        "controls \u{0}\u{1}\u{8}\u{c}\u{1b}\u{7f}\u{80}\u{85}\u{9f}",
        "breaks \u{2028}\u{2029}",
        "marks \u{a0}\u{feff}\u{fffe}\u{ffff}",
        "città, 日本語, 😀",
    ];
    let keyed: Map<String, Value> = texts
        .iter()
        .map(|text| ((*text).to_owned(), json!(text)))
        .collect();
    let manifest = json!({
        "description": "A long line of a description.\n".repeat(100),
        "texts": texts.as_slice(),
        "keyed": keyed,
        "integers": [0, 1, -1, i64::MIN, i64::MAX, u64::MAX],
        "floats": [0.0, -0.0, 1.0, 1.5, -2.25, 1e-7, 1e300],
        "others": [true, false, null, {}, [], [[]], [{}], [[1, 2], [{"a": 1, "b": [2]}]]],
        "empty": {"map": {}, "list": [], "nothing": null},
        "properties": {"type": {"type": "string"}, "$ref": {"$ref": "#/definitions/a"}},
    });
    let yaml = manifest_yaml(&manifest);
    assert_eq!(
        clyote_core::parse_config_yaml(yaml.as_bytes()).unwrap(),
        manifest,
        "{yaml}"
    );
    assert!(yaml.contains("\n    $ref: \"#/definitions/a\"\n"), "{yaml}");
    assert!(yaml.contains("\n  $schema: $schema\n"), "{yaml}");
}

fn from_address(url: &str) -> (Option<String>, CreateArgs) {
    let mut args = Wrapper::try_parse_from(["create", "shop", "--url", url])
        .expect("the flags parse")
        .args;
    (stream_from_url(&mut args), args)
}

/// The line the README gives, with no `--stream`: the last part of the path is the stream.
#[test]
fn a_url_without_a_stream_names_one_after_its_path() {
    let (named, args) = from_address("https://pokeapi.co/api/v2/berry");
    assert_eq!(named.as_deref(), Some("berry"));
    let manifest = build(&args).expect("the manifest is written");
    assert_native(&manifest);
    assert_eq!(manifest["base_url"], "https://pokeapi.co/api/v2/");
    assert_eq!(manifest["streams"][0]["name"], "berry");
    assert_eq!(manifest["streams"][0]["path"], "berry");
    assert_eq!(manifest["check"], json!({"stream_names": ["berry"]}));
}

#[test]
fn a_url_without_a_stream_and_without_a_path_is_refused_with_the_flag() {
    for url in ["https://api.example.test", "https://api.example.test/"] {
        let (named, args) = from_address(url);
        assert_eq!(named, None, "{url}");
        let problems = match build(&args) {
            Ok(manifest) => panic!("accepted: {manifest}"),
            Err(problems) => problems,
        };
        assert_eq!(problems.len(), 1, "{url}");
        assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-STREAM-INVALID");
        assert!(
            problems[0].text().contains("--stream NAME=PATH"),
            "{}",
            problems[0].text()
        );
    }
}

#[cfg(feature = "http")]
#[test]
fn a_secret_with_no_value_is_named_with_its_variable() {
    use crate::commands::manifest::look;
    let api = look::Api {
        source_secret: vec!["api_token=env:CLYOTE_TEST_NO_SUCH_KEY".to_owned()],
        ..look::Api::default()
    };
    let draft = made(&["--auth", "bearer", "--stream", "orders=orders"]).to_string();
    let target = Path::new("unused.yaml");
    let looked = look::before_writing(&api, "orders-api", &draft, target, false, true, true)
        .ok()
        .flatten()
        .expect("the API is looked at");
    let problem = looked.report()[0]["problems"][0].to_string();
    assert!(problem.contains("env:CLYOTE_TEST_NO_SUCH_KEY"), "{problem}");
}

#[test]
fn the_place_of_an_api_key_is_a_name() {
    for name in [
        "X-Api-Key",
        "Authorization",
        "Ocp-Apim-Subscription-Key",
        "X-RapidAPI-Key",
        "x-goog-api-key",
        "PRIVATE-TOKEN",
        "api_key",
    ] {
        assert!(names_a_header(name), "{name}");
    }
    for (flag, given) in [
        ("--auth-header", "sk-made-up-1234567890abcdef"),
        ("--auth-header", "a8f3kQ9zLm2PqRsTuVwX"),
        ("--auth-header", "550e8400-e29b-41d4-a716-446655440000"),
        ("--auth-param", "ghp_madeUpMadeUpMadeUp"),
    ] {
        let problems = refused(&[
            "--stream",
            "orders=orders",
            "--auth",
            "api_key",
            flag,
            given,
        ]);
        assert_eq!(problems[0].code, "CLY-MANIFEST-CREATE-AUTH-INVALID");
        let text = problems[0].text();
        assert!(text.contains("never the key itself"), "{text}");
        assert!(!text.contains(given), "{text}");
    }
}

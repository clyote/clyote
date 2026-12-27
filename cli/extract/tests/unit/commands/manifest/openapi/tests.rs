use super::*;

#[test]
fn a_relative_server_url_is_resolved_against_the_address_of_the_document() {
    let document = json!({"servers": [{"url": "/api/v3"}]});
    let mut gaps = Vec::new();
    let address = Some("https://api.example.test/api/v3/openapi.json");
    assert_eq!(
        derive_url_base(&document, address, &mut gaps),
        "https://api.example.test/api/v3/"
    );
    assert!(gaps.is_empty(), "{gaps:?}");
    // In a file it means nothing.
    assert_eq!(
        derive_url_base(&document, None, &mut gaps),
        "https://api.example.invalid/"
    );
    assert_eq!(gaps.len(), 1);
}

#[test]
fn the_refusal_says_what_to_do_and_then_one_reason_on_each_line() {
    let mut gaps = vec!["url_base: replace placeholder".to_owned()];
    gaps.extend((0..22).map(|index| format!("skipped GET /a{index}: deprecated")));
    let text = no_stream(&gaps);
    let lines: Vec<&str> = text.lines().collect();
    assert!(
        lines[0].contains("create manifest MANIFEST --url URL"),
        "{text}"
    );
    assert_eq!(lines[2], "  skipped GET /a0: deprecated");
    assert_eq!(lines.last(), Some(&"  and 2 more"));
    assert!(!text.contains("url_base"), "{text}");
    assert!(lines.iter().all(|line| line.len() <= 160), "{text}");
}

#[derive(clap::Parser)]
struct Wrapper {
    #[command(flatten)]
    args: CreateArgs,
}

/// A list of two fields, as a response of `schema`.
fn listing(name: &str, schema: Value) -> Value {
    json!({"get": {"operationId": name, "responses": {"200": {
        "description": "ok",
        "content": {"application/json": {"schema": schema}},
    }}}})
}

fn record() -> Value {
    json!({"type": "object", "required": ["id"], "properties": {
        "id": {"type": "string"}, "total": {"type": "number"},
    }})
}

/// A document with no `servers`, a key in a header, and these operations.
fn document(paths: Value) -> Value {
    json!({
        "openapi": "3.0.0",
        "info": {"title": "shop", "version": "1"},
        "components": {"securitySchemes": {"key": {"type": "apiKey", "in": "header", "name": "X-Key"}}},
        "paths": paths,
    })
}

fn one_list() -> Value {
    document(json!({"/orders": listing("orders", json!({"type": "array", "items": record()}))}))
}

fn two_lists() -> Value {
    let list = json!({"type": "array", "items": record()});
    document(json!({
        "/orders": listing("orders", list.clone()),
        "/refunds": listing("refunds", list),
    }))
}

/// The manifest `create manifest shop --from-openapi` writes from `document` with these flags, and
/// its gaps.
fn drafted(test: &str, document: &Value, flags: &[&str]) -> Result<(Value, Vec<String>), Refusal> {
    let folder = std::env::temp_dir().join(format!("openapi-{}-{test}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    let file = folder.join("shop.json");
    std::fs::write(&file, document.to_string()).unwrap();
    let argv = ["create", "shop"].iter().chain(flags);
    let args = <Wrapper as clap::Parser>::try_parse_from(argv)
        .expect("the flags parse")
        .args;
    let found = bootstrap_manifest(&file, Some("shop"), None, &args);
    std::fs::remove_dir_all(&folder).unwrap();
    found.map(|Draft { bytes, gaps, .. }| {
        let manifest = clyote_core::parse_config_yaml(&bytes).expect("the draft is YAML");
        clyote_core::native_manifest::lower(&manifest).expect("the draft lowers");
        (manifest, gaps)
    })
}

fn made(test: &str, document: &Value, flags: &[&str]) -> (Value, Vec<String>) {
    drafted(test, document, flags).unwrap_or_else(|refusal| panic!("refused: {}", text(refusal)))
}

fn text(refusal: Refusal) -> String {
    match refusal {
        Refusal::Document(message) => message,
        Refusal::Flags(problems) => problems
            .iter()
            .map(Problem::text)
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

fn refused(test: &str, document: &Value, flags: &[&str]) -> String {
    match drafted(test, document, flags) {
        Ok((manifest, _)) => panic!("accepted: {manifest}"),
        Err(refusal) => text(refusal),
    }
}

#[test]
fn the_url_replaces_the_servers_a_document_does_not_have() {
    let (manifest, gaps) = made("no-server", &one_list(), &[]);
    assert_eq!(manifest["base_url"], "https://api.example.invalid/");
    assert!(
        gaps.iter().any(|gap| gap.starts_with("url_base:")),
        "{gaps:?}"
    );

    let url = ["--url", "https://shop.example.test/v2"];
    let (manifest, gaps) = made("url", &one_list(), &url);
    assert_eq!(manifest["base_url"], "https://shop.example.test/v2/");
    assert!(
        !gaps.iter().any(|gap| gap.starts_with("url_base:")),
        "{gaps:?}"
    );

    for url in [
        "https://user:password@shop.example.test/",
        "https://shop.example.test/?token=abc",
        "http://shop.example.test/",
    ] {
        let message = refused("bad-url", &one_list(), &["--url", url]);
        assert!(
            message.contains("CLY-MANIFEST-CREATE-BASE-URL-INVALID"),
            "{message}"
        );
        assert!(!message.contains("password@"), "{message}");
    }
}

#[test]
fn the_authentication_header_parameter_and_documentation_flags_apply() {
    let (manifest, _) = made("derived-auth", &one_list(), &[]);
    assert_eq!(manifest["auth"]["type"], "api_key");

    let flags = [
        "--auth",
        "bearer",
        "--header",
        "Accept-Version=2",
        "--param",
        "limit=50",
        "--documentation",
        "docs/shop.md",
    ];
    let (manifest, _) = made("flags", &one_list(), &flags);
    assert_eq!(manifest["auth"]["type"], "bearer");
    assert_eq!(manifest["config_schema"]["required"], json!(["api_token"]));
    assert_eq!(manifest["headers"], json!({"Accept-Version": "2"}));
    assert_eq!(manifest["streams"][0]["params"], json!({"limit": "50"}));
    assert_eq!(manifest["description"], "Documentation: docs/shop.md");

    let (manifest, _) = made("no-auth", &one_list(), &["--auth", "none"]);
    assert_eq!(manifest["auth"], json!({"type": "none"}));
    assert!(manifest.get("config_schema").is_none());
}

#[test]
fn a_flag_refused_without_a_document_is_refused_with_one() {
    for (flags, code) in [
        (vec!["--header", "Authorization=abc"], "AUTH-INVALID"),
        (vec!["--param", "api_key=abc"], "AUTH-INVALID"),
        (vec!["--auth-header", "X-Key"], "AUTH-INVALID"),
        (vec!["--auth", "api_key"], "AUTH-INVALID"),
        (
            vec!["--documentation", "https://a@b.example/"],
            "DOCUMENTATION-INVALID",
        ),
        (vec!["--stream", "orders=orders"], "STREAM-INVALID"),
        (vec!["--stream", "invoices"], "STREAM-INVALID"),
        (vec!["--records-path", "invoices=data"], "STREAM-INVALID"),
        (vec!["--records-path", "orders"], "STREAM-INVALID"),
        (vec!["--primary-key", "invoices=id"], "STREAM-INVALID"),
    ] {
        let message = refused("refused", &one_list(), &flags);
        assert!(
            message.contains(&format!("CLY-MANIFEST-CREATE-{code}")),
            "{flags:?}: {message}"
        );
    }
}

#[test]
fn a_records_path_wins_over_the_document_and_the_schema_follows_it() {
    // The document says array; the API wraps the rows.
    let flags = [
        "--records-path",
        "orders=data",
        "--primary-key",
        "orders=id",
    ];
    let (manifest, gaps) = made("wrapped", &one_list(), &flags);
    let stream = &manifest["streams"][0];
    assert_eq!(stream["records_path"], json!(["data"]));
    assert_eq!(stream["primary_key"], json!(["id"]));
    assert_eq!(stream["schema"]["properties"]["total"]["type"], "number");
    assert!(stream["schema"].get("required").is_none(), "{stream}");
    assert!(
        gaps.iter().any(|gap| gap.starts_with("records_path:")),
        "{gaps:?}"
    );

    // A place the document does describe gives that place's fields.
    let envelope = json!({"type": "object", "properties": {
        "page": {"type": "object", "properties": {"rows": {"type": "array", "items": record()}}},
    }});
    let nested = document(json!({"/orders": listing("orders", envelope)}));
    let (manifest, _) = made("nested", &nested, &["--records-path", "orders=page.rows"]);
    let stream = &manifest["streams"][0];
    assert_eq!(stream["records_path"], json!(["page", "rows"]));
    assert_eq!(stream["schema"]["required"], json!(["id"]));
}

#[test]
fn an_operation_without_one_list_is_read_where_the_flag_says() {
    let list = json!({"type": "array", "items": record()});
    let both = json!({"type": "object", "properties": {"open": list.clone(), "closed": list}});
    let document = document(json!({"/orders": listing("orders", both)}));
    let message = refused("two-arrays", &document, &[]);
    assert!(message.contains("(stream orders)"), "{message}");
    assert!(message.contains("--records-path NAME=FIELD"), "{message}");

    let (manifest, _) = made("chosen", &document, &["--records-path", "orders=closed"]);
    let stream = &manifest["streams"][0];
    assert_eq!(stream["records_path"], json!(["closed"]));
    assert_eq!(stream["schema"]["required"], json!(["id"]));
}

#[test]
fn records_path_and_primary_key_are_for_one_stream_of_several() {
    let message = refused("several", &two_lists(), &["--records-path", "refunds=data"]);
    assert!(message.contains("orders, refunds"), "{message}");
    assert!(message.contains("--stream refunds"), "{message}");
    let message = refused("several-key", &two_lists(), &["--primary-key", "orders=id"]);
    assert!(message.contains("--stream orders"), "{message}");

    let flags = ["--stream", "refunds", "--records-path", "refunds=data"];
    let (manifest, _) = made("selected", &two_lists(), &flags);
    let streams = manifest["streams"].as_array().unwrap();
    assert_eq!(streams.len(), 1);
    assert_eq!(streams[0]["name"], "refunds");
    assert_eq!(streams[0]["records_path"], json!(["data"]));

    let (manifest, _) = made("all", &two_lists(), &[]);
    assert_eq!(manifest["streams"].as_array().unwrap().len(), 2);
}

#[test]
fn a_text_of_the_document_reaches_a_gap_or_a_refusal_as_one_line() {
    let odd = |text: &str| {
        text.chars()
            .any(|one| one.is_control() || matches!(one, '\u{2028}' | '\u{2029}'))
    };
    let path = "/zz\ninjected: \u{1b}[2J\u{2028}\u{2029}{id}";
    let mut document = one_list();
    document["paths"][path] = listing("zz", record());
    let (manifest, gaps) = made("one-line-gaps", &document, &[]);
    assert!(manifest.get("injected").is_none(), "{manifest}");
    assert!(
        gaps.iter()
            .any(|gap| gap.contains("GET /zz injected:  [2J  {id}")),
        "{gaps:?}"
    );
    assert!(!gaps.iter().any(|gap| odd(gap)), "{gaps:?}");

    // A refusal lists each reason on its own line, and names a reference it cannot follow.
    let skipped = no_stream(&["skipped GET /a\u{1b}b: deprecated".to_owned()]);
    assert!(
        skipped.ends_with("\n  skipped GET /a b: deprecated"),
        "{skipped}"
    );
    let reference = json!({"$ref": "#/a\u{1b}b"});
    let unresolved = resolve_ref(&document, &reference, &mut Vec::new()).unwrap_err();
    assert_eq!(unresolved, "unresolved $ref `#/a b`");
}

#[test]
fn a_stream_is_named_after_its_path_and_the_old_name_still_selects_it() {
    let list = || json!({"type": "array", "items": record()});
    let one = document(json!({"/v1/orders": listing("listOrders", list())}));
    let (manifest, _) = made("path-name", &one, &[]);
    assert_eq!(manifest["streams"][0]["name"], "orders");
    let (manifest, _) = made("old-name", &one, &["--stream", "listorders"]);
    assert_eq!(manifest["streams"][0]["name"], "listorders");

    // Two paths that end alike keep the names that tell them apart.
    let two = document(json!({
        "/open/items": listing("listOpen", list()),
        "/sold/items": listing("listSold", list()),
    }));
    let (manifest, _) = made("alike", &two, &[]);
    assert_eq!(manifest["streams"][0]["name"], "listopen");
    assert_eq!(manifest["streams"][1]["name"], "listsold");
}

#[test]
fn with_one_stream_the_records_path_is_the_field_alone() {
    let envelope = json!({"type": "object", "properties": {
        "data": {"type": "array", "items": record()},
    }});
    let one = document(json!({"/orders": listing("orders", envelope)}));
    let (manifest, _) = made("field-alone", &one, &["--records-path", "data"]);
    assert_eq!(manifest["streams"][0]["records_path"], json!(["data"]));
}

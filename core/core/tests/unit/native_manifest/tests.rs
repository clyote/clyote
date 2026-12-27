use super::*;
use crate::execution::{ExecutionPlan, SyncMode, compile_with_mapper};
use std::path::Path;

// Keep the executable fixtures in sync with what users are asked to author.
fn golden(index: usize) -> Value {
    let reference = include_str!("../../../../../docs/reference/clyote-manifest.md");
    let yaml = reference.split("```yaml\n").nth(index + 1).unwrap();
    let yaml = yaml.split_once("```").unwrap().0;
    crate::document::parse_document(yaml.as_bytes(), "source", Path::new("manifest.yaml")).unwrap()
}

#[test]
fn every_manifest_of_the_reference_lowers_and_resolves() {
    let reference = include_str!("../../../../../docs/reference/clyote-manifest.md");
    let mut lowered = 0;
    for block in reference.split("```yaml\n").skip(1) {
        let yaml = block.split_once("```").unwrap().0;
        let document =
            crate::document::parse_document(yaml.as_bytes(), "source", Path::new("m.yaml"))
                .unwrap();
        if document["kind"] != "manifest" {
            continue;
        }
        let id = document["id"].clone();
        let ir = lower(&document).unwrap_or_else(|error| panic!("{id}: {error}"));
        crate::manifest::resolve(&ir).unwrap_or_else(|error| panic!("{id}: {error:?}"));
        lowered += 1;
    }
    assert!(lowered >= 10, "only {lowered} manifests in the reference");
}

fn compile(ir: &Value, pipeline: Value) -> ExecutionPlan {
    let graph = crate::manifest::resolve(ir).unwrap();
    let errors = crate::components::graph_findings(&graph);
    assert!(errors.is_empty(), "{errors:?}");
    compile_with_mapper(&graph, &pipeline, None, None).unwrap()
}

#[test]
fn refuses_wrong_csv_result_and_nested_object_promotion_values() {
    for (fields, field) in [
        (json!({"path": ["*"]}), "path"),
        (json!({"path": ["details"], "prefix": 17}), "prefix"),
        (
            json!({"path": ["details"], "suffix": "{{ config.suffix }}"}),
            "suffix",
        ),
    ] {
        let mut native = golden(0);
        native["streams"][0]["transformations"] = json!({"flatten_object": fields});
        let error = lower(&native).unwrap_err();
        assert_eq!(error.0[0].code, "CLY-MANIFEST-INVALID");
        assert_eq!(
            error.0[0].path,
            format!(
                "/streams/0/transformations/flatten_object/{field}{}",
                if field == "path" { "/0" } else { "" }
            )
        );
    }
    let mut native = golden(3);
    native["streams"][0]["job"]["download"]["csv_result"] = json!({"preserve_na_values": "yes"});
    let error = lower(&native).unwrap_err();
    assert_eq!(error.0[0].code, "CLY-MANIFEST-INVALID");
    assert_eq!(
        error.0[0].path,
        "/streams/0/job/download/csv_result/preserve_na_values"
    );

    for (field, value) in [
        ("decoder", json!("csv")),
        ("records_path", json!(["rows"])),
        (
            "pagination",
            json!({"type": "cursor", "cursor_path": ["next"], "param": "cursor"}),
        ),
    ] {
        let mut native = golden(3);
        let request = native["streams"][0]["job"]["download"]["request"].clone();
        native["streams"][0]["job"]["download"] = json!({
            "request": request,
            "csv_result": {"preserve_na_values": false},
            field: value,
        });
        let error = lower(&native).unwrap_err();
        assert_eq!(error.0[0].code, "CLY-MANIFEST-INVALID");
        assert_eq!(error.0[0].path, format!("/streams/0/job/download/{field}"));
    }
}

#[test]
fn native_job_refuses_conflicting_and_unknown_fields() {
    let mut native = golden(3);
    native["streams"][0]["job"]["poll"]["statuses"]["failed"] = json!(["ready"]);
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/job/poll/statuses"
    );

    let mut native = golden(3);
    native["streams"][0]["job"]["download"]["decoder"] = json!("csv");
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/job/download/decoder"
    );

    let mut native = golden(3);
    native["streams"][0]["job"]["poll"]["interval_seconds"] = json!(9);
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/job/poll/interval_seconds"
    );
}

#[test]
fn native_files_refuses_unsupported_requests_and_bad_filenames() {
    let mut native = golden(4);
    native["streams"][0]["files"]["request"] = json!({"url": "https://media.example.com/a.opus", "base_url": "https://media.example.com/"});
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/files/request/base_url"
    );

    // A URL with no record in it would fetch one file for every record.
    let mut native = golden(4);
    native["streams"][0]["files"]["request"] = json!({"url": "https://media.example.com/a.opus"});
    native["streams"][0]["files"]
        .as_object_mut()
        .unwrap()
        .remove("url_path");
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/files/request/url"
    );

    // `inherit` needs a stream auth to inherit; golden(4) has none.
    let mut native = golden(4);
    native["streams"][0]["files"]["auth"] = json!("inherit");
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/files/auth"
    );

    let mut native = golden(4);
    native["streams"][0]["files"]["filename"] = json!("constant.bin");
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/files/filename"
    );
}

#[test]
fn native_files_lowers_a_templated_request_and_the_inherited_auth() {
    let mut native = golden(4);
    native["streams"][0]["auth"] = json!({"type": "bearer", "token": "{{ config.api_token }}"});
    native["streams"][0]["files"] = json!({
        "filename": "{{ record.id }}.opus",
        "request": {
            "url": "https://media.example.com/files/{{ record.id }}.opus",
            "params": {"fmt": "opus"},
            "headers": {"X-Tenant": "{{ config.tenant }}"}
        },
        "auth": "inherit"
    });
    let lowered = lower(&native).unwrap();
    let uploader = &lowered["streams"][0]["file_uploader"];
    assert_eq!(
        uploader["request"]["url_base"],
        "https://media.example.com/files/{{ record.id }}.opus"
    );
    assert_eq!(uploader["request"]["request_parameters"]["fmt"], "opus");
    assert_eq!(
        uploader["request"]["request_headers"]["X-Tenant"],
        "{{ config.tenant }}"
    );
    // The file names the stream's authenticator by reference, never a copy of its declaration.
    assert_eq!(uploader["inherit_auth"], json!(true));
    assert!(uploader["request"].get("request_auth").is_none());
    assert!(lowered["streams"][0]["reader"]["request"]["request_auth"].is_object());
}

#[test]
fn native_files_lowers_an_api_key_in_a_header_and_an_explicit_get() {
    let mut native = golden(4);
    native["streams"][0]["files"] = json!({
        "filename": "{{ record.id }}.opus",
        "request": {"url": "https://media.example.com/files/{{ record.id }}.opus"},
        "auth": {"type": "api_key", "header": "X-Key", "token": "{{ config.api_token }}"}
    });
    let lowered = lower(&native).unwrap();
    let authenticator = &lowered["streams"][0]["file_uploader"]["request"]["request_auth"];
    assert_eq!(authenticator["inject_into"]["inject_into"], "header");
    assert_eq!(authenticator["inject_into"]["field_name"], "X-Key");

    // `method` keeps an explicit GET of a url_path file; a request names its own method.
    let mut native = golden(4);
    native["streams"][0]["files"]["url_path"] = json!(["file", "url"]);
    native["streams"][0]["files"]
        .as_object_mut()
        .unwrap()
        .remove("request");
    native["streams"][0]["files"]["method"] = json!("GET");
    let lowered = lower(&native).unwrap();
    assert_eq!(
        lowered["streams"][0]["file_uploader"]["request"]["http_method"],
        "GET"
    );
    native["streams"][0]["files"]["request"] = json!({"url": "https://media.example.com/a"});
    native["streams"][0]["files"]
        .as_object_mut()
        .unwrap()
        .remove("url_path");
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/files/method"
    );
}

#[test]
fn native_files_lowers_a_list_of_files_and_refuses_it_with_a_request() {
    let mut native = golden(4);
    native["streams"][0]["files"] = json!({
        "filename": "{{ record.id }}.opus",
        "list_path": ["attachments"],
        "url_path": ["url"]
    });
    let lowered = lower(&native).unwrap();
    let uploader = &lowered["streams"][0]["file_uploader"];
    assert_eq!(
        uploader["list_extractor"],
        json!({"type": "PathExtractor", "field_path": ["attachments"]})
    );
    assert_eq!(
        uploader["download_target_extractor"],
        json!({"type": "PathExtractor", "field_path": ["url"]})
    );

    let mut native = golden(4);
    native["streams"][0]["files"] = json!({
        "filename": "{{ record.id }}.opus",
        "list_path": ["attachments"],
        "request": {"url": "https://media.example.com/{{ record.id }}.opus"}
    });
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/files/list_path"
    );
}

#[test]
fn native_job_refuses_the_recovery_options_it_would_drop() {
    for (key, value) in [
        ("reset", json!({"after_records": 3})),
        ("reduce_page_size", json!({"min_page_size": 1})),
    ] {
        let mut native = golden(3);
        native["streams"][0]["job"]["download"]["pagination"] = json!({
            "type": "offset", "offset_param": "offset", "limit_param": "limit",
            "page_size": 10, key: value
        });
        let refused = lower(&native).unwrap_err();
        assert!(
            refused.0[0]
                .path
                .starts_with("/streams/0/job/download/pagination"),
            "{key}: {}",
            refused.0[0].path
        );
    }
}

#[test]
fn native_job_keeps_its_records_and_paths_under_the_job() {
    let mut native = golden(3);
    native["streams"][0]["records_path"] = json!(["items"]);
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/records_path"
    );

    let mut native = golden(3);
    native["streams"][0]["job"]["poll"]["status_path"] = json!([]);
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/job/poll/status_path"
    );

    let mut native = golden(3);
    native["streams"][0]["job"]["target_path"] = json!([]);
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/job/target_path"
    );
}

#[test]
fn native_job_writes_its_status_map_without_a_type() {
    let lowered = lower(&golden(3)).unwrap();
    assert_eq!(
        lowered["streams"][0]["reader"]["status_mapping"],
        json!({
            "running": ["QUEUED"], "completed": ["READY"],
            "failed": ["ERROR"], "timeout": ["EXPIRED"]
        })
    );
}

#[test]
fn native_files_refuses_an_empty_or_templated_url_path() {
    let mut native = golden(4);
    native["streams"][0]["files"]["url_path"] = json!([]);
    assert_eq!(
        lower(&native).unwrap_err().0[0].path,
        "/streams/0/files/url_path"
    );

    let mut native = golden(4);
    native["streams"][0]["files"]["url_path"] = json!(["{{ config.host }}", "url"]);
    assert!(
        lower(&native).unwrap_err().0[0]
            .path
            .starts_with("/streams/0/files/url_path")
    );
}

/// A key the compiler cannot read would compile as a stream without one, so the load refuses
/// it with the path of the field, in every build.
#[test]
fn a_primary_key_the_compiler_cannot_read_is_refused_at_the_field() {
    for key in [
        json!(["id", "id"]),
        json!(["id", ["account", "id"]]),
        json!([["id"], ["id"]]),
        json!(["id", ["id"]]),
        json!([[]]),
        json!([""]),
        json!(7),
    ] {
        let mut document = golden(0);
        document["streams"][0]["primary_key"] = key.clone();
        let failure = lower(&document).expect_err(&format!("{key} is refused"));
        let text = format!("{failure:?}");
        assert!(text.contains("/streams/0"), "{key}: {text}");
        assert!(text.contains("CLY-MANIFEST-INVALID"), "{key}: {text}");
    }
    for key in [
        json!("id"),
        json!(["id"]),
        json!(["id", "account"]),
        json!([["account", "id"]]),
        json!([["account", "id"], ["id"]]),
        json!([]),
    ] {
        let mut document = golden(0);
        document["streams"][0]["primary_key"] = key.clone();
        lower(&document).unwrap_or_else(|error| panic!("{key} is accepted: {error:?}"));
    }
}

#[test]
fn shop_preserves_offset_pagination_and_schema() {
    let manifest = golden(0);
    let ir = lower(&manifest).unwrap();
    assert_eq!(ir["type"], "ManifestSource");
    assert_eq!(ir["version"], manifest["version"]);
    assert_eq!(ir["metadata"]["clyote_manifest_id"], "shop");
    assert_eq!(
        ir["spec"]["connection_specification"],
        manifest["config_schema"]
    );
    let retriever = &ir["streams"][0]["reader"];
    assert_eq!(
        retriever["request"]["url_base"],
        "https://api.example.com/v1/"
    );
    assert_eq!(retriever["request"]["path"], "orders");
    assert_eq!(retriever["request"]["request_auth"]["type"], "NoAuth");
    assert_eq!(
        retriever["record_select"]["extractor"]["field_path"],
        json!(["data"])
    );
    assert_eq!(
        retriever["paging_rule"],
        json!({
            "type": "Paginator",
            "paging_mode": {
                "type": "OffsetPaging",
                "page_size": "{{ config.page_size }}",
                "inject_on_first_request": true
            },
            "paging_token": {
                "type": "RequestOption", "field_name": "offset", "inject_into": "request_parameter"
            },
            "paging_size": {
                "type": "RequestOption", "field_name": "limit", "inject_into": "request_parameter"
            }
        })
    );
    let plan = compile(
        &ir,
        json!({
            "config": {"page_size": 200},
            "streams": [{"name": "orders", "sync_mode": "full_refresh"}]
        }),
    );
    let streams = plan.discover_streams();
    assert_eq!(streams.len(), 1);
    assert_eq!(streams[0].name, "orders");
    assert_eq!(
        streams[0].json_schema.as_ref(),
        manifest["streams"][0].get("schema")
    );
    assert_eq!(streams[0].supported_sync_modes, [SyncMode::FullRefresh]);
}

#[test]
fn nasa_apod_preserves_incremental_window_and_primary_key() {
    let manifest = golden(1);
    let ir = lower(&manifest).unwrap();
    let cursor = &ir["streams"][0]["cursor_sync"];
    assert_eq!(cursor["type"], "DatetimeCursor");
    assert_eq!(cursor["datetime_format"], "%Y-%m-%d");
    assert_eq!(
        cursor["start_datetime"]["datetime"],
        "{{ config.start_date }}"
    );
    assert_eq!(cursor["end_datetime"]["datetime"], "{{ config.end_date }}");
    assert_eq!(cursor["step"], "P10D");
    assert_eq!(cursor["cursor_granularity"], "P1D");
    assert_eq!(
        cursor["start_time_option"],
        request_option(&json!("start_date"), "request_parameter")
    );
    assert_eq!(
        cursor["end_time_option"],
        request_option(&json!("end_date"), "request_parameter")
    );

    let plan = compile(
        &ir,
        json!({
            "config": {"start_date": "2026-01-01", "end_date": "2026-01-21"},
            "streams": [{"name": "nasa_apod", "sync_mode": "incremental"}]
        }),
    );
    let streams = plan.discover_streams();
    assert_eq!(streams.len(), 1);
    assert_eq!(streams[0].cursor_field.as_deref(), Some("date"));
    assert!(
        streams[0]
            .supported_sync_modes
            .contains(&SyncMode::Incremental)
    );
    assert_eq!(streams[0].primary_key, vec![vec!["date".to_owned()]]);
}

#[test]
fn oauth_client_credentials_and_resolved_partitions_compile_together() {
    let ir = lower(&golden(2)).unwrap();
    let auth = &ir["streams"][0]["reader"]["request"]["request_auth"];
    assert_eq!(
        *auth,
        json!({
            "type": "OAuth2Auth", "grant_type": "client_credentials",
            "token_refresh_endpoint": "https://auth.example.com/oauth/token",
            "client_id": "{{ config.client_id }}", "client_secret": "{{ config.client_secret }}"
        })
    );
    let messages = &ir["streams"][1]["reader"];
    assert_eq!(messages["request"]["request_auth"], *auth);
    assert_eq!(
        messages["request"]["path"],
        "surveys/{{ stream_partition.survey_id }}/messages"
    );
    assert_eq!(
        messages["partition_by"],
        json!({
            "type": "ParentPartitions",
            "parent_links": [{
                "type": "ParentLink", "stream": {"$ref": "#/streams/0"},
                "parent_key": "id", "partition_field": "survey_id"
            }]
        })
    );
    let plan = compile(
        &ir,
        json!({
            "config": {"client_id": "example-client"},
            "secrets": {"client_secret": "projects/test/secrets/client/versions/1"},
            "streams": [{"name": "messages", "sync_mode": "full_refresh"}]
        }),
    );
    assert_eq!(plan.discover_streams().len(), 2);
    let selected = plan.selected_stream_descriptors();
    assert_eq!(selected.len(), 1);
    assert_eq!(
        plan.discover_streams_by_index()[&selected[0].source_index].name,
        "messages"
    );
}

#[test]
fn oauth_client_auth_basic_lowers_to_an_authorization_token_header() {
    let basic = |extra: Value| {
        let mut manifest = golden(2);
        manifest["auth"]["client_auth"] = json!("basic");
        for (key, value) in extra.as_object().unwrap() {
            manifest["auth"][key] = value.clone();
        }
        lower(&manifest)
    };
    let lowered = basic(json!({"token_headers": {"X-Tenant": "{{ config.tenant }}"}})).unwrap();
    let auth = &lowered["streams"][0]["reader"]["request"]["request_auth"];
    assert_eq!(
        auth["refresh_request_headers"],
        json!({
            "Authorization": "Basic {{ [config.client_id, config.client_secret] | join(':') | base64encode }}",
            "X-Tenant": "{{ config.tenant }}"
        })
    );
    assert_eq!(auth["client_id"], "{{ config.client_id }}");
    // The default sends the client in the form: no header is lowered.
    let mut body = golden(2);
    body["auth"]["client_auth"] = json!("body");
    let lowered = lower(&body).unwrap();
    assert!(
        lowered["streams"][0]["reader"]["request"]["request_auth"]
            .get("refresh_request_headers")
            .is_none()
    );
    // An Authorization token header collides with Basic client authentication, in any case.
    let collision = basic(json!({"token_headers": {"authorization": "x"}})).unwrap_err();
    assert_eq!(collision.0[0].code, "CLY-AUTH-OPTION-COLLISION");
    assert_eq!(collision.0[0].path, "/auth/token_headers");
    // Basic needs the client ID and secret each to be one config reference.
    let literal = basic(json!({"client_id": "literal"})).unwrap_err();
    assert_eq!(literal.0[0].code, "CLY-MANIFEST-INVALID");
    assert_eq!(literal.0[0].path, "/auth/client_id");
    // Other authentication types take neither field.
    for field in [
        ("client_auth", json!("basic")),
        ("token_headers", json!({})),
    ] {
        let mut manifest = golden(2);
        manifest["auth"] = json!({"type": "bearer", "token": "{{ config.client_secret }}"});
        manifest["auth"][field.0] = field.1;
        let error = lower(&manifest).unwrap_err();
        assert_eq!(error.0[0].path, format!("/auth/{}", field.0));
    }
}

#[test]
fn oauth_jwt_bearer_lowers_to_an_oauth_grant_with_a_signed_assertion() {
    let key = "{{ json_loads(config['service_account_key'])['private_key'] }}";
    let issuer = "{{ json_loads(config['service_account_key'])['client_email'] }}";
    let token_url = "https://auth.example.com/token";
    let mut manifest = golden(1);
    manifest["auth"] = json!({
        "type": "oauth2_jwt_bearer",
        "token_url": token_url,
        "secret_key": key,
        "algorithm": "RS256",
        "token_duration": 3600,
        "jwt_payload": {"iss": issuer, "aud": token_url},
        "scopes": ["orders.read", "customer.read"]
    });
    let request_auth = |manifest: &Value| {
        lower(manifest).unwrap()["streams"][0]["reader"]["request"]["request_auth"].clone()
    };
    assert_eq!(
        request_auth(&manifest),
        json!({
            "type": "OAuth2Auth",
            "use_profile_assertion": true,
            "token_refresh_endpoint": token_url,
            "profile_assertion": {
                "type": "JwtAuth",
                "secret_key": key,
                "algorithm": "RS256",
                "token_duration": 3600,
                "jwt_payload": {"iss": issuer, "aud": token_url},
                "additional_jwt_payload": {"scope": "orders.read customer.read"}
            }
        })
    );
    // With no scopes there is no claim.
    let mut unscoped = manifest.clone();
    unscoped["auth"].as_object_mut().unwrap().remove("scopes");
    assert!(
        request_auth(&unscoped)["profile_assertion"]
            .get("additional_jwt_payload")
            .is_none()
    );

    let refused = |field: &str, value: Value| {
        let mut manifest = manifest.clone();
        manifest["auth"][field] = value;
        lower(&manifest).unwrap_err().0.remove(0)
    };
    for (field, value) in [
        ("secret_key", json!("a-literal-key")),
        ("client_id", json!("{{ config.client_id }}")),
        ("client_secret", json!("{{ config.client_secret }}")),
    ] {
        let diagnostic = refused(field, value);
        assert_eq!(diagnostic.code, "CLY-MANIFEST-INVALID", "{field}");
        assert_eq!(diagnostic.path, format!("/auth/{field}"));
    }
    for field in ["token_url", "secret_key", "algorithm"] {
        let mut incomplete = manifest.clone();
        incomplete["auth"].as_object_mut().unwrap().remove(field);
        assert!(lower(&incomplete).is_err(), "without {field}");
    }
}

#[test]
fn validates_native_fields_and_preserves_error_locations() {
    let mut manifest = golden(0);
    manifest["streams"][0]["pagination"]["page_size"] = json!({"unexpected": 1});
    let error = lower(&manifest).unwrap_err();
    assert_eq!(error.0[0].code, "CLY-MANIFEST-INVALID");
    assert_eq!(error.0[0].path, "/streams/0/pagination/page_size");

    let mut manifest = golden(2);
    manifest["streams"][1]["partitions"]["resolve"]["parent_stream"] = json!("missing");
    let error = lower(&manifest).unwrap_err();
    assert_eq!(
        error.0[0].path,
        "/streams/1/partitions/resolve/parent_stream"
    );

    let mut manifest = golden(0);
    manifest["streams"][0]["pagination"] = json!({"type": "auto"});
    let error = lower(&manifest).unwrap_err();
    assert_eq!(error.0[0].code, "CLY-MANIFEST-INVALID");
    assert_eq!(error.0[0].path, "/streams/0/pagination/type");

    let mut manifest = golden(0);
    manifest["streams"][0]["pagination"]["stop_on_empty"] = json!(true);
    let error = lower(&manifest).unwrap_err();
    assert_eq!(error.0[0].code, "CLY-MANIFEST-UNSUPPORTED");
    assert_eq!(error.0[0].path, "/streams/0/pagination/stop_on_empty");
}

#[test]
fn headers_are_inherited_and_stream_overrides_take_precedence() {
    let mut manifest = golden(2);
    manifest["headers"] = json!({"X-Shared": "shared", "X-Override": "default"});
    manifest["streams"][1]["headers"] = json!({"x-override": "{{ config.override }}"});
    manifest["streams"][1]["auth"] = json!({"type": "none"});
    let ir = lower(&manifest).unwrap();
    let parent = &ir["streams"][0]["reader"]["request"];
    let child = &ir["streams"][1]["reader"]["request"];
    assert_eq!(parent["request_headers"], manifest["headers"]);
    assert_eq!(
        child["request_headers"],
        json!({
            "X-Shared": "shared", "x-override": "{{ config.override }}"
        })
    );
    assert_eq!(child["request_auth"]["type"], "NoAuth");
}

#[test]
fn lower_decoders_and_typed_bodies() {
    let mut manifest = golden(5);
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["decoder"],
        json!({"type": "CsvDecode", "delimiter": ";", "encoding": "utf-8"})
    );
    assert_eq!(
        ir["streams"][1]["reader"]["decoder"],
        json!({"type": "JsonItemsDecode", "items_path": "data.items"})
    );
    assert_eq!(
        ir["streams"][1]["reader"]["request"]["request_body"],
        json!({"type": "GraphqlBody", "value": {"query": "{ items { id name } }"}})
    );
    assert_eq!(
        ir["streams"][2]["reader"]["decoder"],
        json!({"type": "IterableDecode"})
    );
    assert_eq!(
        ir["streams"][2]["reader"]["request"]["request_body"],
        json!({"type": "FormBody", "value": {"format": "json"}})
    );
    manifest["streams"][0]["decoder"] = json!({"type": "json_items"});
    assert!(lower(&manifest).is_err());
}

#[test]
fn lower_requester_and_selector_options() {
    let mut manifest = golden(1);
    manifest["schemas"] = json!({"Item": {"type": "object"}});
    manifest["streams"][0]["use_cache"] = json!(true);
    manifest["streams"][0]["transform_before_filtering"] = json!(true);
    manifest["streams"][0]["schema_normalization"] = json!("default");
    let ir = lower(&manifest).unwrap();
    assert_eq!(ir["schemas"]["Item"], json!({"type": "object"}));
    assert_eq!(
        ir["streams"][0]["reader"]["request"]["use_cache"],
        json!(true)
    );
    assert_eq!(
        ir["streams"][0]["reader"]["record_select"]["transform_before_filtering"],
        json!(true)
    );
    assert_eq!(
        ir["streams"][0]["reader"]["record_select"]["schema_normalization"],
        json!("Default")
    );
}

/// A manifest of one stream over an incrementing cursor, `edit` applied to the stream.
fn conditional_manifest(edit: impl FnOnce(&mut Value)) -> Value {
    let mut manifest = json!({
        "api_version": "clyote/v1", "kind": "manifest", "id": "snapshot", "version": "0.1.0",
        "base_url": "https://feeds.example/",
        "streams": [{
            "name": "snapshot", "path": "snapshot", "records_path": ["entity"],
            "incremental": {"type": "incrementing_count", "cursor_field": "taken_at", "start": 0},
            "conditional_get": true,
            "schema": {"type": "object", "properties": {"id": {"type": "string"}}}
        }]
    });
    edit(&mut manifest["streams"][0]);
    manifest
}

#[test]
fn lower_conditional_get_to_the_retriever_key() {
    let ir = lower(&conditional_manifest(|_| {})).unwrap();
    assert_eq!(ir["streams"][0]["reader"]["conditional_get"], json!(true));
    let ir = lower(&conditional_manifest(|stream| {
        stream.as_object_mut().unwrap().remove("conditional_get");
    }))
    .unwrap();
    assert!(ir["streams"][0]["reader"].get("conditional_get").is_none());
}

#[test]
fn conditional_get_is_refused_for_what_is_not_one_request_of_an_incrementing_cursor() {
    let refuses = |edit: &dyn Fn(&mut Value)| {
        let failure = lower(&conditional_manifest(|stream| edit(stream))).unwrap_err();
        assert!(
            failure
                .0
                .iter()
                .all(|diagnostic| diagnostic.path.starts_with("/streams/0")),
            "{failure}"
        );
    };
    refuses(&|stream| {
        stream["pagination"] =
            json!({"type": "offset", "offset_param": "o", "limit_param": "l", "page_size": 10});
    });
    refuses(&|stream| stream["method"] = json!("POST"));
    refuses(&|stream| stream["body"] = json!({"form": {"a": "b"}}));
    refuses(&|stream| {
        stream["incremental"] = json!({
            "cursor_field": "updated_at", "format": "%Y-%m-%d", "start": "2026-01-01"
        });
    });
    refuses(&|stream| {
        stream.as_object_mut().unwrap().remove("incremental");
    });
    // The schema takes `true` and nothing else.
    let mut manifest = conditional_manifest(|stream| stream["conditional_get"] = json!(false));
    assert!(lower(&manifest).is_err());
    manifest["streams"][0]["conditional_get"] = json!("yes");
    assert!(lower(&manifest).is_err());
}

#[test]
fn lower_transforms_partitions_and_cursor_options() {
    let mut manifest = golden(1);
    manifest["streams"][0]["incremental"] = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%SZ",
        "start": "2026-01-01T00:00:00Z",
        "is_data_feed": true,
        "is_client_side_incremental": true
    });
    manifest["streams"][0]["partitions"] = json!({
        "values": ["a", "b"],
        "param": "region",
        "inject_into": "header"
    });
    manifest["streams"][0]["transformations"] = json!({
        "add_fields": {
            "meta.source": {"value": "api", "value_type": "string"},
            "meta.version": {"value": "1", "value_type": "integer"}
        },
        "add_fields_condition": "{{ record.active }}",
        "remove_fields": ["secret.token"]
    });
    let ir = lower(&manifest).unwrap();
    let cursor = &ir["streams"][0]["cursor_sync"];
    assert_eq!(cursor["is_data_feed"], json!(true));
    assert_eq!(cursor["is_client_side_incremental"], json!(true));
    assert_eq!(
        ir["streams"][0]["reader"]["partition_by"]["request_option"]["inject_into"],
        json!("header")
    );
    let transforms = ir["streams"][0]["transformations"].as_array().unwrap();
    assert_eq!(transforms[0]["type"], "FieldAdd");
    assert_eq!(transforms[0]["condition"], "{{ record.active }}");
    assert_eq!(
        transforms[0]["fields"][0]["path"],
        json!(["meta", "source"])
    );
    assert_eq!(transforms[0]["fields"][0]["value_type"], json!("string"));
    assert_eq!(transforms[1]["type"], "FieldRemove");
    assert_eq!(
        transforms[1]["field_pointers"],
        json!([["secret", "token"]])
    );
}

#[test]
fn oldest_first_is_lowered_only_when_written_and_refused_where_it_cannot_hold() {
    let with = |incremental: Value| {
        let mut manifest = golden(1);
        manifest["streams"][0]["incremental"] = incremental;
        lower(&manifest)
    };
    let dated = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%SZ",
        "start": "2026-01-01T00:00:00Z"
    });
    let plain = with(dated.clone()).unwrap();
    assert!(
        plain["streams"][0]["cursor_sync"]
            .get("oldest_first")
            .is_none()
    );
    let counted = json!({"type": "incrementing_count", "cursor_field": "id"});
    for block in [dated.clone(), counted] {
        let mut marked = block;
        marked["oldest_first"] = json!(true);
        let lowered = with(marked).unwrap();
        assert_eq!(lowered["streams"][0]["cursor_sync"]["oldest_first"], true);
        crate::manifest::resolve(&lowered).unwrap();
    }
    let mut feed = dated;
    feed["oldest_first"] = json!(true);
    feed["is_data_feed"] = json!(true);
    let token = json!({
        "type": "sync_token",
        "token_path": ["next"],
        "token_param": "token",
        "oldest_first": true
    });
    for refused in [feed, token] {
        let failure = with(refused).unwrap_err();
        assert!(failure.0[0].path.ends_with("/oldest_first"), "{failure}");
    }
}

#[test]
fn lower_retry_rules_and_backoff_strategies() {
    let mut manifest = golden(1);
    manifest["retry"] = json!({
        "max_attempts": 4,
        "max_total_wait_seconds": 180,
        "backoff": [
            {"constant": {"delay_seconds": 2, "jitter_seconds": 0.5}},
            {"exponential": {"factor": 5}},
            {"from_header": {"header": "Retry-After", "regex": "(\\d+)", "max_wait_seconds": 60}},
            {"until_header": {"header": "X-RateLimit-Reset", "min_wait": 1}},
            {"from_response": {"wait_seconds": "{{ response.retry_in }}", "max_wait_seconds": 30}}
        ],
        "rules": [
            {"action": "retry", "http_codes": [429, 503]},
            {"action": "ignore", "http_codes": [404], "error_message_contains": "not found"},
            {"action": "reduce_page_size", "http_codes": [413], "failure_type": "transient_error"}
        ]
    });
    manifest["streams"][0]["pagination"] = json!({
        "type": "offset", "offset_param": "offset", "limit_param": "limit",
        "page_size": 10, "reduce_page_size": {"min_page_size": 1}
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["request"]["error_rules"],
        json!({
            "type": "ErrorRules",
            "max_retries": 3,
            "max_total_wait_seconds": 180,
            "backoffs": [
                {"type": "ConstantBackoff", "backoff_time_in_seconds": 2, "jitter_range_in_seconds": 0.5},
                {"type": "ExponentialBackoff", "factor": 5},
                {"type": "WaitFromHeader", "header": "Retry-After", "regex": "(\\d+)", "max_waiting_time_in_seconds": 60},
                {"type": "WaitUntilFromHeader", "header": "X-RateLimit-Reset", "min_wait": 1},
                {"type": "WaitFromResponse", "wait_time_in_seconds": "{{ response.retry_in }}", "max_waiting_time_in_seconds": 30}
            ],
            "response_rules": [
                {"type": "ResponseRule", "action": "RETRY", "http_codes": [429, 503]},
                {"type": "ResponseRule", "action": "IGNORE", "http_codes": [404], "error_message_contains": "not found"},
                {"type": "ResponseRule", "action": "REDUCE_PAGE_SIZE", "http_codes": [413], "failure_type": "transient_error"}
            ]
        })
    );
    compile(
        &ir,
        json!({
            "config": {"start_date": "2026-01-01", "end_date": "2026-01-02"},
            "streams": [{"name": "nasa_apod", "sync_mode": "full_refresh"}]
        }),
    );
}

#[test]
fn lower_composite_retry_handlers() {
    let mut manifest = golden(1);
    manifest["retry"] = json!({"handlers": [
        {"max_attempts": 2, "rules": [{"action": "success", "http_codes": [404]}]},
        {"backoff": [{"constant": {"delay_seconds": 1}}]}
    ]});
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["request"]["error_rules"],
        json!({"type": "ErrorRuleChain", "error_rule_chain": [
            {"type": "ErrorRules", "max_retries": 1, "response_rules": [
                {"type": "ResponseRule", "action": "SUCCESS", "http_codes": [404]}
            ]},
            {"type": "ErrorRules", "backoffs": [
                {"type": "ConstantBackoff", "backoff_time_in_seconds": 1}
            ]}
        ]})
    );
    manifest["retry"]["max_attempts"] = json!(3);
    assert!(
        lower(&manifest).is_err(),
        "handlers excludes the other retry keys"
    );
    manifest["retry"] = json!({"handlers": [{"max_total_wait_seconds": 90}]});
    assert_eq!(
        lower(&manifest).unwrap()["streams"][0]["reader"]["request"]["error_rules"]["error_rule_chain"]
            [0]["max_total_wait_seconds"],
        json!(90)
    );
    manifest["retry"]["max_total_wait_seconds"] = json!(90);
    assert!(
        lower(&manifest).is_err(),
        "handlers excludes the other retry keys"
    );
}

#[test]
fn lower_jwt_selective_and_oauth_password_authenticators() {
    let mut manifest = golden(1);
    manifest["auth"] = json!({
        "type": "selective",
        "selection_path": ["auth_mode"],
        "authenticators": {
            "jwt": {
                "type": "jwt",
                "secret_key": "{{ config.jwt_secret }}",
                "algorithm": "HS256"
            },
            "password": {
                "type": "oauth2_password",
                "token_url": "https://auth.example.com/token",
                "username": "user",
                "password": "{{ config.password }}"
            }
        }
    });
    let ir = lower(&manifest).unwrap();
    let auth = &ir["streams"][0]["reader"]["request"]["request_auth"];
    assert_eq!(auth["type"], "SelectiveAuth");
    assert_eq!(auth["authenticators"]["jwt"]["type"], "JwtAuth");
    assert_eq!(auth["authenticators"]["password"]["type"], "OAuth2Auth");
    assert_eq!(auth["authenticators"]["password"]["grant_type"], "password");
    assert_eq!(
        auth["authenticators"]["password"]["refresh_request_body"],
        json!({"username": "user", "password": "{{ config.password }}"})
    );
    assert_eq!(auth["authenticators"]["jwt"]["algorithm"], "HS256");
    assert_eq!(auth["auth_selection_path"], json!(["auth_mode"]));
}

#[test]
fn lower_api_budget_rate_policies() {
    let mut manifest = golden(1);
    manifest["api_budget"] = json!({
        "policies": [
            {
                "type": "moving_window",
                "rates": [{"limit": 100, "window": "PT60S"}],
                "matchers": [{"method": "GET", "path_pattern": ".*/items$", "weight": 2}]
            },
            {"type": "fixed_window", "max_requests": 5, "window": "PT1M"},
            {"type": "unlimited"}
        ]
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["api_budget"],
        json!({"type": "RequestBudget", "policies": [
            {"type": "MovingWindowRate",
             "rates": [{"limit": 100, "interval": "PT60S"}],
             "matchers": [{"type": "HttpRequestRegexMatcher", "method": "GET",
                           "url_path_pattern": ".*/items$", "weight": 2}]},
            {"type": "FixedWindowRate", "call_limit": 5, "period": "PT1M", "matchers": []},
            {"type": "UnlimitedRate", "matchers": []}
        ]})
    );
}

#[test]
fn lower_concurrency() {
    let mut manifest = golden(1);
    manifest["concurrency"] = json!({"default": 2, "max": 8});
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["concurrency_level"],
        json!({"type": "ConcurrencyLevel", "default_concurrency": 2, "max_concurrency": 8})
    );
    manifest["api_budget"] = json!({"max_concurrency": 4});
    assert!(
        lower(&manifest).is_err(),
        "two concurrency settings conflict"
    );
}

#[test]
fn lower_session_token_authentication() {
    let mut manifest = golden(1);
    manifest["auth"] = json!({
        "type": "session_token",
        "login": {
            "base_url": "https://api.example.com", "path": "/login", "method": "POST",
            "body": {"user": "{{ config.user }}"}
        },
        "session_token_path": ["token"],
        "expiration_duration": "PT1H",
        "inject": {"header": "X-Session", "token": "{{ session_token }}"}
    });
    let auth = lower(&manifest).unwrap()["streams"][0]["reader"]["request"]["request_auth"].clone();
    assert_eq!(
        auth,
        json!({
            "type": "SessionTokenAuth",
            "login_request": {
                "type": "Request", "url_base": "https://api.example.com",
                "path": "/login", "http_method": "POST",
                "request_body_json": {"user": "{{ config.user }}"}
            },
            "session_token_path": ["token"],
            "expiration_duration": "PT1H",
            "request_authentication": {
                "type": "ApiKey", "api_token": "{{ session_token }}",
                "inject_into": {"type": "RequestOption", "field_name": "X-Session", "inject_into": "header"}
            }
        })
    );
    manifest["auth"]["inject"] = json!({"bearer": true, "header": "X-Session"});
    assert!(lower(&manifest).is_err(), "two places for the token");
}

#[test]
fn partition_values_are_a_list_or_a_template_and_never_empty() {
    let mut manifest = golden(1);
    manifest["streams"][0]["partitions"] =
        json!({"values": "{{ config.queue_ids }}", "param": "ids", "group_size": 2});
    let ir = lower(&manifest).unwrap();
    let router = &ir["streams"][0]["reader"]["partition_by"];
    assert_eq!(router["type"], "GroupedPartitions");
    assert_eq!(
        router["underlying_partition_router"]["values"],
        json!("{{ config.queue_ids }}")
    );
    manifest["streams"][0]["partitions"] =
        json!({"values": "{{ config.queue_ids }}", "param": "ids"});
    assert_eq!(
        lower(&manifest).unwrap()["streams"][0]["reader"]["partition_by"]["values"],
        json!("{{ config.queue_ids }}")
    );
    for values in [json!([]), json!("queue_ids"), json!({"a": 1}), json!(3)] {
        manifest["streams"][0]["partitions"] = json!({"values": values, "param": "ids"});
        assert!(lower(&manifest).is_err(), "{values}");
    }
}

#[test]
fn lower_refresh_token_rotation() {
    let mut manifest = golden(1);
    let refresh = |extra: Value| {
        let mut auth = json!({
            "type": "oauth2_refresh_token",
            "token_url": "https://auth.example.com/token",
            "client_id": "{{ config.client_id }}",
            "client_secret": "{{ config.client_secret }}",
            "refresh_token": "{{ config.refresh_token }}"
        });
        for (key, value) in extra.as_object().unwrap() {
            auth[key] = value.clone();
        }
        auth
    };
    let lowered = |manifest: &Value| {
        lower(manifest).unwrap()["streams"][0]["reader"]["request"]["request_auth"].clone()
    };
    manifest["auth"] = refresh(json!({"rotate": true}));
    assert_eq!(
        lowered(&manifest)["token_rotation"],
        json!({"refresh_token_name": "refresh_token", "refresh_token_config_path": ["refresh_token"]})
    );
    manifest["auth"] = refresh(json!({
        "rotate": {"response_field": "new_refresh_token"},
        "refresh_token": "{{ config['credentials']['refresh_token'] }}"
    }));
    assert_eq!(
        lowered(&manifest)["token_rotation"],
        json!({
            "refresh_token_name": "new_refresh_token",
            "refresh_token_config_path": ["credentials", "refresh_token"]
        })
    );
    for none in [json!({}), json!({"rotate": false})] {
        manifest["auth"] = refresh(none);
        assert!(lowered(&manifest).get("token_rotation").is_none());
    }
    // The rotated secret is the key the grant reads: it must be one config read.
    manifest["auth"] = refresh(json!({
        "rotate": true,
        "refresh_token": "{{ config.refresh_token }}{{ config.suffix }}"
    }));
    assert_eq!(lower(&manifest).unwrap_err().0[0].path, "/auth/rotate");
    // Only a refresh-token grant rotates.
    manifest["auth"] = json!({
        "type": "oauth2_client_credentials",
        "token_url": "https://auth.example.com/token",
        "client_id": "{{ config.client_id }}",
        "client_secret": "{{ config.client_secret }}",
        "rotate": true
    });
    assert!(lower(&manifest).is_err(), "rotate on client credentials");
}

#[test]
fn lower_sigv4_and_hmac_request_signing() {
    let mut manifest = golden(1);
    let lowered = |manifest: &Value| {
        lower(manifest).unwrap()["streams"][0]["reader"]["request"]["request_auth"].clone()
    };
    manifest["auth"] = json!({
        "type": "sigv4",
        "access_key_id": "{{ config.access_key_id }}",
        "secret_access_key": "{{ config.secret_access_key }}",
        "session_token": "{{ config.session_token }}",
        "region": "eu-west-1",
        "service": "execute-api",
        "content_type": "application/json"
    });
    assert_eq!(
        lowered(&manifest),
        json!({
            "type": "CustomAuth", "class_name": "clyote.ext.sigv4",
            "access_key_id": "{{ config.access_key_id }}",
            "secret_access_key": "{{ config.secret_access_key }}",
            "session_token": "{{ config.session_token }}",
            "region": "eu-west-1", "service": "execute-api",
            "content_type": "application/json"
        })
    );
    manifest["auth"]["header"] = json!("X-Sig");
    assert_eq!(lower(&manifest).unwrap_err().0[0].path, "/auth/header");
    manifest["auth"] = json!({"type": "sigv4", "region": "eu-west-1", "service": "execute-api"});
    assert!(lower(&manifest).is_err(), "sigv4 needs both keys");

    manifest["auth"] = json!({
        "type": "hmac",
        "secret": "{{ config.signing_secret }}",
        "algorithm": "sha512",
        "encoding": "base64",
        "signature_header": "X-Signature",
        "timestamp_header": "X-Timestamp",
        "string_to_sign": "{{ request.method }}\n{{ timestamp }}"
    });
    assert_eq!(
        lowered(&manifest),
        json!({
            "type": "CustomAuth", "class_name": "clyote.ext.hmac",
            "secret": "{{ config.signing_secret }}",
            "algorithm": "sha512", "encoding": "base64",
            "signature_header": "X-Signature", "timestamp_header": "X-Timestamp",
            "string_to_sign": "{{ request.method }}\n{{ timestamp }}"
        })
    );
    for missing in ["secret", "signature_header", "string_to_sign"] {
        let mut incomplete = manifest.clone();
        incomplete["auth"].as_object_mut().unwrap().remove(missing);
        assert!(lower(&incomplete).is_err(), "hmac without {missing}");
    }
    manifest["auth"]["token"] = json!("{{ config.token }}");
    assert_eq!(lower(&manifest).unwrap_err().0[0].path, "/auth/token");
    // The schema leaves the algorithm free text (a JWT algorithm shares the field): the
    // runtime check refuses an unknown one with CLY-AUTH-HMAC-UNSUPPORTED.
    manifest["auth"] = json!({
        "type": "hmac", "secret": "{{ config.signing_secret }}", "signature_header": "X-Signature",
        "string_to_sign": "{{ timestamp }}", "algorithm": "sha1"
    });
    assert_eq!(lowered(&manifest)["algorithm"], "sha1");
}

#[test]
fn lower_grouping_partition_router() {
    let mut manifest = golden(1);
    manifest["streams"][0]["partitions"] = json!({
        "values": ["a", "b", "c"],
        "param": "ids",
        "group_size": 2,
        "deduplicate": true
    });
    let ir = lower(&manifest).unwrap();
    let router = &ir["streams"][0]["reader"]["partition_by"];
    assert_eq!(router["type"], "GroupedPartitions");
    assert_eq!(router["group_size"], json!(2));
    assert_eq!(router["deduplicate"], json!(true));
    assert_eq!(
        router["underlying_partition_router"]["type"],
        "ListPartitions"
    );
}

/// The name of the one stream of `golden(1)`.
fn parent_name() -> String {
    golden(1)["streams"][0]["name"].as_str().unwrap().to_owned()
}

/// `golden(1)` with a second stream that reads one partition per record of the first.
fn grouped_child(partitions: serde_json::Value) -> serde_json::Value {
    let mut manifest = golden(1);
    let mut child = manifest["streams"][0].clone();
    child["name"] = json!("details");
    // A grouped stream is read in full on every run: it declares no incremental cursor.
    child.as_object_mut().unwrap().remove("incremental");
    child["partitions"] = partitions;
    manifest["streams"].as_array_mut().unwrap().push(child);
    manifest
}

#[test]
fn lower_grouped_resolve_wraps_the_substream_router() {
    let parent = parent_name();
    let manifest = grouped_child(json!({
        "resolve": {"parent_stream": parent, "parent_key": "id", "param": "ids",
                    "extra_fields": [["name"]]},
        "group_size": 100,
        "deduplicate": true
    }));
    let router = &lower(&manifest).unwrap()["streams"][1]["reader"]["partition_by"];
    assert_eq!(router["type"], "GroupedPartitions");
    assert_eq!(router["group_size"], json!(100));
    assert_eq!(router["deduplicate"], json!(true));
    let underlying = &router["underlying_partition_router"];
    assert_eq!(underlying["type"], "ParentPartitions");
    assert_eq!(
        underlying["parent_links"][0]["extra_fields"],
        json!([["name"]])
    );
    // Without `group_size` the router is the plain substream router, as before.
    let manifest = grouped_child(json!({
        "resolve": {"parent_stream": parent, "parent_key": "id", "param": "ids"}
    }));
    assert_eq!(
        lower(&manifest).unwrap()["streams"][1]["reader"]["partition_by"]["type"],
        "ParentPartitions"
    );
}

#[test]
fn lower_grouped_resolve_refuses_what_a_group_cannot_do() {
    let parent = parent_name();
    let resolve = |extra: serde_json::Value| {
        let mut resolve = json!({"parent_stream": parent, "parent_key": "id", "param": "ids"});
        for (key, value) in extra.as_object().unwrap() {
            resolve[key] = value.clone();
        }
        resolve
    };
    for (partitions, path) in [
        (
            json!({"resolve": resolve(json!({})), "deduplicate": true}),
            "/streams/1/partitions/deduplicate",
        ),
        (
            json!({"resolve": resolve(json!({"inject_into": "path"})), "group_size": 2}),
            "/streams/1/partitions/group_size",
        ),
        (
            json!({"resolve": resolve(json!({"incremental_dependency": true})), "group_size": 2}),
            "/streams/1/partitions/group_size",
        ),
        (
            json!({"resolve": resolve(json!({})), "values": ["a"], "group_size": 2}),
            "/streams/1/partitions",
        ),
    ] {
        let error = lower(&grouped_child(partitions)).unwrap_err();
        assert_eq!(error.0[0].path, path);
    }
    let mut manifest = grouped_child(json!({
        "resolve": resolve(json!({})), "group_size": 2
    }));
    manifest["streams"][1]["incremental"] =
        json!({"cursor_field": "date", "format": "%Y-%m-%d", "start": "2026-01-01"});
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/1/partitions/group_size"
    );
}

#[test]
fn lower_partition_concurrency_to_the_retriever() {
    let parent = parent_name();
    let manifest = grouped_child(json!({
        "resolve": {"parent_stream": parent, "parent_key": "id", "param": "id"},
        "concurrency": 4
    }));
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][1]["reader"]["partition_concurrency"],
        json!(4)
    );
    assert!(
        ir["streams"][0]["reader"]
            .get("partition_concurrency")
            .is_none()
    );
    let manifest = grouped_child(json!({
        "values": ["a", "b"], "param": "kind", "concurrency": 2
    }));
    assert_eq!(
        lower(&manifest).unwrap()["streams"][1]["reader"]["partition_concurrency"],
        json!(2)
    );
    for level in [json!(0), json!(33), json!("4")] {
        let manifest = grouped_child(json!({
            "values": ["a"], "param": "kind", "concurrency": level
        }));
        assert!(lower(&manifest).is_err());
    }
}

#[test]
fn lower_gzip_and_zip_decoders() {
    let mut manifest = golden(1);
    manifest["streams"][0]["decoder"] = json!({"type": "gzip", "decoder": "jsonl"});
    assert_eq!(
        lower(&manifest).unwrap()["streams"][0]["reader"]["decoder"],
        json!({"type": "GzipDecode", "decoder": {"type": "JsonlDecode"}})
    );
    manifest["streams"][0]["decoder"] = json!({
        "type": "zip",
        "decoder": {"type": "gzip", "decoder": {"type": "csv", "delimiter": ";"}}
    });
    let lowered = lower(&manifest).unwrap();
    assert_eq!(
        lowered["streams"][0]["reader"]["decoder"],
        json!({
            "type": "ZipfileDecode",
            "decoder": {"type": "GzipDecode",
                        "decoder": {"type": "CsvDecode", "delimiter": ";"}}
        })
    );
    crate::manifest::resolve(&lowered).unwrap();
    manifest["streams"][0]["decoder"] = json!("gzip");
    assert!(lower(&manifest).is_err());
    manifest["streams"][0]["decoder"] = json!({"type": "gzip", "decoder": "xml"});
    assert!(lower(&manifest).is_err());
}

#[test]
fn lower_xml_decoder_and_its_namespaces_mode() {
    let mut manifest = golden(1);
    // Without the field the decoder is what it was before the field: no `namespaces` key.
    for decoder in [json!("xml"), json!({"type": "xml"})] {
        manifest["streams"][0]["decoder"] = decoder;
        assert_eq!(
            lower(&manifest).unwrap()["streams"][0]["reader"]["decoder"],
            json!({"type": "XmlDecode"})
        );
    }
    for mode in ["refuse", "strip", "keep"] {
        manifest["streams"][0]["decoder"] = json!({"type": "xml", "namespaces": mode});
        let lowered = lower(&manifest).unwrap();
        assert_eq!(
            lowered["streams"][0]["reader"]["decoder"],
            json!({"type": "XmlDecode", "namespaces": mode})
        );
        crate::manifest::resolve(&lowered).unwrap();
    }
    for refused in [
        json!({"type": "xml", "namespaces": "Strip"}),
        json!({"type": "xml", "namespaces": true}),
        json!({"type": "xml", "namespaces": null}),
        json!({"type": "xml", "delimiter": ";"}),
        json!({"type": "xml", "namespaces": "strip", "extra": 1}),
    ] {
        manifest["streams"][0]["decoder"] = refused;
        assert!(lower(&manifest).is_err());
    }
}

#[test]
fn lower_flatten_key_transforms_and_expander() {
    let mut manifest = golden(1);
    manifest["streams"][0]["transformations"] = json!({
        "flatten": {"flatten_lists": false},
        "keys": {"to_lower": true, "to_snake_case": true, "replace": {"old": "@", "new": ""}},
        "expand": {
            "field_path": ["items"], "keep_original": true, "merge_parent": true,
            "on_no_records": "emit_parent",
            "parent_fields": [{"parent_path": ["id"], "record_path": ["parent_id"]}]
        }
    });
    let ir = lower(&manifest).unwrap();
    let transforms = ir["streams"][0]["transformations"].as_array().unwrap();
    assert_eq!(
        transforms,
        &vec![
            json!({"type": "FieldFlatten", "flatten_lists": false}),
            json!({"type": "LowerKeys"}),
            json!({"type": "SnakeKeys"}),
            json!({"type": "ReplaceKeys", "old": "@", "new": ""}),
        ]
    );
    assert_eq!(
        ir["streams"][0]["reader"]["record_select"]["extractor"]["record_expander"],
        json!({
            "type": "RecordExpander", "expand_records_from_field": ["items"],
            "remain_original_record": true, "merge_parent": true, "on_no_records": "emit_parent",
            "parent_fields": [{
                "type": "ParentFieldPath", "parent_path": ["id"], "record_path": ["parent_id"]
            }]
        })
    );
}

#[test]
fn lower_incrementing_count_and_sync_token_cursors() {
    let mut manifest = golden(1);
    manifest["streams"][0]["incremental"] = json!({
        "type": "incrementing_count",
        "cursor_field": "seq",
        "start": 100,
        "start_param": "after",
        "inject_into": "header"
    });
    assert_eq!(
        lower(&manifest).unwrap()["streams"][0]["cursor_sync"],
        json!({
            "type": "CountCursor", "cursor_field": "seq", "start_value": 100,
            "start_value_option": {
                "type": "RequestOption", "field_name": "after", "inject_into": "header"
            }
        })
    );
    manifest["streams"][0]["incremental"] = json!({
        "type": "sync_token",
        "cursor_field": "sync_token",
        "token_path": ["meta", "next"],
        "token_param": "token",
        "inject_into": "body_json",
        "completion_condition": "{{ not response.more }}",
        "initial_token": "*"
    });
    assert_eq!(
        lower(&manifest).unwrap()["streams"][0]["cursor_sync"],
        json!({
            "type": "TokenCursor", "cursor_field": "sync_token",
            "token_path": ["meta", "next"],
            "token_option": {
                "type": "RequestOption", "field_name": "token", "inject_into": "body_json"
            },
            "completion_condition": "{{ not response.more }}", "initial_token": "*"
        })
    );
}

#[test]
fn lower_start_offset_of_an_incrementing_cursor() {
    let mut manifest = golden(1);
    manifest["streams"][0]["incremental"] = json!({
        "type": "incrementing_count", "cursor_field": "seq", "start": 100,
        "start_param": "after", "start_offset": 1
    });
    let cursor = lower(&manifest).unwrap()["streams"][0]["cursor_sync"].clone();
    assert_eq!(cursor["start_offset"], 1);
    // Zero is the default: a manifest that spells it has the cursor of one that does not.
    manifest["streams"][0]["incremental"]["start_offset"] = json!(0);
    let spelled = lower(&manifest).unwrap()["streams"][0]["cursor_sync"].clone();
    manifest["streams"][0]["incremental"]
        .as_object_mut()
        .unwrap()
        .remove("start_offset");
    assert_eq!(
        spelled,
        lower(&manifest).unwrap()["streams"][0]["cursor_sync"]
    );
    // The offset applies to what start_param sends, and to an incrementing cursor only.
    manifest["streams"][0]["incremental"]["start_offset"] = json!(1);
    manifest["streams"][0]["incremental"]
        .as_object_mut()
        .unwrap()
        .remove("start_param");
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/0/incremental/start_offset"
    );
    manifest["streams"][0]["incremental"]["start_param"] = json!("after");
    manifest["streams"][0]["incremental"]["start_offset"] = json!(2);
    assert!(lower(&manifest).is_err(), "only 0 and 1");
    manifest["streams"][0]["incremental"] = json!({
        "cursor_field": "updated_at", "format": "%Y", "start": "2026", "start_offset": 1
    });
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/0/incremental/start_offset"
    );
}

#[test]
fn lower_the_scope_of_a_partitioned_cursor() {
    let mut manifest = golden(2);
    let child = &mut manifest["streams"][1];
    child["incremental"] = json!({
        "cursor_field": "updated_at", "format": "%Y-%m-%dT%H:%M:%SZ",
        "start": "2026-01-01T00:00:00Z"
    });
    let without_global = |lowered: &Value| {
        lowered["streams"][1]["cursor_sync"]
            .get("global_substream_cursor")
            .is_none()
    };
    assert!(without_global(&lower(&manifest).unwrap()));
    manifest["streams"][1]["partitions"]["resolve"]["scope"] = json!("partition");
    assert!(without_global(&lower(&manifest).unwrap()));
    manifest["streams"][1]["partitions"]["resolve"]["scope"] = json!("stream");
    let lowered = lower(&manifest).unwrap();
    assert_eq!(
        lowered["streams"][1]["cursor_sync"]["global_substream_cursor"],
        true
    );
    crate::manifest::resolve(&lowered).unwrap();
    // One cursor for all the partitions is a datetime cursor that exists.
    manifest["streams"][1]["incremental"] = json!({
        "type": "incrementing_count", "cursor_field": "seq", "start": 0
    });
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/1/partitions/resolve/scope"
    );
    manifest["streams"][1]
        .as_object_mut()
        .unwrap()
        .remove("incremental");
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/1/partitions/resolve/scope"
    );
}

#[test]
fn refuses_cursor_fields_that_do_not_belong_to_the_cursor_kind() {
    let mut manifest = golden(1);
    for (cursor, path) in [
        (
            json!({"type": "sync_token", "token_path": ["next"]}),
            "/streams/0/incremental/token_param",
        ),
        (
            json!({"type": "sync_token", "token_path": ["next"], "token_param": "t",
                   "start": 3}),
            "/streams/0/incremental/start",
        ),
        (
            json!({"type": "incrementing_count", "cursor_field": "seq", "inject_into": "header"}),
            "/streams/0/incremental/inject_into",
        ),
        (
            json!({"type": "incrementing_count", "start": 1}),
            "/streams/0/incremental/cursor_field",
        ),
        (
            json!({"cursor_field": "updated_at", "format": "%Y", "start": "2026",
                   "token_path": ["next"]}),
            "/streams/0/incremental/token_path",
        ),
    ] {
        manifest["streams"][0]["incremental"] = cursor;
        let error = lower(&manifest).unwrap_err();
        assert_eq!(error.0[0].path, path);
    }
}

#[test]
fn hidden_parent_streams_are_written_into_the_children_that_read_them() {
    let mut manifest = golden(1);
    manifest["parent_streams"] = json!([
        {"name": "catalog", "path": "catalog",
         "partitions": {"resolve": {"parent_stream": "regions", "parent_key": "id",
                                    "param": "region_id"}}},
        {"name": "regions", "path": "regions"}
    ]);
    let mut child = manifest["streams"][0].clone();
    child["name"] = json!("details");
    child["partitions"] = json!({"resolve": {
        "parent_stream": "catalog", "parent_key": "id", "param": "catalog_id"
    }});
    manifest["streams"].as_array_mut().unwrap().push(child);
    let lowered = lower(&manifest).unwrap();
    assert_eq!(lowered["streams"].as_array().unwrap().len(), 2);
    let config = &lowered["streams"][1]["reader"]["partition_by"]["parent_links"][0];
    assert_eq!(config["stream"]["name"], "catalog");
    assert_eq!(
        config["stream"]["reader"]["partition_by"]["parent_links"][0]["stream"]["name"],
        "regions"
    );
    crate::manifest::resolve(&lowered).unwrap();

    let resolve = |parent: &str| json!({"resolve": {"parent_stream": parent, "parent_key": "id", "param": "p"}});
    manifest["parent_streams"] = json!([{"name": "details", "path": "x"}]);
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/parent_streams/0/name"
    );
    manifest["parent_streams"] = json!([
        {"name": "catalog", "path": "x", "partitions": resolve("regions")},
        {"name": "regions", "path": "y", "partitions": resolve("catalog")}
    ]);
    assert_eq!(lower(&manifest).unwrap_err().0[0].path, "/parent_streams");
    manifest["parent_streams"] = json!([{"name": "regions", "path": "y"}]);
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/1/partitions/resolve/parent_stream"
    );
}

#[test]
fn lower_pagination_recovery() {
    let mut manifest = golden(1);
    manifest["streams"][0]["pagination"] = json!({
        "type": "offset",
        "offset_param": "offset",
        "page_size": 100,
        "limit_param": "limit",
        "reduce_page_size": {
            "min_page_size": 10, "divisor": 4, "max_attempts": 3, "backoff_seconds": 1.5,
            "retries_at_min_page_size": 2, "failure_message": "Narrow the filter.",
            "reset_policy": "after_successful_page"
        },
        "reset": {"after_records": 3}
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["page_size_reduction"],
        json!({
            "type": "PageSizeReduction", "minimum_page_size": 10, "reduction_factor": 4,
            "max_attempts": 3, "backoff_seconds": 1.5, "retries_at_minimum_page_size": 2,
            "failure_message": "Narrow the filter.", "reset_policy": "AFTER_SUCCESSFUL_PAGE"
        })
    );
    assert_eq!(
        ir["streams"][0]["reader"]["paging_reset"],
        json!({"type": "PagingReset", "action": "RESET", "limits": {"type": "PagingResetLimits", "number_of_records": 3}})
    );
    manifest["streams"][0]["pagination"] = json!({
        "type": "page_number", "page_param": "page", "page_size": 5, "limit_param": "limit",
        "reduce_page_size": {}
    });
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/0/pagination/reduce_page_size"
    );
    manifest["streams"][0]["pagination"] = json!({
        "type": "offset", "offset_param": "offset", "reduce_page_size": {}
    });
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/0/pagination/page_size"
    );
}

/// A page number and a page size that live in the JSON body, under a nested key.
fn body_paging() -> Value {
    json!({
        "type": "page_number", "page_param": ["paging", "pageNumber"], "start_page": 1,
        "page_size": 100, "limit_param": ["paging", "pageSize"],
        "inject_into": "body_json", "limit_inject_into": "body_json"
    })
}

#[test]
fn lower_pagination_by_a_path_into_the_json_body() {
    let mut manifest = golden(0);
    manifest["streams"][0]["method"] = json!("POST");
    manifest["streams"][0]["pagination"] = body_paging();
    let ir = lower(&manifest).unwrap();
    let paginator = &ir["streams"][0]["reader"]["paging_rule"];
    assert_eq!(
        paginator["paging_token"],
        json!({
            "type": "RequestOption", "field_path": ["paging", "pageNumber"],
            "inject_into": "body_json"
        })
    );
    assert_eq!(
        paginator["paging_size"],
        json!({
            "type": "RequestOption", "field_path": ["paging", "pageSize"],
            "inject_into": "body_json"
        })
    );
    assert_eq!(paginator["paging_mode"]["start_from_page"], 1);
    assert_eq!(paginator["paging_mode"]["page_size"], 100);
    // The engine reads the paths: the plan compiles.
    compile(
        &ir,
        json!({
            "config": {"page_size": 200},
            "streams": [{"name": "orders", "sync_mode": "full_refresh"}]
        }),
    );

    // An offset and a cursor take a path the same way.
    manifest["streams"][0]["pagination"] = json!({
        "type": "offset", "offset_param": ["window", "from"], "inject_into": "body_json"
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["paging_rule"]["paging_token"]["field_path"],
        json!(["window", "from"])
    );
    manifest["streams"][0]["pagination"] = json!({
        "type": "cursor", "cursor_path": ["next"], "param": ["window", "after"],
        "inject_into": "body_json"
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["paging_rule"]["paging_token"],
        json!({
            "type": "RequestOption", "field_path": ["window", "after"],
            "inject_into": "body_json"
        })
    );
    // The token is read from the response and written at the path of the next request's body,
    // beside a page size in the body: the plan compiles.
    manifest["streams"][0]["body"] = json!({"filter": {"status": "open"}});
    manifest["streams"][0]["pagination"] = json!({
        "type": "cursor", "cursor_path": ["next"], "param": ["window", "after"],
        "inject_into": "body_json", "page_size": 50,
        "limit_param": ["window", "size"], "limit_inject_into": "body_json"
    });
    let ir = lower(&manifest).unwrap();
    compile(
        &ir,
        json!({
            "config": {"page_size": 200},
            "streams": [{"name": "orders", "sync_mode": "full_refresh"}]
        }),
    );
}

#[test]
fn a_body_path_joins_the_object_the_body_already_holds() {
    let mut manifest = golden(0);
    manifest["streams"][0]["method"] = json!("POST");
    manifest["streams"][0]["body"] = json!({
        "paging": {"sortOrder": "asc"}, "filter": {"status": "open"}
    });
    manifest["streams"][0]["pagination"] = body_paging();
    let ir = lower(&manifest).unwrap();
    // The body keeps the object it declares; the options are lowered apart from it, and the
    // engine sets each key inside the object, leaving `sortOrder` where it is.
    assert_eq!(
        ir["streams"][0]["reader"]["request"]["request_body_json"],
        json!({"paging": {"sortOrder": "asc"}, "filter": {"status": "open"}})
    );
    assert_eq!(
        ir["streams"][0]["reader"]["paging_rule"]["paging_token"]["field_path"],
        json!(["paging", "pageNumber"])
    );
    compile(
        &ir,
        json!({
            "config": {"page_size": 200},
            "streams": [{"name": "orders", "sync_mode": "full_refresh"}]
        }),
    );
}

#[test]
fn a_body_path_is_refused_without_a_json_body() {
    let at = |manifest: &Value| lower(manifest).unwrap_err().0[0].clone();
    // The option is sent as a parameter or a header.
    for location in ["request_parameter", "header"] {
        let mut manifest = golden(0);
        let mut pagination = body_paging();
        pagination["inject_into"] = json!(location);
        manifest["streams"][0]["pagination"] = pagination;
        let error = at(&manifest);
        assert_eq!(error.code, "CLY-MANIFEST-INVALID");
        assert_eq!(error.path, "/streams/0/pagination/page_param");

        let mut manifest = golden(0);
        let mut pagination = body_paging();
        pagination["limit_inject_into"] = json!(location);
        manifest["streams"][0]["pagination"] = pagination;
        let error = at(&manifest);
        assert_eq!(error.code, "CLY-MANIFEST-INVALID");
        assert_eq!(error.path, "/streams/0/pagination/limit_param");
    }
    // The body is a form, a GraphQL document or text.
    for body in [
        json!({"form": {"a": "b"}}),
        json!({"graphql": {"query": "{ items }"}}),
        json!("a=b"),
    ] {
        let mut manifest = golden(0);
        manifest["streams"][0]["body"] = body;
        manifest["streams"][0]["pagination"] = body_paging();
        let error = at(&manifest);
        assert_eq!(error.code, "CLY-MANIFEST-INVALID");
        assert_eq!(error.path, "/streams/0/pagination/page_param");
    }
    // A path of nine keys is more than the engine reads.
    let mut manifest = golden(0);
    let mut pagination = body_paging();
    pagination["page_param"] = json!(["a", "b", "c", "d", "e", "f", "g", "h", "i"]);
    manifest["streams"][0]["pagination"] = pagination;
    assert!(lower(&manifest).is_err());
}

#[test]
fn limit_inject_into_says_where_the_page_size_goes() {
    let mut manifest = golden(0);
    manifest["streams"][0]["pagination"] = json!({
        "type": "offset", "offset_param": "offset", "page_size": 25, "limit_param": "limit"
    });
    let option = |manifest: &Value| {
        lower(manifest).unwrap()["streams"][0]["reader"]["paging_rule"]["paging_size"].clone()
    };
    // The default is a request parameter.
    assert_eq!(
        option(&manifest),
        request_option(&json!("limit"), "request_parameter")
    );
    manifest["streams"][0]["pagination"]["limit_inject_into"] = json!("header");
    assert_eq!(option(&manifest), request_option(&json!("limit"), "header"));
    // The page size in the body while the offset stays a parameter.
    manifest["streams"][0]["method"] = json!("POST");
    manifest["streams"][0]["pagination"]["limit_inject_into"] = json!("body_json");
    assert_eq!(
        option(&manifest),
        request_option(&json!("limit"), "body_json")
    );
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["paging_rule"]["paging_token"],
        request_option(&json!("offset"), "request_parameter")
    );
    // The same field serves a cursor.
    manifest["streams"][0]["pagination"] = json!({
        "type": "cursor", "cursor_path": ["next"], "param": "cursor",
        "page_size": 25, "limit_param": "limit", "limit_inject_into": "header"
    });
    assert_eq!(option(&manifest), request_option(&json!("limit"), "header"));
    // It says nothing without a page size that is sent, and takes no other place.
    manifest["streams"][0]["pagination"] = json!({
        "type": "offset", "offset_param": "offset", "limit_inject_into": "header"
    });
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/0/pagination/limit_inject_into"
    );
    manifest["streams"][0]["pagination"] = json!({
        "type": "offset", "offset_param": "offset", "page_size": 25, "limit_param": "limit",
        "limit_inject_into": "path"
    });
    assert!(lower(&manifest).is_err());
}

#[test]
fn lower_request_window_splitting() {
    let mut manifest = golden(1);
    manifest["streams"][0]["incremental"] = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%d",
        "start": "2026-01-01",
        "step": "P7D",
        "start_param": "from",
        "end_param": "to",
        "split_window": {
            "min_window": "P1D",
            "failure_message": "window too small"
        }
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["window_split"],
        json!({"type": "WindowSplit", "min_split_window": "P1D", "failure_message": "window too small"})
    );
    // With no time between one window and the next, the first split would fail in a run.
    for granularity in ["PT0S", "P1M"] {
        manifest["streams"][0]["incremental"]["granularity"] = json!(granularity);
        let refused = lower(&manifest).unwrap_err().0.remove(0);
        assert_eq!(refused.path, "/streams/0/incremental/granularity");
        assert!(
            refused.message.contains("above zero"),
            "{}",
            refused.message
        );
    }
    manifest["streams"][0]["incremental"]["granularity"] = json!("PT1S");
    assert!(lower(&manifest).is_ok());
    manifest["streams"][0]["incremental"]
        .as_object_mut()
        .unwrap()
        .remove("end_param");
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/streams/0/incremental/end_param"
    );
}

#[test]
fn lower_query_properties() {
    let mut manifest = golden(1);
    manifest["streams"][0]["query_properties"] = json!({
        "properties": ["id", "name"],
        "always_include": ["id"]
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["request"]["request_parameters"]["properties"],
        json!({"type": "QueryProperties", "property_list": ["id", "name"], "always_include_properties": ["id"]})
    );
}

#[test]
fn lower_query_properties_chunked() {
    let mut manifest = golden(1);
    manifest["streams"][0]["query_properties"] = json!({
        "properties": ["id", "name", "email"],
        "chunking": {"limit_type": "property_count", "limit": 2, "merge_key": "id"}
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["streams"][0]["reader"]["request"]["request_parameters"]["properties"]["property_chunking"],
        json!({
            "type": "PropertyChunking",
            "property_limit_type": "property_count",
            "property_limit": 2,
            "record_merge_strategy": {"type": "GroupMerge", "key": "id"}
        })
    );
}

#[test]
fn lower_query_properties_from_endpoint() {
    let mut manifest = golden(1);
    manifest["streams"][0]["query_properties"] = json!({
        "from_endpoint": {"path": "schema/fields", "method": "GET", "property_field_path": ["fields"]}
    });
    let ir = lower(&manifest).unwrap();
    let prop_list =
        &ir["streams"][0]["reader"]["request"]["request_parameters"]["properties"]["property_list"];
    assert_eq!(prop_list["type"], "PropertiesFromEndpoint");
    assert_eq!(prop_list["property_field_path"], json!(["fields"]));
}

#[test]
fn lower_dynamic_schema() {
    let mut manifest = golden(1);
    manifest["streams"][0]["schema"] = json!({
        "from_endpoint": {
            "path": "schema/users",
            "method": "GET",
            "key_path": ["name"],
            "type_path": ["type"],
            "types_map": {"varchar": "string"}
        }
    });
    let ir = lower(&manifest).unwrap();
    assert_eq!(ir["streams"][0]["schema_source"]["type"], "DynamicSchema");
    assert_eq!(
        ir["streams"][0]["schema_source"]["schema_type_identifier"]["types_mapping"],
        json!([{"type": "TypesMap", "current_type": "varchar", "target_type": "string"}])
    );
    // The loaded document keeps the mapping where the compiler reads it.
    crate::manifest::resolve(&ir).unwrap();
}

#[test]
fn a_primary_key_that_repeats_a_field_or_mixes_forms_is_refused_at_its_path() {
    for key in [
        json!(["id", "id"]),
        json!([["a", "b"], ["a", "b"]]),
        json!(["id", ["account", "id"]]),
    ] {
        let mut manifest = golden(1);
        manifest["streams"][0]["primary_key"] = key.clone();
        let failure = lower(&manifest).unwrap_err();
        assert_eq!(failure.0.len(), 1, "{key}");
        assert_eq!(failure.0[0].path, "/streams/0/primary_key", "{key}");
    }
}

#[test]
fn lower_stream_groups() {
    let mut manifest = golden(1);
    manifest["stream_groups"] = json!([{"name": "exclusive", "streams": ["nasa_apod"]}]);
    let ir = lower(&manifest).unwrap();
    assert_eq!(
        ir["stream_groups"],
        json!({"exclusive": {
            "streams": [{"$ref": "#/streams/0"}],
            "action": {"type": "BlockParallelRuns"}
        }})
    );
    crate::manifest::resolve(&ir).unwrap();
    manifest["stream_groups"] = json!([{"name": "exclusive", "streams": ["missing"]}]);
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/stream_groups/0/streams"
    );
}

#[test]
fn lower_conditional_streams() {
    let mut manifest = golden(1);
    manifest["streams"][0]["when"] = json!("{{ config.enable_users }}");
    let ir = lower(&manifest).unwrap();
    assert_eq!(ir["streams"][0]["type"], "ConditionalStreams");
    assert_eq!(ir["streams"][0]["condition"], "{{ config.enable_users }}");
    assert_eq!(ir["streams"][0]["streams"][0]["name"], "nasa_apod");
    crate::manifest::resolve(&ir).unwrap();
}

/// A minimal valid manifest with `edit` applied.
fn edited(edit: impl FnOnce(&mut Value)) -> Value {
    let mut manifest = json!({
        "api_version": "clyote/v1", "kind": "manifest", "id": "refusals", "version": "1.0.0",
        "base_url": "https://api.example.com",
        "streams": [{"name": "users", "path": "users"}]
    });
    edit(&mut manifest);
    manifest
}

#[test]
fn refuses_the_removed_embedded_graph_entry_points() {
    for (name, manifest) in [
        (
            "auth.raw on a session token",
            edited(|m| m["auth"] = json!({"type": "session_token", "raw": {}})),
        ),
        (
            "partitions.type raw",
            edited(|m| m["streams"][0]["partitions"] = json!({"type": "raw", "raw": {}})),
        ),
        (
            "retry.backoffs",
            edited(|m| m["retry"] = json!({"backoffs": []})),
        ),
        (
            "retry.response_rules",
            edited(|m| m["retry"] = json!({"response_rules": []})),
        ),
        (
            "retry.composite_error_handlers",
            edited(|m| m["retry"] = json!({"composite_error_handlers": []})),
        ),
        (
            "api_budget.type",
            edited(|m| m["api_budget"] = json!({"type": "RequestBudget", "policies": []})),
        ),
        (
            "concurrency_level",
            edited(|m| m["concurrency_level"] = json!({"default_concurrency": 2})),
        ),
    ] {
        assert!(lower(&manifest).is_err(), "{name} must be refused");
    }
}

#[test]
fn custom_auth_without_raw_is_refused_with_a_diagnostic() {
    let top_level = edited(|m| m["auth"] = json!({"type": "custom"}));
    let failure = lower(&top_level).expect_err("custom auth without raw must be refused");
    assert_eq!(failure.0.len(), 1);
    assert_eq!(failure.0[0].code, "CLY-MANIFEST-INVALID");
    assert_eq!(failure.0[0].path, "/auth/raw");

    let stream_level = edited(|m| m["streams"][0]["auth"] = json!({"type": "custom"}));
    let failure = lower(&stream_level).expect_err("stream custom auth without raw must be refused");
    assert_eq!(failure.0.len(), 1);
    assert_eq!(failure.0[0].code, "CLY-MANIFEST-INVALID");
    assert_eq!(failure.0[0].path, "/streams/0/auth/raw");

    let extra_field = edited(|m| {
        m["auth"] = json!({"type": "custom", "raw": {"type": "NoAuth"}, "token": "x"});
    });
    let failure = lower(&extra_field).expect_err("stray fields on custom auth must be refused");
    assert_eq!(failure.0[0].code, "CLY-MANIFEST-INVALID");
    assert_eq!(failure.0[0].path, "/auth/token");
}

#[test]
fn budget_signals_lower_to_the_rate_limit_fields() {
    let mut manifest = golden(1);
    manifest["api_budget"] = json!({
        "max_requests": 10, "window_seconds": 60, "reset_header": "x-reset",
        "remaining_header": "x-left", "rate_limit_statuses": [429, 503]
    });
    let lowered = lower(&manifest).unwrap();
    assert_eq!(lowered["api_budget"]["ratelimit_reset_header"], "x-reset");
    assert_eq!(
        lowered["api_budget"]["ratelimit_remaining_header"],
        "x-left"
    );
    assert_eq!(
        lowered["api_budget"]["status_codes_for_ratelimit_hit"],
        json!([429, 503])
    );
    manifest["api_budget"] = json!({"reset_header": "x-reset"});
    assert_eq!(
        lower(&manifest).unwrap_err().0[0].path,
        "/api_budget/reset_header"
    );
}

#[test]
fn an_empty_rate_limit_status_list_lowers_as_given() {
    let mut manifest = golden(1);
    manifest["api_budget"] = json!({
        "max_requests": 10, "window_seconds": 60, "rate_limit_statuses": []
    });
    assert_eq!(
        lower(&manifest).unwrap()["api_budget"]["status_codes_for_ratelimit_hit"],
        json!([])
    );
}

#[test]
fn request_time_limits_lower_to_the_requester_transport_fields() {
    let requester = |manifest: &Value, index: usize| {
        lower(manifest).unwrap()["streams"][index]["reader"]["request"].clone()
    };
    let mut manifest = golden(1);
    // Short form at the top: the total of one attempt, inherited by the stream.
    manifest["timeout_seconds"] = json!(60);
    let inherited = requester(&manifest, 0);
    assert_eq!(inherited["total_timeout_in_seconds"], 60);
    assert!(inherited.get("connect_timeout_in_seconds").is_none());
    // A stream's own extended form replaces the default, key by key of its own.
    manifest["streams"][0]["timeout"] =
        json!({"connect_seconds": 5, "read_seconds": 30, "total_seconds": 120});
    let own = requester(&manifest, 0);
    assert_eq!(own["connect_timeout_in_seconds"], 5);
    assert_eq!(own["read_timeout_in_seconds"], 30);
    assert_eq!(own["total_timeout_in_seconds"], 120);
    // No key anywhere: the requester carries none, so the defaults stay.
    let plain = golden(1);
    let bare = requester(&plain, 0);
    for key in [
        "connect_timeout_in_seconds",
        "read_timeout_in_seconds",
        "total_timeout_in_seconds",
    ] {
        assert!(bare.get(key).is_none(), "{key}");
    }
    // The two forms never mix, at the top or in a stream, and the total stops at 300.
    let mut both = golden(1);
    both["timeout_seconds"] = json!(60);
    both["timeout"] = json!({"read_seconds": 30});
    assert!(lower(&both).is_err());
    let mut both = golden(1);
    both["streams"][0]["timeout_seconds"] = json!(60);
    both["streams"][0]["timeout"] = json!({"read_seconds": 30});
    assert!(lower(&both).is_err());
    let mut above = golden(1);
    above["timeout_seconds"] = json!(301);
    assert!(lower(&above).is_err());
}

#[test]
fn an_incremental_cursor_with_offset_pagination_and_header_auth_compiles() {
    let mut manifest = golden(1);
    manifest["config_schema"]["properties"]["api_key"] = json!({"type": "string"});
    manifest["auth"] = json!({
        "type": "api_key", "header": "X-Api-Key", "token": "{{ config.api_key }}"
    });
    manifest["streams"][0]["pagination"] = json!({
        "type": "offset", "offset_param": "offset", "limit_param": "limit", "page_size": 50,
        "inject_on_first_request": true, "inject_into": "request_parameter"
    });
    let lowered = lower(&manifest).unwrap();
    let plan = compile(
        &lowered,
        json!({
            "config": {"start_date": "2024-02-29", "end_date": "2024-03-01"},
            "secrets": {"api_key": "projects/test/secrets/api-key/versions/1"},
            "streams": [{"name": "nasa_apod", "sync_mode": "incremental"}]
        }),
    );
    let streams = plan.discover_streams();
    assert_eq!(streams[0].cursor_field.as_deref(), Some("date"));
    assert!(
        streams[0]
            .supported_sync_modes
            .contains(&SyncMode::Incremental)
    );
}

#[test]
fn an_unknown_key_is_named_at_any_depth() {
    let named = |edit: &dyn Fn(&mut Value), path: &str| {
        let mut manifest = golden(1);
        edit(&mut manifest);
        let error = lower(&manifest).unwrap_err().0[0].clone();
        assert_eq!(error.code, "CLY-MANIFEST-INVALID");
        assert_eq!(error.path, path);
    };
    named(
        &|manifest: &mut Value| manifest["colour"] = json!("red"),
        "/colour",
    );
    named(
        &|manifest: &mut Value| manifest["streams"][0]["colour"] = json!("red"),
        "/streams/0/colour",
    );
    // A misspelled key is named, not the key it leaves missing.
    named(
        &|manifest: &mut Value| {
            let streams = manifest.as_object_mut().unwrap().remove("streams");
            manifest["stream"] = streams.unwrap();
        },
        "/stream",
    );
    // Inside a place that takes one of several shapes.
    named(
        &|manifest: &mut Value| {
            manifest["streams"][0]["retry"] = json!({
                "backoff": [{"constant": {"delay_seconds": 1, "jiter_seconds": 2}}]
            });
        },
        "/streams/0/retry/backoff/0/constant/jiter_seconds",
    );
    named(
        &|manifest: &mut Value| {
            manifest["streams"][0]["incremental"]["start"] = json!({"templat": "2024-01-01"});
        },
        "/streams/0/incremental/start/templat",
    );
}

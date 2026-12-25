use super::*;
use serde_json::json;

#[test]
fn owned_destination_fields_are_the_pipeline_side_of_the_split() {
    assert!(PIPELINE_OWNED_DESTINATION_FIELDS.contains(&"write_mode"));
    assert!(!PIPELINE_OWNED_DESTINATION_FIELDS.contains(&"bucket"));
    assert!(!PIPELINE_OWNED_DESTINATION_FIELDS.contains(&"field_mappings"));
}

/// A Pipeline with both blocks, with `extra` merged over its top-level fields.
fn pipeline_document(extra: serde_json::Value) -> serde_json::Value {
    let mut pipeline = json!({
        "api_version": "clyote/v1",
        "kind": "pipeline",
        "id": "one",
        "source": {"manifest": "items-api"},
        "destination": {"manifest": "gcs", "config": {"bucket": "example", "format": "parquet"}},
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
    });
    for (key, value) in extra.as_object().expect("an object") {
        pipeline[key] = value.clone();
    }
    pipeline
}

/// The code and path of every error the check of `pipeline` finds.
fn block_errors(pipeline: &serde_json::Value) -> Vec<(&'static str, String)> {
    check_pipeline_blocks(pipeline)
        .err()
        .unwrap_or_default()
        .into_iter()
        .map(|error| (error.code, error.path))
        .collect()
}

#[test]
fn events_is_pipeline_output_not_a_destination_field() {
    assert!(PIPELINE_OWNED_DESTINATION_FIELDS.contains(&"events"));
    let events = json!({
        "topic": "projects/example/topics/events",
        "source": "urn:clyote:example:pipelines:one",
        "key": "{{ record['id'] }}"
    });
    let mut misplaced = pipeline_document(json!({}));
    misplaced["destination"]["config"]["events"] = events.clone();
    assert_eq!(
        block_errors(&misplaced),
        [(
            "CLY-DOCUMENT-FIELD-MISPLACED",
            "/destination/config/events".to_owned()
        )]
    );

    let pipeline = pipeline_document(json!({"output": {"write_mode": "append", "events": events}}));
    assert_eq!(block_errors(&pipeline), []);
}

#[test]
fn kind_is_read_only_from_the_declared_value() {
    assert_eq!(
        document_kind(&json!({"kind":"pipeline"})),
        Some(DocumentKind::Pipeline)
    );
    assert_eq!(document_kind(&json!({"kind":"unknown"})), None);
    assert_eq!(document_kind(&json!({})), None);
}

/// The errors of a Pipeline whose `source` block holds `extra` beside its manifest id.
fn source_errors(extra: serde_json::Value) -> Vec<(&'static str, String)> {
    let mut pipeline = pipeline_document(json!({}));
    for (key, value) in extra.as_object().expect("an object") {
        pipeline["source"][key] = value.clone();
    }
    block_errors(&pipeline)
}

#[test]
fn a_source_block_takes_secrets_and_network_and_none_of_the_names_they_replaced() {
    assert!(
        source_errors(json!({
            "secrets": {"api_key": "env:API_KEY"},
            "network": {"allow_hosts": ["intranet.example.com"]},
        }))
        .is_empty()
    );
    for removed in [
        "adapter",
        "secret_references",
        "egress_allow_hosts",
        "insecure_http_hosts",
        "extra_ca_file",
        "client_certificate",
    ] {
        assert_eq!(
            source_errors(json!({ removed: "value" })),
            [("CLY-DOCUMENT-UNKNOWN-FIELD", format!("/source/{removed}"))],
            "{removed}"
        );
    }
}

/// The manifest's kind selects the source type; the block has no field for it.
#[test]
fn the_source_block_names_no_type() {
    assert!(source_errors(json!({})).is_empty());
    for written in [json!("api"), json!("legacy_manifest"), json!(7)] {
        assert_eq!(
            source_errors(json!({"type": written})),
            [("CLY-DOCUMENT-UNKNOWN-FIELD", "/source/type".to_owned())]
        );
    }
}

#[test]
fn the_network_rules_exist_only_in_the_source_block() {
    let pipeline = |extra: serde_json::Value| block_errors(&pipeline_document(extra));
    for outside in [
        json!({"network": {"allow_hosts": ["intranet.example.com"]}}),
        json!({"secrets": {"api_key": "env:API_KEY"}}),
    ] {
        let name = outside.as_object().unwrap().keys().next().unwrap().clone();
        assert_eq!(
            pipeline(outside),
            [("CLY-DOCUMENT-UNKNOWN-FIELD", format!("/{name}"))]
        );
    }
    for removed in [
        "egress_allow_hosts",
        "insecure_http_hosts",
        "extra_ca_file",
        "client_certificate",
        "secret_references",
    ] {
        assert_eq!(
            pipeline(json!({ removed: ["value"] })),
            [("CLY-DOCUMENT-UNKNOWN-FIELD", format!("/{removed}"))],
            "{removed}"
        );
    }

    // The merged pipeline carries the source block's values unchanged.
    let network = json!({"allow_hosts": ["intranet.example.com"], "client_certificate": "pem"});
    let merged = merged_pipeline(
        &json!({"id": "one"}),
        &json!({"manifest": "items-api", "network": network.clone(), "secrets": {"pem": "env:PEM"}}),
    );
    assert_eq!(merged["network"], network);
    assert_eq!(merged["secrets"], json!({"pem": "env:PEM"}));
}

/// The blocks of a Pipeline merge into the two values the rest of the loader reads: a secret, a
/// network block, a budget group, per-stream output fields and the output block each land where
/// the three retired documents put them (the migration guarantee of the design, section E).
#[test]
fn blocks_merge_into_the_pipeline_and_destination_values() {
    let streams = json!([{
        "name": "tickets", "sync_mode": "incremental", "write_mode": "append_deduped",
        "schema": {"type": "object", "properties": {"id": {"type": "string"}}},
    }]);
    let output = json!({"table_prefix": "tickets", "write_mode": "append"});
    let new_pipeline = json!({
        "api_version": "clyote/v1", "kind": "pipeline", "id": "tickets-pg",
        "source": {
            "manifest": "tickets",
            "config": {"start_date": "2026-01-01"},
            "secrets": {"api_key": "env:TICKETS_API_KEY"},
            "network": {"allow_hosts": ["api.example.com"]},
            "budget_group": "tickets",
        },
        "destination": {
            "manifest": "postgres",
            "config": {"host": "db.example.internal", "port": 5432},
            "secrets": {"password_secret": "env:PG_PASSWORD"},
        },
        "streams": streams, "output": output, "schedule": "0 * * * *",
    });
    let ids = check_pipeline_blocks(&new_pipeline).unwrap();
    assert_eq!(
        (ids.source.as_str(), ids.destination.as_deref()),
        ("tickets", Some("postgres"))
    );
    let new = merge_pipeline_blocks(&new_pipeline, "postgres");
    assert_eq!(
        new.pipeline,
        json!({
            "id": "tickets-pg",
            "streams": [{"name": "tickets", "sync_mode": "incremental"}],
            "schedule": "0 * * * *",
            "config": {"start_date": "2026-01-01"},
            "secrets": {"api_key": "env:TICKETS_API_KEY"},
            "network": {"allow_hosts": ["api.example.com"]},
            "budget_group": "tickets",
        })
    );
    assert_eq!(
        new.destination,
        json!({
            "type": "postgres",
            "host": "db.example.internal", "port": 5432, "password_secret": "env:PG_PASSWORD",
            "table_prefix": "tickets", "write_mode": "append",
            "stream_schemas": {
                "tickets": {"type": "object", "properties": {"id": {"type": "string"}}}
            },
            "stream_overrides": {"tickets": {"write_mode": "append_deduped"}},
        })
    );
    assert_eq!(destination_secret_names(&new_pipeline), ["password_secret"]);
}

/// A file name where a block belongs is the link of the retired three-document form.
#[test]
fn a_linked_document_is_refused_as_the_retired_form() {
    for (links, paths) in [
        (json!({"destination": "d.yaml"}), vec!["/destination"]),
        (json!({"source": "s.yaml"}), vec!["/source"]),
        (
            json!({"source": "s.yaml", "destination": "d.yaml"}),
            vec!["/source", "/destination"],
        ),
    ] {
        let errors = check_pipeline_blocks(&pipeline_document(links)).unwrap_err();
        let found: Vec<(&str, &str)> = errors
            .iter()
            .map(|error| (error.code, error.path.as_str()))
            .collect();
        let expected: Vec<(&str, &str)> = paths
            .into_iter()
            .map(|path| ("CLY-DOCUMENT-KIND-RETIRED", path))
            .collect();
        assert_eq!(found, expected);
        assert!(errors[0].message.contains("clyote create pipeline"));
    }
}

#[test]
fn an_extract_block_is_lifted_once() {
    let written = json!({
        "kind": "pipeline",
        "id": "one",
        "extract": {"source": {"manifest": "items-api"}, "streams": [{"name": "items"}]},
    });
    let mut document = written.clone();
    assert!(matches!(lift_extract(&mut document), Ok(true)));
    assert_eq!(
        document,
        json!({
            "kind": "pipeline",
            "id": "one",
            "source": {"manifest": "items-api"},
            "streams": [{"name": "items"}],
        })
    );
    // A value already lifted is the older form, which is left as it is.
    let lifted = document.clone();
    assert!(matches!(lift_extract(&mut document), Ok(false)));
    assert_eq!(document, lifted);
    // So is a document of another kind.
    let mut other = json!({"kind": "manifest", "extract": []});
    assert!(matches!(lift_extract(&mut other), Ok(false)));
    assert_eq!(other, json!({"kind": "manifest", "extract": []}));
}

#[test]
fn a_pointer_into_a_lifted_key_is_shown_under_extract() {
    for (path, shown) in [
        (
            "/source/config/page_size",
            Some("/extract/source/config/page_size"),
        ),
        ("/streams", Some("/extract/streams")),
        (
            "/streams/0 stream `a` depends on b via c",
            Some("/extract/streams/0 stream `a` depends on b via c"),
        ),
        ("/transform/clean/limits", None),
        ("/extract/source", None),
        ("", None),
    ] {
        assert_eq!(
            authored_pointer(path, EXTRACT_FIELDS).as_deref(),
            shown,
            "{path}"
        );
    }
}

// The one schema of streams that share one.

fn object(properties: serde_json::Value) -> serde_json::Value {
    json!({"type": "object", "properties": properties})
}

#[test]
fn streams_that_declare_one_schema_leave_it_to_the_loader() {
    let one = object(json!({"id": {"type": "integer"}}));
    assert_eq!(shared_output_schema(&[Some(&one)]), Ok(None));
    assert_eq!(
        shared_output_schema(&[Some(&one), Some(&one.clone())]),
        Ok(None)
    );
}

#[test]
fn different_streams_make_one_schema_with_every_column() {
    let orders = json!({"type": "object", "required": ["id", "total"], "properties": {
        "id": {"type": "integer"},
        "total": {"type": "integer"},
        "at": {"type": "string", "format": "date-time", "description": "when"},
        "owner": {"type": "object", "properties": {"id": {"type": "integer"}}}
    }});
    let items = json!({"type": "object", "required": ["id"], "properties": {
        "id": {"type": "integer"},
        "total": {"type": ["number", "null"]},
        "at": {"type": ["string", "null"], "format": "date-time"},
        "owner": {"type": "object", "properties": {"login": {"type": "string"}}},
        "name": {"type": "string"}
    }});
    assert_eq!(
        shared_output_schema(&[Some(&orders), Some(&items)]),
        Ok(Some(
            json!({"type": "object", "required": ["id"], "properties": {
                "id": {"type": "integer"},
                "total": {"type": ["number", "null"]},
                "at": {"type": ["string", "null"], "format": "date-time"},
                "owner": {"type": "object"},
                "name": {"type": "string"}
            }})
        ))
    );
}

#[test]
fn a_stream_without_a_schema_requires_no_column() {
    let orders = json!({"type": "object", "required": ["id"], "properties": {
        "id": {"type": "integer"}
    }});
    assert_eq!(
        shared_output_schema(&[Some(&orders), None]),
        Ok(Some(object(json!({"id": {"type": "integer"}}))))
    );
    assert_eq!(shared_output_schema(&[None]), Ok(Some(object(json!({})))));
}

#[test]
fn a_column_of_two_types_is_named() {
    let number = object(json!({"id": {"type": "integer"}}));
    let text = object(json!({"id": {"type": "string"}}));
    let untyped = object(json!({"id": {"description": "any"}}));
    assert_eq!(
        shared_output_schema(&[Some(&number), Some(&text)]),
        Err("id".to_owned())
    );
    assert_eq!(
        shared_output_schema(&[Some(&number), Some(&untyped)]),
        Err("id".to_owned())
    );
}

#[test]
fn a_decimal_of_two_precisions_is_a_number() {
    let column = |precision: u8| {
        json!({"type": "number", "format": "decimal",
               "x-clyote-precision": precision, "x-clyote-scale": 2})
    };
    assert_eq!(
        one_column(&column(10), &column(12)),
        Some(json!({"type": "number"}))
    );
}

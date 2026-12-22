use arrow::datatypes::TimeUnit;
use serde_json::json;

use super::*;

/// A stage that classifies the column `name` of its input into the table `notes`, keyed by `id`.
fn block() -> EnrichBlock {
    let block = json!({
        "stream": "pokemon",
        "model": {
            "provider": "vertex",
            "project": "example-project",
            "location": "us-central1",
            "name": "gemini-2.5-flash",
            "thinking_budget": 0,
        },
        "outputs": {"notes": {
            "primary_key": ["id"],
            "operations": {"kind": {
                "kind": "classification",
                "from": "input.name",
                "taxonomy": {"name": "notes", "version": 1},
                "labels": [
                    {"id": "animal", "description": "An animal."},
                    {"id": "plant", "description": "A plant."},
                ],
                "on_version_change": "new_items_only",
            }},
        }},
    });
    let pipeline = json!({"streams": [{"name": "pokemon"}], "enrich": block});
    clyote_enrich::parse_enrich(&block, &pipeline, None).expect("a valid stage")
}

fn inputs() -> InputColumns {
    [
        ("id", json!({"type": ["integer", "null"]})),
        ("name", json!({"type": "string"})),
    ]
    .into_iter()
    .map(|(name, schema)| (name.to_owned(), Some(schema)))
    .collect()
}

fn found(schema: Value) -> Vec<(&'static str, String)> {
    let pipeline = json!({"output": {"stream_schemas": {"notes": schema}}});
    let mut found: Vec<(&'static str, String)> = mismatches(&block(), &pipeline, Some(&inputs()))
        .into_iter()
        .map(|diagnostic| (diagnostic.code, diagnostic.path))
        .collect();
    found.sort();
    found
}

#[test]
fn a_table_without_a_schema_takes_the_described_one_with_the_key_typed_from_the_input() {
    let block = block();
    let (schema, unknown) =
        described_schema(&block, &block.outputs[0], Some(&inputs())).expect("an output");
    assert!(unknown.is_empty());
    assert_eq!(schema["properties"]["id"], json!({"type": "integer"}));
    // The schema it derives is one the check accepts.
    assert_eq!(found(schema), []);
    let (schema, unknown) = described_schema(&block, &block.outputs[0], None).expect("an output");
    assert_eq!(unknown, ["id"]);
    assert_eq!(schema["properties"]["id"], json!({"type": "string"}));
}

#[test]
fn a_wrong_type_and_a_required_column_that_can_be_null_are_named() {
    let at = |column: &str| format!("/output/stream_schemas/notes/properties/{column}");
    let schema = json!({
        "type": "object",
        "required": ["id", "kind_taxonomy_version", "_clyote_enrich_status"],
        "properties": {
            "id": {"type": "string"},
            "kind": {"type": ["integer", "null"]},
            "kind_confidence": {"type": "number"},
            "kind_taxonomy_version": {"type": "string"},
            "_clyote_enrich_status": {"type": "string"},
        },
    });
    assert_eq!(
        found(schema),
        [
            (
                "ENR-STREAM-SCHEMA-REQUIRED-NULLABLE",
                at("kind_taxonomy_version")
            ),
            ("ENR-STREAM-SCHEMA-TYPE-MISMATCH", at("id")),
            ("ENR-STREAM-SCHEMA-TYPE-MISMATCH", at("kind")),
        ]
    );
}

#[test]
fn a_type_fits_one_that_holds_every_value_of_it() {
    let time = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    assert!(fits(&DataType::Int64, &DataType::Float64, false));
    assert!(!fits(&DataType::Float64, &DataType::Int64, false));
    assert!(!fits(&DataType::Int64, &DataType::Utf8, false));
    assert!(fits(&time, &DataType::Utf8, false));
    // A date the person knows of and the stage does not: an input column, a written response field.
    assert!(fits(&DataType::Utf8, &time, true));
    assert!(!fits(&DataType::Utf8, &time, false));
}

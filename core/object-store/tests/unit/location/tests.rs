use super::*;

#[test]
fn a_refusal_prints_the_control_block_of_the_recorded_place() {
    let place = json!({"type": "gcs", "bucket": "records", "prefix": "teams/orders"});
    let (write, block) = write_block(Some(&place));
    assert!(write.contains("origin.control"), "{write}");
    assert!(
        write.contains("in the pipeline or in settings.yaml"),
        "{write}"
    );
    assert_eq!(
        block,
        "\ncontrol:\n  type: gcs\n  bucket: records\n  prefix: teams/orders"
    );

    // A database keeps its server and schema, and a text YAML would read as something else is
    // quoted.
    let place = json!({
        "type": "postgres",
        "database": "true",
        "host": "db.example.test",
        "port": 6432,
        "schema": "7th",
    });
    assert_eq!(
        control_block(&place),
        "control:\n  type: postgres\n  host: db.example.test\n  port: 6432\n  database: \"true\"\n  target_schema: \"7th\""
    );

    // The records are beside the data: there is no block to write.
    let (write, block) = write_block(Some(&Value::Null));
    assert!(write.starts_with("remove the control block"), "{write}");
    assert!(write.contains("settings.yaml"), "{write}");
    assert!(block.is_empty(), "{block}");
}

#[test]
fn a_record_of_tool_records_has_a_version_of_its_own_and_keeps_it() {
    let place = json!({"type": "gcs", "bucket": "records"});
    let bytes = record_bytes(&place, true, &[Value::Null], true);
    let written: Value = serde_json::from_slice(&bytes).unwrap();
    // The releases before 0.4.2 read version 1 alone, so they refuse this one.
    assert_eq!(written["version"], 2);
    let record = parse(&bytes).expect("this build reads it");
    assert!(record.tools && record.committed);
    assert_eq!(record.control, place);
    assert_eq!(record.left, [Value::Null]);

    let plain = record_bytes(&place, false, &[], false);
    let written: Value = serde_json::from_slice(&plain).unwrap();
    assert_eq!(written["version"], 1);
    assert!(!parse(&plain).unwrap().tools);
    assert!(parse(br#"{"version":3,"control":null}"#).is_none());
}

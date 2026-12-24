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

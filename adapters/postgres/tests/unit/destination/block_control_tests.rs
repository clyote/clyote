use super::*;

fn block(extra: Value) -> Value {
    let mut block = json!({
        "type": "postgres",
        "host": "db.example.test",
        "database": "state",
        "username": "clyote",
        "secret": "env:CONTROL_PASSWORD",
    });
    for (key, value) in extra.as_object().unwrap() {
        block[key] = value.clone();
    }
    block
}

#[test]
fn a_control_block_reads_as_the_connection_of_the_destination() {
    let config = settings(&block(json!({}))).unwrap();
    assert_eq!(config.host, "db.example.test");
    assert_eq!(config.port, 5432);
    // A destination that names no schema writes to `public`; its control records do not.
    assert_eq!(config.target_schema, "clyote");
    assert_eq!(config.password_secret, "env:CONTROL_PASSWORD");
    assert_eq!(
        config.statement_timeout_seconds,
        CONTROL_STATEMENT_TIMEOUT_SECONDS
    );
    let config = settings(&block(json!({
        "port": 6432,
        "target_schema": "control",
        "statement_timeout_seconds": 5,
    })))
    .unwrap();
    assert_eq!(config.port, 6432);
    assert_eq!(config.target_schema, "control");
    assert_eq!(config.statement_timeout_seconds, 5);
}

#[test]
fn a_control_block_is_refused_at_the_field_that_is_wrong() {
    let path = |extra: Value| settings(&block(extra)).unwrap_err().0;
    assert_eq!(path(json!({"host": 7})), "/control/host");
    assert_eq!(path(json!({"port": 0})), "/control/port");
    assert_eq!(path(json!({"database": ""})), "/control/database");
    assert_eq!(path(json!({"username": null})), "/control/username");
    assert_eq!(
        path(json!({"target_schema": "a-b"})),
        "/control/target_schema"
    );
    // A password never crosses a network in the clear.
    assert_eq!(path(json!({"ssl_mode": "disable"})), "/control/ssl_mode");
    assert!(settings(&block(json!({"host": "127.0.0.1", "ssl_mode": "disable"}))).is_ok());
    // A setting of the destination is not one of the control location.
    assert_eq!(path(json!({"table_prefix": "x"})), "/control");
    assert_eq!(path(json!({"bucket": "x"})), "/control");

    // A password is never written in the block, and its reference has its own field.
    for key in ["password", "password_secret"] {
        let (at, message) = settings(&block(json!({key: "env:OTHER"}))).unwrap_err();
        assert_eq!(at, "/control");
        assert!(message.contains("control_secret"), "{message}");
    }
    let mut without = block(json!({}));
    without.as_object_mut().unwrap().remove("secret");
    assert_eq!(settings(&without).unwrap_err().0, "/control_secret");
}

#[test]
fn control_rows_never_take_the_names_of_a_destination_in_the_same_table() {
    let root = hidden_root("");
    let pointer = clyote_core::commit::pointer_path("orders");
    let row = row_name(&root, &pointer);
    assert_eq!(row, format!("_clyote/control/{pointer}"));
    assert_ne!(row, pointer);
    assert_eq!(logical_control_path(&root, &row), Some(pointer.as_str()));
    // Two prefixes keep the same Pipeline id apart.
    assert_ne!(row_name(&hidden_root("team-a"), &pointer), row);
    // A receipt is no control path and keeps its name.
    assert_eq!(
        row_name(&root, "pubsub-commits/orders/run.json"),
        "pubsub-commits/orders/run.json"
    );
}

#[test]
fn messages_fit_a_diagnostic() {
    for message in [SETTINGS_MESSAGE, SECRET_MESSAGE, FIELD_MESSAGE, TLS_MESSAGE] {
        assert!(message.len() <= 160, "{message}");
    }
}

/// The settings a `control` block takes are listed here and in the core: `type`, what names a
/// bucket or a folder, and the connection of a database, which are these.
#[test]
fn the_settings_of_the_block_are_the_database_ones_of_the_core() {
    const OF_OBJECT_STORES: [&str; 10] = [
        "bucket",
        "container",
        "path",
        "prefix",
        "region",
        "endpoint",
        "account",
        "auth",
        "client_id",
        "allow_insecure_loopback",
    ];
    let core: std::collections::BTreeSet<&str> = clyote_core::settings::CONTROL_SETTINGS
        .iter()
        .map(|(name, _)| *name)
        .filter(|name| !OF_OBJECT_STORES.contains(name))
        .collect();
    // `secret` is not written in the block: it comes from `control_secret`.
    let here: std::collections::BTreeSet<&str> = CONTROL_SETTINGS
        .into_iter()
        .filter(|name| *name != "secret")
        .collect();
    assert_eq!(here, core);
}

use serde_json::json;

use super::*;
use crate::destination::DestinationConfig;

fn config(changed: (&str, serde_json::Value)) -> DestinationConfig {
    let mut document = json!({
        "type": "postgres",
        "host": "localhost",
        "port": 5432,
        "database": "shop",
        "username": "reader",
        "password_secret": "env:PASSWORD",
        "target_schema": "sales",
        "ssl_mode": "disable",
        "write_mode": "append",
        "schema": {"type": "object"},
    });
    document[changed.0] = changed.1;
    DestinationConfig::parse(&document).expect("a destination")
}

/// Tables of one query are read over one connection only when it reaches the same database as the
/// same user: otherwise a table of one destination would be read from another.
#[test]
fn a_connection_is_shared_only_by_the_same_server_database_schema_and_user() {
    let base = place_of(&config(("port", json!(5432))));
    assert_eq!(
        place_of(&config(("password_secret", json!("env:OTHER")))),
        base
    );
    assert_eq!(place_of(&config(("write_mode", json!("overwrite")))), base);
    for changed in [
        ("host", json!("127.0.0.1")),
        ("port", json!(5433)),
        ("database", json!("shop2")),
        ("username", json!("other")),
        ("target_schema", json!("returns")),
        ("ssl_mode", json!("verify-full")),
    ] {
        assert_ne!(place_of(&config(changed.clone())), base, "{changed:?}");
    }
}

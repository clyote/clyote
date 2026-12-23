use super::*;

#[test]
fn a_column_that_is_always_null_is_guessed_as_a_string_and_named() {
    let records = vec![
        json!({"id": 1, "closed_at": null, "user": {"site": null}, "tags": [null], "note": null}),
        json!({"id": 2, "closed_at": null, "user": {"site": null}, "tags": [], "note": "x"}),
    ];
    let schema = infer_stream_schema(&records);
    let guess = json!(["string", "null"]);
    assert_eq!(schema["properties"]["closed_at"]["type"], guess, "{schema}");
    assert_eq!(
        schema["properties"]["user"]["properties"]["site"]["type"], guess,
        "{schema}"
    );
    assert_eq!(
        schema["properties"]["tags"]["items"]["type"], guess,
        "{schema}"
    );
    let said = guesses("items", &records).unwrap();
    assert!(
        said.contains("every sampled value of closed_at, tags[], user.site was null"),
        "{said}"
    );
    assert_eq!(guesses("items", &[json!({"id": 1, "note": "x"})]), None);
}

/// A format makes a destination read the column as that type, and the run checks it: it is
/// declared when every sampled value has it, and never inside a nested value, which is stored as
/// JSON.
#[test]
fn a_format_is_declared_only_where_every_value_has_it() {
    let record = |at: &str, seen: &str, born: &str| {
        json!({"at": at, "seen": seen, "born": born, "media": [{"created": born}],
               "link": "https://example.test/a", "mail": "a@example.test", "count": "12",
               "tags": [at]})
    };
    let records = vec![
        record("2026-03-01T08:00:00Z", "2026-03-01 08:00:00Z", "2026-03-01"),
        record("2026-03-02", "2026-03-02T08:00:00Z", "2026-03-02"),
    ];
    let schema = infer_stream_schema(&records);
    let format = |path: &str| {
        schema
            .pointer(path)
            .and_then(|at| at.get("format"))
            .cloned()
    };
    assert_eq!(
        format("/properties/at"),
        None,
        "a date and a date-time: {schema}"
    );
    assert_eq!(
        format("/properties/seen"),
        None,
        "a space is no date-time: {schema}"
    );
    assert_eq!(format("/properties/born"), Some(json!("date")), "{schema}");
    for path in [
        "/properties/media/items/properties/created",
        "/properties/tags/items",
        "/properties/link",
        "/properties/mail",
        "/properties/count",
    ] {
        assert_eq!(format(path), None, "{path}: {schema}");
    }
    assert_eq!(schema["properties"]["count"]["type"], "string");
    // The run validates each record with the schema written: the sample passes it.
    let validator = jsonschema::validator_for(&schema).unwrap();
    for record in &records {
        assert!(validator.is_valid(record), "{record}: {schema}");
    }
}

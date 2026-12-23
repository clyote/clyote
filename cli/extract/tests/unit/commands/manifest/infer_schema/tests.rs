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

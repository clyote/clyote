use super::*;

fn manifest() -> Value {
    json!({"streams": [{"name": "products", "path": "products"}]})
}

#[test]
fn records_path_is_written_for_the_list_of_an_envelope() {
    for (body, path) in [
        (
            json!({"products": [{"id": 1}], "total": 1}),
            json!(["products"]),
        ),
        (
            json!({"data": {"items": [{"id": 1}]}}),
            json!(["data", "items"]),
        ),
    ] {
        let mut manifest = manifest();
        let said = complete_records_path(&mut manifest, 0, "products", &body).unwrap();
        assert_eq!(manifest["streams"][0]["records_path"], path, "{said}");
        assert!(said.contains("records_path"), "{said}");
    }
}

#[test]
fn nothing_is_written_when_the_response_is_the_records() {
    for body in [
        json!([{"id": 1}]),
        json!({"id": 1, "tags": [{"name": "a"}]}),
        json!({"name": "a"}),
    ] {
        let mut manifest = manifest();
        assert_eq!(
            complete_records_path(&mut manifest, 0, "products", &body),
            None,
            "{body}"
        );
        assert!(manifest["streams"][0].get("records_path").is_none());
    }
}

#[test]
fn what_a_stream_declares_is_kept_and_two_lists_are_left_to_a_person() {
    let body = json!({"a": [{"id": 1}], "b": [{"id": 2}]});
    let mut two = manifest();
    let said = complete_records_path(&mut two, 0, "products", &body).unwrap();
    assert!(said.contains("(a, b)"), "{said}");
    assert!(two["streams"][0].get("records_path").is_none());

    let mut declared = manifest();
    declared["streams"][0]["records_path"] = json!(["b"]);
    assert_eq!(
        complete_records_path(&mut declared, 0, "products", &body),
        None
    );
    assert_eq!(declared["streams"][0]["records_path"], json!(["b"]));
}

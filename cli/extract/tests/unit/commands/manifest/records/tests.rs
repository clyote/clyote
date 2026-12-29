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

#[test]
fn a_page_is_compared_with_where_a_document_puts_the_records() {
    let data = vec!["data".to_owned()];
    let enveloped = json!({"current_page": 1, "data": [{"fact": "a"}]});
    // The document has a list at the top, or under another field, and the page does not.
    assert_eq!(
        against_document(&[], true, &enveloped),
        Shown::Under(data.clone())
    );
    assert_eq!(
        against_document(&["items".to_owned()], true, &enveloped),
        Shown::Under(data.clone())
    );
    assert_eq!(
        against_document(&data, true, &json!([{"fact": "a"}])),
        Shown::Under(Vec::new())
    );
    for (path, list, body) in [
        (&data[..], true, &enveloped),
        (&data[..], true, &json!({"data": []})),
        (&[][..], true, &json!([{"fact": "a"}])),
        (&[][..], false, &json!({"id": 1, "tags": [{"name": "a"}]})),
    ] {
        assert_eq!(
            against_document(path, list, body),
            Shown::AsDocumented,
            "{body}"
        );
    }
    assert_eq!(
        against_document(&data, true, &json!({"message": "none"})),
        Shown::Nowhere
    );
    assert_eq!(
        against_document(&data, true, &json!({"open": [{}], "closed": [{}]})),
        Shown::Several(vec!["closed".to_owned(), "open".to_owned()])
    );
}

#[test]
fn a_web_page_is_html_that_answered_well() {
    let page = b"\xef\xbb\xbf\n <!DOCTYPE html><html></html>";
    assert!(is_web_page(200, None, page));
    assert!(is_web_page(200, None, b"<HTML lang=\"en\">"));
    // A fragment is one when the server names HTML.
    assert!(is_web_page(
        200,
        Some("Text/HTML; charset=utf-8"),
        b"<div>a</div>"
    ));
    assert!(is_web_page(200, Some("application/xhtml+xml"), b"<p/>"));
    for (status, content_type, body) in [
        // An error page says the request failed, not what the address holds.
        (404, Some("text/html"), &b"<html></html>"[..]),
        // JSON some servers name HTML is JSON.
        (200, Some("text/html"), b"{\"data\": []}"),
        (200, Some("application/xml"), b"<items></items>"),
        (200, None, b"<items></items>"),
        (200, Some("text/html"), b""),
        // XML whose element only starts like the tag.
        (200, Some("application/xml"), b"<html-report></html-report>"),
        (200, None, b"<htmlx/>"),
        (200, None, b"<!DOCTYPE html-report><html-report/>"),
    ] {
        assert!(
            !is_web_page(status, content_type, body),
            "{status} {content_type:?}"
        );
    }
}

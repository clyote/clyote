use super::*;
use serde_json::json;

fn said(body: Value, items: usize) -> Option<String> {
    evidence(&BTreeMap::new(), &body, items)
}

#[test]
fn a_next_link_a_token_a_flag_or_a_larger_total_says_there_is_more() {
    for body in [
        json!({"next": "https://api.example.com/items?page=2"}),
        json!({"links": {"next": "/items?page=2"}}),
        json!({"_links": {"next": {"href": "/items?page=2"}}}),
        json!({"meta": {"next_cursor": "abc"}}),
        json!({"next_page": 2}),
        json!({"has_more": true}),
        json!({"total": 194}),
        json!({"pagination": {"total_count": 40}}),
    ] {
        assert!(said(body.clone(), 30).is_some(), "{body}");
    }
    let link = BTreeMap::from([(
        "link".to_owned(),
        "<https://api.example.com/items?page=2>; rel=\"next\"".to_owned(),
    )]);
    assert!(evidence(&link, &Value::Null, 30).is_some());
}

#[test]
fn a_last_page_says_nothing() {
    for body in [
        json!({"next": null, "has_more": false, "total": 30}),
        json!({"links": {"next": ""}, "next_cursor": "", "next_page": 0}),
        // A `next` that is not an address is some other field.
        json!({"next": "Tuesday"}),
        json!({"total": 12.5}),
        json!([{"next": "/x"}]),
    ] {
        assert_eq!(said(body.clone(), 30), None, "{body}");
    }
    assert_eq!(said(json!({"has_more": true}), 0), None);
    let link = BTreeMap::from([(
        "link".to_owned(),
        "<https://api.example.com/items?page=1>; rel=\"prev\"".to_owned(),
    )]);
    assert_eq!(evidence(&link, &Value::Null, 30), None);
}

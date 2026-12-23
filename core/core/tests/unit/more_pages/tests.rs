use super::*;
use serde_json::json;

fn said(body: Value, items: usize) -> Option<String> {
    evidence(
        &BTreeMap::new(),
        &body,
        items,
        Some(&["results".to_owned()]),
    )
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
    assert!(evidence(&link, &Value::Null, 30, Some(&[])).is_some());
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
    assert_eq!(evidence(&link, &Value::Null, 30, Some(&[])), None);
}

#[test]
fn a_response_that_is_the_record_says_nothing_by_its_fields() {
    let order = json!({"id": 1, "total": 5000, "next_page": 2, "has_more": true, "next": "/x"});
    assert_eq!(evidence(&BTreeMap::new(), &order, 1, None), None);
    // The header is the server's word about the list, whatever the body holds.
    let link = BTreeMap::from([(
        "link".to_owned(),
        "<https://api.example.com/items?page=2>; rel=\"next\"".to_owned(),
    )]);
    assert!(evidence(&link, &order, 1, None).is_some());
}

#[test]
fn signs_are_found_wherever_the_envelope_holds_them() {
    // The shape of a list whose paging sits in `info`: 20 of 826 rows.
    let info = json!({
        "info": {"count": 826, "pages": 42, "next": "https://api.example.com/character?page=2"},
        "results": [{"id": 1}],
    });
    assert_eq!(
        said(info, 20).as_deref(),
        Some("`info.count` is 826 and 20 were read")
    );
    for (body, named) in [
        (
            json!({"paging": {"next": {"after": "25", "link": "/x?after=25"}}}),
            "paging.next.link",
        ),
        (
            json!({"response_metadata": {"next_cursor": "abc"}}),
            "response_metadata.next_cursor",
        ),
        (json!({"cursor": {"next": "abc"}}), "cursor.next"),
        (
            json!({"result": {"page_info": {"has_next_page": true}}}),
            "result.page_info.has_next_page",
        ),
        (
            json!({"meta": {"is_last_page": false}}),
            "meta.is_last_page",
        ),
        (
            json!({"links": [{"rel": "next", "href": "/x?page=2"}]}),
            "links.0.href",
        ),
        (json!({"info": {"next": "items?page=2"}}), "info.next"),
        (
            json!({"@odata.nextLink": "https://api.example.com/x?$skip=2"}),
            "@odata.nextLink",
        ),
    ] {
        let evidence = said(body.clone(), 30).unwrap_or_else(|| panic!("{body}"));
        assert!(
            evidence.contains(&format!("`{named}`")),
            "{body}: {evidence}"
        );
    }
    assert_eq!(
        said(json!({"meta": {"total_pages": 3}}), 30).as_deref(),
        Some("`meta.total_pages` is 3")
    );
}

#[test]
fn a_sign_that_says_nothing_and_a_value_of_the_records_are_no_sign() {
    for body in [
        json!({"info": {"count": 30, "pages": 1, "next": null}}),
        json!({"meta": {"total": 30, "has_more": false, "next_cursor": ""}}),
        // Facebook-like cursors name the last page too, without a `next`.
        json!({"paging": {"cursors": {"after": "xyz"}}}),
        json!({"cursor": "abc", "after": "def"}),
        json!({"info": {"page": 3, "pages": 3}}),
        // What the records hold says nothing about the list.
        json!({"results": {"total": 900, "next": "/x"}}),
        // Too deep to be the envelope.
        json!({"a": {"b": {"c": {"d": {"total": 900}}}}}),
    ] {
        assert_eq!(said(body.clone(), 30), None, "{body}");
    }
}

#[test]
fn a_next_address_is_followed_only_from_the_root_of_the_same_origin() {
    let request = "https://api.example.com/v1/items?limit=20";
    let read = |next: &str| next_address(request, next).unwrap();
    assert!(read("https://api.example.com/v1/items?page=2").follows);
    assert!(read("/v1/items?page=2").follows);
    for other in [
        "http://api.example.com/v1/items?page=2",
        "https://elsewhere.example.com/v1/items?page=2",
        "?page=2",
        "items?page=2",
    ] {
        assert!(!read(other).follows, "{other}");
    }
    assert_eq!(
        read("?limit=20&page=2").changed,
        vec![("page".to_owned(), "2".to_owned())]
    );
}

#[test]
fn a_total_of_something_else_is_no_total_of_the_list() {
    for body in [
        json!({"usage": {"total": 5000}, "results": [{}]}),
        json!({"facets": {"brand": {"count": 900}}, "results": [{}]}),
        json!({"stats": {"pages": 40}}),
        // The shallowest total is the list's, not the largest.
        json!({"meta": {"total": 20}, "a": {"pagination": {"total": 900}}}),
    ] {
        assert_eq!(said(body.clone(), 20), None, "{body}");
    }
    for (body, named) in [
        (json!({"info": {"count": 826}}), "info.count"),
        (
            json!({"meta": {"pagination": {"total": 90}}}),
            "meta.pagination.total",
        ),
        (
            json!({"page": {"totalElements": 90, "size": 20, "number": 0}}),
            "page.totalElements",
        ),
        (
            json!({"window": {"total": 90, "offset": 0}}),
            "window.total",
        ),
    ] {
        let evidence = said(body.clone(), 20).unwrap_or_else(|| panic!("{body}"));
        assert!(evidence.contains(&format!("`{named}`")), "{evidence}");
    }
}

#[test]
fn a_short_page_of_a_counted_read_says_there_is_more_only_by_what_it_states() {
    let short = |body: Value, read: usize| {
        short_page_evidence(&BTreeMap::new(), &body, read, Some(&["results".to_owned()]))
    };
    assert_eq!(
        short(json!({"total": 500}), 250).as_deref(),
        Some("`total` is 500 and 250 were read")
    );
    assert!(short(json!({"total": 8, "next": "/items?page=3"}), 8).is_some());
    for body in [
        json!({"total": 8, "next": null, "has_more": false}),
        // A count of pages without the number of this one says nothing.
        json!({"total_pages": 3, "total": 8}),
    ] {
        assert_eq!(short(body.clone(), 8), None, "{body}");
    }
    let warning = MorePages {
        stream: "items".to_owned(),
        evidence: "`total` is 500 and 250 were read".to_owned(),
        ended: Ended::ShortPage,
    }
    .message("unused");
    assert!(
        warning.contains("ended on a page shorter than its `page_size`"),
        "{warning}"
    );
    assert!(
        warning.contains("`total` is 500 and 250 were read"),
        "{warning}"
    );
}

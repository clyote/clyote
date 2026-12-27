//! A cursor path that meets a list: an item named by its position is read, as `records_path`
//! reads it, and a name that no list holds fails the run. Never a silent end after one page.
use super::*;

/// What `cursor_path: [data, boards, "0", items_page, cursor]` lowers to.
const BY_POSITION: &str = r#"{{ response["data"]["boards"]["0"]["items_page"]["cursor"] }}"#;
/// The same without the position: a name asked of a list.
const BY_NAME: &str = r#"{{ response["data"]["boards"]["items_page"]["cursor"] }}"#;

fn board(id: u64, cursor: Value) -> (u16, Value) {
    (
        200,
        json!({"items":[{"id":id}],"data":{"boards":[{"items_page":{"cursor":cursor}}]}}),
    )
}

#[test]
fn a_cursor_path_reads_an_item_of_a_list_by_its_position() {
    let (source, pipeline) = cursor_documents(BY_POSITION, query_token("cursor"));
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        board(1, json!("two")),
        board(2, json!("three")),
        board(3, Value::Null),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 3);
    assert_eq!(http.requests.len(), 3);
    assert!(http.requests[2].url.contains("cursor=three"));
}

#[test]
fn a_cursor_path_that_asks_a_list_for_a_name_fails_and_says_where() {
    let (source, pipeline) = cursor_documents(BY_NAME, query_token("cursor"));
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![board(1, json!("two")), board(2, Value::Null)]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let error = result.err().unwrap();
    assert_eq!(
        error.to_string(),
        "CLY-EXECUTION-CURSOR-PATH-LIST: `data.boards` is a list in the response, so `items_page` reads nothing there and the pages after the first would be lost. In `cursor_path`, put the position of the item after `boards` (\"0\" is the first)."
    );
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn an_empty_list_where_an_object_was_is_the_last_page() {
    // Some services write an empty object as `[]`.
    let (source, pipeline) = cursor_documents("{{ response.meta.next }}", query_token("cursor"));
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}],"meta":[]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 1);
}

//! The list of the tables of a Pipeline: its lines for a person and its document.
use clyote_runtime::suggest::Asked;

use super::{Listed, Part, as_json, as_text, grouped};

const SHOP: Asked<'static> = Asked::Pipeline {
    name: "shop",
    sample: false,
};

fn listed(part: Part, name: &str, stage: Option<&str>, rows: Option<u64>) -> Listed {
    let columns = ["id", "status", "amount", "created_at", "note"];
    Listed {
        part,
        name: name.to_owned(),
        stage: stage.map(str::to_owned),
        rows,
        columns: rows
            .map(|_| columns.map(|name| (name.to_owned(), "string")).to_vec())
            .unwrap_or_default(),
        folder: rows.map(|_| format!("/srv/data/{}/shop/{name}/", part.schema())),
        command: SHOP.run(stage, part == Part::Enriched),
    }
}

fn three() -> Vec<Listed> {
    vec![
        listed(Part::Raw, "raw.orders", None, Some(1_351)),
        listed(
            Part::Transformed,
            "transformed.orders_clean",
            Some("orders-clean"),
            Some(1),
        ),
        listed(
            Part::Enriched,
            "enriched.orders_notes",
            Some("orders-notes"),
            None,
        ),
    ]
}

#[test]
fn the_text_names_each_part_its_tables_and_one_command_that_asks() {
    let text = as_text(&three(), SHOP, false);
    assert_eq!(
        text,
        [
            "raw            from extract                    /srv/data/raw/shop/",
            "  raw.orders                     1,351 rows    id, status, amount, created_at, and 1 more",
            "transformed    from transform                  /srv/data/transformed/shop/",
            "  transformed.orders_clean       1 row         id, status, amount, created_at, and 1 more",
            "enriched       from enrich",
            "  enriched.orders_notes          not run yet:  clyote run pipeline shop.orders-notes --with-enrich",
            "",
            "  Ask: clyote query pipeline shop \"SELECT * FROM transformed.orders_clean LIMIT 10\"",
        ]
    );
}

#[test]
fn with_no_committed_table_nothing_is_offered_to_ask() {
    let text = as_text(&[listed(Part::Raw, "raw.orders", None, None)], SHOP, false);
    assert_eq!(
        text,
        [
            "raw            from extract",
            "  raw.orders                     not run yet:  clyote run pipeline shop",
        ]
    );
}

#[test]
fn the_document_is_told_apart_by_its_key_and_says_no_rows_for_no_commit() {
    let document = as_json(&three(), None);
    assert_eq!(document["tables"][0]["name"], "raw.orders");
    assert_eq!(document["tables"][0]["step"], "extract");
    assert!(document["tables"][0].get("stage").is_none());
    assert_eq!(document["tables"][1]["stage"], "orders-clean");
    assert_eq!(document["tables"][1]["rows"], 1);
    assert_eq!(document["tables"][1]["columns"][0]["type"], "string");
    assert!(document["tables"][2]["rows"].is_null());
    assert!(document.get("columns").is_none());
}

#[test]
fn a_count_has_a_comma_between_each_three_digits() {
    for (count, text) in [
        (0, "0"),
        (999, "999"),
        (1_000, "1,000"),
        (12_345_678, "12,345,678"),
    ] {
        assert_eq!(grouped(count), text);
    }
}

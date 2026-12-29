//! `html_to_markdown` and `chunk_text` as SQL calls them.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use crate::{Limits, PlanError, TransformError, check_sql, plan, run};

const LIMITS: Limits = Limits {
    max_memory_bytes: 256 << 20,
    max_input_rows: 1_000,
    max_input_bytes: 64 << 20,
};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("page", DataType::Utf8, true),
        Field::new("size", DataType::Int64, true),
    ]))
}

fn input(rows: &[(Option<&str>, i64)]) -> BTreeMap<String, Vec<RecordBatch>> {
    let pages: StringArray = rows.iter().map(|row| row.0).collect();
    let sizes: Int64Array = rows.iter().map(|row| Some(row.1)).collect();
    let batch = RecordBatch::try_new(schema(), vec![Arc::new(pages), Arc::new(sizes)])
        .expect("the columns match the schema");
    BTreeMap::from([("pages".to_owned(), vec![batch])])
}

/// The rows of a one-output query, each column as text, `NULL` for none.
fn rows(sql: &str, rows: &[(Option<&str>, i64)]) -> Result<Vec<Vec<String>>, TransformError> {
    let result = run(&input(rows), &[("out", sql)], &LIMITS)?;
    let mut out = Vec::new();
    for batch in &result["out"] {
        for row in 0..batch.num_rows() {
            out.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            "NULL".to_owned()
                        } else if let Some(text) = column.as_any().downcast_ref::<StringArray>() {
                            text.value(row).to_owned()
                        } else {
                            column
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .expect("text or integer")
                                .value(row)
                                .to_string()
                        }
                    })
                    .collect(),
            );
        }
    }
    Ok(out)
}

#[test]
fn a_page_becomes_rows_of_chunks() {
    let sql = "WITH converted AS (SELECT html_to_markdown(page) AS markdown FROM pages), \
               chunks AS (SELECT unnest(chunk_text(markdown, 24, 0)) AS chunk FROM converted) \
               SELECT json_get_int(chunk, 'index') AS chunk_index, \
               json_get_str(chunk, 'text') AS text FROM chunks WHERE chunk IS NOT NULL";
    let page = "<h1>One \"q\"</h1><p>Alpha beta.</p><h2>Two</h2><p>Gamma\\delta.</p>";
    assert_eq!(
        rows(sql, &[(Some(page), 0), (None, 0), (Some(""), 0)]).unwrap(),
        [
            ["0", "# One \"q\"\n\nAlpha beta."],
            ["1", "## Two\n\nGamma\\delta."],
        ]
    );
}

#[test]
fn a_chunk_is_the_json_text_of_its_index_and_text() {
    assert_eq!(
        rows(
            "SELECT unnest(chunk_text(page, size, 0)) AS chunk FROM pages",
            &[(Some("ab cd"), 3)],
        )
        .unwrap(),
        [
            [r#"{"index": 0, "text": "ab"}"#],
            [r#"{"index": 1, "text": "cd"}"#],
        ]
    );
}

#[test]
fn null_gives_null_and_a_constant_call_works() {
    assert_eq!(
        rows(
            "SELECT html_to_markdown(page) AS a, html_to_markdown('<b>x</b>') AS b FROM pages",
            &[(None, 0), (Some("<i>y</i>"), 0)],
        )
        .unwrap(),
        [["NULL", "**x**"], ["*y*", "**x**"]]
    );
}

#[test]
fn a_wrong_number_that_is_written_is_refused_before_any_row() {
    let schemas = BTreeMap::from([("pages".to_owned(), schema())]);
    for numbers in ["0, 0", "100001, 0", "10, 10", "10, -1", "5 - 5, 0"] {
        let sql = format!("SELECT unnest(chunk_text(page, {numbers})) AS chunk FROM pages");
        let error = plan(&schemas, &[("out", &sql)]).unwrap_err();
        assert!(
            matches!(&error, PlanError::Plan { message, .. } if message.contains("chunk_text: ")),
            "{numbers}: {error:?}"
        );
    }
    // Without declared columns only the written SQL is read.
    let sql = "SELECT unnest(chunk_text(body, 200, 200)) AS chunk FROM pages";
    let error = check_sql(&[("out", sql)], &["pages"].into()).unwrap_err();
    assert!(matches!(error, PlanError::Plan { .. }), "{error:?}");
    let sql = "SELECT unnest(chunk_text(page, 1200, 150)) AS chunk FROM pages";
    plan(&schemas, &[("out", sql)]).unwrap();
}

#[test]
fn a_wrong_number_from_a_column_stops_the_query_and_says_why() {
    let error = rows(
        "SELECT unnest(chunk_text(page, size, 0)) AS chunk FROM pages",
        &[(Some("text"), 0)],
    )
    .unwrap_err();
    assert!(
        matches!(&error, TransformError::Sql { message, .. }
            if message == "chunk_text: size must be a whole number from 1 to 100000"),
        "{error:?}"
    );
}

/// The batches of a one-output query over `pages`, with `memory` bytes to work in.
fn batches(sql: &str, memory: u64, pages: &[&str]) -> Result<Vec<RecordBatch>, TransformError> {
    let limits = Limits {
        max_memory_bytes: memory,
        ..LIMITS
    };
    let pages: Vec<(Option<&str>, i64)> = pages.iter().map(|page| (Some(*page), 0)).collect();
    let mut result = run(&input(&pages), &[("out", sql)], &limits)?;
    Ok(result.remove("out").unwrap_or_default())
}

#[test]
fn many_large_pages_are_read_a_few_at_a_time() {
    let page = "<p>one two three four five six.</p>\n".repeat(2_800);
    let pages = vec![page.as_str(); 100];
    let sql = "SELECT html_to_markdown(page) AS markdown FROM pages";
    let read = batches(sql, 32 << 20, &pages).unwrap();
    assert_eq!(read.iter().map(RecordBatch::num_rows).sum::<usize>(), 100);
    // A sixteenth of the memory is 2 MiB of text, about twenty of these pages.
    assert!(
        read.iter().all(|batch| batch.num_rows() <= 21),
        "{:?}",
        read.iter().map(RecordBatch::num_rows).collect::<Vec<_>>()
    );
}

#[test]
fn small_pages_are_read_at_most_64_at_a_time() {
    let pages = vec!["<b>x</b>"; 200];
    let sql = "SELECT html_to_markdown(page) AS markdown FROM pages";
    let read = batches(sql, 256 << 20, &pages).unwrap();
    let rows: Vec<usize> = read.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(rows, [64, 64, 64, 8]);
}

#[test]
fn a_call_that_would_pass_its_memory_is_refused_with_a_sentence() {
    let text = "x".repeat(5 << 20);
    for (sql, sentence) in [
        (
            "SELECT html_to_markdown(page) AS markdown FROM pages",
            "html_to_markdown: the Markdown of one batch of pages passes 4 MiB, a quarter of the \
             transform memory: run it with more memory",
        ),
        (
            "SELECT unnest(chunk_text(page, 1000, 999)) AS chunk FROM pages",
            "chunk_text: the chunks of one text pass 4 MiB: use a smaller overlap or run it with \
             more memory",
        ),
    ] {
        let error = batches(sql, 16 << 20, &[&text]).unwrap_err();
        assert!(
            matches!(&error, TransformError::Sql { message, .. } if message == sentence),
            "{error:?}"
        );
    }
}

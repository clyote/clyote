use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use super::{EngineError, QueryLimits, Relations, execute};
use crate::{Batches, Relation, TableName};

struct One(RecordBatch);

impl Relation for One {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn scan(&self) -> Batches {
        Box::new(std::iter::once(Ok(self.0.clone())))
    }
}

/// Layer two of the no-I/O rule. The statement check rejects `COPY` first; this test calls the
/// engine directly and proves the object-store registry also refuses the write.
#[test]
fn the_object_store_registry_refuses_copy_when_the_statement_check_is_bypassed() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "_clyote_record_json",
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![Some("{}")]))])
        .expect("batch");
    let relation: Arc<dyn Relation> = Arc::new(One(batch));
    let relations: Relations =
        std::collections::BTreeMap::from([(TableName::bare("raw"), relation)]);
    let target =
        std::env::temp_dir().join(format!("transform-engine-copy-{}.csv", std::process::id()));
    let _ = std::fs::remove_file(&target);
    let sql = format!("COPY raw TO '{}'", target.display());
    let limits = QueryLimits {
        max_memory_bytes: 64 << 20,
        max_input_rows: 1_000,
        max_input_bytes: 64 << 20,
    };

    let result = execute(
        &sql,
        &relations,
        limits,
        None,
        &Arc::new(AtomicBool::new(false)),
        &mut |_| true,
    );

    assert!(
        matches!(result, Err(EngineError::Sql(_))),
        "COPY must be refused, got {result:?}"
    );
    assert!(
        !target.exists(),
        "COPY must not create {}",
        target.display()
    );
}

/// Invented sightings: one JSON document for each row.
fn sightings() -> std::collections::BTreeMap<String, Vec<RecordBatch>> {
    let table = |rows: &[(&str, &str)]| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("doc", DataType::Utf8, true),
        ]));
        let column = |values: Vec<&str>| Arc::new(StringArray::from(values)) as _;
        let batch = RecordBatch::try_new(
            schema,
            vec![
                column(rows.iter().map(|row| row.0).collect()),
                column(rows.iter().map(|row| row.1).collect()),
            ],
        )
        .expect("batch");
        vec![batch]
    };
    std::collections::BTreeMap::from([
        (
            "seen".to_owned(),
            table(&[
                ("1", r#"{"name":"vesta"}"#),
                ("2", r#"{"name":"orla"}"#),
                ("3", "{}"),
            ]),
        ),
        ("dens".to_owned(), table(&[("1", r#"{"name":"vesta"}"#)])),
    ])
}

/// The `id` column of the result of `sql`, sorted, or the engine's refusal.
fn ids(sql: &str) -> Result<Vec<String>, crate::TransformError> {
    let limits = crate::Limits {
        max_memory_bytes: 64 << 20,
        max_input_rows: 1_000,
        max_input_bytes: 64 << 20,
    };
    let mut out = crate::run(&sightings(), &[("out", sql)], &limits)?;
    let mut ids = Vec::new();
    for batch in out.remove("out").unwrap_or_default() {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("an id is text");
        ids.extend(column.iter().flatten().map(str::to_owned));
    }
    ids.sort();
    Ok(ids)
}

/// `doc->>'name' = 'vesta'` is `(doc->>'name') = 'vesta'`, in `WHERE` and in `ON`, and so it is
/// beside `||`.
#[test]
fn a_json_operator_takes_the_key_and_nothing_more() {
    for (sql, expected) in [
        (
            "SELECT id FROM seen WHERE doc->>'name' = 'vesta'",
            &["1"][..],
        ),
        ("SELECT id FROM seen WHERE 'orla' = doc->>'name'", &["2"]),
        ("SELECT id FROM seen WHERE doc->>'name' LIKE 'v%'", &["1"]),
        (
            "SELECT id FROM seen WHERE doc->>'name' || '!' = 'vesta!'",
            &["1"],
        ),
        (
            "SELECT id FROM seen WHERE 'a ' || doc->>'name' = 'a orla'",
            &["2"],
        ),
        (
            "SELECT id FROM seen WHERE doc->>'name' IS NOT NULL",
            &["1", "2"],
        ),
        (
            "SELECT id FROM seen WHERE doc->>'name' IN ('vesta', 'orla')",
            &["1", "2"],
        ),
        (
            "SELECT s.id FROM seen s JOIN dens d ON s.doc->>'name' = d.doc->>'name'",
            &["1"],
        ),
        (
            "SELECT s.id FROM seen s LEFT JOIN dens d ON s.id = d.id AND s.doc->>'name' = d.doc->>'name'",
            &["1", "2", "3"],
        ),
    ] {
        assert_eq!(
            ids(sql).map_err(|e| e.to_string()),
            Ok(expected.iter().map(|id| (*id).to_owned()).collect()),
            "{sql}"
        );
    }
}

/// An argument of the wrong type in `WHERE` is found when the plan is optimized, before a row is
/// read, so the engine's words are kept.
#[test]
fn what_planning_refuses_is_said() {
    let refused = ids("SELECT id FROM seen WHERE json_as_text(doc, true) IS NOT NULL")
        .expect_err("a key is text or a number")
        .to_string();
    assert!(
        refused.contains("Unexpected argument type to 'json_as_text'"),
        "{refused}"
    );
}

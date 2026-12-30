//! `plan` and `check_sql`: the SQL checked over relations that have a schema and no row.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use clyote_transform::{PlanError, TableName};

fn orders() -> BTreeMap<String, SchemaRef> {
    BTreeMap::from([(
        "orders".to_string(),
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("customer", DataType::Utf8, true),
            Field::new(
                "updated_at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ])),
    )])
}

fn plan_one(sql: &str) -> Result<SchemaRef, PlanError> {
    clyote_transform::plan(&orders(), &[("out", sql)])
        .map(|mut planned| planned.remove("out").unwrap())
}

#[test]
fn a_valid_query_plans_and_gives_its_output_columns() {
    let schema = plan_one("SELECT order_id, upper(customer) AS name FROM orders").unwrap();
    let columns: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| format!("{}:{}", field.name(), field.data_type()))
        .collect();
    assert_eq!(columns, ["order_id:Int64", "name:Utf8"]);
    assert!(!schema.field(0).is_nullable());
    assert!(schema.field(1).is_nullable());
}

#[test]
fn bad_syntax_is_a_syntax_error_that_names_the_output() {
    let error = plan_one("SELEC order_id FROM orders").unwrap_err();
    assert!(
        matches!(&error, PlanError::Syntax { output, .. } if output == "out"),
        "{error:?}"
    );
}

#[test]
fn a_statement_that_is_not_one_select_is_a_syntax_error() {
    for sql in [
        "SELECT 1; SELECT 2",
        "DROP TABLE orders",
        "COPY orders TO 'x.csv'",
    ] {
        let error = plan_one(sql).unwrap_err();
        assert!(
            matches!(error, PlanError::Syntax { .. }),
            "{sql}: {error:?}"
        );
    }
}

#[test]
fn an_unknown_column_is_a_plan_error_with_the_engine_message() {
    let error = plan_one("SELECT order_idd FROM orders").unwrap_err();
    match error {
        PlanError::Plan { output, message } => {
            assert_eq!(output, "out");
            assert!(message.contains("order_idd"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_unknown_function_and_a_type_error_are_plan_errors() {
    for sql in [
        "SELECT no_such_function(order_id) FROM orders",
        "SELECT order_id + customer FROM orders",
        "SELECT date_trunc('day', order_id, customer) FROM orders",
    ] {
        let error = plan_one(sql).unwrap_err();
        assert!(matches!(error, PlanError::Plan { .. }), "{sql}: {error:?}");
    }
}

#[test]
fn an_unknown_table_is_a_missing_relation() {
    let error = plan_one("SELECT order_id FROM order_lines").unwrap_err();
    assert_eq!(
        error,
        PlanError::MissingRelation {
            output: "out".to_string(),
            relation: "order_lines".to_string()
        }
    );
}

#[test]
fn a_plan_message_is_bounded_and_has_no_control_character() {
    let columns = (0..400)
        .map(|n| format!("missing_column_number_{n}"))
        .collect::<Vec<_>>()
        .join(", ");
    let error = plan_one(&format!("SELECT {columns} FROM orders")).unwrap_err();
    let PlanError::Plan { message, .. } = error else {
        panic!("{error:?}");
    };
    assert!(message.len() <= 512, "{}", message.len());
    assert!(!message.chars().any(char::is_control));
}

#[test]
fn check_sql_finds_syntax_and_unknown_tables_but_not_unknown_columns() {
    let relations = BTreeSet::from(["orders"]);
    assert!(
        clyote_transform::check_sql(&[("out", "SELECT nothing FROM orders")], &relations).is_ok()
    );
    assert!(matches!(
        clyote_transform::check_sql(&[("out", "SELEC 1")], &relations),
        Err(PlanError::Syntax { .. })
    ));
    assert!(matches!(
        clyote_transform::check_sql(&[("out", "SELECT 1 FROM other")], &relations),
        Err(PlanError::MissingRelation { .. })
    ));
}

#[test]
fn a_malformed_request_is_refused() {
    assert!(matches!(
        clyote_transform::plan(&orders(), &[]),
        Err(PlanError::Engine { .. })
    ));
    assert!(matches!(
        clyote_transform::plan(&orders(), &[("a", "SELECT 1"), ("a", "SELECT 2")]),
        Err(PlanError::Engine { .. })
    ));
}

#[test]
fn planning_uses_the_json_functions_a_run_has() {
    let schema = plan_one("SELECT json_get_str(customer, 'a') AS a FROM orders").unwrap();
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
}

#[test]
fn the_tables_a_query_reads_are_named_without_its_common_table_expressions() {
    let tables = |sql: &str| {
        clyote_transform::table_references("out", sql).map(|tables| {
            tables
                .into_iter()
                .map(|table| table.to_string())
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(
        tables(
            "WITH recent AS (SELECT * FROM orders) \
             SELECT * FROM recent r JOIN Customers c ON r.order_id = c.id"
        )
        .unwrap(),
        ["customers", "orders"]
    );
    assert_eq!(tables("SELECT 1").unwrap(), Vec::<String>::new());
    assert_eq!(
        tables("SELECT * FROM Raw.orders JOIN transformed.\"Sales/Items\" USING (id)").unwrap(),
        ["raw.orders", "transformed.\"Sales/Items\""]
    );
    assert!(matches!(
        tables("SELECT * FROM a.b.c"),
        Err(PlanError::MissingRelation { .. })
    ));
    assert!(matches!(
        tables("DELETE FROM orders"),
        Err(PlanError::Syntax { .. })
    ));
}

#[test]
fn the_columns_a_query_reads_are_those_of_its_output_filters_and_joins() {
    let schema = || orders().remove("orders").unwrap();
    let inputs = BTreeMap::from([
        (TableName::bare("orders"), schema()),
        (TableName::within("raw", "orders"), schema()),
    ]);
    let read = |sql: &str| {
        clyote_transform::columns_read(&inputs, sql).map(|tables| {
            tables
                .into_iter()
                .map(|(table, columns)| {
                    let columns: Vec<String> = columns.into_iter().collect();
                    format!("{table}:{}", columns.join(","))
                })
                .collect::<Vec<_>>()
        })
    };
    for (sql, expected) in [
        ("SELECT customer FROM orders", &["orders:customer"][..]),
        ("SELECT count(*) AS n FROM orders", &["orders:"]),
        (
            "SELECT customer FROM orders WHERE order_id > 0",
            &["orders:customer,order_id"],
        ),
        (
            "SELECT * FROM orders",
            &["orders:customer,order_id,updated_at"],
        ),
        (
            "SELECT a.customer FROM orders a JOIN raw.orders b ON a.order_id = b.order_id",
            &["orders:customer,order_id", "raw.orders:order_id"],
        ),
        (
            "SELECT customer FROM orders WHERE order_id IN (SELECT order_id FROM raw.orders)",
            &["orders:customer,order_id", "raw.orders:order_id"],
        ),
    ] {
        assert_eq!(read(sql).unwrap(), expected, "{sql}");
    }
    assert_eq!(read("SELECT missing FROM orders"), None);
    // What is worked out as the query is planned can differ from one planning to the next.
    for sql in [
        "SELECT CASE WHEN now() < TIMESTAMP '2000-01-01T00:00:00' THEN order_id ELSE 0 END \
         FROM orders",
        "SELECT customer FROM orders WHERE CAST(updated_at AS DATE) < current_date",
        "SELECT customer FROM orders WHERE order_id IN \
         (SELECT order_id FROM raw.orders WHERE random() < 0.5)",
    ] {
        assert_eq!(read(sql), None, "{sql}");
    }
}

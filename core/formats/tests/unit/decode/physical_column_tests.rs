use crate::earlier_schema::{Earlier, held_columns};
use arrow_schema::{DataType, Field, Schema};
use clyote_core::execution::ExecutionError;

fn schema(with_ids: bool) -> Schema {
    let id = |field: Field, index: i32| {
        if with_ids {
            field.with_metadata([("PARQUET:field_id".to_string(), index.to_string())].into())
        } else {
            field
        }
    };
    Schema::new(vec![
        id(Field::new("id", DataType::Int64, false), 1),
        id(Field::new("name", DataType::Utf8, true), 2),
    ])
}

/// Whether an object of `object` is read under `view` as it is (`Ok(false)`), by a plan
/// (`Ok(true)`) or not at all.
fn planned(object: &Schema, view: &Schema) -> Result<bool, ExecutionError> {
    Earlier::of_parquet(object, view).map(|earlier| earlier.is_some())
}

#[test]
fn field_ids_do_not_change_the_physical_columns() {
    assert_eq!(planned(&schema(true), &schema(false)), Ok(false));
    assert_eq!(planned(&schema(false), &schema(true)), Ok(false));
}

#[test]
fn an_object_that_lacks_only_optional_columns_the_view_added_is_read_with_them_missing() {
    // An added column in the middle is missing, and the others still match in order.
    let middle = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
    ]);
    assert_eq!(
        held_columns(&["id", "name"], &middle),
        Ok(vec![Some(0), None, Some(1)])
    );
    assert_eq!(planned(&schema(false), &middle), Ok(true));
}

#[test]
fn a_column_the_view_no_longer_has_is_passed_over() {
    let dropped = Schema::new(vec![Field::new("name", DataType::Utf8, true)]);
    assert_eq!(held_columns(&["id", "name"], &dropped), Ok(vec![Some(1)]));
    let earlier = Earlier::of_parquet(&schema(false), &dropped)
        .unwrap()
        .unwrap();
    assert_eq!(earlier.keep, [1]);
    assert!(!earlier.widens());
}

#[test]
fn any_other_difference_between_an_object_and_its_view_is_still_refused() {
    let refused = |view: Vec<Field>| {
        assert_eq!(
            planned(&schema(false), &Schema::new(view.clone())),
            Err(ExecutionError::Unsupported),
            "{view:?}"
        );
    };
    // The view added a required column: the object cannot read it as null.
    refused(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, false),
    ]);
    // A type no widening gives.
    refused(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Int64, true),
    ]);
    // A column that may be null became required.
    refused(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]);
    // The same columns in another order.
    refused(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]);
}

#[test]
fn a_column_that_became_optional_or_wider_is_read() {
    let optional = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]);
    assert_eq!(planned(&schema(false), &optional), Ok(false));
    let wider = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    let earlier = Earlier::of_parquet(&schema(false), &wider)
        .unwrap()
        .unwrap();
    assert!(earlier.widens());
}

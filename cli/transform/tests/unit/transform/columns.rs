use super::*;
use arrow::datatypes::Field;

fn schema(fields: &[(&str, DataType)]) -> Schema {
    Schema::new(
        fields
            .iter()
            .map(|(name, kind)| Field::new(*name, kind.clone(), true))
            .collect::<Vec<_>>(),
    )
}

#[test]
fn a_result_that_differs_from_its_table_is_told_column_by_column() {
    let table = schema(&[
        ("id", DataType::Utf8),
        ("depth_km", DataType::Float64),
        ("alert", DataType::Utf8),
        ("tsunami", DataType::Int64),
    ]);
    let result = schema(&[("id", DataType::Utf8View), ("depth", DataType::Float64)]);
    assert_eq!(
        differences(&result, &table).unwrap(),
        "`depth` is not in the schema; `depth_km` and 2 more are missing"
    );
    let result = schema(&[
        ("id", DataType::Utf8),
        ("depth_km", DataType::Int32),
        ("alert", DataType::Utf8),
        ("tsunami", DataType::Int64),
    ]);
    assert_eq!(
        differences(&result, &table).unwrap(),
        "`depth_km` is INTEGER and the schema declares DOUBLE"
    );
    assert_eq!(differences(&table, &table), None);
}

#[test]
fn a_table_without_a_schema_has_the_columns_of_the_result() {
    let result = schema(&[
        ("id", DataType::Int64),
        ("name", DataType::Utf8View),
        ("score", DataType::Float64),
        (
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
        ("price", DataType::Decimal128(10, 2)),
    ]);
    let derived = schema_of(&result, &BTreeSet::from(["id"])).unwrap();
    assert_eq!(
        derived,
        json!({"type": "object", "required": ["id"], "properties": {
            "id": {"type": "integer"},
            "name": {"type": ["string", "null"]},
            "score": {"type": ["number", "null"]},
            "at": {"type": ["string", "null"], "format": "date-time"},
            "price": {"type": ["number", "null"], "format": "decimal",
                      "x-clyote-precision": 10, "x-clyote-scale": 2}
        }})
    );
    // The writer reads it back as the same columns.
    let written = clyote_formats::declared_table_schema(&derived, false).unwrap();
    assert_eq!(differences(&result, &written), None);
}

#[test]
fn a_column_a_table_cannot_have_is_named_with_the_cast_that_cures_it() {
    let refused =
        |kind: DataType| schema_of(&schema(&[("n", kind)]), &BTreeSet::new()).unwrap_err();
    assert_eq!(
        refused(DataType::Int32),
        "column `n` is INTEGER, which a table column does not take as it is: write CAST(... AS BIGINT)"
    );
    assert_eq!(
        refused(DataType::Null),
        "column `n` is Null, which a table column does not take as it is: write CAST(... AS VARCHAR)"
    );
    let reserved = schema(&[("_clyote_record_json", DataType::Utf8)]);
    assert!(
        schema_of(&reserved, &BTreeSet::new())
            .unwrap_err()
            .contains("instead of `*`")
    );
}

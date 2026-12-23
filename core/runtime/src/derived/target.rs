//! Destination schema policy shared by derived table producers.

use std::collections::BTreeSet;

use arrow::datatypes::{Field, Schema};
use clyote_core::Diagnostic;
use clyote_core::mapping::file_columns::FILE_COLUMNS;
use clyote_core::output_contract::is_reserved_column;
use clyote_formats::iceberg::{CLYOTE_FIELD_ID_BASE, CLYOTE_FIELD_ID_END};

use super::diagnostic;

/// What kind of destination table the outputs are checked against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetKind {
    /// An object destination: names, types and nullability only. The writer assigns no field IDs.
    Object,
    /// An Iceberg table: the same, and every field also carries a unique positive field ID outside
    /// the clyote reserved range.
    Iceberg,
}

/// The metadata key Arrow and Parquet use for an Iceberg field ID.
const FIELD_ID_KEY: &str = "PARQUET:field_id";
impl TargetKind {
    /// Select the schema policy from a validated destination document.
    pub fn for_destination(destination: &[u8]) -> Self {
        if clyote_iceberg::declares_iceberg_table(destination) {
            Self::Iceberg
        } else {
            Self::Object
        }
    }

    /// Build the declared schema with the destination's field ID requirements.
    pub fn declared_schema(
        self,
        schema: &serde_json::Value,
    ) -> Result<arrow::datatypes::SchemaRef, clyote_core::execution::ExecutionError> {
        clyote_formats::declared_table_schema(schema, self == Self::Iceberg)
    }
}

/// A destination table's fields: no reserved control name and, for an Iceberg table, a unique positive
/// Iceberg field ID per field, outside the clyote reserved range. An object destination's fields
/// carry no ID, so they are not asked for one.
pub fn check_target(table: &str, target: &Schema, kind: TargetKind) -> Result<(), Diagnostic> {
    let mut ids = BTreeSet::new();
    for field in target.fields() {
        if reserved_name(field.name()) {
            return Err(reserved_column(table));
        }
        if kind == TargetKind::Object {
            continue;
        }
        let id = field_id(field).filter(|id| {
            !(CLYOTE_FIELD_ID_BASE..=CLYOTE_FIELD_ID_END).contains(id) && ids.insert(*id)
        });
        if id.is_none() {
            return Err(diagnostic(
                "CLY-TRANSFORM-FIELD-ID-INVALID",
                output_path(table),
                "A destination field has no unique positive Iceberg field ID outside the clyote reserved range.",
            ));
        }
    }
    Ok(())
}

fn field_id(field: &Field) -> Option<i64> {
    field
        .metadata()
        .get(FIELD_ID_KEY)?
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
}

pub fn output_path(table: &str) -> String {
    super::Block::TRANSFORM.output_path(table)
}

// File references and the `clyote enrich` row columns belong to the record. The writer adds only its
// own control columns.
pub fn reserved_name(name: &str) -> bool {
    is_reserved_column(name) && !FILE_COLUMNS.contains(&name)
}

pub fn reserved_column(table: &str) -> Diagnostic {
    diagnostic(
        "CLY-TRANSFORM-RESERVED-COLUMN",
        output_path(table),
        "A transform output or destination table uses a reserved _clyote_ control column name, which the writer adds itself.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;

    #[test]
    fn iceberg_checks_unique_user_field_ids() {
        let field = |name, id: i64| {
            Field::new(name, DataType::Int64, false)
                .with_metadata([(FIELD_ID_KEY.to_owned(), id.to_string())].into())
        };
        let duplicate = Schema::new(vec![field("one", 1), field("two", 1)]);
        assert!(check_target("table", &duplicate, TargetKind::Object).is_ok());
        for schema in [
            duplicate,
            Schema::new(vec![field("one", CLYOTE_FIELD_ID_BASE)]),
            Schema::new(vec![field("one", 0)]),
            Schema::new(vec![Field::new("one", DataType::Int64, false)]),
        ] {
            assert_eq!(
                check_target("table", &schema, TargetKind::Iceberg)
                    .unwrap_err()
                    .code,
                "CLY-TRANSFORM-FIELD-ID-INVALID"
            );
        }
        let unique = Schema::new(vec![field("one", 1), field("two", 2)]);
        assert!(check_target("table", &unique, TargetKind::Iceberg).is_ok());
    }

    #[test]
    fn a_clyote_enrich_column_passes_and_another_clyote_name_stays_reserved() {
        assert!(!reserved_name("_clyote_enrich_status"));
        assert!(reserved_name("_clyote_extracted_at"));
        assert!(!reserved_name("status"));
    }
}

//! The names and types of the columns a stage reads and writes, as far as they are known before a
//! run: the schema of a table that declares none, and the check of a declared schema against what
//! the stage writes, both made before a model is called.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use arrow::datatypes::DataType;
use clyote_core::ValidatedConfiguration;
use clyote_core::transform::Tool;
use clyote_enrich::{Diagnostic, EnrichBlock, OperationKind, OutputSpec};
use serde_json::{Map, Value, json};

/// The columns of the input, each with the JSON schema of its values when that is known.
pub(crate) type InputColumns = BTreeMap<String, Option<Value>>;

/// The columns the stage reads, when they are known offline: the declared columns of a `files`
/// source, else what the same document gives the input, from the manifest of the extraction or the
/// schema of the stage that writes it. `None` when only a run can know them.
pub(crate) fn input_columns(
    loaded: &ValidatedConfiguration,
    pipeline: Option<&Path>,
    block: &Value,
) -> Option<InputColumns> {
    if loaded.source_type == clyote_files::SOURCE_TYPE {
        let stream = block.get("stream")?.as_str()?;
        let declared = loaded
            .plan
            .source_adapter_plan()
            .map(clyote_files::declared_schemas)?;
        return Some(
            declared
                .get(stream)?
                .fields()
                .iter()
                .map(|field| (field.name().clone(), Some(json_of(field.data_type()))))
                .collect(),
        );
    }
    let path = pipeline?;
    let input = clyote_core::stage_inputs(path, Tool::Enrich, &loaded.pipeline_id)
        .into_iter()
        .next();
    let format_schema = input.and_then(|input| {
        input
            .format_schema
            .or_else(|| written_by_a_stage(path, input.pipeline.as_deref()?))
    });
    // Reading another stage noted it: the refusals that follow are this stage's.
    clyote_core::transform::note_stage(Tool::Enrich, Some(&loaded.pipeline_id));
    columns_in(&format_schema?)
}

/// The columns of the input where only the SQL of a `transform` stage says them. They type the key
/// columns of a table that declares no schema, and nothing is checked against them: a Pipeline
/// that declares its tables is judged by what it declares.
pub(crate) fn planned_columns(
    loaded: &ValidatedConfiguration,
    pipeline: Option<&Path>,
) -> Option<InputColumns> {
    let path = pipeline?;
    let input = clyote_core::stage_inputs(path, Tool::Enrich, &loaded.pipeline_id)
        .into_iter()
        .next()?;
    let format_schema = clyote_core::planned_table_schema(path, input.pipeline.as_deref()?);
    clyote_core::transform::note_stage(Tool::Enrich, Some(&loaded.pipeline_id));
    columns_in(&format_schema?)
}

/// The columns of a table whose rows are written with `format_schema`.
fn columns_in(format_schema: &Value) -> Option<InputColumns> {
    let properties = format_schema.get("properties")?.as_object()?;
    // A stream the manifest declares no column of says nothing about what it holds.
    if properties.keys().all(|name| name.starts_with('_')) {
        return None;
    }
    let mut columns: InputColumns = properties
        .iter()
        .map(|(name, property)| (name.clone(), Some(property.clone())))
        .collect();
    columns
        .entry(clyote_core::output_contract::PAYLOAD_COLUMN.to_owned())
        .or_insert_with(|| Some(json!({"type": "string"})));
    Some(columns)
}

/// The columns of the output `named`, `<stage>--<table>`, of an enrich stage of the same document
/// that declares no schema for it.
fn written_by_a_stage(path: &Path, named: &str) -> Option<Value> {
    let (stage, table) = named.rsplit_once("--")?;
    let (valid, _) = crate::validate::check_block(Some(path), Some(stage)).ok()?;
    let destination =
        clyote_core::destinations::destination_document(&valid.loaded.destination_bytes)?;
    let schema = destination.get("stream_schemas")?.get(table)?;
    clyote_core::mapping::Mapper::compile_with_metadata(schema, "parquet")
        .ok()
        .map(|mapper| mapper.format_schema().clone())
}

/// The JSON schema of the values of a declared column of a `files` source.
fn json_of(data_type: &DataType) -> Value {
    match data_type {
        DataType::Boolean => json!({"type": "boolean"}),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => json!({"type": "integer"}),
        DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Decimal128(..) => {
            json!({"type": "number"})
        }
        DataType::Date32 => json!({"type": "string", "format": "date"}),
        DataType::Time64(_) => json!({"type": "string", "format": "time"}),
        DataType::Timestamp(..) => json!({"type": "string", "format": "date-time"}),
        _ => json!({"type": "string"}),
    }
}

/// `property` without its null: the type of a key column, which holds none.
pub(crate) fn never_null(property: &Value) -> Value {
    let mut property = property.clone();
    if let Some(object) = property.as_object_mut() {
        object.remove("nullable");
        let only = object
            .get("type")
            .and_then(Value::as_array)
            .and_then(|kinds| {
                kinds
                    .iter()
                    .find(|kind| kind.as_str() != Some("null"))
                    .cloned()
            });
        if let Some(kind) = only {
            object.insert("type".to_owned(), kind);
        }
    }
    property
}

/// The schema of the output table `output` when its stage declares none: the one `describe` prints,
/// with the key columns typed from the input and the order column added when it is one of the
/// input's. The second value names the key columns whose type is not known.
pub(crate) fn described_schema(
    block: &EnrichBlock,
    output: &OutputSpec,
    inputs: Option<&InputColumns>,
) -> Option<(Value, Vec<String>)> {
    let mut schema = clyote_enrich::output_schema(block, &output.table)?;
    let known = |column: &str| inputs.and_then(|inputs| inputs.get(column)?.as_ref());
    let properties = schema.get_mut("properties")?.as_object_mut()?;
    let mut unknown = Vec::new();
    for key in &output.primary_key {
        match known(key) {
            Some(property) => {
                properties.insert(key.clone(), never_null(property));
            }
            None => unknown.push(key.clone()),
        }
    }
    if let Some(order) = &output.order_by
        && !properties.contains_key(order)
        && let Some(property) = known(order)
    {
        properties.insert(order.clone(), property.clone());
    }
    Some((schema, unknown))
}

/// The type of the column `name` with the schema `property`, as a writer types it, and whether it
/// holds nulls. `None` for a schema that is no column type.
fn column_type(name: &str, property: &Value, required: bool) -> Option<(DataType, bool)> {
    let mut schema = Map::new();
    schema.insert("type".to_owned(), json!("object"));
    let mut properties = Map::new();
    properties.insert(name.to_owned(), property.clone());
    schema.insert("properties".to_owned(), Value::Object(properties));
    if required {
        schema.insert("required".to_owned(), json!([name]));
    }
    let columns = clyote_formats::declared_table_schema(&Value::Object(schema), false).ok()?;
    let field = columns.fields().first()?;
    Some((field.data_type().clone(), field.is_nullable()))
}

/// The type as a schema spells it.
fn spelled(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Boolean => "boolean",
        DataType::Int64 => "integer",
        DataType::Float64 | DataType::Decimal128(..) => "number",
        DataType::Date32 => "string (date)",
        DataType::Time64(_) => "string (time)",
        DataType::Timestamp(..) => "string (date-time)",
        _ => "string",
    }
}

fn temporal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date32 | DataType::Time64(_) | DataType::Timestamp(..)
    )
}

/// Whether values of the type `written` can be written to a column of the type `declared`. `text`
/// says that a string may hold a date or a time the declaration knows of and the stage does not:
/// an input column, or a field whose response schema the person wrote.
fn fits(written: &DataType, declared: &DataType, text: bool) -> bool {
    written == declared
        || matches!(
            (written, declared),
            (
                DataType::Int64,
                DataType::Float64 | DataType::Decimal128(..)
            ) | (DataType::Float64, DataType::Decimal128(..))
        )
        || (temporal(written) && *declared == DataType::Utf8)
        || (text && *written == DataType::Utf8 && temporal(declared))
}

/// The declared columns of every output table that could not hold what the stage writes to them.
pub(crate) fn mismatches(
    block: &EnrichBlock,
    pipeline: &Value,
    inputs: Option<&InputColumns>,
) -> Vec<Diagnostic> {
    let mut found = Vec::new();
    for output in &block.outputs {
        let table = output.table.replace('~', "~0").replace('/', "~1");
        let base = format!("/output/stream_schemas/{table}");
        let Some(declared) = pipeline.pointer(&base) else {
            continue;
        };
        let Some(written) = clyote_enrich::output_schema(block, &output.table) else {
            continue;
        };
        let free: BTreeSet<String> = output
            .operations
            .iter()
            .filter(|operation| {
                matches!(
                    operation.kind,
                    OperationKind::Analysis(_) | OperationKind::Structured { .. }
                )
            })
            .flat_map(clyote_enrich::operation_columns)
            .map(|column| column.name)
            .collect();
        let required: BTreeSet<&str> = declared
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let properties = declared.get("properties").and_then(Value::as_object);
        for (name, property) in properties.into_iter().flatten() {
            let generated = !output.primary_key.contains(name)
                && written
                    .pointer("/properties")
                    .is_some_and(|p| p.get(name).is_some());
            let source = if generated {
                written.get("properties").and_then(|p| p.get(name))
            } else {
                inputs.and_then(|inputs| inputs.get(name)?.as_ref())
            };
            // Taken as required, a column holds nulls only when its own type says so.
            let Some((source_type, source_nullable)) =
                source.and_then(|source| column_type(name, source, true))
            else {
                continue;
            };
            let is_required = required.contains(name.as_str());
            let column = name.replace('~', "~0").replace('/', "~1");
            let at = format!("{base}/properties/{column}");
            let declared_type = column_type(name, property, is_required);
            let matches = declared_type.as_ref().is_some_and(|(declared_type, _)| {
                fits(
                    &source_type,
                    declared_type,
                    !generated || free.contains(name),
                )
            });
            if !matches {
                found.push(
                    Diagnostic::new(
                        "ENR-STREAM-SCHEMA-TYPE-MISMATCH",
                        "pipeline",
                        at,
                        "The schema declares a type that the column cannot hold. Declare the type the column is written with.",
                    )
                    .with_detail(format!(
                        "column `{name}`: declared {}, written as {}",
                        declared_type
                            .as_ref()
                            .map_or("an object or a list", |(kind, _)| spelled(kind)),
                        spelled(&source_type)
                    )),
                );
            } else if generated
                && source_nullable
                && declared_type.is_some_and(|(_, nullable)| !nullable)
            {
                found.push(
                    Diagnostic::new(
                        "ENR-STREAM-SCHEMA-REQUIRED-NULLABLE",
                        "pipeline",
                        at,
                        "A required column can be null, when the row fails or a result is missing. Declare its type as a list that also holds \"null\".",
                    )
                    .with_detail(format!(
                        "column `{name}`: declare `type` as a list of {} and \"null\"",
                        spelled(&source_type).split(' ').next().unwrap_or_default()
                    )),
                );
            }
        }
    }
    found
}

#[cfg(test)]
#[path = "../tests/unit/types/tests.rs"]
mod tests;

//! `clyote-transform validate`: check a transform pipeline offline, before anything is deployed.
//!
//! The command takes the same documents as `clyote-transform run` and does what `clyote-transform run` does at its
//! start, then more, and stops before any effect: it opens no store, sends no request and takes no
//! lease. In order:
//!
//! 1. The source, pipeline and destination documents load as `clyote-transform run` loads them
//!    ([`crate::command::load_documents_offline`]), so the same registrations and the same
//!    diagnostics apply, Iceberg table rules and `events` declarations included.
//! 2. The pipeline passes [`crate::command::check_pipeline`]: it has a `transform` block, its
//!    destination is one the tool runs, and its SQL files, table schemas and `order_by` columns read.
//! 3. Every output's SQL is checked by the `clyote-transform` library over what the pipeline declares of the
//!    input (see [`input_schemas`]): the `columns` of a `files` stream, or a complete schema in the
//!    destination. With a complete declaration, the SQL is *planned* over empty
//!    tables of that schema: an unknown column, an unknown function or a type error fails here, with
//!    the engine's message. Each `primary_key` column and the `order_by` column must then be a column
//!    of the planned result, and `order_by` must be an integer or a timestamp. Without one, the SQL
//!    is checked for syntax and for the relations it reads only, and a warning says so.
//!
//! A failure is a list of diagnostics, as for `clyote validate`: registered codes, with a `detail`
//! line that names the output and carries the engine's bounded message. The detail never holds a
//! value, because no row is read.

use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use clyote_core::{Diagnostic, ValidatedConfiguration, ValidationFailure};
use clyote_runtime::result::{Console, Process};
use clyote_transform::PlanError;
use serde_json::{Map, Value, json};

use crate::command::{check_pipeline, load_documents_offline, refuse_unsupported, stage_required};
use crate::transform::TargetKind;
use crate::transform::columns;
use crate::transform::run::{
    OutputSpec, destination_value, plan_of, plan_with_findings, stream_names,
};

/// The diagnostic of an output SQL that does not parse as one `SELECT`.
pub const SQL_SYNTAX: &str = "CLY-TRANSFORM-SQL-SYNTAX";
/// The diagnostic of an output SQL that parses but does not plan over the input columns.
pub const SQL_PLAN: &str = "CLY-TRANSFORM-SQL-PLAN";
/// The diagnostic of a primary key column that the output's SQL result does not have.
pub const PRIMARY_KEY_NOT_IN_OUTPUT: &str = "CLY-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT";
/// The diagnostic of an `order_by` column that the output's SQL result does not have.
pub const ORDER_NOT_IN_OUTPUT: &str = "CLY-TRANSFORM-ORDER-NOT-IN-OUTPUT";
/// The diagnostic of an `order_by` column whose SQL type is not an integer or a timestamp.
pub const ORDER_TYPE_INVALID: &str = "CLY-TRANSFORM-ORDER-TYPE-INVALID";
/// The diagnostic of an output column whose declared type no table column holds.
pub const COLUMN_TYPE_UNSUPPORTED: &str = "CLY-TRANSFORM-COLUMN-TYPE-UNSUPPORTED";
/// The warning that the input columns are not declared, so the SQL was checked for syntax only.
pub const INPUT_UNDECLARED: &str = "CLY-TRANSFORM-INPUT-SCHEMA-UNDECLARED";

/// The diagnostic code of a relation the SQL reads that is not an input stream, as `clyote-transform run`
/// reports it.
const INPUT_INVALID: &str = "CLY-TRANSFORM-INPUT-INVALID";
/// The diagnostic code of an output that does not give its table's columns, as a run reports it.
const SCHEMA_MISMATCH: &str = "CLY-TRANSFORM-SCHEMA-MISMATCH";
/// The diagnostic code of an output table without columns, as a run reports it.
const TARGET_MISSING: &str = "CLY-TRANSFORM-TARGET-MISSING";
/// The diagnostic code of a planner failure that is not the SQL, as `clyote-transform run` reports it.
const ENGINE_FAILED: &str = "CLY-TRANSFORM-ENGINE-FAILED";
/// The longest `detail` text, in bytes.
const MAX_DETAIL_BYTES: usize = 512;
/// The most output columns a `detail` text lists.
const MAX_LISTED_COLUMNS: usize = 24;

/// The flags of `clyote-transform validate`: the document flags of `clyote-transform run`, and `--json`.
#[derive(clap::Args, Clone, Default)]
pub struct ValidateArgs {
    /// Pipeline document that holds the `transform` block. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to check: its key under `transform`. Needed only when the
    /// Pipeline holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Print the report, or the diagnostics, as JSON.
    #[arg(long)]
    pub json: bool,
}

/// One diagnostic and, for a failure of an output's SQL or columns, a bounded line that names the
/// output and carries the engine's message.
#[derive(Clone, Debug)]
pub struct Finding {
    pub diagnostic: Diagnostic,
    pub detail: Option<String>,
}

impl Finding {
    pub(crate) fn new(
        code: &'static str,
        path: String,
        message: &'static str,
        detail: String,
    ) -> Self {
        Self {
            diagnostic: Diagnostic {
                code,
                document: "pipeline",
                path: clyote_core::transform::retarget(&path),
                message,
                http_error: None,
            },
            detail: Some(bounded(&detail)),
        }
    }

    pub(crate) fn of(failure: ValidationFailure) -> Vec<Self> {
        failure
            .0
            .into_iter()
            .map(|diagnostic| Self {
                diagnostic: Diagnostic {
                    path: clyote_core::transform::retarget(&diagnostic.path),
                    ..diagnostic
                },
                detail: None,
            })
            .collect()
    }

    /// The JSON object of the finding: the diagnostic's fields, and `detail` when there is one.
    pub fn to_value(&self) -> Value {
        let mut value = serde_json::to_value(&self.diagnostic).expect("diagnostics serialize");
        if let (Some(detail), Some(object)) = (&self.detail, value.as_object_mut()) {
            object.insert("detail".to_owned(), json!(detail));
        }
        value
    }
}

/// Why the documents are not valid: at least one finding.
#[derive(Debug)]
pub struct Failure(pub Vec<Finding>);

impl Failure {
    /// The failure as a text error on standard error: the lines of [`std::fmt::Display`], the
    /// registry action of each code under its first line, and the line that names `explain`.
    pub fn stderr_text(&self) -> String {
        clyote_core::diagnostic_stderr_text(self.0.iter().map(|finding| {
            let mut block = format!("{}\n", finding.diagnostic.line());
            if let Some(detail) = &finding.detail {
                block.push_str("  ");
                block.push_str(detail);
                block.push('\n');
            }
            (finding.diagnostic.code, block)
        }))
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for finding in &self.0 {
            let diagnostic = &finding.diagnostic;
            writeln!(f, "{}", diagnostic.line())?;
            if let Some(detail) = &finding.detail {
                writeln!(f, "  {detail}")?;
            }
        }
        Ok(())
    }
}

/// What was checked for one output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputReport {
    pub table: String,
    /// `true` when the SQL was planned over the declared input columns, `false` when only its
    /// syntax and the relations it reads were checked.
    pub planned: bool,
    /// The columns of the planned result, in order. Empty when the SQL was not planned.
    pub columns: Vec<String>,
}

/// A configuration that passed every check.
pub struct Valid {
    pub loaded: ValidatedConfiguration,
    pub outputs: Vec<OutputReport>,
    pub warnings: Vec<Finding>,
}

/// The input of the SQL, as far as the pipeline declares it.
enum Inputs {
    /// Every input stream's columns, as Arrow fields.
    Declared(BTreeMap<String, SchemaRef>),
    /// The names of the input streams, and why their columns are not known offline.
    NamesOnly {
        names: BTreeSet<String>,
        reason: String,
    },
}

/// Runs every check and returns the first stage's failure, or every failure of the outputs.
pub fn check(args: &ValidateArgs) -> Result<Valid, Failure> {
    let loaded = load_documents_offline(args.pipeline.as_deref(), args.stage.as_deref())
        .map_err(|failure| Failure(Finding::of(failure)))?;
    // First, and on its own: what stops a table without a `schema` is told with its detail.
    if let Err(findings) = plan_with_findings(&loaded) {
        refuse_unsupported(&loaded).map_err(|failure| Failure(Finding::of(failure)))?;
        return Err(Failure(findings));
    }
    check_pipeline(&loaded).map_err(|failure| Failure(Finding::of(failure)))?;
    let Some(plan) = plan_of(&loaded).map_err(|failure| Failure(Finding::of(failure)))? else {
        // `check_pipeline` has refused a pipeline without a block already.
        return Err(Failure(Finding::of(stage_required())));
    };
    let outputs: BTreeSet<&str> = plan.outputs.iter().map(|o| o.table.as_str()).collect();
    let written = args
        .pipeline
        .as_deref()
        .map(|path| {
            clyote_core::stage_inputs(
                path,
                clyote_core::transform::Tool::Transform,
                &loaded.pipeline_id,
            )
        })
        .unwrap_or_default();
    let inputs = input_schemas(&loaded, &outputs, &written);
    let mut failures = Vec::new();
    let mut warnings = Vec::new();
    let mut reports = Vec::new();
    for spec in &plan.outputs {
        failures.extend(column_type_findings(spec));
        match check_output(spec, plan.kind, &inputs) {
            Ok((report, warning)) => {
                reports.push(report);
                warnings.extend(warning);
            }
            Err(found) => failures.extend(found),
        }
    }
    if failures.is_empty() {
        Ok(Valid {
            loaded,
            outputs: reports,
            warnings,
        })
    } else {
        Err(Failure(failures))
    }
}

/// Whether the input of the Pipeline is another pipeline's committed output, read through a
/// view. `validate` and `describe` ask it here, so one place names the source type.
pub(crate) fn reads_another_pipeline(loaded: &ValidatedConfiguration) -> bool {
    loaded.source_type == clyote_view::SOURCE_TYPE
}

/// The columns of every input of `names` as the Pipeline that holds the stage gives them, or `None`
/// when one of them is only known to a run.
fn written_schemas(
    written: &[clyote_core::StageInput],
    names: &BTreeSet<String>,
) -> Option<BTreeMap<String, SchemaRef>> {
    names
        .iter()
        .map(|name| {
            let input = written.iter().find(|input| &input.relation == name)?;
            let schema = committed_columns(input.format_schema.as_ref()?)?;
            Some((name.clone(), schema))
        })
        .collect()
}

/// The Arrow columns of a committed relation written with `format_schema`, the record column
/// included, as a run registers it.
fn committed_columns(format_schema: &Value) -> Option<SchemaRef> {
    let columns = clyote_formats::declared_table_schema(format_schema, false).ok()?;
    let mut fields: Vec<_> = columns.fields().iter().cloned().collect();
    let record = clyote_core::output_contract::PAYLOAD_COLUMN;
    if columns.field_with_name(record).is_err() {
        fields.push(Arc::new(Field::new(record, DataType::Utf8, false)));
    }
    Some(Arc::new(Schema::new(fields)))
}

/// The input columns the pipeline declares, or why it declares none.
///
/// A `clyote-view` source reads the committed schema of a pipeline, control columns included. When
/// the stage is written in that pipeline's own document, the schema is the one its streams or
/// outputs are written with there (`written`); otherwise only a run learns it. A `files` stream reads the Parquet objects' own columns, unless
/// its source document declares `columns`: then the relation is exactly those columns, and they take
/// precedence over anything the destination says. Otherwise the only typed declaration offline is the
/// destination's JSON schema for the input stream (`stream_schemas.<stream>`, or `schema`), which the
/// docs show as a sample of the columns. It is trusted as the whole input only when it says so: an
/// object with `properties` and `additionalProperties: false`, whose columns all have a scalar type.
///
/// The SQL is planned only when every input stream has columns: a stream without any makes the check
/// syntax-only for all outputs, as the plan needs the columns of each relation the SQL may read.
fn input_schemas(
    loaded: &ValidatedConfiguration,
    outputs: &BTreeSet<&str>,
    written: &[clyote_core::StageInput],
) -> Inputs {
    let names: BTreeSet<String> = stream_names(loaded)
        .map(|names| names.into_values().collect())
        .unwrap_or_default();
    let names_only = |reason: String| Inputs::NamesOnly {
        names: names.clone(),
        reason,
    };
    if reads_another_pipeline(loaded) {
        return match written_schemas(written, &names) {
            Some(schemas) => Inputs::Declared(schemas),
            None => names_only(
                "the columns of a clyote-view input are the origin pipeline's committed schema, \
                 which only a run can read"
                    .to_owned(),
            ),
        };
    }
    let destination = destination_value(loaded);
    let declared_by_source = loaded
        .plan
        .source_adapter_plan()
        .filter(|_| loaded.source_type == clyote_files::SOURCE_TYPE)
        .map(clyote_files::declared_schemas)
        .unwrap_or_default();
    let mut schemas = BTreeMap::new();
    for name in &names {
        if let Some(schema) = declared_by_source.get(name) {
            schemas.insert(name.clone(), schema.clone());
            continue;
        }
        // `stream_schemas.<name>` of a stream that is also an output table is that table's schema.
        let own = (!outputs.contains(name.as_str()))
            .then(|| destination.get("stream_schemas")?.get(name))
            .flatten();
        let declared = own
            .or_else(|| destination.get("schema"))
            .filter(|schema| schema.is_object());
        match declared.map(declared_columns) {
            Some(Ok(schema)) => {
                schemas.insert(name.clone(), schema);
            }
            Some(Err(reason)) => {
                return names_only(format!("input stream `{name}`: {reason}"));
            }
            None => {
                return names_only(format!(
                    "input stream `{name}` declares no columns; add `columns` to its stream in the \
                     files source document, or its columns with additionalProperties: false to \
                     `schema` or to `stream_schemas.{name}` of the destination"
                ));
            }
        }
    }
    Inputs::Declared(schemas)
}

/// The Arrow columns of a JSON schema that declares them completely.
fn declared_columns(schema: &Value) -> Result<SchemaRef, String> {
    let properties = schema
        .get("properties")
        .and_then(Value::as_object)
        .filter(|properties| !properties.is_empty());
    let (Some(properties), Some(false)) = (
        properties,
        schema.get("additionalProperties").and_then(Value::as_bool),
    ) else {
        return Err(
            "its schema is not a complete declaration of the columns: set `properties` and \
             `additionalProperties: false` to plan the SQL against it"
                .to_owned(),
        );
    };
    const UNTYPED: &str = "its schema declares a column that cannot be typed offline (an object, an \
                           array, or a type the writer does not take)";
    let arrow =
        clyote_formats::declared_table_schema(schema, false).map_err(|_| UNTYPED.to_owned())?;
    if arrow.fields().len() != properties.len() {
        return Err(UNTYPED.to_owned());
    }
    Ok(arrow)
}

/// Checks one output's SQL and columns: its report and, when it was not planned, the warning that
/// says why; or every finding.
fn check_output(
    spec: &OutputSpec,
    kind: TargetKind,
    inputs: &Inputs,
) -> Result<(OutputReport, Option<Finding>), Vec<Finding>> {
    let sql = [(spec.table.as_str(), spec.sql.as_str())];
    match inputs {
        Inputs::Declared(schemas) => {
            let mut planned =
                clyote_transform::plan(schemas, &sql).map_err(|e| vec![sql_finding(e)])?;
            let schema = planned.remove(&spec.table).expect("the output was planned");
            let mut findings = column_findings(spec, &schema);
            // A key or order column that is missing or of another type is the cause: the
            // comparison with the schema would say it again.
            if findings.is_empty() {
                findings.extend(mismatch_finding(spec, kind, &schema));
            }
            if !findings.is_empty() {
                return Err(findings);
            }
            let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
            Ok((
                OutputReport {
                    table: spec.table.clone(),
                    planned: true,
                    columns,
                },
                None,
            ))
        }
        Inputs::NamesOnly { names, reason } => {
            let relations: BTreeSet<&str> = names.iter().map(String::as_str).collect();
            clyote_transform::check_sql(&sql, &relations).map_err(|e| vec![sql_finding(e)])?;
            let warning = Finding::new(
                INPUT_UNDECLARED,
                format!("/transform/outputs/{}/sql", spec.table),
                "The input columns are not declared offline, so the SQL was checked for syntax and input names only: an unknown column or a type error is found at run time.",
                format!("output `{}`: {reason}", spec.table),
            );
            Ok((
                OutputReport {
                    table: spec.table.clone(),
                    planned: false,
                    columns: Vec::new(),
                },
                Some(warning),
            ))
        }
    }
}

/// The finding of an output whose SQL does not give the columns its schema declares, which a run
/// would refuse after it read the input. `None` when the schema gives no columns at all, which
/// [`column_type_findings`] tells.
fn mismatch_finding(spec: &OutputSpec, kind: TargetKind, result: &Schema) -> Option<Finding> {
    let table = kind.declared_schema(&spec.schema).ok()?;
    let differences = columns::differences(result, &table)?;
    Some(Finding::new(
        SCHEMA_MISMATCH,
        format!("/transform/outputs/{}", spec.table),
        "The SQL does not give the columns the schema declares. Change one of them, or remove schema: the columns then come from the SQL.",
        format!("output `{}`: {differences}", spec.table),
    ))
}

/// The table of an output that names no `schema`: the columns its SQL gives over the columns of
/// its inputs. `written` is what the Pipeline says those are.
pub(crate) fn derived_schema(
    loaded: &ValidatedConfiguration,
    table: &str,
    sql: &str,
    primary_key: &[String],
    order_by: Option<&str>,
) -> Result<Value, Box<Finding>> {
    let at = format!("/transform/outputs/{table}");
    let outputs = BTreeSet::from([table]);
    let schemas = match input_schemas(loaded, &outputs, &loaded.stage_inputs) {
        Inputs::Declared(schemas) => schemas,
        Inputs::NamesOnly { reason, .. } => {
            return Err(Box::new(Finding::new(
                TARGET_MISSING,
                at,
                "An output table has no schema, and the columns of its input are only known to a run, so none can be taken from the SQL.",
                format!("output `{table}`: give it a schema ({reason})"),
            )));
        }
    };
    let mut planned = clyote_transform::plan(&schemas, &[(table, sql)])
        .map_err(|error| Box::new(sql_finding(error)))?;
    let result = planned.remove(table).expect("the output was planned");
    let keys: BTreeSet<&str> = primary_key
        .iter()
        .map(String::as_str)
        .chain(order_by)
        .collect();
    if let Some(missing) = keys.iter().find(|key| result.field_with_name(key).is_err()) {
        let (code, key) = if primary_key.iter().any(|column| column == missing) {
            (PRIMARY_KEY_NOT_IN_OUTPUT, "primary_key")
        } else {
            (ORDER_NOT_IN_OUTPUT, "order_by")
        };
        return Err(Box::new(Finding::new(
            code,
            format!("{at}/{key}"),
            "A column the output is deduplicated by is not a column of the SQL result.",
            format!("output `{table}`: {key} column `{missing}` is not in the SQL result"),
        )));
    }
    columns::schema_of(&result, &keys).map_err(|detail| {
        Box::new(Finding::new(
            COLUMN_TYPE_UNSUPPORTED,
            format!("{at}/sql"),
            "The SQL gives a column that a table cannot have as it is.",
            format!("output `{table}`: {detail}"),
        ))
    })
}

/// The schema of the table `table` of the stage `stage` of the Pipeline at `pipeline`: the declared
/// one, or the one its SQL gives over its inputs. `None` when only a run can know it. An `enrich`
/// stage that reads the table takes the types of its key from here.
#[must_use]
pub fn planned_schema(pipeline: &Path, stage: &str, table: &str) -> Option<Value> {
    let loaded = load_documents_offline(Some(pipeline), Some(stage)).ok()?;
    let plan = plan_of(&loaded).ok()??;
    plan.outputs
        .into_iter()
        .find(|output| output.table == table)
        .map(|output| output.schema)
}

/// The columns of an output's declared schema that give no table column, with the type each
/// declares: what `run` refuses before it reads a row. Empty when the schema gives the table's
/// columns, and one finding without a column when it does not for another reason.
pub(crate) fn column_type_findings(spec: &OutputSpec) -> Vec<Finding> {
    if committed_columns(&spec.schema).is_some() {
        return Vec::new();
    }
    let at = format!("/transform/outputs/{}/schema", spec.table);
    let finding = |path: String, detail: String| {
        Finding::new(
            COLUMN_TYPE_UNSUPPORTED,
            path,
            "The schema of an output declares a type that a table column cannot hold.",
            detail,
        )
    };
    let mut found: Vec<Finding> = spec
        .schema
        .get("properties")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(name, property)| {
            let declared = match clyote_core::mapping::declared_scalar(&spec.schema, property) {
                Some((kind, _))
                    if matches!(kind.as_str(), "boolean" | "integer" | "number" | "string") =>
                {
                    return None;
                }
                Some((kind, _)) => kind,
                None => "no single type".to_owned(),
            };
            let pointer = name.replace('~', "~0").replace('/', "~1");
            Some(finding(
                format!("{at}/properties/{pointer}"),
                format!(
                    "output `{}`: column `{name}` is declared as {declared}; declare `type: string` to keep its values as JSON text",
                    spec.table
                ),
            ))
        })
        .collect();
    if found.is_empty() {
        found.push(finding(
            at,
            format!(
                "output `{}`: the schema does not give table columns: declare an object whose `properties` are boolean, integer, number or string",
                spec.table
            ),
        ));
    }
    found
}

/// The finding of a failure to parse or plan an output's SQL.
fn sql_finding(error: PlanError) -> Finding {
    let sql_path = |output: &str| format!("/transform/outputs/{output}/sql");
    match error {
        PlanError::Syntax { output, message } => Finding::new(
            SQL_SYNTAX,
            sql_path(&output),
            "The SQL of an output does not parse as one SELECT statement.",
            format!("output `{output}`: {message}"),
        ),
        PlanError::Plan { output, message } => Finding::new(
            SQL_PLAN,
            sql_path(&output),
            "The SQL of an output parses but does not plan over the input columns: an unknown column or function, or a type error.",
            format!("output `{output}`: {message}"),
        ),
        PlanError::MissingRelation { output, relation } => Finding::new(
            INPUT_INVALID,
            sql_path(&output),
            "The SQL reads a relation that is not an input stream.",
            format!(
                "output `{output}`: the SQL reads relation `{relation}`, which is not an input stream"
            ),
        ),
        PlanError::Engine { output, message } => Finding::new(
            ENGINE_FAILED,
            format!("/transform/outputs/{output}"),
            "The SQL engine failed for a reason that is not the SQL or the input.",
            format!("output `{output}`: {message}"),
        ),
    }
}

/// The findings of an output's `primary_key` and `order_by` against the columns its SQL plans to.
fn column_findings(spec: &OutputSpec, schema: &Schema) -> Vec<Finding> {
    let at = format!("/transform/outputs/{}", spec.table);
    let listed = || {
        let names: Vec<&str> = schema
            .fields()
            .iter()
            .take(MAX_LISTED_COLUMNS)
            .map(|field| field.name().as_str())
            .collect();
        let more = schema.fields().len().saturating_sub(MAX_LISTED_COLUMNS);
        let more = if more > 0 {
            format!(", and {more} more")
        } else {
            String::new()
        };
        format!("columns: {}{more}", names.join(", "))
    };
    let mut findings = Vec::new();
    for column in &spec.primary_key {
        if schema.field_with_name(column).is_err() {
            findings.push(Finding::new(
                PRIMARY_KEY_NOT_IN_OUTPUT,
                format!("{at}/primary_key"),
                "A primary key column is not a column of the output's SQL result.",
                format!(
                    "output `{}`: primary_key column `{column}` is not in the SQL result ({})",
                    spec.table,
                    listed()
                ),
            ));
        }
    }
    if let Some(column) = &spec.order_by {
        match schema.field_with_name(column) {
            Err(_) => findings.push(Finding::new(
                ORDER_NOT_IN_OUTPUT,
                format!("{at}/order_by"),
                "order_by names a column that the output's SQL result does not have.",
                format!(
                    "output `{}`: order_by column `{column}` is not in the SQL result ({})",
                    spec.table,
                    listed()
                ),
            )),
            Ok(field) if !order_type_allowed(field.data_type()) => findings.push(Finding::new(
                ORDER_TYPE_INVALID,
                format!("{at}/order_by"),
                "order_by names an output column whose SQL type is neither an integer nor a timestamp.",
                format!(
                    "output `{}`: order_by column `{column}` has the SQL type {}",
                    spec.table,
                    field.data_type()
                ),
            )),
            Ok(_) => {}
        }
    }
    findings
}

/// The SQL types an `order_by` column may have: an integer, or a timestamp.
fn order_type_allowed(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Timestamp(_, _)
    )
}

/// `text` with control characters as spaces, cut to [`MAX_DETAIL_BYTES`] at a character boundary.
fn bounded(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        let c = if c.is_control() { ' ' } else { c };
        if out.len() + c.len_utf8() > MAX_DETAIL_BYTES {
            break;
        }
        out.push(c);
    }
    out
}

/// The `--json` report: what `clyote validate` prints for the documents, then what the transform
/// checks found.
fn report_value(valid: &Valid) -> Value {
    let mut value = serde_json::to_value(&valid.loaded.report).expect("report serializes");
    let object = value.as_object_mut().expect("the report is an object");
    object.insert(
        "transform".to_owned(),
        json!({"outputs": valid.outputs.iter().map(|output| {
            let mut entry = Map::new();
            entry.insert("table".to_owned(), json!(output.table));
            entry.insert(
                "sql_check".to_owned(),
                json!(if output.planned { "plan" } else { "syntax" }),
            );
            if output.planned {
                entry.insert("columns".to_owned(), json!(output.columns));
            }
            Value::Object(entry)
        }).collect::<Vec<_>>()}),
    );
    if !valid.warnings.is_empty() {
        object.insert(
            "warnings".to_owned(),
            Value::Array(valid.warnings.iter().map(Finding::to_value).collect()),
        );
    }
    value
}

/// Runs the command on `console` and returns its exit code: `0` when valid, `2` when not.
pub fn execute(args: &ValidateArgs, console: &mut dyn Console) -> u8 {
    match check(args) {
        Ok(valid) if args.json => {
            console.out(
                &serde_json::to_string_pretty(&report_value(&valid)).expect("report serializes"),
            );
            EXIT_SUCCESS
        }
        Ok(valid) => {
            let report = &valid.loaded.report;
            console.out(&format!(
                "Pipeline is valid ({} selected stream(s)).",
                report.selected_streams
            ));
            console.out(&format!("Source type: {}", report.source_type));
            console.out(&format!("Pipeline SHA-256: {}", report.pipeline_sha256));
            for output in &valid.outputs {
                if output.planned {
                    console.out(&format!(
                        "Output {}: SQL planned over the declared input, {} column(s).",
                        output.table,
                        output.columns.len()
                    ));
                } else {
                    console.out(&format!(
                        "Output {}: SQL checked for syntax and input names only.",
                        output.table
                    ));
                }
            }
            for warning in &valid.warnings {
                let diagnostic = &warning.diagnostic;
                console.out(&format!(
                    "Warning: {} ({} {}): {}",
                    diagnostic.code, diagnostic.document, diagnostic.path, diagnostic.message
                ));
                if let Some(detail) = &warning.detail {
                    console.out(&format!("  {detail}"));
                }
            }
            EXIT_SUCCESS
        }
        Err(failure) => {
            if args.json {
                let findings: Vec<Value> = failure.0.iter().map(Finding::to_value).collect();
                console.err(&serde_json::to_string(&findings).expect("diagnostics serialize"));
            } else {
                console.err_raw(&failure.stderr_text());
            }
            EXIT_NOT_STARTED
        }
    }
}

/// The process entry of `clyote-transform validate`.
pub fn validate(args: &ValidateArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

#[cfg(test)]
#[path = "../tests/unit/validate.rs"]
mod tests;

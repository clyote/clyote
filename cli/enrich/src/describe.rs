//! `clyote enrich describe`: print what an `enrich` stage reads, calls and writes, offline.
//!
//! The command loads the Pipeline as `clyote enrich validate` does (the same documents, the same
//! diagnostics), skips the check of the output table schemas, and prints, per stage: the stage id,
//! the input stream, what each operation reads (`input.<column>`, `audio`, or another operation of
//! the same output), the model, the three token limits (with `--with-usage`, what each has spent), and per output table its primary key,
//! its complete schema (the one to copy into `output.stream_schemas.<table>`) and the id of its
//! output pipeline. It writes nothing, opens no store and exits `0`; a Pipeline that does not
//! load exits `2` with the diagnostics of `clyote enrich validate`.
//!

use std::path::PathBuf;
use std::process::ExitCode;

use chrono::Utc;
use clyote_enrich::{EnrichBlock, Operation, OperationKind, Provider, Source};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::result::{Console, Process};
use clyote_runtime::table;
use serde_json::{Value, json};

use crate::cost::OperationCost;
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{Valid, check_block};
use crate::{ledger, limits};

/// The version of the `--json` shape.
const SCHEMA_VERSION: u64 = 1;
/// The joiner of a stage id and an output table name in an output pipeline id.
const OUTPUT_ID_JOINER: &str = "--";

/// The flags of `clyote enrich describe`.
#[derive(clap::Args, Clone, Default)]
pub struct DescribeArgs {
    /// Pipeline document that holds the `enrich` stage. It names its source and destination
    /// documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage to describe: its key under `enrich`. Without it, every `clyote enrich` stage of the Pipeline
    /// is described.
    #[arg(long, value_name = "ID")]
    pub stage: Option<String>,
    /// Describe only this output table.
    #[arg(long, value_name = "TABLE")]
    pub table: Option<String>,
    /// Add what each total has spent in its period: the stage's, read from the destination's store,
    /// and the installation's, read from the ledger. Without it the command stays offline.
    #[arg(long)]
    pub with_usage: bool,
    /// Print the description as JSON.
    #[arg(long)]
    pub json: bool,
}

/// One stage of a Pipeline: its id, and the pipeline that holds the stage's block.
struct Stage<'a> {
    id: String,
    valid: &'a Valid,
}

/// The Pipeline read once for each stage to describe: the stage `--stage` names, else every stage
/// of the map of stages.
fn read_stages(args: &DescribeArgs) -> Result<Vec<Valid>, crate::validate::Failure> {
    let ids = clyote_runtime::load::stage_ids(
        args.pipeline.as_deref(),
        clyote_core::transform::Tool::Enrich,
    );
    let wanted: Vec<Option<&str>> = match &args.stage {
        Some(stage) => vec![Some(stage.as_str())],
        None if ids.len() > 1 => ids.iter().map(|id| Some(id.as_str())).collect(),
        None => vec![None],
    };
    if let Some(named) = &args.stage
        && !ids.contains(named)
    {
        return Err(crate::validate::Failure(vec![
            clyote_enrich::Diagnostic::new(
                "CLY-STAGE-NOT-FOUND",
                "pipeline",
                "/enrich",
                "The stage named is not one the pipeline holds.",
            )
            .with_detail(format!(
                "stage `{named}`; the pipeline's stage is `{}`",
                ids.join("`, `")
            )),
        ]));
    }
    wanted
        .into_iter()
        .map(|stage| check_block(args.pipeline.as_deref(), stage).map(|(valid, _)| valid))
        .collect()
}

/// The id of the output pipeline of `table` of the stage `stage_id`: `<stage>--<table>`.
fn output_pipeline_id(stage_id: &str, table: &str) -> String {
    format!("{stage_id}{OUTPUT_ID_JOINER}{table}")
}

/// The schema of an output table, its key columns typed as `validate` and `run` type them: from
/// the input, or else from the SQL that makes it.
fn schema_of(valid: &Valid, output: &clyote_enrich::OutputSpec) -> Option<Value> {
    crate::types::described_schema(&valid.block, output, valid.typed_from.as_ref())
        .map(|(schema, _)| schema)
}

/// What an operation reads, as the document spells it.
fn reads(operation: &Operation) -> String {
    match &operation.from {
        Source::Audio => "audio".to_owned(),
        Source::Input(column) => format!("input.{column}"),
        Source::Operation(name) => format!("operation.{name}"),
    }
}

/// What the person sees of the limits of the stage: with `usage`, what each total has spent.
struct Limits {
    stage_usage: Option<limits::StageUsage>,
    global: Option<ledger::GlobalConfig>,
    global_usage: Option<ledger::Usage>,
}

impl Limits {
    fn view<'a>(&'a self, stage: &'a Stage<'_>) -> limits::View<'a> {
        limits::View {
            block: &stage.valid.block,
            key: limits::stage_key(&stage.id),
            stage_usage: self.stage_usage,
            global: self.global.as_ref(),
            global_usage: self.global_usage.as_ref(),
        }
    }
}

/// The store that holds the stage's spend records cannot be read.
fn spend_store_failed(stage: &str, detail: String) -> clyote_enrich::Diagnostic {
    clyote_enrich::Diagnostic::new(
        "ENR-SPEND-STORE-FAILED",
        "destination",
        format!("{}/budget", limits::stage_pointer(stage)),
        "The store that records billed model usage cannot be read, so the stage's use is unknown.",
    )
    .with_detail(detail)
}

/// The limits of `stage`. Offline unless `with_usage`: then the stage's use is read from the
/// destination's store and the installation's from the ledger.
///
/// # Errors
/// A diagnostic with a registered code: the token variables do not read, or a store that holds what
/// was spent cannot be read.
fn read_limits(stage: &Stage<'_>, with_usage: bool) -> Result<Limits, clyote_enrich::Diagnostic> {
    let global = ledger::GlobalConfig::from_process_env().map_err(|refusal| {
        clyote_enrich::Diagnostic::new(
            refusal.code,
            "pipeline",
            "/environment/CLYOTE_TOKEN_LIMIT",
            "The installation's token limit cannot be read from the environment.",
        )
        .with_detail(refusal.message)
    })?;
    if !with_usage {
        return Ok(Limits {
            stage_usage: None,
            global,
            global_usage: None,
        });
    }
    let loaded = &stage.valid.loaded;
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    let store = ProcessStores::open(loaded, &bucket, &prefix).map_err(|code| {
        spend_store_failed(
            &stage.id,
            format!("the destination cannot be opened: {code}"),
        )
    })?;
    let results = ResultStore::of_stage(store, loaded, &prefix);
    let now = Utc::now();
    let stage_usage = limits::stage_usage(
        &results,
        &stage.id,
        stage.valid.block.budget.as_ref().and_then(|b| b.period),
        now,
    )
    .map_err(|detail| spend_store_failed(&stage.id, detail))?;
    let global_usage = global
        .as_ref()
        .map(|config| ledger::usage(config, now))
        .transpose()
        .map_err(|message| {
            clyote_enrich::Diagnostic::new(
                "ENR-TOKEN-LEDGER-UNREACHABLE",
                "pipeline",
                "/environment/CLYOTE_TOKEN_LEDGER",
                "The installation's token ledger cannot be read, so its use is unknown.",
            )
            .with_detail(message)
        })?;
    Ok(Limits {
        stage_usage: Some(stage_usage),
        global,
        global_usage,
    })
}

/// The JSON of one stage, with the output tables `table` selects.
fn stage_value(stage: &Stage<'_>, table: Option<&str>, limits: &Limits) -> Value {
    let block = &stage.valid.block;
    let outputs: Vec<Value> = block
        .outputs
        .iter()
        .filter(|output| table.is_none_or(|t| t == output.table))
        .map(|output| {
            let operations: Vec<Value> = output
                .order
                .iter()
                .filter_map(|name| output.operation(name))
                .map(|operation| {
                    json!({
                        "name": operation.name,
                        "kind": operation.kind.name(),
                        "reads": reads(operation),
                        "model": operation.model_name(&block.model),
                        "cost": OperationCost::of(block, operation, &stage.id).to_json(),
                        "prompt": operation.prompt,
                        "instructions": match &operation.kind {
                            OperationKind::Structured { instructions, .. } => json!(instructions),
                            _ => Value::Null,
                        },
                    })
                })
                .collect();
            json!({
                "table": output.table,
                "pipeline_id": output_pipeline_id(&stage.id, &output.table),
                "primary_key": output.primary_key,
                "order_by": output.order_by,
                "operations": operations,
                "schema": schema_of(stage.valid, output),
            })
        })
        .collect();
    json!({
        "id": stage.id,
        "input": {"stream": block.stream},
        "mode": block.mode.name(),
        "audio": {
            "path": block.audio.path,
            "sha256": block.audio.sha256,
            "content_type": block.audio.content_type,
            "size": block.audio.size,
            "status": block.audio.status,
            "status_in": block.audio.status_in,
            "max_bytes": block.audio.max_bytes,
            "max_seconds": block.audio.max_seconds,
        },
        "model": model_value(block),
        "sends": sends(stage),
        "limits": limits.view(stage).to_json(),
        "outputs": outputs,
    })
}

/// What of an input row the stage sends to its model: `show pipeline --stage`, `run --plan` and
/// the MCP answer that asks for a yes all list this.
fn sends(stage: &Stage<'_>) -> Vec<String> {
    let block = &stage.valid.block;
    let prompts = &stage.valid.files.prompts;
    clyote_enrich::sent_columns(
        block.allow_input.as_deref(),
        block.outputs.iter().flat_map(|output| {
            output.operations.iter().map(move |operation| {
                let key = (output.table.clone(), operation.name.clone());
                (operation, prompts.get(&key).map(String::as_str))
            })
        }),
    )
}

/// The model settings: what names the model for its provider. A secret reference is not shown.
fn model_value(block: &EnrichBlock) -> Value {
    let mut model = json!({
        "provider": block.model.provider.name(),
        "name": block.model.name,
        "host": host(block),
        "pricing": block.model.pricing.map(|p| json!({
            "input_text": p.input_text,
            "input_audio": p.input_audio,
            "output": p.output,
        })),
    });
    match block.model.provider {
        Provider::Vertex => {
            model["project"] = json!(block.model.project);
            model["location"] = json!(block.model.location);
            model["thinking_budget"] = json!(block.model.thinking_budget);
        }
        Provider::ChatCompletions | Provider::Ollama => {
            model["endpoint"] = json!(block.model.endpoint);
            if block.model.allow_private_http {
                model["allow_private_http"] = json!(true);
            }
        }
    }
    model
}

/// The host the rows of the stage go to.
fn host(block: &EnrichBlock) -> String {
    crate::vertex::host(block.model.endpoint.as_deref(), &block.model.location)
}

/// The model in one line of the text description.
fn model_line(block: &EnrichBlock) -> String {
    let model = &block.model;
    let settings = match model.provider {
        Provider::Vertex => format!("{}, {}", model.project, model.location),
        Provider::ChatCompletions | Provider::Ollama => model.endpoint.clone().unwrap_or_default(),
    };
    format!(
        "{} {} ({settings}), rows go to {}",
        model.provider.name(),
        model.name,
        host(block)
    )
}

/// The whole `--json` description.
fn describe_value(stages: &[Stage<'_>], table: Option<&str>, limits: &[Limits]) -> Value {
    json!({
        "schema_version": SCHEMA_VERSION,
        "tool": clyote_core::product::command::ENRICH,
        "stages": stages.iter().zip(limits).map(|(s, l)| stage_value(s, table, l)).collect::<Vec<_>>(),
    })
}

/// The text description: one section per stage.
fn describe_text(
    stages: &[Stage<'_>],
    table: Option<&str>,
    limits: &[Limits],
    console: &mut dyn Console,
) {
    for (stage, limit) in stages.iter().zip(limits) {
        let block = &stage.valid.block;
        console.out(&format!("Stage {}", stage.id));
        console.out(&format!("  Input stream: {}", block.stream));
        console.out(&format!("  Mode: {}", block.mode.name()));
        console.out(&format!("  Model: {}", model_line(block)));
        console.out(&format!(
            "  Sends to {}: {}",
            host(block),
            sends(stage).join(", ")
        ));
        console.out("  Limits:");
        for line in limit.view(stage).lines() {
            console.out(&format!("    {line}"));
        }
        for output in block
            .outputs
            .iter()
            .filter(|output| table.is_none_or(|t| t == output.table))
        {
            console.out(&format!(
                "  Output {} -> pipeline {}",
                output.table,
                output_pipeline_id(&stage.id, &output.table)
            ));
            console.out(&format!(
                "    Primary key: {}",
                output.primary_key.join(", ")
            ));
            if let Some(order) = &output.order_by {
                console.out(&format!("    Order by: {order}"));
            }
            for operation in output.order.iter().filter_map(|n| output.operation(n)) {
                console.out(&format!(
                    "    Operation {} ({}) reads {}",
                    operation.name,
                    operation.kind.name(),
                    reads(operation)
                ));
                console.out(&format!(
                    "      Model and cost: {}",
                    OperationCost::of(block, operation, &stage.id).line()
                ));
            }
            if let Some(schema) = schema_of(stage.valid, output) {
                for line in table::schema_lines(&schema, table::at_terminal()) {
                    console.out(&format!("    {line}"));
                }
            }
        }
    }
}

/// Runs the command on `console` and returns its exit code: `0`, or `2` when the Pipeline does not
/// load or names no such stage or table.
pub fn execute(args: &DescribeArgs, console: &mut dyn Console) -> u8 {
    let valids = match read_stages(args) {
        Ok(valids) => valids,
        Err(failure) => {
            if args.json {
                console.err(&serde_json::to_string(&failure.0).expect("diagnostics serialize"));
            } else {
                console.err_raw(&failure.stderr_text());
            }
            return EXIT_NOT_STARTED;
        }
    };
    // A stage loads under its own id: its key in the map.
    let stages: Vec<Stage<'_>> = valids
        .iter()
        .map(|valid| Stage {
            id: valid.loaded.pipeline_id.clone(),
            valid,
        })
        .collect();
    if let Some(wanted) = &args.table
        && !valids
            .iter()
            .any(|valid| valid.block.outputs.iter().any(|o| &o.table == wanted))
    {
        let diagnostic = clyote_enrich::Diagnostic::new(
            "ENR-TABLE-UNKNOWN",
            "pipeline",
            match stages.as_slice() {
                [only] => format!("{}/outputs", limits::stage_pointer(&only.id)),
                _ => "/enrich".to_owned(),
            },
            "describe names a table that is not an output of the enrich stage.",
        )
        .with_detail(format!("table `{wanted}`"));
        if args.json {
            console.err(&serde_json::to_string(&[diagnostic]).expect("diagnostics serialize"));
        } else {
            console.err_raw(&crate::validate::diagnostics_stderr_text(
                std::slice::from_ref(&diagnostic),
            ));
        }
        return EXIT_NOT_STARTED;
    }
    let mut read = Vec::new();
    for stage in &stages {
        match read_limits(stage, args.with_usage) {
            Ok(limits) => read.push(limits),
            Err(diagnostic) => {
                if args.json {
                    console
                        .err(&serde_json::to_string(&[diagnostic]).expect("diagnostics serialize"));
                } else {
                    console.err_raw(&crate::validate::diagnostics_stderr_text(
                        std::slice::from_ref(&diagnostic),
                    ));
                }
                return EXIT_NOT_STARTED;
            }
        }
    }
    if args.json {
        let value = describe_value(&stages, args.table.as_deref(), &read);
        console.out(&serde_json::to_string_pretty(&value).expect("description serializes"));
    } else {
        describe_text(&stages, args.table.as_deref(), &read, console);
    }
    EXIT_SUCCESS
}

/// The process entry of `clyote enrich describe`.
pub fn describe(args: &DescribeArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

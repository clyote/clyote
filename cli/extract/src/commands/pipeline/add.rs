//! `clyote create stage`: one stage of `clyote-transform` or `clyote enrich` added to a Pipeline file that exists.
//!
//! The file is never reformatted: the stage's lines are inserted and the result is checked as
//! `validate` checks it (the Pipeline itself, then the tool's own offline check as a child) while it
//! is held in memory. Only a stage that passes, without `--plan`, is written: the starter files,
//! then the Pipeline through a temporary file beside it. A refusal and a plan write nothing.
use super::create::quote;
use super::insert::insert_stage;
use super::{
    Built, Problem, StageTable, StreamInfo, enrich_stage, print_problems, transform_stage,
};
use crate::commands::companion::{self, ToolValidation};
use clyote_core::transform::{Tool, stages};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::Value;
use std::{
    ffi::OsString,
    io::Write as _,
    path::{Path, PathBuf},
    process::ExitCode,
};

#[derive(clap::Args, Debug)]
pub(crate) struct AddArgs {
    /// The stage id. Default `<pipeline id>-transform` or `<pipeline id>-enrich`.
    #[arg(value_name = "STAGE")]
    name: Option<String>,
    #[command(flatten)]
    pipeline: clyote_runtime::pipeline_arg::PipelineOption,
    /// What the stage does: `transform` (SQL over the committed view) or `enrich` (model classification).
    #[arg(long, value_parser = ["transform", "enrich"])]
    kind: String,
    #[arg(skip)]
    transform_stage: Option<String>,
    /// What the stage reads: STREAM, or STAGE:TABLE for a table another stage of this file writes. For transform: repeatable, also PIPELINE:STREAM for another Pipeline of the project, with =AS to name the relation; default every selected stream. For enrich: one of them, needed when the Pipeline selects several streams.
    #[arg(long = "stream", value_name = "NAME")]
    stream: Vec<String>,
    /// The output table of an input, TABLE=RELATION. Repeatable. Default the stage's name with `_`, and `_<stream>` after it when it reads several streams.
    #[arg(long = "transform-table", value_name = "NAME=RELATION")]
    transform_table: Vec<String>,
    /// The SQL of an output table, TABLE=SELECT: the first `=` splits. Repeatable. It goes to `sql/TABLE.sql` in place of the starter, and the table has the columns it gives. A table named here needs no --transform-table. Tables are read by the stream's name, and JSON text with json_get_str(column, 'key').
    #[arg(long = "transform-sql", value_name = "TABLE=SELECT")]
    transform_sql: Vec<String>,
    /// The deduplication key of a table, TABLE=COLUMN[,COLUMN]. Default the stream's primary key.
    #[arg(long = "transform-key", value_name = "TABLE=COLUMNS")]
    transform_key: Vec<String>,
    #[arg(skip)]
    enrich_stage: Option<String>,
    /// What the model reads: text:COLUMN, file, or files:CONTENT_TYPE_PREFIX.
    #[arg(long = "enrich-input", value_name = "INPUT")]
    enrich_input: Option<String>,
    /// An approved taxonomy file of the project. Default: a taxonomy to propose and approve.
    #[arg(long = "enrich-taxonomy", value_name = "FILE")]
    enrich_taxonomy: Option<String>,
    /// The classification operation's name. Default `classification`.
    #[arg(long = "enrich-operation", value_name = "NAME")]
    enrich_operation: Option<String>,
    /// The output table. Default the stage's name with `_`.
    #[arg(long = "enrich-table", value_name = "NAME")]
    enrich_table: Option<String>,
    /// The output table's key, COLUMN[,COLUMN]. Default the stream's primary key.
    #[arg(long = "enrich-key", value_name = "COLUMNS")]
    enrich_key: Option<String>,
    /// The model provider: vertex, the default; ollama, a model server of yours; or chat_completions, any endpoint that takes the chat-completions request. The last two are experimental.
    #[arg(long = "enrich-provider", value_parser = ["vertex", "chat_completions", "ollama"])]
    enrich_provider: Option<String>,
    /// The base URL of a chat_completions or ollama endpoint: HTTPS, or HTTP on a loopback host with a port. Ollama's default is http://127.0.0.1:11434/v1.
    #[arg(long = "enrich-endpoint", value_name = "URL")]
    enrich_endpoint: Option<String>,
    /// The model: the name a chat_completions or ollama server takes, or PROJECT/LOCATION/NAME for vertex.
    #[arg(long = "enrich-model", value_name = "MODEL")]
    enrich_model: Option<String>,
    /// The endpoint's key as a secret by reference, such as env:NAME, never the key itself.
    #[arg(long = "enrich-api-key-secret", value_name = "REF")]
    enrich_api_key_secret: Option<String>,
    /// The most tokens, input plus output, the stage may use.
    #[arg(long = "enrich-max-tokens", value_name = "N")]
    enrich_max_tokens: Option<u64>,
    /// The period of that limit: day or month. Default: the total never restarts.
    #[arg(long = "enrich-period", value_parser = ["day", "month"])]
    enrich_period: Option<String>,
    /// The most input tokens one call may use.
    #[arg(long = "enrich-max-input-tokens-per-item", value_name = "N")]
    enrich_max_input_tokens_per_item: Option<u64>,
    /// The most output tokens one call may use.
    #[arg(long = "enrich-max-output-tokens-per-item", value_name = "N")]
    enrich_max_output_tokens_per_item: Option<u64>,
    /// Model prices for reporting, INPUT_TEXT,INPUT_AUDIO,OUTPUT, USD per million tokens.
    #[arg(long = "enrich-pricing", value_name = "PRICES")]
    enrich_pricing: Option<String>,
    /// Check the stage and say what would be written, and write nothing.
    #[arg(long)]
    plan: bool,
    /// Ask nothing, as every command that writes takes it: this one has no question.
    #[arg(long)]
    #[allow(dead_code)]
    yes: bool,
}

/// What a successful run reports.
struct Done {
    pipeline: PathBuf,
    stage: String,
    files: Vec<PathBuf>,
    /// The tables whose SQL `--transform-sql` gave: their files have nothing to edit.
    given: Vec<String>,
    warning: Option<String>,
    /// The stage was written with `output.write_mode: overwrite`.
    replaces_tables: bool,
    /// With `--plan`: the lines that were not inserted into the Pipeline file.
    planned: Option<String>,
}

pub(crate) fn run(mut args: AddArgs, json: bool) -> ExitCode {
    use clyote_runtime::pipeline_arg::require_option;
    const COMMAND: &str = "create stage";
    let pipeline = match args
        .pipeline
        .resolve(COMMAND, json)
        .and_then(|pipeline| require_option(pipeline, COMMAND))
    {
        Ok(path) => path,
        Err(code) => return code,
    };
    if args.kind == "transform" {
        args.transform_stage = args.name.take();
    } else {
        args.enrich_stage = args.name.take();
    }
    match add(&args, &pipeline) {
        Ok(done) => {
            if json {
                let mut report = serde_json::json!({
                    "schema_version": 1,
                    "pipeline": done.pipeline,
                    "stage": done.stage,
                    "files": done.files,
                    "warning": done.warning,
                });
                if let Some(lines) = &done.planned {
                    report["plan"] = serde_json::json!(true);
                    report["content"] = serde_json::json!(lines);
                }
                clyote_runtime::outln!(
                    "{}",
                    serde_json::to_string_pretty(&report).expect("a result serializes")
                );
            } else if let Some(lines) = &done.planned {
                if let Some(warning) = &done.warning {
                    eprintln!("warning: {warning}");
                }
                clyote_runtime::outln!(
                    "Nothing was written. Without --plan this adds stage {} to {}:\n{lines}",
                    done.stage,
                    clyote_core::home::shown(&done.pipeline)
                );
                for file in &done.files {
                    clyote_runtime::outln!("and writes {}", clyote_core::home::shown(file));
                }
                if done.replaces_tables {
                    clyote_runtime::outln!("{REPLACED_TABLES}");
                }
            } else {
                if let Some(warning) = &done.warning {
                    eprintln!("warning: {warning}");
                }
                if clyote_runtime::view::steps_on_stdout() {
                    let file = clyote_core::home::shown(&done.pipeline);
                    let added = format!("stage {} to {file}", done.stage);
                    clyote_runtime::outln!(
                        "{}\n\n  {}",
                        clyote_runtime::view::step_line_out("Added", &added, ""),
                        next_step(&done).replace('\n', "\n  ")
                    );
                } else {
                    clyote_runtime::outln!(
                        "Added stage {} to {}.\n{}",
                        done.stage,
                        clyote_core::home::shown(&done.pipeline),
                        next_step(&done)
                    );
                }
                if done.replaces_tables {
                    clyote_runtime::outln!("{REPLACED_TABLES}");
                }
                for line in crate::commands::stages::label_steps_of(&done.pipeline, &done.stage) {
                    clyote_runtime::outln!("{line}");
                }
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(problems) => {
            print_problems(&problems, json);
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

const REPLACED_TABLES: &str = "The stage's tables are replaced in each run.";

/// The stage with `output.write_mode: overwrite`, after its other keys.
fn replacing(mut built: Built) -> Built {
    built.fields.push((
        "output".to_owned(),
        serde_json::json!({"write_mode": "overwrite"}),
    ));
    built.notes.push((
        "output".to_owned(),
        "Each run replaces the stage's tables with what the SQL gives.".to_owned(),
    ));
    built
}

/// What a person types for this Pipeline: its name when it is `pipelines/<name>/pipeline.yaml`
/// here, else its file.
fn pipeline_word(path: &Path) -> String {
    let parts: Vec<&str> = path
        .components()
        .filter(|part| !matches!(part, std::path::Component::CurDir))
        .filter_map(|part| part.as_os_str().to_str())
        .collect();
    match parts.as_slice() {
        [folder, name, "pipeline.yaml"] if *folder == clyote_runtime::pipeline_arg::PIPELINES => {
            quote(name)
        }
        _ => quote(&path.display().to_string()),
    }
}

/// What to do with the stage that was added.
fn next_step(done: &Done) -> String {
    let cli = clyote_core::product::command::CLI;
    let pipeline = pipeline_word(&done.pipeline);
    let stage = &done.stage;
    let directory = done.pipeline.parent().unwrap_or_else(|| Path::new(""));
    if done.files.is_empty() {
        return format!(
            "Next: run `{cli} validate pipeline {pipeline}`, then `{cli} run pipeline {pipeline}.{stage} --plan` to see what it would call."
        );
    }
    let starters: Vec<String> = done
        .files
        .iter()
        .filter(|file| {
            let table = file.file_stem().and_then(|stem| stem.to_str());
            !done.given.iter().any(|given| Some(given.as_str()) == table)
        })
        .map(|file| clyote_core::home::shown(&directory.join(file)))
        .collect();
    let edit = if starters.is_empty() {
        "run".to_owned()
    } else {
        format!("edit {}, then run", starters.join(" and "))
    };
    format!(
        "Next: {edit} `{cli} validate pipeline {pipeline}`. After a run, `{cli} run pipeline {pipeline}.{stage} --sample` shows what the stage gives."
    )
}

/// Removes what a failed write left: the temporary Pipeline, the starter files and the folders made
/// for them.
struct Cleanup(Vec<PathBuf>);

impl Drop for Cleanup {
    fn drop(&mut self) {
        // The last made goes first: a folder is removed once its files are.
        for path in self.0.iter().rev() {
            if std::fs::remove_file(path).is_err() {
                let _ = std::fs::remove_dir(path);
            }
        }
    }
}

/// The lines `after` has that `before` had not, where the lines are inserted in one place.
fn inserted_lines(before: &str, after: &str) -> String {
    let before: Vec<&str> = before.lines().collect();
    let after: Vec<&str> = after.lines().collect();
    let head = before
        .iter()
        .zip(&after)
        .take_while(|(old, new)| old == new)
        .count();
    let tail = before[head..]
        .iter()
        .rev()
        .zip(after[head..].iter().rev())
        .take_while(|(old, new)| old == new)
        .count();
    after[head..after.len() - tail].join("\n")
}

/// Refuses the options of the other kind, each by its name.
fn refuse_foreign_flags(args: &AddArgs) -> Result<(), Problem> {
    let (other, options) = if args.kind == "transform" {
        let options = vec![
            ("--enrich-input", args.enrich_input.is_some()),
            ("--enrich-taxonomy", args.enrich_taxonomy.is_some()),
            ("--enrich-operation", args.enrich_operation.is_some()),
            ("--enrich-table", args.enrich_table.is_some()),
            ("--enrich-key", args.enrich_key.is_some()),
            ("--enrich-provider", args.enrich_provider.is_some()),
            ("--enrich-endpoint", args.enrich_endpoint.is_some()),
            ("--enrich-model", args.enrich_model.is_some()),
            (
                "--enrich-api-key-secret",
                args.enrich_api_key_secret.is_some(),
            ),
            ("--enrich-max-tokens", args.enrich_max_tokens.is_some()),
            ("--enrich-period", args.enrich_period.is_some()),
            (
                "--enrich-max-input-tokens-per-item",
                args.enrich_max_input_tokens_per_item.is_some(),
            ),
            (
                "--enrich-max-output-tokens-per-item",
                args.enrich_max_output_tokens_per_item.is_some(),
            ),
            ("--enrich-pricing", args.enrich_pricing.is_some()),
        ];
        ("enrich", options)
    } else {
        let options = vec![
            ("--transform-table", !args.transform_table.is_empty()),
            ("--transform-sql", !args.transform_sql.is_empty()),
            ("--transform-key", !args.transform_key.is_empty()),
        ];
        ("transform", options)
    };
    let given: Vec<&str> = options
        .into_iter()
        .filter_map(|(name, given)| given.then_some(name))
        .collect();
    if given.is_empty() {
        return Ok(());
    }
    let they = if given.len() == 1 {
        "it is an option"
    } else {
        "they are options"
    };
    Err(Problem::refused(format!(
        "--kind {} does not take {}: {they} of --kind {other}",
        args.kind,
        given.join(", ")
    )))
}

/// The streams the Pipeline selects: a stage reads no other stream of the source.
fn streams_of(loaded: &clyote_core::ValidatedConfiguration) -> Vec<StreamInfo> {
    loaded
        .plan
        .discover_streams()
        .into_iter()
        // Only a selected stream has a sync mode.
        .filter(|stream| stream.source_mode.is_some())
        .map(|stream| StreamInfo {
            name: stream.name,
            schema: stream.json_schema,
            primary_key: stream.primary_key,
        })
        .collect()
}

/// The tables the stages of the file write, with what each declares of them. A table with no
/// `schema` has the columns its SQL gives; `like` gives it, for the starter of a stage that reads
/// it, those of the stream it was made from.
fn stage_tables(pipeline: &Value, like: Option<&[StreamInfo]>) -> Vec<StageTable> {
    [Tool::Transform, Tool::Enrich]
        .into_iter()
        .flat_map(|tool| stages(pipeline, tool))
        .flat_map(|entry| {
            let id = entry.id;
            let read: Vec<&str> = entry
                .value
                .get("inputs")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|input| input.get("pipeline").is_none() && input.get("stage").is_none())
                .filter_map(|input| input["stream"].as_str())
                .collect();
            let columns_of = move |table: &str| {
                // The stream a default name names: after the stage's own, or before `_clean`, as
                // earlier releases wrote it.
                let stage = id.replace('-', "_");
                let name = read
                    .iter()
                    .find(|stream| {
                        table.strip_suffix("_clean") == Some(stream)
                            || table
                                .strip_prefix(&stage)
                                .and_then(|rest| rest.strip_prefix('_'))
                                == Some(stream)
                    })
                    .or(match read.as_slice() {
                        [only] => Some(only),
                        _ => None,
                    })?;
                like?
                    .iter()
                    .find(|stream| stream.name == *name)?
                    .schema
                    .clone()
            };
            entry
                .value
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(move |(table, output)| StageTable {
                    stage: id.to_owned(),
                    table: table.clone(),
                    schema: output
                        .get("schema")
                        .filter(|schema| schema.is_object())
                        .cloned()
                        .or_else(|| columns_of(table)),
                    primary_key: output
                        .get("primary_key")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(|column| column.as_str().map(str::to_owned))
                        .collect(),
                })
        })
        .collect()
}

fn build(
    args: &AddArgs,
    pipeline_id: &str,
    directory: &Path,
    streams: &[StreamInfo],
    stage_tables: Vec<StageTable>,
    declare: bool,
) -> Result<Built, Problem> {
    let selected: Vec<String> = streams.iter().map(|stream| stream.name.clone()).collect();
    if args.kind == "transform" {
        transform_stage::build(
            pipeline_id,
            streams,
            &selected,
            &transform_stage::Flags {
                stage: args.transform_stage.clone(),
                inputs: args.stream.clone(),
                tables: args.transform_table.clone(),
                sql: args.transform_sql.clone(),
                keys: args.transform_key.clone(),
                stage_tables,
                declare,
            },
        )
    } else if args.stream.len() > 1 {
        Err(Problem::refused(
            "--kind enrich reads one stream: give --stream once",
        ))
    } else {
        enrich_stage::build(
            pipeline_id,
            directory,
            streams,
            &selected,
            &enrich_stage::Flags {
                stage_tables,
                stage: args.enrich_stage.clone(),
                stream: args.stream.first().cloned(),
                input: args.enrich_input.clone(),
                taxonomy: args.enrich_taxonomy.clone(),
                operation: args.enrich_operation.clone(),
                table: args.enrich_table.clone(),
                key: args.enrich_key.clone(),
                provider: args.enrich_provider.clone(),
                endpoint: args.enrich_endpoint.clone(),
                model: args.enrich_model.clone(),
                api_key_secret: args.enrich_api_key_secret.clone(),
                max_tokens: args.enrich_max_tokens,
                period: args.enrich_period.clone(),
                max_input_tokens_per_item: args.enrich_max_input_tokens_per_item,
                max_output_tokens_per_item: args.enrich_max_output_tokens_per_item,
                pricing: args.enrich_pricing.clone(),
            },
        )
    }
}

fn io_problem(action: &str, path: &Path, error: &std::io::Error) -> Problem {
    Problem::refused(format!("cannot {action} {}: {error}", path.display()))
}

/// What to say after a refusal of a key that was taken from the input, for SQL that was given and
/// does not keep it. Nothing when the refusal is another, or the key was given.
fn key_advice(sql: &[String], keys: &[String], refusal: &str) -> String {
    let table_of = |entry: &String| entry.split_once('=').map(|(table, _)| table.to_owned());
    sql.iter()
        .filter_map(table_of)
        .find(|table| {
            refusal.contains(&format!("output `{table}`: primary_key column"))
                && !keys.iter().any(|key| table_of(key).as_ref() == Some(table))
        })
        .map(|table| {
            format!(
                "\nThe input's key is not a column of this result: name the key of the result with --transform-key {table}=COLUMN[,COLUMN]."
            )
        })
        .unwrap_or_default()
}

/// The tool's own offline check of the stage, as a child on the Pipeline held with it.
fn child_args(pipeline: &Path, stage: &str) -> Vec<OsString> {
    vec![
        "--pipeline".into(),
        pipeline.into(),
        "--stage".into(),
        stage.into(),
    ]
}

fn add(args: &AddArgs, path: &Path) -> Result<Done, Vec<Problem>> {
    refuse_foreign_flags(args).map_err(|problem| vec![problem])?;
    let text =
        std::fs::read_to_string(path).map_err(|error| vec![io_problem("read", path, &error)])?;
    let value: Value = serde_saphyr::from_str(&text).map_err(|_| {
        vec![Problem::refused(format!(
            "{} is not a YAML document",
            path.display()
        ))]
    })?;
    let tool = if args.kind == "transform" {
        Tool::Transform
    } else {
        Tool::Enrich
    };
    // A key written in flow style is refused first: no check of what is there could make it extendable.
    insert_stage(&text, tool.key(), "probe", &[], &[])
        .map_err(|refused| vec![Problem::coded(refused.code, refused.message)])?;
    let loaded = clyote_core::load_pipeline(path, clyote_core::LoadScope::All, None)
        .map_err(|failure| failure.0.iter().map(Problem::of).collect::<Vec<_>>())?;
    // Said before anything else is asked for: no option changes it. A stage over a `view` or
    // `files` source is the Pipeline itself, and writes to more destinations.
    let in_place = matches!(loaded.source_type.as_str(), "view" | "files");
    if !in_place
        && !loaded.destination_type.is_empty()
        && !clyote_core::transform::writes_to(&loaded.destination_type)
    {
        return Err(vec![Problem::coded(
            "CLY-STAGE-DESTINATION-UNSUPPORTED",
            format!(
                "A {} stage needs a `local` or `gcs` destination, and this Pipeline writes to `{}`: make a Pipeline with `--destination local` to add one.",
                tool.key(),
                loaded.destination_type
            ),
        )]);
    }
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let streams = streams_of(&loaded);

    let open_tables = serde_json::from_slice::<Value>(&loaded.destination_bytes)
        .is_ok_and(|destination| clyote_runtime::writes_open_tables(&destination));
    let first = build(
        args,
        &loaded.pipeline_id,
        &directory,
        &streams,
        // An enrich stage judges the columns of a computed table itself.
        stage_tables(
            &value,
            (args.kind == "transform").then_some(streams.as_slice()),
        ),
        in_place || open_tables,
    )
    .map_err(|problem| vec![problem])?;
    if !clyote_core::valid_document_id(&first.id) {
        return Err(vec![Problem::coded(
            "CLY-STAGE-ID-INVALID",
            format!("{:?} is not a valid stage id", first.id),
        )]);
    }
    let taken = [Tool::Transform, Tool::Enrich].iter().any(|other| {
        stages(&value, *other)
            .iter()
            .any(|entry| entry.id == first.id)
    }) || first.id == loaded.pipeline_id
        && loaded.source_type != "view"
        && loaded.source_type != "files";
    if taken {
        return Err(vec![Problem::coded(
            "CLY-STAGE-ID-TAKEN",
            format!(
                "the stage id {:?} is already a stage or the id of the Pipeline",
                first.id
            ),
        )]);
    }
    for (relative, _) in &first.files {
        free_to_create(&directory, relative).map_err(|problem| vec![problem])?;
    }

    // The starter files and the new Pipeline are held at their paths while they are checked.
    let starters = clyote_core::candidate::hold(
        first
            .files
            .iter()
            .map(|(relative, content)| (directory.join(relative), content.clone().into_bytes())),
    );
    let written: Vec<PathBuf> = first
        .files
        .iter()
        .map(|(relative, _)| relative.clone())
        .collect();
    let files = first.files.clone();
    let insert = |built: &Built| {
        insert_stage(&text, tool.key(), &built.id, &built.fields, &built.notes)
            .map_err(|refused| vec![Problem::coded(refused.code, refused.message)])
    };
    let hold_pipeline = |inserted: &str| {
        clyote_core::candidate::hold([(path.to_path_buf(), inserted.as_bytes().to_vec())])
    };
    let mut inserted = insert(&first)?;
    // A transform stage replaces its tables when that is accepted. The check of the Pipeline
    // decides, so the command never writes what `validate` refuses.
    let mut replaces_tables = false;
    if tool == Tool::Transform {
        let candidate = insert(&replacing(first.clone()))?;
        let _held = hold_pipeline(&candidate);
        if clyote_core::load_pipeline(path, clyote_core::LoadScope::All, None).is_ok() {
            inserted = candidate;
            replaces_tables = true;
        }
    }
    let mut warning = None;
    let held = hold_pipeline(&inserted);
    clyote_core::load_pipeline(path, clyote_core::LoadScope::All, None)
        .map_err(|failure| failure.0.iter().map(Problem::of).collect::<Vec<_>>())?;
    let companion_tool = if tool == Tool::Transform {
        &companion::TRANSFORM
    } else {
        &companion::ENRICH
    };
    match companion::validate_quietly(companion_tool, &child_args(path, &first.id)) {
        ToolValidation::Passed => {}
        ToolValidation::Skipped(reason) => {
            let skipped = format!(
                "{} was not run on the new stage ({reason}); the Pipeline itself is valid",
                tool.key()
            );
            warning = Some(match warning {
                Some(existing) => format!("{existing}; {skipped}"),
                None => skipped,
            });
        }
        ToolValidation::Failed(text) => {
            let advice = key_advice(&args.transform_sql, &args.transform_key, &text);
            return Err(vec![Problem::refused(format!(
                "{} refused the stage, so nothing was written: {text}{advice}",
                tool.key()
            ))]);
        }
    }
    drop((held, starters));
    let planned = if args.plan {
        Some(inserted_lines(&text, &inserted))
    } else {
        write(path, &directory, &files, &inserted)?;
        None
    };
    Ok(Done {
        pipeline: path.to_path_buf(),
        stage: first.id,
        files: written,
        given: args
            .transform_sql
            .iter()
            .filter_map(|entry| entry.split_once('='))
            .map(|(table, _)| table.to_owned())
            .collect(),
        warning,
        replaces_tables,
        planned,
    })
}

/// Whether the starter file `relative` can be created: nothing has its name, a link that leads
/// nowhere included, and no folder between the Pipeline's folder and the file is a link.
fn free_to_create(directory: &Path, relative: &Path) -> Result<(), Problem> {
    let mut folder = directory.to_path_buf();
    for component in relative.parent().into_iter().flat_map(Path::components) {
        folder.push(component);
        if folder
            .symlink_metadata()
            .is_ok_and(|metadata| metadata.file_type().is_symlink())
        {
            return Err(Problem::refused(format!(
                "{} is a link: `create stage` writes into folders of the Pipeline's own",
                folder.display()
            )));
        }
    }
    let target = directory.join(relative);
    if target.symlink_metadata().is_ok() {
        return Err(Problem::refused(format!(
            "{} exists: `create stage` writes no file over another",
            target.display()
        )));
    }
    Ok(())
}

/// Creates `path` with `content`, and fails when something has the name. The file is noted for
/// removal once it is this command's.
fn create_anew(path: &Path, content: &str, cleanup: &mut Cleanup) -> Result<(), Vec<Problem>> {
    let failed = |error: std::io::Error| vec![io_problem("write", path, &error)];
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(failed)?;
    cleanup.0.push(path.to_path_buf());
    file.write_all(content.as_bytes()).map_err(failed)
}

/// Writes the starter files, then replaces the Pipeline with `inserted`.
fn write(
    path: &Path,
    directory: &Path,
    files: &[(PathBuf, String)],
    inserted: &str,
) -> Result<(), Vec<Problem>> {
    let mut cleanup = Cleanup(Vec::new());
    let temporary = directory.join(format!(
        ".{}.add-{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("pipeline.yaml"),
        std::process::id()
    ));
    for (relative, content) in files {
        free_to_create(directory, relative).map_err(|problem| vec![problem])?;
        let target = directory.join(relative);
        if let Some(parent) = target.parent() {
            if !parent.exists() {
                cleanup.0.push(parent.to_path_buf());
            }
            std::fs::create_dir_all(parent)
                .map_err(|error| vec![io_problem("create", parent, &error)])?;
        }
        create_anew(&target, content, &mut cleanup)?;
    }
    create_anew(&temporary, inserted, &mut cleanup)?;
    std::fs::rename(&temporary, path).map_err(|error| vec![io_problem("replace", path, &error)])?;
    // The files and the new Pipeline stay: nothing is removed from here on.
    cleanup.0.clear();
    Ok(())
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/add/tests.rs"]
mod tests;

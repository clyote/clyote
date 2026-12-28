//! The `clyote enrich` stage `create stage --kind enrich` writes: one classification operation over a text
//! column or a landed file of one stream, or of the table of a stage, one output table, the model,
//! and the token limit. The output declares no schema: the engine computes its columns from the
//! operations.
use super::create::quote;
use super::transform_stage::{default_table, unused_table};
use super::{Built, Problem, StageTable, StreamInfo, key_example};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

/// The flags of the `clyote enrich` stage.
#[derive(Default)]
pub(super) struct Flags {
    pub(super) stage: Option<String>,
    /// The tables the stages of this file write.
    pub(super) stage_tables: Vec<StageTable>,
    pub(super) stream: Option<String>,
    pub(super) input: Option<String>,
    pub(super) taxonomy: Option<String>,
    pub(super) operation: Option<String>,
    pub(super) table: Option<String>,
    pub(super) key: Option<String>,
    pub(super) provider: Option<String>,
    pub(super) endpoint: Option<String>,
    pub(super) model: Option<String>,
    pub(super) api_key_secret: Option<String>,
    pub(super) max_tokens: Option<u64>,
    pub(super) period: Option<String>,
    pub(super) max_input_tokens_per_item: Option<u64>,
    pub(super) max_output_tokens_per_item: Option<u64>,
    pub(super) pricing: Option<String>,
}

/// The stage's `model` without its prices. The stage's own offline check judges the values.
fn model_block(flags: &Flags) -> Result<Value, Problem> {
    if flags.provider.as_deref() == Some("chat_completions") {
        let endpoint = flags.endpoint.as_deref().ok_or_else(|| {
            Problem::refused(
                "--enrich-endpoint URL is required with --enrich-provider chat_completions",
            )
        })?;
        let name = flags.model.as_deref().ok_or_else(|| {
            Problem::refused("--enrich-model NAME is required: no default model is safe")
        })?;
        let mut model = json!({"provider": "chat_completions", "endpoint": endpoint, "name": name});
        if let Some(reference) = &flags.api_key_secret {
            model["api_key_secret"] = json!(reference);
        }
        return Ok(model);
    }
    if flags.provider.as_deref() == Some("ollama") {
        if flags.api_key_secret.is_some() {
            return Err(Problem::refused(
                "--enrich-api-key-secret goes with --enrich-provider chat_completions: ollama takes no key",
            ));
        }
        let name = flags.model.as_deref().ok_or_else(|| {
            Problem::refused("--enrich-model NAME is required: no default model is safe")
        })?;
        let mut model = json!({"provider": "ollama", "name": name});
        if let Some(endpoint) = &flags.endpoint {
            model["endpoint"] = json!(endpoint);
        }
        return Ok(model);
    }
    if flags.endpoint.is_some() || flags.api_key_secret.is_some() {
        return Err(Problem::refused(
            "--enrich-endpoint and --enrich-api-key-secret go with --enrich-provider chat_completions or ollama",
        ));
    }
    let model = flags.model.as_deref().ok_or_else(|| {
        Problem::refused(
            "--enrich-model PROJECT/LOCATION/NAME is required: no default model is safe",
        )
    })?;
    let parts: Vec<&str> = model.split('/').collect();
    let [project, location, name] = parts.as_slice() else {
        return Err(Problem::refused(format!(
            "--enrich-model takes PROJECT/LOCATION/NAME, not {model:?}"
        )));
    };
    Ok(json!({"provider": "vertex", "project": project, "location": location, "name": name}))
}

/// Whether a column's schema allows a string.
fn is_text(schema: &Value) -> bool {
    match &schema["type"] {
        Value::String(kind) => kind == "string",
        Value::Array(kinds) => kinds.iter().any(|kind| kind == "string"),
        _ => false,
    }
}

/// The taxonomy file a person supplies: it exists, is a taxonomy and is approved.
fn check_taxonomy(directory: &Path, file: &str) -> Result<(), Problem> {
    let path = directory.join(file);
    let bytes = std::fs::read(&path).map_err(|error| {
        Problem::coded(
            "ENR-TAXONOMY-DRAFT",
            format!("--enrich-taxonomy {file:?} cannot be read: {error}"),
        )
    })?;
    let value: Value = serde_saphyr::from_slice(&bytes).map_err(|_| {
        Problem::coded(
            "ENR-TAXONOMY-DRAFT",
            format!("--enrich-taxonomy {file:?} is not a taxonomy document"),
        )
    })?;
    if value["kind"] != "taxonomy" || value["status"] != "approved" {
        return Err(Problem::coded(
            "ENR-TAXONOMY-DRAFT",
            format!(
                "--enrich-taxonomy {file:?} is not an approved taxonomy (kind: taxonomy, status: approved)"
            ),
        ));
    }
    Ok(())
}

/// The column an example of `--enrich-input` names: text a person wrote, so no column with a
/// `format`, such as a date or an address, and one of the usual names first.
fn text_example(columns: Option<&Map<String, Value>>) -> String {
    let prose = |schema: &Value| is_text(schema) && schema.get("format").is_none();
    columns
        .and_then(|columns| {
            ["name", "title", "description", "text"]
                .into_iter()
                .find(|usual| columns.get(*usual).is_some_and(prose))
                .or_else(|| {
                    columns
                        .iter()
                        .find(|(_, schema)| prose(schema))
                        .map(|(name, _)| name.as_str())
                })
        })
        .map_or_else(|| "COLUMN".to_owned(), str::to_owned)
}

/// What the stage reads: a stream of the source, or the table of a stage of this file.
struct Read<'a> {
    /// The stream, or the table of `stage`.
    name: &'a str,
    stage: Option<&'a str>,
    schema: Option<&'a Value>,
    /// The columns of the primary key; empty when there is none that columns name.
    primary_key: Vec<&'a str>,
}

impl<'a> Read<'a> {
    fn stream(stream: &'a StreamInfo) -> Self {
        let columns: Vec<&str> = stream
            .primary_key
            .iter()
            .filter_map(|path| match path.as_slice() {
                [column] => Some(column.as_str()),
                _ => None,
            })
            .collect();
        let whole = columns.len() == stream.primary_key.len();
        Self {
            name: &stream.name,
            stage: None,
            schema: stream.schema.as_ref(),
            primary_key: if whole { columns } else { Vec::new() },
        }
    }

    fn table(written: &'a StageTable) -> Self {
        Self {
            name: &written.table,
            stage: Some(&written.stage),
            schema: written.schema.as_ref(),
            primary_key: written.primary_key.iter().map(String::as_str).collect(),
        }
    }

    /// What it is, as a refusal names it.
    fn named(&self) -> String {
        match self.stage {
            Some(stage) => format!("table {:?}", format!("{stage}:{}", self.name)),
            None => format!("stream {:?}", self.name),
        }
    }
}

/// What `--stream` names, or the only stream the Pipeline selects.
fn read_of<'a>(
    streams: &'a [StreamInfo],
    selected: &[String],
    flags: &'a Flags,
) -> Result<Read<'a>, Problem> {
    let name = match (&flags.stream, selected) {
        (Some(stream), _) if selected.contains(stream) => stream,
        (Some(text), _) => {
            let tables = || StageTable::listed(&flags.stage_tables);
            let Some((place, table)) = text.split_once(':') else {
                return Err(Problem::coded(
                    "CLY-STAGE-INPUT-INVALID",
                    format!(
                        "--stream {text:?} is not a stream this Pipeline selects, and a stage's table is read as STAGE:TABLE; the tables of this file are {}",
                        tables()
                    ),
                ));
            };
            if let Some(written) = StageTable::find(&flags.stage_tables, place, table) {
                return Ok(Read::table(written));
            }
            let known = flags
                .stage_tables
                .iter()
                .any(|written| written.stage == place);
            return Err(if known {
                Problem::coded(
                    "CLY-STAGE-INPUT-INVALID",
                    format!(
                        "--stream {text:?}: the stage {place:?} writes no table {table:?}; the tables of this file are {}",
                        tables()
                    ),
                )
            } else {
                Problem::coded(
                    "CLY-STAGE-INPUT-ELSEWHERE",
                    format!(
                        "--stream {text:?}: no stage of this file is {place:?}; the tables of this file are {}. For another Pipeline's stream, write the stage's input by hand",
                        tables()
                    ),
                )
            });
        }
        (None, [only]) => only,
        (None, _) => {
            return Err(Problem::refused(
                "the Pipeline selects several streams: name the one the stage reads with --stream",
            ));
        }
    };
    streams
        .iter()
        .find(|stream| &stream.name == name)
        .map(Read::stream)
        .ok_or_else(|| Problem::refused(format!("the source offers no stream {name:?}")))
}

/// The options the stage cannot be written without and `flags` does not give, all of them at once,
/// with an example of the line that gives them.
fn check_required(read: Option<&Read>, selected: &[String], flags: &Flags) -> Result<(), Problem> {
    let chat = flags.provider.as_deref() == Some("chat_completions");
    let only = match selected {
        [only] => Some(only),
        _ => None,
    };
    let columns = read
        .and_then(|read| read.schema)
        .and_then(|schema| schema["properties"].as_object());
    let text = text_example(columns);
    // Each missing option: how to write it, and what the example gives it.
    let mut missing: Vec<(&str, String)> = Vec::new();
    if flags.stream.is_none() && only.is_none() {
        let first = selected.first().map_or("NAME", String::as_str);
        let option = if flags.stage_tables.is_empty() {
            "--stream NAME"
        } else {
            "--stream NAME, or STAGE:TABLE for the table of a stage"
        };
        missing.push((option, format!("--stream {}", quote(first))));
    }
    if flags.input.is_none() {
        missing.push((
            "--enrich-input text:COLUMN, file or files:CONTENT_TYPE_PREFIX (what the model reads)",
            format!("--enrich-input {}", quote(&format!("text:{text}"))),
        ));
    }
    if chat && flags.endpoint.is_none() {
        missing.push((
            "--enrich-endpoint URL",
            "--enrich-endpoint https://models.example.com/v1".to_owned(),
        ));
    }
    if flags.model.is_none() {
        missing.push(if flags.provider.as_deref() == Some("ollama") {
            (
                "--enrich-model NAME",
                "--enrich-model qwen2.5:7b".to_owned(),
            )
        } else if chat {
            ("--enrich-model NAME", "--enrich-model my-model".to_owned())
        } else {
            (
                "--enrich-model PROJECT/LOCATION/NAME",
                "--enrich-model my-project/us-central1/gemini-2.5-flash".to_owned(),
            )
        });
    }
    if flags.max_tokens.is_none() {
        missing.push((
            "--enrich-max-tokens N (the most tokens, input plus output, the stage may use)",
            "--enrich-max-tokens 1000000".to_owned(),
        ));
    }
    if flags.key.is_none() && read.is_some_and(|read| read.primary_key.is_empty()) {
        let key = columns.map_or_else(
            || "COLUMN".to_owned(),
            |columns| key_example(columns.keys()),
        );
        missing.push((
            "--enrich-key COLUMN (what the stage reads has no primary key)",
            format!("--enrich-key {key}"),
        ));
    }
    if missing.is_empty() {
        return Ok(());
    }
    let (options, example): (Vec<&str>, Vec<String>) = missing.into_iter().unzip();
    let message = format!(
        "create stage --kind enrich also needs: {}. For example, add: {}",
        options.join("; "),
        example.join(" ")
    );
    Err(
        if options.len() == 1 && options[0].starts_with("--enrich-max-tokens") {
            Problem::coded("ENR-TOKEN-LIMIT-REQUIRED", message)
        } else {
            Problem::refused(message)
        },
    )
}

fn number(flag: &str, text: &str) -> Result<f64, Problem> {
    text.parse::<f64>()
        .ok()
        .filter(|value| value.is_finite() && *value >= 0.0)
        .ok_or_else(|| Problem::refused(format!("{flag} takes numbers, not {text:?}")))
}

pub(super) fn build(
    pipeline_id: &str,
    directory: &Path,
    streams: &[StreamInfo],
    selected: &[String],
    flags: &Flags,
) -> Result<Built, Problem> {
    let id = flags
        .stage
        .clone()
        .unwrap_or_else(|| format!("{pipeline_id}-enrich"));
    let read = read_of(streams, selected, flags);
    // Every missing option is named before a `--stream` that names nothing is refused.
    check_required(read.as_ref().ok(), selected, flags)?;
    let read = read?;
    let operation_name = flags
        .operation
        .clone()
        .unwrap_or_else(|| "classification".to_owned());
    let table = flags.table.clone().unwrap_or_else(|| {
        let named = default_table(&id, &read.name, false)
            .unwrap_or_else(|| format!("{}_enriched", read.name));
        unused_table(&named, &flags.stage_tables)
    });
    let mut classification = Map::new();
    let mut audio: Option<Value> = None;
    let input = flags.input.as_deref().ok_or_else(|| {
        Problem::refused("--enrich-input is required: text:COLUMN, file or files:CONTENT_TYPE_PREFIX; what the model reads is your choice")
    })?;
    classification.insert("kind".to_owned(), json!("classification"));
    match input {
        "file" => {
            classification.insert("from".to_owned(), json!("audio"));
        }
        text if text.starts_with("files:") => {
            let prefix = &text["files:".len()..];
            if prefix.is_empty() {
                return Err(Problem::refused(
                    "--enrich-input files: needs a content type prefix, such as files:audio/",
                ));
            }
            audio = Some(
                json!({"list": "_clyote_files_json", "pick": {"content_type_prefix": prefix}}),
            );
            classification.insert("from".to_owned(), json!("audio"));
        }
        text if text.starts_with("text:") => {
            let column = &text["text:".len()..];
            let declared = read
                .schema
                .and_then(|schema| schema["properties"].get(column));
            // A table that declares no schema has computed columns: the stage's own check
            // judges the name.
            let computed = read.stage.is_some() && read.schema.is_none();
            if !computed && !declared.is_some_and(is_text) {
                return Err(Problem::refused(format!(
                    "--enrich-input {text:?}: the schema of {} does not declare {column:?} as a string",
                    read.named()
                )));
            }
            classification.insert("from".to_owned(), json!(format!("input.{column}")));
        }
        other => {
            return Err(Problem::refused(format!(
                "--enrich-input {other:?} is not text:COLUMN, file or files:CONTENT_TYPE_PREFIX"
            )));
        }
    }
    let mut files: Vec<(PathBuf, String)> = Vec::new();
    match &flags.taxonomy {
        Some(file) => {
            check_taxonomy(directory, file)?;
            classification.insert("taxonomy".to_owned(), json!({"file": file}));
        }
        None => {
            classification.insert(
                "taxonomy".to_owned(),
                json!({"file": format!("taxonomies/{id}-{operation_name}.yaml")}),
            );
            classification.insert(
                "propose".to_owned(),
                json!({"sample_size": 300, "max_labels": 20, "seed": 0}),
            );
        }
    }
    let key = match &flags.key {
        Some(key) => json!(key.split(',').collect::<Vec<_>>()),
        None => {
            if read.primary_key.is_empty() {
                return Err(Problem::refused(format!(
                    "{} has no primary key: name the key with --enrich-key COLUMN",
                    read.named()
                )));
            }
            json!(read.primary_key)
        }
    };
    let mut model = model_block(flags)?;
    if let Some(pricing) = &flags.pricing {
        let parts: Vec<&str> = pricing.split(',').collect();
        let [input_text, input_audio, output] = parts.as_slice() else {
            return Err(Problem::refused(
                "--enrich-pricing takes INPUT_TEXT,INPUT_AUDIO,OUTPUT, USD per million tokens",
            ));
        };
        model["pricing"] = json!({
            "input_text": number("--enrich-pricing", input_text)?,
            "input_audio": number("--enrich-pricing", input_audio)?,
            "output": number("--enrich-pricing", output)?,
        });
    }
    let Some(max_tokens) = flags.max_tokens else {
        return Err(Problem::coded(
            "ENR-TOKEN-LIMIT-REQUIRED",
            "--enrich-max-tokens is required: the most tokens (input plus output) this stage may use".to_owned(),
        ));
    };
    let mut budget = json!({"max_tokens": max_tokens});
    if let Some(period) = &flags.period {
        budget["period"] = json!(period);
    }
    if let Some(limit) = flags.max_input_tokens_per_item {
        budget["max_input_tokens_per_item"] = json!(limit);
    }
    if let Some(limit) = flags.max_output_tokens_per_item {
        budget["max_output_tokens_per_item"] = json!(limit);
    }
    let output = json!({
        "primary_key": key,
        "operations": {operation_name: Value::Object(classification)},
    });
    let (from, note) = match read.stage {
        Some(stage) => (
            json!({"stage": stage, "table": read.name}),
            "The table of a stage that this one reads.",
        ),
        None => (json!({"stream": read.name}), "The stream the stage reads."),
    };
    let mut fields = vec![("input".to_owned(), from)];
    let mut notes = vec![("input", note)];
    if let Some(audio) = audio {
        fields.push(("audio".to_owned(), audio));
        notes.push(("audio", "The files the stage reads, by content type."));
    }
    fields.extend([
        ("model".to_owned(), model),
        ("budget".to_owned(), budget),
        ("outputs".to_owned(), json!({table.clone(): output})),
    ]);
    notes.extend([
        ("model", "The model that classifies."),
        (
            "budget",
            "The most tokens, input plus output, the stage may use.",
        ),
        (
            "outputs",
            "The table the stage writes: its key and what the model decides. Its columns are computed.",
        ),
    ]);
    let notes = notes
        .into_iter()
        .map(|(at, text)| (at.to_owned(), text.to_owned()))
        .collect();
    files.clear();
    Ok(Built {
        id,
        fields,
        notes,
        files,
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/enrich_stage.rs"]
mod tests;

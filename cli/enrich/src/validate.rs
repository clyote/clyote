//! `clyote enrich validate`: check an enrich pipeline offline, before anything is deployed.
//!
//! The command takes the same documents as `clyote-transform validate` and stops before any effect: it opens
//! no store, sends no request and takes no lease. In order:
//!
//! 1. The source, pipeline and destination documents load as every Clyote tool loads them
//!    ([`crate::documents::load_documents_offline`]), so the same registrations and diagnostics apply.
//! 2. The pipeline holds an `enrich` stage, and its destination is one the tool writes (GCS or local).
//! 3. `clyote-enrich-engine` parses the block: unknown keys, names, `from` references, classification modes,
//!    labels, the budget and its prices.
//! 4. The files the block names are read: a smart classification's taxonomy file (a draft is
//!    refused, a missing file is a warning) and each `prompt:` template.
//! 5. `clyote-enrich-engine` checks each output table's schema in `output.stream_schemas`. The complete
//!    schema to copy into it is printed by `clyote enrich describe`, not here.
//!
//! A failure is a list of diagnostics, as for `clyote-transform validate`: registered codes, a JSON pointer, and
//! a `detail` line that names the value. The exit code is `0` when valid and `2` when not.

use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clyote_core::execution::Limits;
use clyote_core::{ValidatedConfiguration, ValidationFailure};
use clyote_enrich::{
    Diagnostic, EnrichBlock, OperationKind, Taxonomy, TaxonomyRef, TaxonomyStatus,
};
use clyote_runtime::result::{Console, Process};
use serde_json::{Map, Value, json};

use crate::documents::load_documents_offline;

/// The largest prompt or taxonomy file `validate` reads, in bytes.
const MAX_FILE_BYTES: u64 = 256 * 1024;

/// The flags of `clyote enrich validate`: the document flags of `clyote-transform validate` and `--json`.
#[derive(clap::Args, Clone, Default)]
pub struct ValidateArgs {
    /// Pipeline document that holds the `enrich` stage. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to check: its key under `enrich`. Needed only when the
    /// Pipeline holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Print the report, or the diagnostics, as JSON.
    #[arg(long)]
    pub json: bool,
}

/// Why the documents are not valid: at least one diagnostic.
#[derive(Debug)]
pub struct Failure(pub Vec<Diagnostic>);

impl Failure {
    fn of(failure: ValidationFailure) -> Self {
        Self(
            failure
                .0
                .into_iter()
                .map(|d| Diagnostic::new(d.code, d.document, d.path, d.message))
                .collect(),
        )
    }
}

impl Failure {
    /// The failure as a text error on standard error: the lines of [`std::fmt::Display`], the
    /// registry action of each code under its first line, and the line that names `explain`.
    pub fn stderr_text(&self) -> String {
        diagnostics_stderr_text(&self.0)
    }
}

/// Diagnostics as a text error on standard error, as [`Failure::stderr_text`] writes them.
pub fn diagnostics_stderr_text(diagnostics: &[Diagnostic]) -> String {
    clyote_core::diagnostic_stderr_text(
        diagnostics
            .iter()
            .map(|diagnostic| (diagnostic.code, format!("{diagnostic}\n"))),
    )
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for diagnostic in &self.0 {
            writeln!(f, "{diagnostic}")?;
        }
        Ok(())
    }
}

/// What was checked for one operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationReport {
    pub name: String,
    pub kind: &'static str,
    pub digest: String,
}

/// What was checked for one output table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputReport {
    pub table: String,
    pub digest: String,
    pub operations: Vec<OperationReport>,
}

/// A pipeline that passed every check.
pub struct Valid {
    pub loaded: ValidatedConfiguration,
    pub block: EnrichBlock,
    pub outputs: Vec<OutputReport>,
    pub warnings: Vec<Diagnostic>,
    /// The prompt, instruction and taxonomy files the block names, read.
    pub files: Files,
    /// The columns of the input, when they are known before a run.
    pub(crate) inputs: Option<crate::types::InputColumns>,
    /// The columns a table that declares no schema is typed from: `inputs`, or else what the SQL of
    /// a `transform` stage gives.
    pub(crate) typed_from: Option<crate::types::InputColumns>,
}

/// The files `validate` read for a block, by table and operation name: the text of each `prompt:`
/// (for a structured operation, its instruction files joined in order) and the approved taxonomy of
/// each smart classification that has one.
#[derive(Default)]
pub struct Files {
    pub prompts: std::collections::BTreeMap<(String, String), String>,
    pub taxonomies: std::collections::BTreeMap<(String, String), Taxonomy>,
}

/// Runs every check and returns the first failing stage's diagnostics.
pub fn check(args: &ValidateArgs) -> Result<Valid, Failure> {
    check_stage(args)
        .map(|mut valid| {
            valid.warnings = std::mem::take(&mut valid.warnings)
                .into_iter()
                .map(in_stage)
                .collect();
            valid
        })
        .map_err(|Failure(found)| Failure(found.into_iter().map(in_stage).collect()))
}

/// A refusal or a warning of the rebuilt block, as the person reads it: at the pointer of the stage,
/// not of the block, and naming the keys of the stage (`enrich.<stage>.model.pricing`).
pub(crate) fn in_stage(d: Diagnostic) -> Diagnostic {
    let path = clyote_core::transform::retarget(&d.path);
    let stage = clyote_enrich::diagnostics::stage_of_path(&path).map(str::to_owned);
    let d = Diagnostic { path, ..d };
    match stage {
        Some(stage) => d.in_stage(&stage),
        None => d,
    }
}

fn check_stage(args: &ValidateArgs) -> Result<Valid, Failure> {
    let (valid, input) = check_block(args.pipeline.as_deref(), args.stage.as_deref())?;
    let pipeline = pipeline_value(&valid.loaded);
    let mut found = clyote_enrich::check_stream_schemas(&valid.block, &pipeline, input.as_ref());
    explain_missing(&valid, &pipeline, &mut found);
    found.extend(crate::types::mismatches(
        &valid.block,
        &pipeline,
        valid.inputs.as_ref(),
    ));
    if !found.is_empty() {
        return Err(Failure(found));
    }
    require_token_limit(&valid.block)?;
    let mut valid = valid;
    valid
        .warnings
        .extend(time_limit_warning(&valid.block, None));
    Ok(valid)
}

/// The seconds a run of the stage lasts at most.
fn time_limit_seconds(block: &EnrichBlock) -> u64 {
    block
        .limits
        .as_ref()
        .and_then(|limits| limits.deadline_seconds)
        .unwrap_or_else(|| Limits::run_default().elapsed.as_secs())
}

/// The warning of a time limit a run cannot commit within. It is no refusal: a run with no row to
/// ask about succeeds within it, and so does what runs beside the stage. `to_write` is the number of
/// tables the next run has to write, where it is known.
fn time_limit_warning(block: &EnrichBlock, to_write: Option<usize>) -> Option<Diagnostic> {
    use clyote_runtime::limits::{time_limit_too_short, time_limit_too_short_for_all};
    let seconds = time_limit_seconds(block);
    let why = match to_write {
        Some(tables) => time_limit_too_short(seconds, tables),
        None => time_limit_too_short_for_all(seconds, block.outputs.len()),
    }?;
    Some(
        Diagnostic::new(
            "ENR-FIELD-INVALID",
            "pipeline",
            "/enrich/limits/deadline_seconds",
            "The time limit of the stage, enrich.<stage>.limits.deadline_seconds, is too short for a run to commit.",
        )
        .with_detail(format!("it is {why}")),
    )
}

/// Says why a table that declares no schema got none: the type of a key column is not known before
/// a run.
fn explain_missing(valid: &Valid, pipeline: &Value, found: &mut [Diagnostic]) {
    let unknown: Vec<String> = valid
        .block
        .outputs
        .iter()
        .filter(|output| {
            let table = output.table.replace('~', "~0").replace('/', "~1");
            pipeline
                .pointer(&format!("/output/stream_schemas/{table}"))
                .is_none()
        })
        .filter_map(|output| {
            let (_, keys) =
                crate::types::described_schema(&valid.block, output, valid.typed_from.as_ref())?;
            Some(format!(
                "table `{}`: the type of key column `{}` is not known before a run, so write its `schema`",
                output.table,
                keys.first()?
            ))
        })
        .collect();
    let missing = found
        .iter_mut()
        .filter(|diagnostic| diagnostic.code == "ENR-STREAM-SCHEMA-MISSING");
    for (diagnostic, detail) in missing.zip(unknown) {
        *diagnostic = diagnostic.clone().with_detail(detail);
    }
}

/// Gives each output table that declares no schema the one `describe` prints, with the key columns
/// typed from the input. A table with a key column of unknown type keeps none, and the check of
/// the schemas says so.
pub(crate) fn derive_schemas(
    loaded: &mut ValidatedConfiguration,
    block: &EnrichBlock,
    inputs: Option<&crate::types::InputColumns>,
) {
    let declared = pipeline_value(loaded);
    let Some(Value::Object(mut destination)) =
        clyote_core::destinations::destination_document(&loaded.destination_bytes)
    else {
        return;
    };
    let mut derived = Map::new();
    for output in &block.outputs {
        let table = output.table.replace('~', "~0").replace('/', "~1");
        if declared
            .pointer(&format!("/output/stream_schemas/{table}"))
            .is_some()
        {
            continue;
        }
        if let Some((schema, unknown)) = crate::types::described_schema(block, output, inputs)
            && unknown.is_empty()
        {
            derived.insert(output.table.clone(), schema);
        }
    }
    if derived.is_empty() {
        return;
    }
    let tables = destination
        .entry("stream_schemas")
        .or_insert_with(|| Value::Object(Map::new()));
    if let Value::Object(tables) = tables {
        tables.extend(derived);
    }
    if let Ok(bytes) = serde_json::to_vec(&destination) {
        loaded.destination_bytes = bytes;
    }
}

/// Every check of `check` except the output table schemas: the documents, the block of the stage
/// `stage`, the files it names. `clyote enrich describe` reads a block through this, so it describes a
/// block whose schemas are still to be written. Also returns the input columns the pipeline
/// declares, when it does.
pub(crate) fn check_block(
    pipeline: Option<&Path>,
    stage: Option<&str>,
) -> Result<(Valid, Option<BTreeSet<String>>), Failure> {
    read_block(pipeline, stage)
        .map(|(mut valid, input)| {
            valid.warnings = std::mem::take(&mut valid.warnings)
                .into_iter()
                .map(in_stage)
                .collect();
            (valid, input)
        })
        .map_err(|Failure(found)| Failure(found.into_iter().map(in_stage).collect()))
}

/// `pointer` of the rebuilt block (`/enrich/model`, `/output/stream_schemas/t`) at the stage `stage`
/// (`/enrich/<stage>/model`, `/enrich/<stage>/outputs/t/schema`). A pointer that is not in the block,
/// or is in a stage already, is returned as it is.
pub(crate) fn at_stage(stage: &str, pointer: &str) -> String {
    clyote_core::transform::shown_in(clyote_core::transform::Tool::Enrich, stage, pointer)
}

fn stage_required() -> Diagnostic {
    Diagnostic::new(
        "ENR-STAGE-REQUIRED",
        "pipeline",
        "/enrich",
        "This pipeline holds no enrich stage, so there is no stage to run. Run it with `clyote run pipeline`.",
    )
}

fn read_block(
    pipeline: Option<&Path>,
    stage: Option<&str>,
) -> Result<(Valid, Option<BTreeSet<String>>), Failure> {
    // A Pipeline document that holds no enrich stage is no document of this tool: it is reported as
    // that before the loader checks it as the extraction it is, whose refusals name nothing the person
    // asked this tool about.
    if let Some(document) = pipeline
        .and_then(|path| clyote_core::candidate::read(path).ok())
        .and_then(|bytes| clyote_core::transform::pipeline_document(&bytes))
        && clyote_core::transform::stages(&document, clyote_core::transform::Tool::Enrich)
            .is_empty()
    {
        return Err(Failure(vec![stage_required()]));
    }
    let path = pipeline;
    let mut loaded = load_documents_offline(path, stage).map_err(Failure::of)?;
    let pipeline = pipeline_value(&loaded);
    let Some(block_value) = pipeline.get("enrich") else {
        return Err(Failure(vec![stage_required()]));
    };
    if !clyote_core::destinations::runtime(&loaded.destination_type)
        .is_some_and(|runtime| runtime.opens_store())
    {
        return Err(Failure(vec![Diagnostic::new(
            clyote_core::destinations::OPERATION_UNSUPPORTED,
            "destination",
            "/type",
            "This destination type has no writer for enrichment outputs in this build or this release.",
        )]));
    }
    let mut warnings = Vec::new();
    let inputs = crate::types::input_columns(&loaded, path, block_value);
    let input: Option<BTreeSet<String>> = match &inputs {
        Some(columns) => Some(columns.keys().cloned().collect()),
        None => {
            warnings.push(
                Diagnostic::new(
                    "ENR-INPUT-SCHEMA-UNDECLARED",
                    "pipeline",
                    "/enrich/stream",
                    "The input columns are not declared offline, so operation names and `from: input.` columns were not checked against them: a run finds the rest.",
                )
                .with_detail(
                    "a view input has the columns the origin committed, which only a run can read",
                ),
            );
            None
        }
    };
    let mut block =
        clyote_enrich::parse_enrich(block_value, &pipeline, input.as_ref()).map_err(Failure)?;
    check_key_reference(&block)?;
    if block.model.pricing.is_none() {
        warnings.push(Diagnostic::new(
            "ENR-PRICING-MISSING",
            "pipeline",
            "/enrich/model/pricing",
            crate::cost::PRICING_MISSING,
        ));
    }
    let dir = loaded
        .pipeline_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("."));
    // The instruction files of analysis fields are read into the block, so digests and calls use
    // their text.
    if let Err(path) =
        clyote_enrich::resolve_instructions(&mut block, &|path| read_text(&dir, path).ok())
    {
        return Err(Failure(vec![
            Diagnostic::new(
                "ENR-PROMPT-FILE-UNREADABLE",
                "pipeline",
                "/enrich/outputs",
                "An instruction file of an analysis field cannot be read.",
            )
            .with_detail(path),
        ]));
    }
    let files = read_files(&block, &dir, &mut warnings)?;
    let outputs = reports(&block, &files);
    let typed_from = inputs
        .clone()
        .or_else(|| crate::types::planned_columns(&loaded, path));
    derive_schemas(&mut loaded, &block, typed_from.as_ref());
    Ok((
        Valid {
            loaded,
            block,
            outputs,
            warnings,
            files,
            inputs,
            typed_from,
        },
        input,
    ))
}

/// `model.api_key_secret` names a secret this build can read. The value is never shown: a person
/// may have written the key itself there.
fn check_key_reference(block: &EnrichBlock) -> Result<(), Failure> {
    let Some(reference) = &block.model.api_key_secret else {
        return Ok(());
    };
    clyote_runtime::composition::register_secret_syntaxes();
    if clyote_core::secrets::reference_is_valid(reference) {
        return Ok(());
    }
    Err(Failure(vec![
        Diagnostic::new(
            "ENR-FIELD-INVALID",
            "pipeline",
            "/enrich/model/api_key_secret",
            "The value has the wrong type or is out of range.",
        )
        .with_detail("expected a secret reference such as env:NAME, never the key itself"),
    ]))
}

/// A stage with no `budget.max_tokens` is refused: every stage that can spend has a total, so no
/// caller (the command line, a scheduler or an agent through MCP) can run one without a bound.
fn require_token_limit(block: &EnrichBlock) -> Result<(), Failure> {
    if block
        .budget
        .as_ref()
        .is_some_and(|budget| budget.max_tokens.is_some())
    {
        return Ok(());
    }
    Err(Failure(vec![
        Diagnostic::new(
            "ENR-TOKEN-LIMIT-REQUIRED",
            "pipeline",
            "/enrich/budget/max_tokens",
            "This stage sets no token total, so nothing bounds what it may spend. Set enrich.<stage>.budget.max_tokens, with an optional enrich.<stage>.budget.period (day or month).",
        )
        .with_detail("key `enrich.<stage>.budget.max_tokens`"),
    ]))
}

/// The pipeline as the engine reads it: the Pipeline document, with the `output` block that the
/// loader folded into the destination put back. The pointers of a finding are those of the rebuilt
/// block (`/output/stream_schemas/...`); [`in_stage`] shows them where the document holds the value.
pub(crate) fn pipeline_value(loaded: &ValidatedConfiguration) -> Value {
    let mut pipeline =
        clyote_core::transform::pipeline_document(&loaded.pipeline_bytes).unwrap_or(Value::Null);
    let destination = clyote_core::destinations::destination_document(&loaded.destination_bytes)
        .unwrap_or(Value::Null);
    let mut output = Map::new();
    for field in clyote_core::documents::PIPELINE_OWNED_DESTINATION_FIELDS {
        if let Some(value) = destination.get(*field) {
            output.insert((*field).to_owned(), value.clone());
        }
    }
    if let Some(object) = pipeline.as_object_mut()
        && !output.is_empty()
    {
        object
            .entry("output")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(Value::Object(existing)) = object.get_mut("output") {
            for (key, value) in output {
                match (existing.get_mut(&key), value) {
                    // A table the Pipeline gives no schema has the one derived for it.
                    (Some(Value::Object(tables)), Value::Object(more))
                        if key == "stream_schemas" =>
                    {
                        for (table, schema) in more {
                            tables.entry(table).or_insert(schema);
                        }
                    }
                    (Some(_), _) => {}
                    (None, value) => {
                        existing.insert(key, value);
                    }
                }
            }
        }
    }
    pipeline
}

/// Reads the prompt files and the taxonomy files the block names, relative to `dir`.
fn read_files(
    block: &EnrichBlock,
    dir: &Path,
    warnings: &mut Vec<Diagnostic>,
) -> Result<Files, Failure> {
    let mut files = Files::default();
    let mut failures = Vec::new();
    for output in &block.outputs {
        for operation in &output.operations {
            let at = format!(
                "/enrich/outputs/{}/operations/{}",
                output.table, operation.name
            );
            let key = (output.table.clone(), operation.name.clone());
            if let Some(prompt) = &operation.prompt {
                match read_text(dir, prompt) {
                    Err(reason) => failures.push(
                        Diagnostic::new(
                            "ENR-PROMPT-FILE-UNREADABLE",
                            "pipeline",
                            format!("{at}/prompt"),
                            "A prompt file cannot be read.",
                        )
                        .with_detail(format!("{prompt}: {reason}")),
                    ),
                    Ok(text) => match clyote_enrich::check_prompt_template(&text) {
                        Err(reason) => failures.push(
                            Diagnostic::new(
                                "ENR-PROMPT-FILE-UNREADABLE",
                                "pipeline",
                                format!("{at}/prompt"),
                                "A prompt file is not a valid MiniJinja template.",
                            )
                            .with_detail(format!("{prompt}: {reason}")),
                        ),
                        Ok(()) => {
                            files.prompts.insert(key.clone(), text);
                        }
                    },
                }
            }
            if let OperationKind::Structured { instructions, .. } = &operation.kind {
                match read_instructions(dir, instructions) {
                    Ok(text) => {
                        files.prompts.insert(key.clone(), text);
                    }
                    Err((file, reason)) => failures.push(
                        Diagnostic::new(
                            "ENR-PROMPT-FILE-UNREADABLE",
                            "pipeline",
                            format!("{at}/instructions"),
                            "An instruction file cannot be read.",
                        )
                        .with_detail(format!("{file}: {reason}")),
                    ),
                }
            }
            if let OperationKind::Classification(classification) = &operation.kind
                && let TaxonomyRef::File { path } = &classification.taxonomy
            {
                match read_taxonomy(dir, path, &at) {
                    Ok(Some(taxonomy)) => {
                        files.taxonomies.insert(key, taxonomy);
                    }
                    Ok(None) => warnings.push(
                        Diagnostic::new(
                            "ENR-TAXONOMY-NOT-APPROVED-YET",
                            "pipeline",
                            format!("{at}/taxonomy/file"),
                            "The taxonomy file does not exist yet: the classification stays null until one is approved.",
                        )
                        .with_detail(path.clone()),
                    ),
                    Err(found) => failures.extend(found),
                }
            }
        }
    }
    if failures.is_empty() {
        Ok(files)
    } else {
        Err(Failure(failures))
    }
}

/// Reads and checks one taxonomy file. `Ok(None)` when it does not exist.
fn read_taxonomy(dir: &Path, path: &str, at: &str) -> Result<Option<Taxonomy>, Vec<Diagnostic>> {
    let full = dir.join(path);
    if !full.exists() {
        return Ok(None);
    }
    let text = read_text(dir, path).map_err(|reason| {
        vec![
            Diagnostic::new(
                "ENR-TAXONOMY-FILE-UNREADABLE",
                "pipeline",
                format!("{at}/taxonomy/file"),
                "A taxonomy file cannot be read.",
            )
            .with_detail(format!("{path}: {reason}")),
        ]
    })?;
    let taxonomy = clyote_enrich::parse_taxonomy_yaml(&text).map_err(|found| {
        found
            .into_iter()
            .map(|d| d.with_detail(format!("in {path}")))
            .collect::<Vec<_>>()
    })?;
    if taxonomy.status != TaxonomyStatus::Approved {
        return Err(vec![
            Diagnostic::new(
                "ENR-TAXONOMY-DRAFT",
                "taxonomy",
                "/status",
                "The taxonomy file is a draft: `clyote enrich` classifies only with an approved taxonomy.",
            )
            .with_detail(format!("in {path}")),
        ]);
    }
    Ok(Some(taxonomy))
}

/// The instruction files of a structured operation, joined in order by a blank line. The error is the
/// first file that cannot be read, and why.
fn read_instructions(dir: &Path, files: &[String]) -> Result<String, (String, String)> {
    let mut texts = Vec::with_capacity(files.len());
    for file in files {
        texts.push(read_text(dir, file).map_err(|reason| (file.clone(), reason))?);
    }
    Ok(texts.join("\n\n"))
}

/// The text of `relative` under `dir`, at most [`MAX_FILE_BYTES`], as UTF-8. The error says why not.
fn read_text(dir: &Path, relative: &str) -> Result<String, String> {
    let path = dir.join(relative);
    let metadata = std::fs::metadata(&path).map_err(|e| e.kind().to_string())?;
    if !metadata.is_file() {
        return Err("not a file".to_owned());
    }
    if metadata.len() > MAX_FILE_BYTES {
        return Err("larger than 256 KiB".to_owned());
    }
    std::fs::read_to_string(&path).map_err(|e| e.kind().to_string())
}

fn reports(block: &EnrichBlock, files: &Files) -> Vec<OutputReport> {
    block
        .outputs
        .iter()
        .map(|output| {
            let prompt = |name: &str| {
                files
                    .prompts
                    .get(&(output.table.clone(), name.to_owned()))
                    .cloned()
            };
            let taxonomy = |name: &str| {
                files
                    .taxonomies
                    .get(&(output.table.clone(), name.to_owned()))
                    .map(Taxonomy::identity)
            };
            OutputReport {
                table: output.table.clone(),
                digest: clyote_enrich::output_digest(block, output, &prompt, &taxonomy),
                operations: output
                    .operations
                    .iter()
                    .map(|operation| OperationReport {
                        name: operation.name.clone(),
                        kind: operation.kind.name(),
                        digest: clyote_enrich::operation_digest(
                            &block.model,
                            operation,
                            prompt(&operation.name).as_deref(),
                            taxonomy(&operation.name).as_ref(),
                        ),
                    })
                    .collect(),
            }
        })
        .collect()
}

/// The `--json` report: what `clyote validate` prints for the documents, then what the enrich checks
/// found.
fn report_value(valid: &Valid) -> Value {
    let mut value = serde_json::to_value(&valid.loaded.report).expect("report serializes");
    let object = value.as_object_mut().expect("the report is an object");
    object.insert(
        "enrich".to_owned(),
        json!({
            "stream": valid.block.stream,
            "model": valid.block.model.name,
            "outputs": valid.outputs.iter().map(|output| {
                let mut entry = Map::new();
                entry.insert("table".to_owned(), json!(output.table));
                entry.insert("digest".to_owned(), json!(output.digest));
                entry.insert(
                    "operations".to_owned(),
                    json!(output.operations.iter().map(|op| json!({
                        "name": op.name,
                        "kind": op.kind,
                        "digest": op.digest,
                    })).collect::<Vec<_>>()),
                );
                Value::Object(entry)
            }).collect::<Vec<_>>(),
        }),
    );
    if !valid.warnings.is_empty() {
        object.insert(
            "warnings".to_owned(),
            serde_json::to_value(&valid.warnings).expect("diagnostics serialize"),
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
                console.out(&format!(
                    "Output {}: {} operation(s), digest {}.",
                    output.table,
                    output.operations.len(),
                    output.digest
                ));
                for operation in &output.operations {
                    console.out(&format!(
                        "  {} ({}): {}",
                        operation.name, operation.kind, operation.digest
                    ));
                }
            }
            for warning in &valid.warnings {
                console.out(&format!("Warning: {warning}"));
            }
            EXIT_SUCCESS
        }
        Err(failure) => {
            if args.json {
                console.err(&serde_json::to_string(&failure.0).expect("diagnostics serialize"));
            } else {
                console.err_raw(&failure.stderr_text());
            }
            EXIT_NOT_STARTED
        }
    }
}

/// Says before a plan or a run that the stage's time limit is too short to commit within.
/// Says that the time limit of the stage is too short for a run that has `to_write` tables to write,
/// or all of the stage's where that is not known.
pub(crate) fn warn_if_time_is_short(
    block: &EnrichBlock,
    to_write: Option<usize>,
    console: &mut dyn Console,
) {
    if let Some(warning) = time_limit_warning(block, to_write) {
        console.err(&format!("Warning: {warning}"));
    }
}

pub(crate) fn warn_if_unpriced(valid: &Valid, console: &mut dyn Console) {
    for warning in valid
        .warnings
        .iter()
        .filter(|warning| warning.code == "ENR-PRICING-MISSING")
    {
        console.err(&format!("Warning: {warning}"));
    }
}

/// The process entry of `clyote enrich validate --print-schema`: the schema the stage computes
/// for `table`, its key columns typed from the input, as one JSON object. The declared schema is
/// not checked, since this is what is written there.
pub(crate) fn print_schema(args: &ValidateArgs, table: &str) -> ExitCode {
    let mut console = Process;
    ExitCode::from(write_schema(args, table, &mut console))
}

fn write_schema(args: &ValidateArgs, table: &str, console: &mut dyn Console) -> u8 {
    let valid = match check_block(args.pipeline.as_deref(), args.stage.as_deref()) {
        Ok((valid, _)) => valid,
        Err(failure) => {
            console.err_raw(&failure.stderr_text());
            return EXIT_NOT_STARTED;
        }
    };
    let schema = valid
        .block
        .outputs
        .iter()
        .find(|output| output.table == table)
        .and_then(|output| {
            crate::types::described_schema(&valid.block, output, valid.typed_from.as_ref())
        });
    match schema {
        Some((schema, _)) => {
            console.out(&schema.to_string());
            EXIT_SUCCESS
        }
        None => {
            console.err(&format!("The stage writes no table {table}."));
            EXIT_NOT_STARTED
        }
    }
}

/// The process entry of `clyote enrich validate`.
pub fn validate(args: &ValidateArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

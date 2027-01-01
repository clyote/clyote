//! `clyote enrich propose taxonomy`: a draft taxonomy from a sample of the texts a classification reads.
//!
//! In order: the pipeline is checked offline; the classification is selected; the name and the
//! version of the draft are settled (the next one after the approved file, or 1); the draft's object
//! in the store is read, and when it is there the command stops without a call (create-only); the
//! texts are read from the input and the result cache; a deterministic sample is taken; the engine
//! maps it in chunks and merges the candidates with one reduce call; and the draft is written
//! create-only to `enrich/<pipeline>/taxonomies/<name>/v<N>.draft.yaml` in the destination's
//! store, and as a file to edit: beside the taxonomy file, or in `--out`.

use clyote_runtime::exit::EXIT_SUCCESS;
use clyote_runtime::invocation::{configured_pipeline_digest, pipeline_digest_matches};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use clyote_enrich::{
    CreateOutcome, DEFAULT_CHUNK_TOKENS, Diagnostic, EnrichBlock, MIN_CHUNK_TOKENS, Period,
    ProposeRequest, Reason, TaxonomyLockStore,
};
use clyote_runtime::limits;
use clyote_runtime::result::{Console, start_failed};
use serde_json::{Value, json};

use super::{Documents, Target, failed, file_stem, refuse, select};
use crate::models;
use crate::run::waiting;
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{self, Failure};

/// The sample size when neither the flag nor the `propose` block gives one.
const DEFAULT_SAMPLE_SIZE: u32 = 300;
/// The most labels when neither the flag nor the `propose` block gives a number.
const DEFAULT_MAX_LABELS: u32 = 20;
const DEFAULT_SEED: u64 = 0;
const SAMPLE_EMPTY: &str = "ENR-TAXONOMY-SAMPLE-EMPTY";

#[derive(clap::Args, Clone)]
pub struct ProposeArgs {
    #[command(flatten)]
    pub documents: Documents,
    /// The classification to propose for, when the pipeline has several with a taxonomy file.
    #[arg(long, value_name = "NAME")]
    pub operation: Option<String>,
    /// The taxonomy's name. Default: the name in the approved file, else the file's name.
    #[arg(id = "taxonomy_name", long = "name", value_name = "NAME")]
    pub name: Option<String>,
    /// The version of the draft. Default: the approved file's version plus one, or 1.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..))]
    pub version: Option<u32>,
    /// How many texts to sample. Default: `propose.sample_size` of the stage, else 300.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=100_000))]
    pub sample_size: Option<u32>,
    /// The seed of the sample. Default: `propose.seed` of the stage, else 0.
    #[arg(long)]
    pub seed: Option<u64>,
    /// The most labels of the draft. Default: `propose.max_labels` of the stage, else 20.
    #[arg(long, value_parser = clap::value_parser!(u32).range(2..=128))]
    pub max_labels: Option<u32>,
    /// The most input tokens of one model call: the sample is split into chunks that fit.
    #[arg(
        long,
        default_value_t = DEFAULT_CHUNK_TOKENS,
        value_parser = clap::value_parser!(u64).range(MIN_CHUNK_TOKENS..)
    )]
    pub chunk_tokens: u64,
    /// Write the draft file to edit as `v<N>.draft.yaml` in this directory (created if needed).
    /// Default: beside the taxonomy file, as `<file name>.v<N>.draft.yaml`. A file that is there is
    /// kept.
    #[arg(long = "out", value_name = "DIR")]
    pub out_dir: Option<PathBuf>,
    /// Say what would be sent to the model and what it may cost: no model call, and nothing is
    /// written.
    #[arg(long)]
    pub plan: bool,
    /// Print the result as JSON.
    #[arg(long)]
    pub json: bool,
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Where the file to edit goes: `--out`, or beside the taxonomy file, named after it.
fn draft_file(out_dir: Option<&Path>, taxonomy: &Path, version: u32) -> PathBuf {
    match out_dir {
        Some(dir) => dir.join(format!("v{version}.draft.yaml")),
        None => {
            let stem = file_stem(taxonomy.to_str().unwrap_or("taxonomy"));
            taxonomy.with_file_name(format!("{stem}.v{version}.draft.yaml"))
        }
    }
}

/// Writes `text` as `path` unless the file is there, and says whether this call wrote it.
fn write_copy(path: &Path, text: &str) -> Result<bool, String> {
    use std::io::Write;
    if let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {}", dir.display(), e.kind()))?;
    }
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => {
            file.write_all(text.as_bytes())
                .map_err(|e| format!("{}: {}", path.display(), e.kind()))?;
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(format!("{}: {}", path.display(), e.kind())),
    }
}

fn write_failed(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new(
        "ENR-TAXONOMY-WRITE-FAILED",
        "taxonomy",
        "",
        "A taxonomy or backfill file could not be written.",
    )
    .with_detail(detail)
}

/// The settings of the sample: the flags over the stage's `propose`, over the defaults.
fn settings(args: &ProposeArgs, target: &Target<'_>) -> (u32, u32, u64) {
    let block = target.classification.propose;
    (
        args.sample_size
            .or(block.map(|p| p.sample_size))
            .unwrap_or(DEFAULT_SAMPLE_SIZE),
        args.max_labels
            .or(block.map(|p| p.max_labels))
            .unwrap_or(DEFAULT_MAX_LABELS),
        args.seed.or(block.map(|p| p.seed)).unwrap_or(DEFAULT_SEED),
    )
}

/// The name and version of the draft, and the version it derives from.
fn identity(
    args: &ProposeArgs,
    target: &Target<'_>,
    approved: Option<&clyote_enrich::Taxonomy>,
) -> Result<(String, u32, Option<u32>), Failure> {
    let name = args
        .name
        .clone()
        .or_else(|| approved.map(|t| t.name.clone()))
        .unwrap_or_else(|| file_stem(target.file).to_owned());
    if !clyote_enrich::is_taxonomy_name(&name) {
        return Err(Failure(vec![
            Diagnostic::new(
                "ENR-FIELD-INVALID",
                "pipeline",
                format!(
                    "/enrich/outputs/{}/operations/{}/taxonomy/file",
                    target.table, target.operation.name
                ),
                "Expected a taxonomy name of lower-case letters, digits, hyphens and underscores: pass --name.",
            )
            .with_detail(name),
        ]));
    }
    let next = approved.map_or(1, |t| t.version.saturating_add(1));
    let version = args.version.unwrap_or(next);
    if let Some(approved) = approved
        && version <= approved.version
    {
        return Err(Failure(vec![
            Diagnostic::new(
                "ENR-TAXONOMY-VERSION-NOT-NEWER",
                "taxonomy",
                "/version",
                "The approved taxonomy file already holds this version or a newer one.",
            )
            .with_detail(format!(
                "{name}@{version}, the file has {}",
                approved.version
            )),
        ]));
    }
    Ok((name, version, approved.map(|t| t.version)))
}

/// Runs the command on `console` and returns its exit code. See the module documentation.
pub fn execute(args: &ProposeArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    let valid = match validate::check(&args.documents.validate_args()) {
        Ok(valid) => valid,
        Err(failure) => return refuse(console, json, &failure),
    };
    crate::validate::warn_if_unpriced(&valid, console);
    let loaded = &valid.loaded;
    if !pipeline_digest_matches(
        loaded.pipeline_file_sha256(),
        configured_pipeline_digest().as_deref(),
    ) {
        let code = "CLY-RUN-PIPELINE-CONFIG-MISMATCH";
        return start_failed(console, json, None, None, code, None);
    }
    crate::notice::begin(&loaded.pipeline_id, None);
    let target = match select(
        &valid.block,
        args.operation.as_deref(),
        args.name.as_deref(),
    ) {
        Ok(target) => target,
        Err(failure) => return refuse(console, json, &failure),
    };
    let approved = valid
        .files
        .taxonomies
        .get(&(target.table.to_owned(), target.operation.name.clone()));
    let (name, version, parent) = match identity(args, &target, approved) {
        Ok(found) => found,
        Err(failure) => return refuse(console, json, &failure),
    };
    let (sample_size, max_labels, seed) = settings(args, &target);
    let limits = limits::run_limits(&clyote_core::read_stage_limits(
        args.documents.pipeline.as_deref(),
        clyote_core::transform::Tool::Enrich,
        args.documents.stage.as_deref(),
    ));
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    crate::store::remember_prefix(loaded, &prefix);
    let results = match ProcessStores::open(loaded, &bucket, &prefix) {
        Ok(store) => Arc::new(ResultStore::of_stage(store, loaded, &prefix)),
        Err(code) => return start_failed(console, json, None, None, code, None),
    };
    let path = clyote_enrich::draft_path(&loaded.pipeline_id, &name, version);
    let taxonomy_file = loaded
        .pipeline_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(target.file);
    let mut result = json!({
        "pipeline": loaded.pipeline_id,
        "operation": target.operation.name,
        "name": name,
        "version": version,
        "store_object": path,
    });

    // Create-only: a draft that is there is the answer, and nothing is read or paid for.
    match TaxonomyLockStore::read(&*results, &path) {
        Err(error) => {
            return failed(console, json, write_failed(error.message));
        }
        Ok(Some(text)) => {
            result["status"] = json!("exists");
            result["calls"] = json!(0);
            if args.plan {
                return print_plan(console, json, &result);
            }
            return finish(console, args, &taxonomy_file, result, &text);
        }
        Ok(None) => {}
    }

    let _ = clyote_core::sources::warnings::take();
    let candidates = match super::candidates::collect(
        &valid,
        target.table,
        &target.operation.name,
        results.clone(),
        &limits,
        loaded
            .pipeline_dir
            .as_deref()
            .or_else(|| {
                args.documents
                    .pipeline
                    .as_deref()
                    .and_then(std::path::Path::parent)
            })
            .unwrap_or(std::path::Path::new(".")),
    ) {
        Ok(candidates) => candidates,
        Err(code) => return start_failed(console, json, None, None, code, None),
    };
    for warning in clyote_core::sources::warnings::take() {
        console.err(&format!("Warning: {warning}"));
    }
    let texts_found = candidates.len();
    let sample = clyote_enrich::sample(candidates, seed, sample_size as usize);

    let block = &valid.block;
    if args.plan {
        let estimate = match clyote_enrich::estimate_proposal(&sample, args.chunk_tokens) {
            Ok(estimate) => estimate,
            Err(diagnostic) => return refuse(console, json, &Failure(vec![diagnostic])),
        };
        result["status"] = json!("plan");
        result["host"] = json!(crate::vertex::host(
            block.model.endpoint.as_deref(),
            &block.model.location
        ));
        result["model"] = json!(target.operation.model_name(&block.model));
        result["items"] = json!(sample.items.len());
        result["sample"] = json!({
            "seed": seed,
            "size": sample.items.len(),
            "texts_found": texts_found,
            "digest": sample.digest,
        });
        result["chunks"] = json!(estimate.chunks);
        result["calls"] = json!(estimate.calls);
        result["input_tokens"] = json!(estimate.input_tokens);
        result["max_output_tokens"] = json!(estimate.max_output_tokens);
        match block.model.pricing {
            Some(pricing) => {
                result["estimated_usd"] = json!(
                    (estimate.input_tokens as f64 * pricing.input_text
                        + estimate.max_output_tokens as f64 * pricing.output)
                        / 1_000_000.0
                );
            }
            None => result["cost_unknown"] = json!(true),
        }
        // The calls and the cost are counted from estimated tokens: neither is a limit.
        result["approximate"] = json!(true);
        if let Some(ceiling) = ceiling(block) {
            result["ceiling"] = ceiling;
        }
        return print_plan(console, json, &result);
    }
    if let Some(found) = models::refused_host(block).or_else(|| models::unreadable_key(block)) {
        return refuse(console, json, &Failure(vec![validate::in_stage(found)]));
    }
    let factory = match models::factory(block) {
        Ok(factory) => factory,
        Err(_) => {
            return refuse(
                console,
                json,
                &Failure(vec![Diagnostic::new(
                    "ENR-FIELD-INVALID",
                    "pipeline",
                    "/enrich/model",
                    "The model settings do not give a Vertex endpoint: check the project, the location, the name and the endpoint.",
                )]),
            );
        }
    };
    let at = now();
    let request = ProposeRequest {
        name: &name,
        version,
        parent_version: parent,
        reason: Reason::Initial,
        max_labels,
        chunk_tokens: args.chunk_tokens,
        pipeline: &loaded.pipeline_id,
        model: target.operation.model_name(&block.model),
        thinking_budget: block.model.thinking_budget.unwrap_or(0),
        at: &at,
    };
    // The proposal spends tokens like a run does: it counts against the three limits.
    let global = match crate::ledger::open_from_env() {
        Ok(global) => global,
        Err(refusal) => {
            return refuse(
                console,
                json,
                &Failure(vec![
                    Diagnostic::new(
                        refusal.code,
                        "pipeline",
                        "",
                        "The installation's token limit cannot be applied.",
                    )
                    .with_detail(&refusal.message),
                ]),
            );
        }
    };
    // What is about to be paid for is recorded where the Pipeline's records are.
    if let Err(detail) = results.hold() {
        return failed(console, json, write_failed(detail));
    }
    let today = chrono::Utc::now().date_naive();
    let prior_tokens = match crate::spend::spent_in(
        &results,
        &loaded.pipeline_id,
        block.budget.as_ref().and_then(|budget| budget.period),
        today,
    ) {
        Ok((_, tokens)) => tokens,
        Err(detail) => return failed(console, json, write_failed(detail)),
    };
    let meter = Arc::new(clyote_enrich::Meter::new(
        block.budget.as_ref(),
        &crate::limits::stage_pointer(&loaded.pipeline_id),
        prior_tokens,
        global,
    ));
    let stop = crate::metered::StopSlot::default();
    let journal = crate::spend::Journal::new(
        results.clone(),
        &loaded.pipeline_id,
        today,
        &uuid::Uuid::new_v4().to_string(),
        false,
    );
    let mut model = crate::metered::Metered::new(factory(), meter, Box::new(journal), stop.clone());
    let draft = match clyote_enrich::propose(&mut model, &sample, &request) {
        Ok(draft) => draft,
        Err(diagnostic) if diagnostic.code == SAMPLE_EMPTY => {
            return refuse(console, json, &Failure(vec![diagnostic]));
        }
        Err(diagnostic) => {
            let stopped = stop
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            return match stopped {
                Some(stopped) => failed(console, json, stop_diagnostic(&stopped)),
                None => failed(console, json, diagnostic),
            };
        }
    };
    let text = draft.taxonomy.to_yaml();
    let status = match TaxonomyLockStore::create(&*results, &path, &text) {
        Ok(CreateOutcome::Created) => "proposed",
        // Another propose wrote it while this one paid: it stays, and this one changes nothing.
        Ok(CreateOutcome::AlreadyExists) => "exists",
        Err(error) => return failed(console, json, write_failed(error.message)),
    };
    result["status"] = json!(status);
    result["parent_version"] = json!(parent);
    result["labels"] = json!(
        draft
            .taxonomy
            .labels
            .iter()
            .map(|l| &l.id)
            .collect::<Vec<_>>()
    );
    result["sample"] = json!({
        "seed": seed,
        "size": sample.items.len(),
        "texts_found": texts_found,
        "digest": sample.digest,
    });
    result["chunks"] = json!(draft.chunks);
    result["calls"] = json!(draft.calls);
    result["count_token_calls"] = json!(draft.count_calls);
    result["cost_usd"] = json!(draft.cost_usd);
    if valid.block.model.pricing.is_none() {
        result["cost_unknown"] = json!(true);
    }
    finish(console, args, &taxonomy_file, result, &text)
}

/// The most the stage's token limit allows, in the shape of the `ceiling` of `run --plan`: the
/// limit counts the proposal with the runs of the stage.
fn ceiling(block: &EnrichBlock) -> Option<Value> {
    let budget = block.budget.as_ref()?;
    let max_tokens = budget.max_tokens?;
    let max_usd = block.model.pricing.map(|price| {
        let highest = price.input_text.max(price.input_audio).max(price.output);
        max_tokens as f64 * highest / 1_000_000.0
    });
    Some(json!({
        "max_tokens": max_tokens,
        "period": budget.period.map(Period::name),
        "max_usd": max_usd,
        "approximate": block.model.provider.is_chat(),
    }))
}

/// The ceiling as a person reads it.
fn ceiling_line(ceiling: &Value) -> String {
    let each = ceiling["period"]
        .as_str()
        .map_or(String::new(), |period| format!(" each {period}"));
    let approximate = ceiling["approximate"] == true;
    let (most, no_more) = if approximate {
        ("About", "about")
    } else {
        ("At most", "no more than")
    };
    let usd = ceiling["max_usd"].as_f64().map_or_else(
        || ". Set model.pricing to see it in USD.".to_owned(),
        |usd| format!(": {no_more} ${usd:.2} at the model's prices."),
    );
    let mut line = format!(
        "{most} {} tokens{each} for the stage, this proposal and its runs together (budget.max_tokens){usd}",
        ceiling["max_tokens"]
    );
    if approximate {
        line.push_str(
            " This provider's tokens are estimated before a call, so the total may pass the limit a little before a call is refused.",
        );
    }
    line
}

/// Prints what `--plan` found. Nothing was called and nothing was written.
fn print_plan(console: &mut dyn Console, json: bool, result: &Value) -> u8 {
    if json {
        console.out(&result.to_string());
        return EXIT_SUCCESS;
    }
    let id = format!(
        "{}@{}",
        result["name"].as_str().unwrap_or_default(),
        result["version"]
    );
    if result["status"] == "exists" {
        console.out(&format!(
            "The draft of {id} is already in the store: a proposal would call no model."
        ));
    } else {
        let cost = match result["estimated_usd"].as_f64() {
            Some(usd) => format!("about {}", crate::cost::amount(usd, false)),
            None => crate::cost::amount(0.0, true),
        };
        console.out(&format!(
            "Plan for the draft of {id}: {} of {} text(s) would go to {} at {}, in about {} call(s), {cost}.",
            result["items"],
            result["sample"]["texts_found"],
            result["model"].as_str().unwrap_or_default(),
            result["host"].as_str().unwrap_or_default(),
            result["calls"],
        ));
        if let Some(ceiling) = result.get("ceiling") {
            console.out(&ceiling_line(ceiling));
        }
    }
    console.out("Nothing was called and nothing was written.");
    EXIT_SUCCESS
}

/// The refusal of a proposal that a token limit stopped: nothing is written, and what was paid is
/// recorded.
fn stop_diagnostic(stop: &clyote_enrich::MeterStop) -> Diagnostic {
    match stop {
        clyote_enrich::MeterStop::Ledger(message) => Diagnostic::new(
            "ENR-TOKEN-LEDGER-UNREACHABLE",
            "environment",
            "/environment/CLYOTE_TOKEN_LEDGER",
            "The installation's token ledger cannot be read or written, so no model call was made.",
        )
        .with_detail(message),
        clyote_enrich::MeterStop::Limit(reached) => Diagnostic::new(
            "ENR-TOKEN-LIMIT-REACHED",
            "pipeline",
            if reached.pointer.is_empty() {
                "/environment/CLYOTE_TOKEN_LIMIT".to_owned()
            } else {
                reached.pointer.clone()
            },
            "The next model call would pass a token total, so no call was made.",
        )
        .with_detail(format!(
            "{}: {}",
            reached.level.name(),
            crate::enrich::limit_message(reached, None, chrono::Utc::now().date_naive())
        )),
        clyote_enrich::MeterStop::Call { key, used, limit } => Diagnostic::new(
            "ENR-TOKEN-LIMIT-REACHED",
            "pipeline",
            "/enrich/budget",
            "A model call would pass a per-call token limit, so no call was made.",
        )
        .with_detail(format!("call: {used} tokens against {limit}; raise {key}")),
    }
}

/// Writes the file to edit, prints the result with the command that approves it and returns the
/// exit code.
fn finish(
    console: &mut dyn Console,
    args: &ProposeArgs,
    taxonomy_file: &Path,
    mut result: Value,
    text: &str,
) -> u8 {
    let version = result["version"].as_u64().unwrap_or(0) as u32;
    let file = draft_file(args.out_dir.as_deref(), taxonomy_file, version);
    match write_copy(&file, text) {
        Ok(written) => {
            result["draft_file"] = json!(file.display().to_string());
            result["draft_file_written"] = json!(written);
        }
        Err(detail) => return failed(console, args.json, write_failed(detail)),
    }
    let stage = args
        .documents
        .stage
        .as_deref()
        .map(|stage| waiting::stage_word(args.documents.pipeline.as_deref(), stage));
    let approve = waiting::approve_command(
        args.documents.pipeline.as_deref(),
        stage.as_deref(),
        result["operation"].as_str().unwrap_or_default(),
        &file,
    );
    result["approve_command"] = json!(approve);
    if args.json {
        console.out(&result.to_string());
        return EXIT_SUCCESS;
    }
    let id = format!(
        "{}@{}",
        result["name"].as_str().unwrap_or(""),
        result["version"]
    );
    if result["status"] == "exists" {
        console.out(&format!(
            "The draft of {id} is already in the store: nothing was read and nothing was paid."
        ));
    } else {
        console.out(&format!(
            "Proposed the draft of {id}: {} label(s) from {} text(s) in {} chunk(s), {} call(s), {}.",
            result["labels"].as_array().map_or(0, Vec::len),
            result["sample"]["size"],
            result["chunks"],
            result["calls"],
            crate::cost::amount(
                result["cost_usd"].as_f64().unwrap_or(0.0),
                result["cost_unknown"] == true,
            ),
        ));
    }
    console.out(&format!(
        "Store object: {}",
        result["store_object"].as_str().unwrap_or("")
    ));
    console.out(&format!("Draft file: {}", file.display()));
    // The line for a person names the Pipeline as they do; the result keeps the file.
    let approve = waiting::approve_command(
        waiting::shown(args.documents.pipeline.as_deref()).as_deref(),
        stage.as_deref(),
        result["operation"].as_str().unwrap_or_default(),
        &file,
    );
    console.out(&format!("Edit it, then approve it: {approve}"));
    EXIT_SUCCESS
}

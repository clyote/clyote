//! `run --plan`: what the run would extract, which stages it would run, and the most the enrich
//! stages may cost. It checks each stage offline as a run does, asks a kind that calls a model
//! what it would call, and writes nothing.

use std::process::{Command, Stdio};

use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{SourceSyncMode, WriteMode, stream_label};
use clyote_core::transform::Step;
use clyote_runtime::exit::EXIT_SUCCESS;
use clyote_runtime::pipeline_arg::Part;
use clyote_runtime::result::Console;
use serde_json::{Value, json};

use super::kind::{self, Ceiling};
use super::verbs::child;
use super::{Stages, check, name, quoted, refuse};
use crate::commands::run::{RunArgs, RunHost};

/// What the plan says of one stage.
struct Planned<'a> {
    step: &'a Step,
    /// Whether this run, with these options, would run it.
    runs: bool,
    ceiling: Option<Ceiling>,
    /// The host the rows go to, when a run of the stage sends them out.
    host: Option<String>,
    /// What of each row goes there, as the stage's own description lists it.
    sends: Vec<String>,
    /// Where the stage writes, when it names a destination of its own.
    destination: Option<Own<'a>>,
    /// What the kind counted over the rows committed now: its text, or its JSON object.
    estimate: Option<Result<String, i32>>,
}

/// The destination a stage names for itself, as the Pipeline writes it: its type, and the bucket
/// or the path in it, with the word for which of the two it is.
struct Own<'a> {
    kind: &'a str,
    place: Option<(&'static str, &'a str)>,
}

impl<'a> Own<'a> {
    /// The `destination` of the stage `block`; `None` for a stage that writes where the Pipeline
    /// does.
    fn of(block: &'a Value) -> Option<Self> {
        let destination = block.get("destination")?;
        Some(Self {
            kind: destination.get("manifest")?.as_str()?,
            place: ["bucket", "path"].into_iter().find_map(|key| {
                let value = destination.get("config")?.get(key)?.as_str()?;
                Some((key, value))
            }),
        })
    }

    fn line(&self) -> String {
        match self.place {
            Some((key, value)) => format!("It writes to {}, {key} {value}.", self.kind),
            None => format!("It writes to {}.", self.kind),
        }
    }

    fn json(&self) -> Value {
        let mut value = json!({"type": self.kind});
        if let Some((key, place)) = self.place {
            value[key] = json!(place);
        }
        value
    }
}

pub(super) fn plan(
    stages: &Stages,
    args: &RunArgs,
    console: &mut dyn Console,
    host: &RunHost<'_>,
) -> u8 {
    let pipeline = args
        .pipeline
        .as_deref()
        .expect("stages were read from a Pipeline");
    let document = match clyote_core::read_document_value(pipeline, "pipeline") {
        Ok(document) => clyote_core::settings::written_beside(pipeline, document),
        Err(failure) => {
            console.err(failure.stderr_text().trim_end());
            return refuse(console, args, host, "configuration_invalid");
        }
    };
    let mut planned = Vec::new();
    let listed: Vec<&Step> = stages.listed(args).collect();
    for step in listed {
        let program = match check(step, pipeline) {
            Ok(program) => program,
            Err((code, message)) => {
                console.err(&message);
                return refuse(console, args, host, code);
            }
        };
        let kind = kind::of(step.tool);
        let block = &document[step.tool.key()][step.id.as_str()];
        let estimate = kind.plan.map(|command| {
            let mut child = child(step, &program, command, pipeline);
            if args.json {
                child.arg("--json");
            }
            if !args.backfill.is_empty() {
                child.arg("--backfill").arg(args.backfill.join(","));
            }
            match super::wait(&mut child, host.cancellation) {
                Ok(output) if output.status.success() => {
                    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
                }
                Ok(output) => Err(output.status.code().unwrap_or(-1)),
                Err(error) => {
                    console.err(&format!("{} could not be started: {error}", name(step)));
                    Err(-1)
                }
            }
        });
        // Only a kind that calls a model sends rows out; its own description says where and what.
        let (host, sends) = if kind.costs_money {
            sent_to(&mut child(step, &program, kind.show, pipeline))
        } else {
            (None, Vec::new())
        };
        planned.push(Planned {
            step,
            runs: stages.runs(step, args),
            ceiling: (kind.ceiling)(block),
            host,
            sends,
            destination: Own::of(block),
            estimate,
        });
    }
    let extraction = stages.extracts(args).then_some(&document);
    // What `parallel` still reads or writes one at a time, when the plan extracts.
    let held = extraction.and_then(|_| {
        let asked = crate::commands::parallel::asked(Some(pipeline), args.parallel)?;
        let mut loaded = crate::commands::load_selected_pipeline(Some(pipeline)).ok()?;
        crate::commands::parallel::apply(&mut loaded, asked)
    });
    let held = held.as_ref().map(|held| held.text.as_str());
    let kept = crate::commands::validate::kept_rows_notice(&document, |id| {
        planned.iter().any(|planned| planned.step.id == id)
    });
    // What the extraction protects and which rows it reads, also where the plan names no
    // extraction step (`files`).
    let protected = (args.parts.is_empty() || args.parts.contains(&Part::Extract))
        .then(|| crate::commands::load_selected_pipeline(Some(pipeline)).ok())
        .flatten();
    let id = document["id"].as_str().unwrap_or_default();
    if args.json {
        let mut value = as_json(id, extraction, &planned);
        if let Some(text) = held {
            value["parallel_notice"] = json!(text);
        }
        if let Some(text) = kept {
            value["kept_rows_notice"] = json!(text);
        }
        if let Some(loaded) = &protected {
            crate::commands::protected::mark(&mut value, loaded);
            crate::commands::filtered::mark(&mut value, loaded);
        }
        crate::commands::notify::mark(&mut value, &document, protected.as_ref());
        console.out(&value.to_string());
    } else {
        let shown = quoted(args.shown_pipeline.as_deref().unwrap_or(pipeline));
        for line in as_text(id, &shown, extraction, held, &planned) {
            console.out(&line);
        }
        for line in protected.iter().flat_map(whole_table_lines) {
            console.out(&line);
        }
        if let Some(text) = kept {
            console.out(&format!("Notice: {text}"));
        }
        let lines = protected
            .as_ref()
            .map(crate::commands::protected::lines)
            .unwrap_or_default();
        for line in &lines {
            console.out(line);
        }
        if !lines.is_empty() {
            console.out(crate::commands::protected::UNCHANGED_ROWS);
        }
        for line in crate::commands::notify::lines(&document, protected.as_ref()) {
            console.out(&line);
        }
        for line in protected.iter().flat_map(crate::commands::filtered::lines) {
            console.out(&line);
        }
    }
    EXIT_SUCCESS
}

/// One line for each stream whose every run reads the whole table it writes: `append_deduped`
/// into files. It names no size: the plan does not read the destination.
fn whole_table_lines(loaded: &ValidatedConfiguration) -> Vec<String> {
    let kind = loaded.destination_type.as_str();
    let destination = loaded.plan.destination();
    if !matches!(kind, "local" | "gcs" | "s3" | "azure_blob")
        || destination.is_some_and(|to| to.compact_every_runs > 1)
    {
        return Vec::new();
    }
    let planned = loaded.plan.selected_destination_write_modes();
    loaded
        .plan
        .selected_stream_descriptors()
        .iter()
        .enumerate()
        .filter(|(at, stream)| {
            let mode = destination.map_or_else(
                || planned.get(*at).copied(),
                |to| Some(to.write_mode_of(stream.source_index)),
            );
            stream.source_mode == SourceSyncMode::Incremental
                && mode == Some(WriteMode::AppendDeduped)
        })
        .map(|(_, stream)| {
            format!(
                "{}: each run reads the whole table to keep one row per key.",
                stream_label(&stream.stream_key)
            )
        })
        .collect()
}

/// The host the description of a stage names for its model, and what it sends there, as far as
/// `describe` could give them.
fn sent_to(describe: &mut Command) -> (Option<String>, Vec<String>) {
    let description: Value = describe
        .arg("--json")
        .stderr(Stdio::null())
        .output()
        .ok()
        .and_then(|output| serde_json::from_slice(&output.stdout).ok())
        .unwrap_or_default();
    let host = description
        .pointer("/stages/0/model/host")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let sends = description
        .pointer("/stages/0/sends")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|sent| Some(sent.as_str()?.to_owned()))
        .collect();
    (host, sends)
}

/// The streams the extraction reads, each with its sync mode.
fn streams(document: &Value) -> Vec<(&str, &str)> {
    document["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            Some((
                stream["name"].as_str()?,
                stream["sync_mode"].as_str().unwrap_or("full_refresh"),
            ))
        })
        .collect()
}

fn as_json(id: &str, extraction: Option<&Value>, planned: &[Planned<'_>]) -> Value {
    let extraction = extraction.map(|document| {
        json!({
            "source": document["source"]["manifest"],
            "destination": document["destination"]["manifest"],
            "write_mode": document["output"]["write_mode"],
            "streams": streams(document)
                .into_iter()
                .map(|(name, sync_mode)| json!({"name": name, "sync_mode": sync_mode}))
                .collect::<Vec<_>>(),
        })
    });
    let stages: Vec<Value> = planned
        .iter()
        .map(|planned| {
            let mut entry = json!({
                "stage": planned.step.id,
                "tool": planned.step.tool.key(),
                "runs": planned.runs,
            });
            if let Some(host) = &planned.host {
                entry["host"] = json!(host);
            }
            if !planned.sends.is_empty() {
                entry["sends"] = json!(planned.sends);
            }
            if let Some(ceiling) = &planned.ceiling {
                entry["ceiling"] = ceiling.json();
            }
            if let Some(destination) = &planned.destination {
                entry["destination"] = destination.json();
            }
            match &planned.estimate {
                Some(Ok(text)) => entry["estimate"] = super::answer(text.as_bytes()),
                Some(Err(code)) => entry["estimate_exit_code"] = json!(code),
                None => {}
            }
            entry
        })
        .collect();
    json!({"plan": true, "pipeline": id, "extraction": extraction, "stages": stages})
}

fn as_text(
    id: &str,
    shown: &str,
    extraction: Option<&Value>,
    held: Option<&str>,
    planned: &[Planned<'_>],
) -> Vec<String> {
    let mut lines = vec![format!(
        "Plan for {id}. Nothing is written and no model is called."
    )];
    if let Some(document) = extraction {
        let manifest = |block: &str| {
            document[block]["manifest"]
                .as_str()
                .unwrap_or("the document's own block")
        };
        lines.push(format!(
            "Extraction: from {} to {}.",
            manifest("source"),
            manifest("destination")
        ));
        for (stream, sync_mode) in streams(document) {
            lines.push(format!("  {stream} ({sync_mode})"));
        }
    }
    if let Some(held) = held {
        lines.push(format!("Notice: {held}"));
    }
    for planned in planned {
        let calls_a_model = planned.ceiling.is_some();
        let runs = match (planned.runs, calls_a_model) {
            (true, false) => "runs; calls no model".to_owned(),
            (true, true) => "runs; calls a model".to_owned(),
            (false, _) => "runs only with --with-enrich".to_owned(),
        };
        lines.push(format!("{}: {runs}.", name(planned.step)));
        if let Some(destination) = &planned.destination {
            lines.push(format!("  {}", destination.line()));
        }
        if let Some(host) = &planned.host {
            lines.push(format!("  Its rows go to {host}."));
        }
        if !planned.sends.is_empty() {
            lines.push(format!("  Sent of each row: {}.", planned.sends.join(", ")));
        }
        if let Some(ceiling) = &planned.ceiling {
            lines.push(format!("  {}", ceiling.line()));
        }
        match &planned.estimate {
            Some(Ok(text)) => {
                lines.push(
                    "  Over the rows committed now, not the ones this run would extract:".to_owned(),
                );
                lines.extend(text.lines().map(|line| format!("    {line}")));
            }
            Some(Err(_)) => lines.push(format!(
                "  Its calls cannot be counted yet: see the message above, or run `{} run {shown}.extract` first.",
                clyote_core::product::binary::CLI
            )),
            None => {}
        }
    }
    lines
}

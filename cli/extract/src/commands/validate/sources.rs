//! What `validate` says of `settings.yaml`: which file gave each value the Pipeline can take from
//! it and that is not a built-in default.
use std::path::Path;

use clyote_core::product::env;
use clyote_core::settings::{self, Settings};
use clyote_core::transform::{Tool, stages};
use serde_json::{Value, json};

/// The word for a value the environment gave.
const ENVIRONMENT: &str = "environment";

/// Where the values of one Pipeline come from. There is one only beside a `settings.yaml`.
pub(super) struct Sources {
    file: String,
    values: Vec<(String, String)>,
    not_applied: Vec<String>,
}

/// The sources of the Pipeline at `pipeline`, `None` without a usable `settings.yaml` beside it.
pub(super) fn of(pipeline: &Path) -> Option<Sources> {
    let settings = settings::of_pipeline(pipeline).ok().flatten()?;
    let document = clyote_core::read_document_value(pipeline, "pipeline").ok()?;
    let name = pipeline.file_name().map_or_else(
        || "Pipeline".to_owned(),
        |name| name.to_string_lossy().into_owned(),
    );
    Some(read(&settings, &document, &name, |variable| {
        std::env::var(variable)
            .ok()
            .filter(|value| !value.trim().is_empty())
    }))
}

fn read(
    settings: &Settings,
    document: &Value,
    pipeline: &str,
    environment: impl Fn(&str) -> Option<String>,
) -> Sources {
    let mut sources = Sources {
        file: settings.path().display().to_string(),
        values: Vec::new(),
        not_applied: Vec::new(),
    };
    let mut blocks = vec![("control".to_owned(), "/destination".to_owned())];
    let mut enriches = false;
    for tool in Tool::ALL {
        for stage in stages(document, tool) {
            enriches |= tool == Tool::Enrich;
            blocks.push((
                format!("control of stage {}", stage.id),
                format!("/{}/{}/destination", tool.key(), stage.id),
            ));
        }
    }
    for (label, pointer) in blocks {
        let Some(block) = document.pointer(&pointer) else {
            continue;
        };
        sources.control(settings, block, label, pipeline, &environment);
    }
    if document.get("notify").is_some() {
        sources.value("notify", pipeline);
    } else if settings.notify().is_some() {
        sources.value("notify", settings::FILE);
    }
    if environment(env::LOG_LEVEL).is_some() || environment(env::QUIET).as_deref() == Some("1") {
        sources.value("log.level", ENVIRONMENT);
    } else if settings.log_level().is_some() {
        sources.value("log.level", settings::FILE);
    }
    if settings.log_format().is_some() {
        sources.value("log.format", settings::FILE);
    }
    if settings.expiry_notice_days().is_some() {
        sources.value("secrets.expiry_notice_days", settings::FILE);
    }
    for (label, variable, in_file) in [
        (
            "resources.instance_memory_bytes",
            env::INSTANCE_MEMORY_BYTES,
            settings.instance_memory_bytes().is_some(),
        ),
        (
            "resources.dedup_spill_dir",
            env::DEDUP_SPILL_DIR,
            settings.dedup_spill_dir().is_some(),
        ),
    ] {
        if environment(variable).is_some() {
            sources.value(label, ENVIRONMENT);
        } else if in_file {
            sources.value(label, settings::FILE);
        }
    }
    for (label, in_file) in [
        ("serve.bind", settings.serve_bind().is_some()),
        ("serve.port", settings.serve_port().is_some()),
        (
            "serve.max_active_runs",
            settings.serve_max_active_runs().is_some(),
        ),
    ] {
        if in_file {
            sources.value(label, settings::FILE);
        }
    }
    let endpoints = [
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
        "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
    ];
    if endpoints.iter().any(|name| environment(name).is_some()) {
        sources.value("telemetry.endpoint", ENVIRONMENT);
    } else if settings.telemetry_endpoint().is_some() {
        sources.value("telemetry.endpoint", settings::FILE);
    }
    if enriches {
        for (label, variable) in [
            ("enrich.token_limit", env::TOKEN_LIMIT),
            ("enrich.token_limit_period", env::TOKEN_LIMIT_PERIOD),
            ("enrich.token_ledger", env::TOKEN_LEDGER),
        ] {
            if environment(variable).is_some() {
                sources.value(label, ENVIRONMENT);
            } else if settings.token_variable(variable).is_some() {
                sources.value(label, settings::FILE);
            }
        }
    }
    sources
}

impl Sources {
    fn value(&mut self, label: impl Into<String>, from: &str) {
        self.values.push((label.into(), from.to_owned()));
    }

    /// The `control` of one `destination` block of the Pipeline.
    fn control(
        &mut self,
        settings: &Settings,
        block: &Value,
        label: String,
        pipeline: &str,
        environment: &impl Fn(&str) -> Option<String>,
    ) {
        let Some(manifest) = block.get("manifest").and_then(Value::as_str) else {
            return;
        };
        let destination_type = clyote_core::destinations::catalog_entry(manifest)
            .map_or_else(|| manifest.to_owned(), |entry| entry.connector);
        let warehouse =
            clyote_core::destinations::registered(&destination_type).is_some_and(|registration| {
                registration
                    .contract
                    .configured_control_bucket_type()
                    .is_some()
            });
        if block.pointer("/config/control").is_some() {
            self.value(label, pipeline);
            return;
        }
        if warehouse && environment(env::CONTROL_BUCKET).is_some() {
            self.value(label.clone(), ENVIRONMENT);
        }
        if settings.control().is_none() {
            return;
        }
        if settings::control_applies_to(&destination_type) {
            self.value(label, settings::FILE);
            return;
        }
        let line = format!(
            "control of {} does not apply to a {destination_type} destination: {}",
            settings::FILE,
            settings::control_not_applied(&destination_type)
        );
        if !self.not_applied.contains(&line) {
            self.not_applied.push(line);
        }
    }

    /// The lines of a text report.
    pub(super) fn lines(&self) -> Vec<String> {
        let mut lines = vec![format!("Shared settings: {}", self.file)];
        lines.extend(
            self.values
                .iter()
                .map(|(label, from)| format!("From {from}: {label}")),
        );
        lines.extend(
            self.not_applied
                .iter()
                .map(|line| format!("Notice: {line}")),
        );
        lines
    }

    /// The `settings` key of a JSON report.
    pub(super) fn json(&self) -> Value {
        let values: serde_json::Map<String, Value> = self
            .values
            .iter()
            .map(|(label, from)| (label.clone(), json!(from)))
            .collect();
        json!({"file": self.file, "values": values, "not_applied": self.not_applied})
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/validate/sources/tests.rs"]
mod tests;

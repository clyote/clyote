//! The `notify` key of a Pipeline: whom to tell that a run failed, succeeded again or met a
//! changed schema. It is about the Pipeline, not about what a run reads or writes, so no merged
//! value and no digest of one holds it. Only parsing, refusal and description live here; the
//! command line sends.
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::secrets::{EnvSyntax, SecretSyntax, names_reserved_variable};
use serde_json::{Value, json};

/// The Pipeline key.
pub const KEY_FIELD: &str = "notify";

/// The most targets one Pipeline lists.
pub const MAX_TARGETS: usize = 8;

const TARGET_FIELDS: [&str; 2] = ["url", "on"];

/// What a target is told of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    /// A run failed, or could not start.
    Failure,
    /// The first success after a failure.
    Recovery,
    /// A run met a change of a stream's schema.
    SchemaChange,
}

impl Event {
    pub const ALL: [Self; 3] = [Self::Failure, Self::Recovery, Self::SchemaChange];

    /// The name a Pipeline and a notice write.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Failure => "failure",
            Self::Recovery => "recovery",
            Self::SchemaChange => "schema_change",
        }
    }
}

/// One target of `notify`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    /// The secret reference of the address, never the address.
    pub url: String,
    pub on: Vec<Event>,
}

impl Target {
    pub fn wants(&self, event: Event) -> bool {
        self.on.contains(&event)
    }
}

/// The targets of a Pipeline as written. An entry that `validate` refuses is left out, so a
/// caller that read the file itself never sends to a literal address.
pub fn targets(pipeline: &Value) -> Vec<Target> {
    pipeline
        .get(KEY_FIELD)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .take(MAX_TARGETS)
        .filter_map(|entry| {
            let url = entry.get("url")?.as_str().filter(|url| is_reference(url))?;
            Some(Target {
                url: url.to_owned(),
                on: events(entry)?,
            })
        })
        .collect()
}

/// `[{url, on}]` of a JSON report, `None` for a Pipeline that notifies nobody.
pub fn described(pipeline: &Value) -> Option<Value> {
    let targets: Vec<Value> = targets(pipeline)
        .into_iter()
        .map(|target| {
            let on: Vec<&str> = target.on.iter().map(|event| event.name()).collect();
            json!({"url": target.url, "on": on})
        })
        .collect();
    (!targets.is_empty()).then_some(Value::Array(targets))
}

/// The lines of a text report, one for each target.
pub fn lines(pipeline: &Value) -> Vec<String> {
    targets(pipeline)
        .into_iter()
        .map(|target| {
            let on: Vec<&str> = target.on.iter().map(|event| event.name()).collect();
            format!("Notify {} on: {}", target.url, on.join(", "))
        })
        .collect()
}

/// An address holds a token, so it is only ever named: `env:NAME` or another secret reference.
fn is_reference(url: &str) -> bool {
    !url.contains("://")
        && !names_reserved_variable(url)
        && (EnvSyntax.parses(url) || crate::secret_paths::valid_secret_reference(url))
}

/// The events of one entry: `failure` when `on` is missing or empty, `None` when it is wrong.
fn events(entry: &Value) -> Option<Vec<Event>> {
    let list = match entry.get("on") {
        None | Some(Value::Null) => return Some(vec![Event::Failure]),
        Some(value) => value.as_array()?,
    };
    let mut on = Vec::new();
    for value in list {
        let event = Event::ALL
            .into_iter()
            .find(|event| value.as_str() == Some(event.name()))
            .filter(|event| !on.contains(event))?;
        on.push(event);
    }
    if on.is_empty() {
        on.push(Event::Failure);
    }
    Some(on)
}

/// Refuses a `notify` block that is not a list of targets, a literal address and an unknown
/// event. No message repeats what the file holds.
pub(crate) fn validate(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    let Some(value) = pipeline.get(KEY_FIELD) else {
        return;
    };
    let entries = value
        .as_array()
        .filter(|entries| (1..=MAX_TARGETS).contains(&entries.len()));
    let Some(entries) = entries else {
        errors.push(invalid(
            format!("/{KEY_FIELD}"),
            "notify is a list of 1 to 8 targets, each with url and, optionally, on.",
        ));
        return;
    };
    for (index, entry) in entries.iter().enumerate() {
        let at = format!("/{KEY_FIELD}/{index}");
        if !entry.is_object() {
            errors.push(invalid(at, "A notify target is a mapping with url and on."));
            continue;
        }
        crate::document::reject_unknown_fields(entry, "pipeline", &at, &TARGET_FIELDS, errors);
        if events(entry).is_none() {
            errors.push(invalid(
                format!("{at}/on"),
                "on is a list of failure, recovery and schema_change, each at most once.",
            ));
        }
        let url_at = format!("{at}/url");
        let Some(url) = entry.get("url").and_then(Value::as_str) else {
            errors.push(invalid(
                url_at,
                "A notify target needs url: a secret, such as env:NAME.",
            ));
            continue;
        };
        let (code, message) = if url.contains("://") {
            (
                "CLY-INLINE-SECRET",
                "A notify url is a credential: give a secret, such as env:NAME, not the address.",
            )
        } else if names_reserved_variable(url) {
            (
                "CLY-SECRET-ENV-RESERVED",
                "A secret given as env: may not name a serve token variable.",
            )
        } else if !is_reference(url) {
            (
                "CLY-SECRET-REFERENCE-INVALID",
                "A notify url is not a secret of any backend this build supports; an environment variable is env:NAME.",
            )
        } else {
            continue;
        };
        errors.push(diagnostic(code, "pipeline", url_at, message));
    }
}

fn invalid(path: String, message: &'static str) -> Diagnostic {
    diagnostic("CLY-PIPELINE-FIELD-INVALID", "pipeline", path, message)
}

#[cfg(test)]
#[path = "../tests/unit/notify/tests.rs"]
mod tests;

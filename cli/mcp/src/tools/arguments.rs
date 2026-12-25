//! What a tool takes: the kinds of its arguments, and the check of the arguments of one call.
use std::ffi::OsString;

use serde_json::{Map, Value};

use super::{Tool, WRITE, run_spends};
use crate::confine::{ARGUMENT_INVALID, Refusal, Use};

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    /// A path inside the working directory.
    Path,
    /// A confined output path, which need not exist yet.
    OutputPath,
    /// The bundle directory for a catalog or creation command.
    Bundle,
    /// A serve project and all its listed Pipelines.
    ServeProject,
    /// A positional value that is a name or a file, as the command takes it. A file is confined
    /// like a [`Kind::Path`].
    NameOrFile,
    /// A repeatable CLI flag; secret flags accept references only.
    TextList {
        secrets: bool,
    },
    Boolean,
    /// A Pipeline document inside the working directory, used as `Use` says. The guard follows
    /// the documents it links and checks them against the lists of the server.
    Pipeline(Use),
    /// The typed confirmation of a tool that deletes or resets: any value reaches the guard, which
    /// accepts one text only.
    Confirm,
    Text,
    /// A list of 1 to `max` texts: an option that may be given several times.
    Texts {
        max: usize,
    },
    /// A list of 1 to `max` Pipelines, each its id or its file: each is checked like the
    /// [`Kind::Pipeline`] of the call.
    Pipelines {
        max: usize,
    },
    Integer {
        min: u64,
        max: u64,
    },
    Choice(&'static [&'static str]),
}

pub(crate) struct Property {
    pub(crate) name: &'static str,
    pub(crate) kind: Kind,
    pub(super) required: bool,
    pub(super) description: &'static str,
}

pub(super) const fn required(
    name: &'static str,
    kind: Kind,
    description: &'static str,
) -> Property {
    Property {
        name,
        kind,
        required: true,
        description,
    }
}

pub(super) const fn optional(
    name: &'static str,
    kind: Kind,
    description: &'static str,
) -> Property {
    Property {
        name,
        kind,
        required: false,
        description,
    }
}

/// The arguments of one call, checked against the tool's properties.
pub(crate) struct Arguments<'a>(pub(super) &'a Map<String, Value>);

pub(crate) fn pointer(name: &str) -> String {
    format!("/arguments/{name}")
}

impl<'a> Arguments<'a> {
    pub(super) fn checked(tool: &Tool, arguments: &'a Map<String, Value>) -> Result<Self, Refusal> {
        let invalid =
            |name: &str, message: String| Refusal::new(ARGUMENT_INVALID, &pointer(name), message);
        for name in arguments.keys() {
            if !tool.properties.iter().any(|property| property.name == name) {
                return Err(invalid(
                    name,
                    format!("`{}` takes no such argument.", tool.name),
                ));
            }
        }
        for property in tool.properties {
            let Some(value) = arguments.get(property.name) else {
                // The guard refuses a missing `confirm` with its own code.
                if property.required && !matches!(property.kind, Kind::Confirm) {
                    return Err(invalid(
                        property.name,
                        "The argument is required.".to_owned(),
                    ));
                }
                continue;
            };
            match property.kind {
                Kind::Confirm => {}
                Kind::Boolean if value.is_boolean() => {}
                Kind::Boolean => {
                    return Err(invalid(property.name, "A boolean is expected.".into()));
                }
                Kind::TextList { secrets } => {
                    let valid = value.as_array().is_some_and(|items| {
                        items.iter().all(|item| {
                            item.as_str().is_some_and(|text| {
                                !text.is_empty()
                                    && !text.contains('\0')
                                    && (!secrets
                                        || text.split_once('=').is_some_and(|(key, reference)| {
                                            !key.is_empty()
                                                && (reference.starts_with("env:")
                                                    || reference.starts_with("projects/"))
                                                && clyote_core::execution::valid_secret_reference(
                                                    reference,
                                                )
                                        }))
                            })
                        })
                    });
                    if !valid {
                        return Err(invalid(
                            property.name,
                            if secrets {
                                "Supply NAME=REFERENCE entries with explicit env: or projects/ references."
                            } else {
                                "Supply a list of non-empty strings."
                            }
                            .into(),
                        ));
                    }
                }
                Kind::Path
                | Kind::OutputPath
                | Kind::Bundle
                | Kind::ServeProject
                | Kind::NameOrFile
                | Kind::Pipeline(_)
                | Kind::Text => match value.as_str() {
                    Some(text) if !text.is_empty() && !text.contains('\0') => {}
                    _ => {
                        return Err(invalid(
                            property.name,
                            "A non-empty string is expected.".to_owned(),
                        ));
                    }
                },
                Kind::Texts { max } | Kind::Pipelines { max } => {
                    let valid = value.as_array().is_some_and(|items| {
                        (1..=max).contains(&items.len())
                            && items.iter().all(|item| {
                                item.as_str()
                                    .is_some_and(|text| !text.is_empty() && !text.contains('\0'))
                            })
                    });
                    if !valid {
                        return Err(invalid(
                            property.name,
                            format!("A list of 1 to {max} non-empty strings is expected."),
                        ));
                    }
                }
                Kind::Integer { min, max } => match value.as_u64() {
                    Some(number) if (min..=max).contains(&number) => {}
                    _ => {
                        return Err(invalid(
                            property.name,
                            format!("An integer from {min} to {max} is expected."),
                        ));
                    }
                },
                Kind::Choice(choices) => {
                    if !value.as_str().is_some_and(|text| choices.contains(&text)) {
                        return Err(invalid(
                            property.name,
                            format!("One of {choices:?} is expected."),
                        ));
                    }
                }
            }
        }
        // The published manifest is taken as it is.
        if tool.name == "create_manifest" && arguments.contains_key("from_registry") {
            if arguments.contains_key(WRITE) {
                return Err(invalid(
                    WRITE,
                    "Not with `from_registry`: it always writes.".into(),
                ));
            }
            for other in [
                "stream",
                "records_path",
                "primary_key",
                "param",
                "header",
                "auth",
                "auth_header",
                "auth_param",
                "documentation",
            ] {
                if arguments.contains_key(other) {
                    return Err(invalid(other, "Not with `from_registry`.".into()));
                }
            }
        }
        if tool.name == "publish_config"
            && arguments.contains_key("version")
            && arguments.contains_key("dir")
        {
            return Err(invalid("dir", "Not with `version`.".into()));
        }
        // What a command takes only beside another argument.
        let needs: &[(&str, &str)] = match tool.name {
            "sample" => &[
                ("state", "all"),
                ("max_returned_records", "all"),
                ("input", "stage"),
            ],
            // A Pipeline has its own values.
            "detect_pagination" | "infer_schema" => {
                &[("source_value", "manifest"), ("source_secret", "manifest")]
            }
            "run" => &[("backfill", "stage")],
            // A stage belongs to a Pipeline.
            "validate" => &[("stage", "pipeline")],
            "ops_clean" => &[("keep", "cache"), ("retention_days", "cache")],
            // `--from-plan` takes what the plan file says.
            "ops_repartition" => &[("stream", "out"), ("timeout_seconds", "out")],
            _ => &[],
        };
        for (argument, other) in needs {
            if arguments.contains_key(*argument)
                && matches!(arguments.get(*other), None | Some(Value::Bool(false)))
            {
                return Err(invalid(argument, format!("Give it with `{other}`.")));
            }
        }
        // A manifest that exists is replaced only by a call that writes one.
        let writing = |name| arguments.get(name) == Some(&Value::Bool(true));
        if tool.name == "create_manifest"
            && arguments.contains_key("force")
            && !writing(WRITE)
            && !writing("from_registry")
        {
            return Err(invalid(
                "force",
                "Give it with `write` or `from_registry`.".into(),
            ));
        }
        // A stage reads rows already committed, or its input file: as the command, it takes neither
        // the pages nor the whole read of the source.
        if tool.name == "sample" && arguments.contains_key("stage") {
            for other in ["pages", "all"] {
                if !matches!(arguments.get(other), None | Some(Value::Bool(false))) {
                    return Err(invalid(other, "Not with `stage`.".into()));
                }
            }
        }
        // `run` takes one part, and what the call may read is judged from that part.
        if tool.name == "run" && arguments.contains_key("stage") && arguments.contains_key("step") {
            return Err(invalid("step", "Not with `stage`.".into()));
        }
        // Without `confirm` the call is answered with the plan, which spends nothing.
        if tool.name == "run"
            && run_spends(|name| arguments.get(name))
            && arguments.get("plan") != Some(&Value::Bool(true))
            && arguments.contains_key("confirm")
            && !arguments.contains_key("max_runs")
        {
            return Err(invalid(
                "max_runs",
                "Required with `with_enrich` or `step: enrich`: the number of runs that may spend is given, never assumed.".into(),
            ));
        }
        if tool.name == "ops_clean" && arguments.get("cache") == Some(&Value::Bool(true)) {
            for name in ["files", "timeout_seconds"] {
                if arguments.contains_key(name) {
                    return Err(invalid(name, "Not taken with `cache`.".to_owned()));
                }
            }
        }
        // A start over is of the whole Pipeline, and a reset is of one stream.
        if tool.name == "reset_state" {
            let start_over = arguments.get("start_over") == Some(&Value::Bool(true));
            if start_over == arguments.contains_key("stream") {
                let message = if start_over {
                    "Not with `start_over`, which starts the whole Pipeline over."
                } else {
                    "Required without `start_over`."
                };
                return Err(invalid("stream", message.into()));
            }
        }
        if tool.name == "ops_history_index" {
            let enabled = |name| arguments.get(name) == Some(&Value::Bool(true));
            if enabled("remove") && enabled("collect") {
                return Err(invalid(
                    "remove",
                    "Remove and collect are exclusive.".to_owned(),
                ));
            }
        }
        // Beside a document, `url` is not a second source: it replaces the document's servers.
        let replaces = |name: &str| {
            tool.name == "create_manifest"
                && name == "url"
                && arguments.contains_key("from_openapi")
        };
        if let Some(first) = tool.one_of.first() {
            let given = tool
                .one_of
                .iter()
                .filter(|name| arguments.contains_key(**name) && !replaces(name))
                .count();
            if given != 1 {
                // Two sources of `create_manifest` mean that one of them is `from_registry`.
                let message = if given > 1 && tool.name == "create_manifest" {
                    "`from_registry` takes neither `url` nor `from_openapi`.".to_owned()
                } else {
                    one_of_rule(tool).unwrap_or_default()
                };
                return Err(invalid(first, message));
            }
        }
        Ok(Self(arguments))
    }

    pub(crate) fn value(&self, name: &str) -> Option<&'a Value> {
        self.0.get(name)
    }

    pub(crate) fn text(&self, name: &str) -> Option<&'a str> {
        self.0.get(name).and_then(Value::as_str)
    }

    pub(super) fn required_text(&self, name: &str) -> &'a str {
        self.text(name).unwrap_or_default()
    }

    pub(super) fn number(&self, name: &str) -> Option<u64> {
        self.0.get(name).and_then(Value::as_u64)
    }

    /// `--flag=value` for an optional argument that was given. The `=` form keeps a value that
    /// starts with `-` a value.
    pub(super) fn flag(&self, name: &str, flag: &str, argv: &mut Vec<OsString>) {
        match self.0.get(name) {
            Some(Value::Bool(true)) => argv.push(flag.into()),
            None | Some(Value::Bool(false)) => {}
            Some(Value::Array(items)) => {
                argv.extend(
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|text| format!("{flag}={text}").into()),
                );
            }
            Some(Value::String(text)) => argv.push(format!("{flag}={text}").into()),
            Some(value) => argv.push(format!("{flag}={value}").into()),
        }
    }
}

/// The rule of [`Tool::one_of`] in words, for the description of the tool and for the refusal of
/// a call that gives none. No input schema can say it: the Anthropic API takes no combinator at the
/// top of a schema, and Claude Code leaves out a tool that has one.
pub(super) fn one_of_rule(tool: &Tool) -> Option<String> {
    // `create_manifest` takes `url` beside `from_openapi`.
    let count = if tool.name == "create_manifest" {
        "at least"
    } else {
        "exactly"
    };
    let names: Vec<String> = tool.one_of.iter().map(|name| format!("`{name}`")).collect();
    (!names.is_empty()).then(|| format!("Give {count} one of {}.", names.join(" or ")))
}

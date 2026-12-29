//! The command of flags that says what was answered at a terminal.
use super::{Block, CreateArgs, guided};
use crate::commands::manifest::create::{names_a_header, names_a_parameter};
use clyote_core::execution::valid_secret_reference;
use serde_json::{Map, Value};
use std::path::Path;

/// `text` as one word of a shell command.
pub(crate) fn quote(text: &str) -> String {
    if !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_@%+=:,./-".contains(c))
    {
        text.to_owned()
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
}

/// `NAME=VALUE` of a header as it may be printed: a value that is a credential is left to fill in.
fn shown_header(header: &str) -> String {
    let Some((name, value)) = header.split_once('=') else {
        return "NAME=VALUE".to_owned();
    };
    let scheme = value.split_whitespace().next().unwrap_or_default();
    if clyote_core::authoring::credential_name(name)
        || ["bearer", "basic"]
            .iter()
            .any(|known| scheme.eq_ignore_ascii_case(known))
    {
        format!("{name}=VALUE")
    } else {
        header.to_owned()
    }
}

/// The dotted leaves of a config map, as `name=value` flag texts.
pub(super) fn leaves(map: &Map<String, Value>, prefix: &str, out: &mut Vec<String>) {
    for (key, value) in map {
        let name = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };
        match value {
            Value::Object(inner) => leaves(inner, &name, out),
            Value::String(text) => out.push(format!("{name}={text}")),
            other => out.push(format!("{name}={other}")),
        }
    }
}

/// The flags command that gives the answers a terminal run collected, so the next run needs no terminal.
pub(super) fn equivalent_command(
    args: &CreateArgs,
    origin: Option<&guided::Origin>,
    source: &Block,
    destination: &Block,
) -> String {
    // With no destination named, the command without questions would take the offered one.
    let none = if args.destination.is_none() {
        " --destination none"
    } else {
        ""
    };
    format!("{}{none} --yes", so_far(args, origin, source, destination))
}

/// The command that gives the answers so far, for questions that end before the files are
/// written: run again, it asks for the rest. `origin` is where the source comes from, once known.
pub(super) fn so_far(
    args: &CreateArgs,
    origin: Option<&guided::Origin>,
    source: &Block,
    destination: &Block,
) -> String {
    let mut parts = vec![
        "clyote create pipeline".to_owned(),
        quote(args.name.as_deref().unwrap_or_default()),
    ];
    // An address that holds a credential is not repeated.
    let shown = |address: &str| {
        if clyote_core::authoring::address_holds_credential(address) {
            "URL".to_owned()
        } else {
            quote(address)
        }
    };
    match origin {
        Some(guided::Origin::Url(url)) => {
            let option = if guided::source_takes(url, false) {
                "--source"
            } else {
                "--url"
            };
            parts.push(format!("{option} {}", shown(url)));
            // What is no name of a header or a parameter is not repeated.
            let header = args
                .auth_header
                .as_deref()
                .map(|name| if names_a_header(name) { name } else { "HEADER" });
            let param = args.auth_param.as_deref().map(|name| {
                if names_a_parameter(name) {
                    name
                } else {
                    "PARAMETER"
                }
            });
            for (flag, given) in [
                ("--auth", args.auth.as_deref()),
                ("--auth-header", header),
                ("--auth-param", param),
                ("--records-path", args.records_path.as_deref()),
            ] {
                if let Some(given) = given {
                    parts.push(format!("{flag} {}", quote(given)));
                }
            }
            for header in &args.header {
                parts.push(format!("--header {}", quote(&shown_header(header))));
            }
        }
        Some(guided::Origin::OpenApi(location)) => {
            let option = if guided::source_takes(location, true) {
                "--source"
            } else {
                "--from-openapi"
            };
            parts.push(format!("{option} {}", shown(location)));
            if let Some(url) = &args.url {
                parts.push(format!("--url {}", shown(url)));
            }
        }
        _ => {
            let asked = match origin {
                Some(guided::Origin::Manifest(asked)) => Some(asked),
                _ => None,
            };
            if let Some(source) = args.source.as_ref().or(asked) {
                parts.push(format!("--source {}", quote(source)));
            }
        }
    }
    if let Some(id) = &args.destination {
        parts.push(format!("--destination {}", quote(id)));
    }
    for (flag, block, secrets) in [
        ("--source-value", source, false),
        ("--source-secret", source, true),
        ("--destination-value", destination, false),
        ("--destination-secret", destination, true),
    ] {
        let mut texts = Vec::new();
        if secrets {
            for (name, reference) in &block.secrets {
                // A secret written where its name goes is refused, and never printed back.
                let reference = reference
                    .as_str()
                    .filter(|held| valid_secret_reference(held))
                    .unwrap_or("REFERENCE");
                texts.push(format!("{name}={reference}"));
            }
        } else {
            leaves(&block.config, "", &mut texts);
        }
        for text in texts {
            parts.push(format!("{flag} {}", quote(&text)));
        }
        if secrets {
            for (name, date) in &block.expires {
                parts.push(format!(
                    "{flag}-expires {}",
                    quote(&format!("{name}={date}"))
                ));
            }
        }
    }
    for stream in &args.stream {
        let with_path = args.stream_path.as_deref().filter(|given| {
            given
                .split_once('=')
                .is_some_and(|(name, _)| name == stream)
        });
        parts.push(format!("--stream {}", quote(with_path.unwrap_or(stream))));
    }
    if let Some(mode) = &args.mode {
        parts.push(format!("--sync-mode {mode}"));
    }
    for cursor in &args.cursor {
        parts.push(format!("--cursor {}", quote(cursor)));
    }
    if let Some(mode) = &args.write_mode {
        parts.push(format!("--write-mode {mode}"));
    }
    if let Some(word) = &args.record_as {
        parts.push(format!("--record-as {word}"));
    }
    // A `.` that was written is kept: without it the files would go elsewhere.
    if (args.given_dir.is_some() || args.dir != Path::new(".")) && !args.own {
        parts.push(format!("--dir {}", quote(&args.dir.to_string_lossy())));
    }
    if args.force {
        parts.push("--force".to_owned());
    }
    parts.join(" ")
}

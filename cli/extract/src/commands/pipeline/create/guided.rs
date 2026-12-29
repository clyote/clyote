//! The questions of the guided `create pipeline` about the Pipeline's name, source and
//! destination, and the manifest it writes from an OpenAPI document or an API URL before the
//! Pipeline that reads it.
//!
//! The manifest is drafted and read in a scratch folder (see `probe`), through the functions
//! behind `create source`, `detect pagination` and `detect schema`, so a failure
//! or an interrupt leaves no file in the bundle.
use super::super::selection::Chosen;
use super::super::{
    Problem,
    interactive::Prompter,
    interactive::{ask_with_attempts, or_near},
    probe::{self, MAX_PROBED_STREAMS, Page, Scratch, Told, read_page},
};
use super::fill::{ToFill, ask_value, fallback, fill_secrets, named_to_fill, put_answer};
use super::{
    Block, CreateArgs, check_block, leaves, missing_problem, read_flags, refused,
    with_schema_defaults,
};
use crate::commands::{
    ask_key,
    manifest::{create as manifest_create, openapi, records::records_field},
    source::{self, SourceManifest},
    source_index,
    values::{Role, values_of},
};
use clyote_core::product::command::CLI;
use clyote_core::product::document::VIEW_KIND;
use clyote_core::secrets::EnvSecrets;
use clyote_runtime::view;
use serde_json::{Map, Value};
use std::path::{Path, PathBuf};

/// Where the Pipeline's source comes from.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Origin {
    /// A manifest the bundle or this binary already has.
    Manifest(String),
    /// An OpenAPI 3 document: a file, or an `https://` address.
    OpenApi(String),
    /// The address of one list of an API.
    Url(String),
}

/// A manifest written from a document or an address, not yet in the bundle.
pub(super) struct Drafted {
    pub(super) manifest: SourceManifest,
    pub(super) asked: bool,
    pub(super) to_fill: Vec<ToFill>,
}

fn missing(path: &str, message: &str) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-VALUE-REQUIRED",
        "pipeline",
        path,
        message,
    )]
}

/// Ask until the answer is one `check` takes.
fn ask<T>(
    prompter: &mut dyn Prompter,
    question: &str,
    help: &str,
    option: &str,
    check: impl FnMut(&str) -> Result<T, String>,
) -> Result<T, Vec<Problem>> {
    let eof = format!("input ended before the question was answered; give {option}");
    ask_with_attempts(prompter, question, help, &eof, check).map_err(refused)
}

pub(super) fn confirm(prompter: &mut dyn Prompter, question: &str, help: &str) -> bool {
    prompter.explain(help);
    prompter
        .ask(&format!("{question} [y/N]"))
        .is_some_and(|answer| matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes"))
}

/// The Pipeline's name, from `PIPELINE` or the terminal.
pub(super) fn name(
    args: &CreateArgs,
    prompter: &mut dyn Prompter,
    asking: bool,
) -> Result<(String, bool), Vec<Problem>> {
    if let Some(given) = &args.name {
        return Ok((given.clone(), false));
    }
    if !asking {
        return Err(missing(
            "/id",
            "Give the Pipeline's name, as `create pipeline PIPELINE`.",
        ));
    }
    let given = ask(
        prompter,
        "Name of the pipeline (its folder under pipelines/):",
        "The folder pipelines/NAME holds the pipeline, and `run NAME` runs it. An example: orders.",
        "PIPELINE",
        |answer| {
            if crate::commands::create::is_reserved(answer) {
                Err(crate::commands::create::reserved_message(answer))
            } else if clyote_core::valid_document_id(answer) {
                Ok(answer.to_owned())
            } else {
                Err("a name starts with a lowercase letter, then lowercase letters, digits, '-' or '_'".to_owned())
            }
        },
    )?;
    Ok((given, true))
}

/// Where the source comes from: the flag given, or the answer to the question. A name that already
/// has a manifest is not written over without `--force`.
pub(super) fn origin(
    args: &CreateArgs,
    id: &str,
    prompter: &mut dyn Prompter,
    asking: bool,
) -> Result<(Origin, bool), Vec<Problem>> {
    let mut asked = false;
    let origin = if let Some(source) = &args.source {
        // `--source` takes what the question takes.
        if openapi::is_address(source) {
            located(source.clone(), prompter, asking)
        } else if names_a_document(source) {
            Origin::OpenApi(source.clone())
        } else {
            Origin::Manifest(source.clone())
        }
    } else if let Some(location) = &args.from_openapi {
        Origin::OpenApi(location.clone())
    } else if let Some(url) = &args.url {
        Origin::Url(url.clone())
    } else if asking {
        asked = true;
        ask_origin(args, prompter)?
    } else {
        return Err(missing(
            "/extract/source",
            "Give the source: --source ID, an OpenAPI document, or the URL of a list with --stream NAME.",
        ));
    };
    if args.url.is_some() && args.source.is_some() && !matches!(origin, Origin::OpenApi(_)) {
        return Err(refused(
            "--url is the base URL of an OpenAPI document: this --source is none",
        ));
    }
    if !matches!(origin, Origin::Url(_))
        && (args.auth.is_some()
            || args.auth_header.is_some()
            || args.auth_param.is_some()
            || args.records_path.is_some()
            || !args.header.is_empty())
    {
        return Err(refused(
            "--auth, --auth-header, --auth-param, --header and --records-path go with the URL of a list as --source",
        ));
    }
    if matches!(origin, Origin::Manifest(_)) {
        return Ok((origin, asked));
    }
    if source::ships(id) {
        return Err(vec![Problem::new(
            "CLY-MANIFEST-ID-AMBIGUOUS",
            "source",
            "/extract/source",
            format!(
                "{id} is a source type of this program: read it with --source {id}, or choose another name."
            ),
        )]);
    }
    let manifest = format!("manifests/{id}/manifest.yaml");
    if args.dir.join(&manifest).exists() && !args.force {
        if asking
            && confirm(
                prompter,
                &format!("{manifest} exists. Use it as the source?"),
                "y reads the manifest already in the project; n stops, so you can choose another name.",
            )
        {
            return Ok((Origin::Manifest(id.to_owned()), true));
        }
        return Err(refused(format!(
            "{manifest} already exists: read it with --source {id}, replace it with --force, or choose another name"
        )));
    }
    Ok((origin, asked))
}

/// Whether `--source` reads `location` as a list of an API, or with `document` as an OpenAPI
/// document, so that a command that is said again can give it so.
pub(super) fn source_takes(location: &str, document: bool) -> bool {
    if openapi::is_address(location) {
        looks_like_description(location) == document
    } else {
        document && names_a_document(location)
    }
}

/// Whether `text` is a file that is there and no manifest id, which holds no `/` and ends in no
/// extension of a document.
pub(crate) fn names_a_document(text: &str) -> bool {
    (text.contains(['/', '\\']) || looks_like_description(text)) && Path::new(text).is_file()
}

/// What an address is: a description of an API, or one list of it. A person says which where its
/// name suggests a description.
fn located(url: String, prompter: &mut dyn Prompter, asking: bool) -> Origin {
    if !looks_like_description(&url) {
        return Origin::Url(url);
    }
    if asking {
        prompter.explain(
            "An OpenAPI document describes every list of an API; answer n when the address answers records.",
        );
        let answer = prompter.ask("Is this an OpenAPI document? [Y/n]");
        if answer
            .is_some_and(|answer| matches!(answer.trim().to_ascii_lowercase().as_str(), "n" | "no"))
        {
            return Origin::Url(url);
        }
    }
    Origin::OpenApi(url)
}

/// Whether an address or a file name looks like an API description and not like a list of the API.
fn looks_like_description(location: &str) -> bool {
    let path = location
        .split(['?', '#'])
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    [".json", ".yaml", ".yml"]
        .iter()
        .any(|end| path.ends_with(end))
        || path.contains("openapi")
        || path.contains("swagger")
}

/// The width a list of ids is laid out in: that of a narrow terminal.
const LIST_WIDTH: usize = 80;

/// `names` in columns, each read from top to bottom, as `ls` lists files.
fn columns(names: &[String]) -> String {
    let cell = names.iter().map(String::len).max().unwrap_or_default() + 2;
    let per_row = ((LIST_WIDTH - 2) / cell).max(1);
    let rows = names.len().div_ceil(per_row);
    (0..rows)
        .map(|row| {
            let line: String = names
                .iter()
                .skip(row)
                .step_by(rows)
                .map(|name| format!("{name:cell$}"))
                .collect();
            format!("  {}", line.trim_end())
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn ask_origin(args: &CreateArgs, prompter: &mut dyn Prompter) -> Result<Origin, Vec<Problem>> {
    let mut manifests = source::collect(&args.dir).map_err(refused)?;
    match source::published_index() {
        Ok(index) => source::add_published(&mut manifests, &index),
        Err(refusal) => prompter.tell(&format!(
            "The published manifests are not listed. {}",
            refusal.message
        )),
    }
    let named = source::named_with_stability(&manifests);
    prompter.tell(&format!("Sources here:\n{}", columns(&named)));
    if named.iter().any(|name| name.ends_with('*')) {
        prompter.tell("* experimental");
    }
    let known: Vec<String> = manifests.into_iter().map(|manifest| manifest.id).collect();
    let origin = ask(
        prompter,
        "Source: one of these ids, an OpenAPI document (file or URL), or the URL of one list of an API:",
        "Where the rows come from: an id of the list above (a part of a name lists the ids that hold it), the OpenAPI document of your API, or the address that answers one list of it, such as https://api.example.com/v1/orders.",
        "--source",
        |answer| {
            // `official:id@x.y.z` is one version of a published id.
            let id = clyote_core::official::id_of(answer);
            if known.iter().any(|known| known == id) {
                Ok(Origin::Manifest(answer.to_owned()))
            } else if openapi::is_address(answer) {
                Ok(Origin::Url(answer.to_owned()))
            } else if !answer.is_empty() && Path::new(answer).is_file() {
                Ok(Origin::OpenApi(answer.to_owned()))
            } else {
                let part = answer.to_ascii_lowercase();
                let holding: Vec<&str> = known
                    .iter()
                    .map(String::as_str)
                    .filter(|known| part.len() > 1 && known.contains(&part))
                    .collect();
                Err(if holding.is_empty() {
                    or_near(
                        "not an id of the list, a file that exists or a URL",
                        answer,
                        known.iter().map(String::as_str),
                    )
                } else {
                    format!("Ids with `{part}` in the name: {}.", holding.join(", "))
                })
            }
        },
    )?;
    Ok(match origin {
        Origin::Url(url) => located(url, prompter, true),
        other => other,
    })
}

/// What a destination that is not asked for is: whether `none` was written, and whether the one the
/// question offers was taken, where `unasked` and nothing that configures a destination names one.
pub(super) fn unasked_destination(args: &mut CreateArgs, unasked: bool) -> (bool, bool) {
    // `none` writes a Pipeline with no destination, as that answer to the question does.
    let without = args.destination.as_deref() == Some("none");
    if without {
        args.destination = None;
    }
    let defaulted = !without
        && unasked
        && args.destination.is_none()
        && args.record_as.is_none()
        && args.destination_value.is_empty()
        && args.destination_secret.is_empty()
        && args.destination_secret_expires.is_empty();
    if defaulted {
        args.destination = offered_destination().map(str::to_owned);
    }
    (without, defaulted)
}

/// The destination the question offers, and the one taken where nothing is asked: `local`, in a
/// build that runs it.
pub(super) fn offered_destination() -> Option<&'static str> {
    clyote_core::destinations::catalog_ids()
        .into_iter()
        .find(|id| {
            *id == "local"
                && clyote_core::destinations::catalog_entry(id).is_some_and(|entry| {
                    crate::commands::destination::availability(&entry.connector).0
                })
        })
}

/// The destination, asked on a terminal: a destination of this build, or none.
pub(super) fn destination(prompter: &mut dyn Prompter) -> Result<Option<String>, Vec<Problem>> {
    let available: Vec<&str> = clyote_core::destinations::catalog_ids()
        .into_iter()
        .filter(|id| {
            clyote_core::destinations::catalog_entry(id)
                .is_some_and(|entry| crate::commands::destination::availability(&entry.connector).0)
        })
        .collect();
    let default = offered_destination();
    let shown = default.map_or_else(String::new, |id| format!(" [{id}]"));
    prompter.tell(&format!("Destinations: {}", available.join(", ")));
    prompter.tell(
        "To change the rows with SQL after they load (a transform stage), choose `local` or `gcs`: the other destinations have no stage yet.",
    );
    ask(
        prompter,
        &format!("Destination, or none to add it later{shown}:"),
        "Where the rows are written: `local` writes files in a folder, `duckdb` one database file. With `none` the pipeline only reads.",
        "--destination",
        |answer| match answer {
            "" => Ok(default.map(str::to_owned)),
            "none" => Ok(None),
            id if available.contains(&id) => Ok(Some(id.to_owned())),
            written => Err(or_near(
                "not a destination of the list",
                written,
                available.iter().copied().chain(["none"]),
            )),
        },
    )
}

/// Whether each run reads only what is new, asked where the streams at `can`, of those `chosen`,
/// read either way.
/// `others` says what becomes of the streams that cannot.
pub(super) fn only_new(
    prompter: &mut dyn Prompter,
    chosen: &[Chosen],
    can: &[usize],
    others: &str,
) -> Result<bool, Vec<Problem>> {
    if can.len() < chosen.len() {
        let names: Vec<&str> = can
            .iter()
            .map(|index| chosen[*index].stream.name.as_str())
            .collect();
        prompter.tell(&format!(
            "These streams can read only what is new: {}. {others}",
            names.join(", ")
        ));
    }
    ask(
        prompter,
        "Each run: everything again, or only what is new? [everything again]",
        "`everything` reads every record on each run. `new` keeps where the last run stopped and reads from there.",
        "--sync-mode",
        |answer| match answer {
            "" | "everything" | "everything again" => Ok(false),
            "new" | "only what is new" => Ok(true),
            written => Err(or_near(
                "answer `everything` or `new`",
                written,
                ["everything", "new"],
            )),
        },
    )
}

/// How each record is written, asked where the destination writes its records in more than one
/// way. `None` where there is one way only, which is not asked.
pub(super) fn record_as(
    prompter: &mut dyn Prompter,
    destination: &str,
    source_kind: &str,
) -> Result<Option<String>, Vec<Problem>> {
    // A view reads a table whose columns are chosen, and some sources give an object as text,
    // which `flat` cannot open: the load would refuse the answer after every question.
    let entry = clyote_core::destinations::catalog_entry(destination);
    let offered: Vec<&str> = entry
        .as_ref()
        .and_then(|entry| entry.manifest.get("record_as")?.get("values")?.as_array())
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|word| {
            *word != "flat"
                || (source_kind != "files"
                    && !clyote_core::sources::gives_objects_as_text(source_kind))
        })
        .collect();
    if source_kind == VIEW_KIND || offered.len() < 2 {
        return Ok(None);
    }
    prompter.tell(
        "How should each record become columns? Every table also keeps the whole record as JSON.",
    );
    prompter.tell(
        r#"For the record {"id": 7, "customer": {"name": "Ana"}, "items": [1, 2]}, with key id:"#,
    );
    for (word, line) in [
        (
            "fields",
            "  fields  id, customer, items; objects and lists as JSON (default)",
        ),
        (
            "flat",
            "  flat    id, customer_name, items; objects opened into columns",
        ),
        ("json", "  json    id only; the key and cursor columns"),
    ] {
        if offered.contains(&word) {
            prompter.tell(line);
        }
    }
    ask(
        prompter,
        "Record as [fields]:",
        "`fields` writes a column for each field, `flat` opens objects into columns, `json` keeps the record whole beside its key.",
        "--record-as",
        |answer| match answer {
            "" => Ok("fields".to_owned()),
            word if offered.contains(&word) => Ok(word.to_owned()),
            written => Err(or_near(
                format!("one of {}", offered.join(", ")),
                written,
                offered.iter().copied(),
            )),
        },
    )
    .map(Some)
}

/// The base URL and the request path of an address: everything up to its last segment, and that
/// segment with its query.
pub(crate) fn split_url(url: &str) -> Option<(String, String)> {
    let url = url.split('#').next().unwrap_or_default();
    let (address, query) = match url.split_once('?') {
        Some((address, query)) => (address, Some(query)),
        None => (url, None),
    };
    let host = address.find("://")? + 3;
    let trimmed = address.trim_end_matches('/');
    let slash = trimmed.get(host..)?.rfind('/')? + host;
    let base = trimmed[..=slash].to_owned();
    let mut path = address[slash + 1..].to_owned();
    if let Some(query) = query {
        path.push('?');
        path.push_str(query);
    }
    Some((base, path))
}

/// A stream name made of the last segment of a request path.
pub(crate) fn stream_name_of(path: &str) -> String {
    let segment = path
        .split('?')
        .next()
        .unwrap_or_default()
        .trim_end_matches('/');
    let name: String = segment
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .split('.')
        .next()
        .unwrap_or_default()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if name.starts_with(|c: char| c.is_ascii_lowercase()) {
        name
    } else {
        "records".to_owned()
    }
}

/// The draft of an OpenAPI document, under the Pipeline's name. Where the document names no
/// `https` server, the address of the API is `--url`, or asked for.
fn draft_from_openapi(
    args: &mut CreateArgs,
    location: &str,
    id: &str,
    prompter: &mut dyn Prompter,
    asking: bool,
    asked: &mut bool,
) -> Result<Vec<u8>, Vec<Problem>> {
    let fetched = if openapi::is_address(location) {
        openapi::check_address(location).map_err(refused)?;
        prompter.tell(&format!("Reading the OpenAPI document at {location}"));
        Some(openapi::fetch(location).map_err(refused)?)
    } else {
        None
    };
    let file = fetched
        .as_ref()
        .map_or_else(|| PathBuf::from(location), |found| found.file.clone());
    let address = fetched.as_ref().map(|_| location);
    let drafted = |url: Option<&str>| {
        let flags = manifest_create::CreateArgs {
            base_url: url.map(str::to_owned),
            ..Default::default()
        };
        openapi::bootstrap_manifest(&file, Some(id), address, &flags).map_err(|refusal| {
            match refusal {
                openapi::Refusal::Document(message) => vec![Problem::new(
                    "CLY-MANIFEST-INVALID",
                    "source",
                    "/extract/source",
                    format!("{location}: {message}"),
                )],
                openapi::Refusal::Flags(problems) => problems,
            }
        })
    };
    let mut draft = drafted(args.url.as_deref())?;
    if asking && draft.gaps.iter().any(|gap| gap.starts_with("url_base:")) {
        prompter.tell("The OpenAPI document names no https server.");
        let (url, found) = ask(
            prompter,
            "Base URL of the API, such as https://api.example.com/v1:",
            "The address every path of the document starts from. The API's documentation says it.",
            "--url",
            |answer| {
                drafted(Some(answer))
                    .map(|found| (answer.to_owned(), found))
                    .map_err(|problems| {
                        problems
                            .iter()
                            .map(|problem| problem.message.clone())
                            .collect::<Vec<_>>()
                            .join(" ")
                    })
            },
        )?;
        args.url = Some(url);
        draft = found;
        *asked = true;
    }
    for gap in &draft.gaps {
        // Pagination is looked for when the API is read, and a cursor is a choice of later.
        if gap.starts_with("pagination:") || gap.starts_with("cursor_sync:") {
            continue;
        }
        if gap.starts_with("url_base:") {
            prompter.tell(&format!(
                "The OpenAPI document names no https server, so `base_url` in manifests/{id}/manifest.yaml is a placeholder: put the address of the API there before a run."
            ));
        } else {
            prompter.tell(&format!("From the OpenAPI document: {gap}"));
        }
    }
    Ok(draft.bytes)
}

/// The draft of the address of one list, as `create source` writes it.
fn draft_from_url(
    args: &mut CreateArgs,
    url: &str,
    id: &str,
    prompter: &mut dyn Prompter,
    asking: bool,
    asked: &mut bool,
) -> Result<Vec<u8>, Vec<Problem>> {
    // With `--stream NAME=PATH` the URL is the base, as `create source` reads it.
    let declared = match args.stream.as_slice() {
        [one] => one
            .split_once('=')
            .map(|(name, path)| (name.to_owned(), path.to_owned())),
        _ => None,
    };
    let (base_url, path) = match declared {
        Some((name, path)) => {
            args.stream_path = args.stream.first().cloned();
            args.stream = vec![name];
            (url.to_owned(), path)
        }
        None => split_url(url).ok_or_else(|| {
            refused("give the address of one list, for example https://api.example.com/v1/orders")
        })?,
    };
    if args.stream.is_empty() && !asking {
        // Nobody to ask: the name a terminal would have suggested.
        let usual = stream_name_of(&path);
        prompter.tell(&format!(
            "The stream is named `{usual}`, after the path; --stream NAME gives another"
        ));
        args.stream.push(usual);
    }
    if args.stream.is_empty() {
        let usual = stream_name_of(&path);
        let name = ask(
            prompter,
            &format!("Name of the stream this URL lists [{usual}]:"),
            "The records of the list are written to a table of this name, such as orders.",
            "--stream",
            |answer| {
                Ok(if answer.is_empty() {
                    usual.clone()
                } else {
                    answer.to_owned()
                })
            },
        )?;
        args.stream.push(name);
        *asked = true;
    }
    if args.stream.len() > 1 {
        return Err(refused(
            "the URL of a list writes one stream: give --stream once",
        ));
    }
    let stream = args.stream[0]
        .split(':')
        .next()
        .unwrap_or_default()
        .to_owned();
    if args.auth.is_none() && asking {
        let auth = ask(
            prompter,
            "How does the API authenticate a request: none, bearer, api_key or basic [none]:",
            "How the API knows who asks. bearer: a token in the Authorization header. api_key: a key in a header or in the address. basic: a user and a password. none: the API is open.",
            "--auth",
            |answer| match answer {
                "" => Ok("none".to_owned()),
                "none" | "bearer" | "api_key" | "basic" => Ok(answer.to_owned()),
                written => Err(or_near(
                    "one of none, bearer, api_key, basic",
                    written,
                    ["none", "bearer", "api_key", "basic"],
                )),
            },
        )?;
        if auth == "api_key" && args.auth_header.is_none() && args.auth_param.is_none() {
            let place = ask(
                prompter,
                "Header that carries the key, or ?name for a query parameter [X-Api-Key]:",
                "The API's documentation says where the key goes: a header such as X-Api-Key, or a parameter of the address, written as ?api_key.",
                "--auth-header or --auth-param",
                |answer| {
                    match answer.strip_prefix('?') {
                    Some(param) if !manifest_create::names_a_parameter(param) => Err(
                        "this takes the name of the query parameter that carries the key, written as ?api_key, never the key itself"
                            .to_owned(),
                    ),
                    None if !answer.is_empty() && !manifest_create::names_a_header(answer) => Err(
                        "this takes the name of the header that carries the key, such as X-Api-Key, never the key itself"
                            .to_owned(),
                    ),
                    _ => Ok(answer.to_owned()),
                }
                },
            )?;
            match place.strip_prefix('?') {
                Some(param) => args.auth_param = Some(param.to_owned()),
                None if place.is_empty() => args.auth_header = Some("X-Api-Key".to_owned()),
                None => args.auth_header = Some(place),
            }
        }
        args.auth = Some(auth);
        *asked = true;
    }
    let created = manifest_create::CreateArgs {
        id: Some(id.to_owned()),
        base_url: Some(base_url),
        stream: vec![format!("{stream}={path}")],
        records_path: args
            .records_path
            .iter()
            .map(|field| format!("{stream}={field}"))
            .collect(),
        param: Vec::new(),
        header: args.header.clone(),
        primary_key: Vec::new(),
        auth: args.auth.clone(),
        auth_header: args.auth_header.clone(),
        auth_param: args.auth_param.clone(),
        documentation: Vec::new(),
        out: None,
        force: false,
        report_json: false,
    };
    let manifest = manifest_create::build(&created)?;
    // A signed link and the like, which the manifest's own rules do not name.
    if clyote_core::authoring::address_holds_credential(url) {
        return Err(refused(
            "The URL holds a credential, such as a signature, and a manifest holds none: take it out of the URL and give it with --auth.",
        ));
    }
    Ok(crate::commands::pipeline::manifest_yaml(&manifest).into_bytes())
}

/// The values the manifest asks for, from the flags and the terminal. What is answered joins the
/// flags, so the values are asked once.
fn source_values(
    args: &mut CreateArgs,
    id: &str,
    document: &Value,
    prompter: &mut dyn Prompter,
    asking: bool,
    asked: &mut bool,
    to_fill: &mut Vec<ToFill>,
) -> Result<(Block, Map<String, Value>), Vec<Problem>> {
    let schema = source::schema_of(document).map_err(refused)?;
    let descriptions = values_of(&schema, Role::Source);
    let mut problems = Vec::new();
    let mut block = read_flags(
        Role::Source,
        id,
        &descriptions,
        &args.source_value,
        &args.source_secret,
        &mut problems,
    );
    if !problems.is_empty() {
        return Err(problems);
    }
    if asking {
        let (_, lacking) = check_block(Role::Source, id, &schema, &descriptions, &block);
        let mut said_from_sample = false;
        for value in &descriptions {
            let remembered = args
                .from_sample
                .as_ref()
                .filter(|_| !block.holds(value))
                .and_then(|sample| {
                    let remembered = sample.of(value)?;
                    sample.say(prompter, &mut said_from_sample);
                    Some(remembered)
                });
            let wanted = lacking.iter().any(|lacking| lacking.name == value.name)
                || (args.interactive && value.default.is_none())
                || remembered.is_some();
            let fallback = remembered.or_else(|| fallback(Role::Source, id, value, &lacking));
            // A source read alone asks for the secret itself, never for a reference.
            if wanted
                && !(args.alone.is_some() && value.secret)
                && !block.holds(value)
                && let Some(given) =
                    ask_value(prompter, Role::Source, value, fallback.as_ref()).map_err(refused)?
            {
                put_answer(Role::Source, id, value, given, &mut block, to_fill);
                *asked = true;
            }
        }
    }
    fill_secrets(
        Role::Source,
        id,
        "manifest",
        &schema,
        &descriptions,
        &mut block,
        to_fill,
    );
    let (found, lacking) = check_block(Role::Source, id, &schema, &descriptions, &block);
    problems.extend(found);
    problems.extend(lacking.iter().map(|value| missing_problem(id, value)));
    if !problems.is_empty() {
        return Err(problems);
    }
    args.source_value.clear();
    leaves(&block.config, "", &mut args.source_value);
    args.source_secret = block
        .secrets
        .iter()
        .map(|(name, reference)| format!("{name}={}", reference.as_str().unwrap_or_default()))
        .collect();
    let read_with = with_schema_defaults(&schema, &descriptions, &block.config);
    Ok((block, read_with))
}

/// The streams of the draft to read, by name: those `--stream` names, or the answer, or all.
fn chosen_streams(
    args: &mut CreateArgs,
    document: &Value,
    prompter: &mut dyn Prompter,
    asking: bool,
    asked: &mut bool,
) -> Result<Vec<String>, Vec<Problem>> {
    let declared: Vec<String> = document["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|stream| stream["name"].as_str().map(str::to_owned))
        .collect();
    if declared.is_empty() {
        return Err(refused(
            "the manifest drafted declares no stream: the document has no list to read",
        ));
    }
    if args.stream.is_empty() && asking && declared.len() > 1 {
        prompter.tell(&format!("Streams: {}", declared.join(", ")));
        let answer = ask(
            prompter,
            "Streams to read, separated by commas; empty for all:",
            "Each stream is one list of the API, written to its own table.",
            "--stream",
            |answer| {
                let names: Vec<String> = answer
                    .split(',')
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned)
                    .collect();
                match names.iter().find(|name| !declared.contains(name)) {
                    Some(unknown) => Err(or_near(
                        format!("{unknown} is not a stream of the list"),
                        unknown,
                        declared.iter().map(String::as_str),
                    )),
                    None => Ok(names),
                }
            },
        )?;
        if !answer.is_empty() {
            args.stream = answer;
            *asked = true;
        }
    }
    if args.stream.is_empty() {
        return Ok(declared);
    }
    // A name the manifest lacks is left for the Pipeline's own check of `--stream`.
    let named: Vec<String> = args
        .stream
        .iter()
        .map(|request| request.split(':').next().unwrap_or_default().to_owned())
        .filter(|name| declared.contains(name))
        .collect();
    Ok(if named.is_empty() { declared } else { named })
}

/// Asks which list of the response holds the records, and keeps the answer among the flags, so
/// the command that says the same again has it.
pub(super) fn which_list(
    args: &mut CreateArgs,
    fields: &[String],
    prompter: &mut dyn Prompter,
) -> Result<String, Vec<Problem>> {
    let field = ask(
        prompter,
        &format!(
            "Which field holds the records: {}? [{}]",
            fields.join(", "),
            fields[0]
        ),
        "The response has more than one list: name the one whose items are the records.",
        "--records-path",
        |answer| match answer {
            "" => Ok(fields[0].clone()),
            field if fields.iter().any(|known| known == field) => Ok(field.to_owned()),
            written => Err(or_near(
                "not a field of the list",
                written,
                fields.iter().map(String::as_str),
            )),
        },
    )?;
    args.records_path = Some(field.clone());
    Ok(field)
}

/// Read the draft once, find where the records are, how the API pages and what a record holds, and
/// show a sample. Each step says what it tried and found.
fn look_at_the_api(
    args: &mut CreateArgs,
    scratch: &Scratch,
    block: &Block,
    streams: &[String],
    url_given: bool,
    prompter: &mut dyn Prompter,
    asking: bool,
) -> Result<(), Vec<Problem>> {
    let first = &streams[0];
    scratch
        .write_pipeline(&block.config, &block.secrets, streams)
        .map_err(refused)?;
    // A person at a terminal reads finished steps only.
    if !view::for_steps() {
        prompter.tell(&format!("Reading one page of stream {first}"));
    }
    let page = match read_page(&scratch.pipeline, first) {
        Ok(page) => page,
        Err(unread)
            if unread.web_page
                && url_given
                && streams.len() == 1
                && probe::reads_json(scratch, first).map_err(refused)? =>
        {
            return look_at_the_page(scratch, block, streams, prompter, asking);
        }
        Err(unread) => return without_sample(first, &unread.why, prompter, asking),
    };
    if url_given && args.records_path.is_none() {
        let field = match records_field(&page.body) {
            Ok(field) => field,
            Err(fields) if asking => Some(which_list(args, &fields, prompter)?),
            Err(fields) => {
                return Err(missing(
                    "/extract/streams",
                    &format!(
                        "The response holds several lists ({}): give --records-path FIELD.",
                        fields.join(", ")
                    ),
                ));
            }
        };
        if let Some(field) = field {
            if view::for_steps() {
                prompter.tell(&view::step_line("Records", &format!("under {field}"), ""));
            } else {
                prompter.tell(&format!("The records are under `{field}`"));
            }
            probe::set_records_path(scratch, first, &field).map_err(refused)?;
        }
    }
    for stream in streams.iter().take(MAX_PROBED_STREAMS) {
        probe::complete_stream(scratch, stream, false, &mut |told| match told {
            Told::Step(_) if view::for_steps() => {}
            Told::Step(line) | Told::NoPagination(line) | Told::NoSchema(line) => {
                prompter.tell(&line);
            }
        })
        .map_err(refused)?;
    }
    if streams.len() > MAX_PROBED_STREAMS {
        prompter.tell(&format!(
            "Looked at the first {MAX_PROBED_STREAMS} streams; use `detect pagination` and `detect schema` for the others."
        ));
    }
    // The sample is read with what was written above, so it is what a run reads.
    scratch
        .write_pipeline(&block.config, &block.secrets, streams)
        .map_err(refused)?;
    match read_page(&scratch.pipeline, first) {
        Ok(page) => {
            show_sample(first, &page, prompter, asking);
            Ok(())
        }
        Err(unread) => without_sample(first, &unread.why, prompter, asking),
    }
}

/// A web page is read whole: say so, write `decoder: text` and show what a run reads.
fn look_at_the_page(
    scratch: &Scratch,
    block: &Block,
    streams: &[String],
    prompter: &mut dyn Prompter,
    asking: bool,
) -> Result<(), Vec<Problem>> {
    let first = &streams[0];
    probe::set_text_page(scratch, first).map_err(refused)?;
    if view::for_steps() {
        prompter.tell(&view::step_line(
            "Response",
            "an HTML page, not JSON",
            "(read with decoder: text)",
        ));
    } else {
        prompter.tell(&format!(
            "The response of stream {first} is an HTML page, not JSON: it is read with `decoder: text`, one record with the column `text`."
        ));
    }
    scratch
        .write_pipeline(&block.config, &block.secrets, streams)
        .map_err(refused)?;
    match read_page(&scratch.pipeline, first) {
        Ok(page) => {
            show_sample(first, &page, prompter, asking);
            Ok(())
        }
        Err(unread) => without_sample(first, &unread.why, prompter, asking),
    }
}

/// The count and the field names of a sample. The values are shown only when asked for, as a
/// record can hold personal data.
fn show_sample(stream: &str, page: &Page, prompter: &mut dyn Prompter, asking: bool) {
    let mut fields: Vec<&str> = Vec::new();
    for record in &page.records {
        for name in record
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, _)| name)
        {
            if !fields.contains(&name.as_str()) {
                fields.push(name);
            }
        }
    }
    let more = if page.more { ", and there is more" } else { "" };
    let shown = fields.len().min(20);
    let rest = if fields.len() > shown {
        format!(" and {} more", fields.len() - shown)
    } else {
        String::new()
    };
    if view::for_steps() {
        let records = view::counted(page.records.len() as u64, "record");
        prompter.tell(&view::step_line(
            "Sample",
            &format!("{records} from one page{more}"),
            &format!("(fields: {}{rest})", fields[..shown].join(", ")),
        ));
    } else {
        prompter.tell(&format!(
            "Sample of stream {stream}: {} record(s) from one page{more}. Fields: {}{rest}",
            page.records.len(),
            fields[..shown].join(", ")
        ));
    }
    if asking
        && let Some(record) = page.records.first()
        && confirm(
            prompter,
            "Show the first record?",
            "y prints one record as the API sent it; it may hold personal data.",
        )
    {
        prompter.tell(&serde_json::to_string_pretty(record).unwrap_or_default());
    }
}

/// A draft that could not be read is written only when the person at the terminal says so.
fn without_sample(
    stream: &str,
    message: &str,
    prompter: &mut dyn Prompter,
    asking: bool,
) -> Result<(), Vec<Problem>> {
    let message = format!("The sample of stream {stream} failed: {message}");
    if asking {
        prompter.tell(&message);
        if confirm(
            prompter,
            "Write the files without a sample?",
            "y writes the files although the API was not read; `sample` reads it later.",
        ) {
            return Ok(());
        }
    }
    Err(vec![Problem::new(
        "CLY-PIPELINE-SAMPLE-FAILED",
        "pipeline",
        "/extract/source",
        message,
    )])
}

/// Write the manifest of an OpenAPI document or of an address, and look at the API with it.
pub(super) fn draft(
    args: &mut CreateArgs,
    id: &str,
    origin: &Origin,
    prompter: &mut dyn Prompter,
    asking: bool,
) -> Result<Drafted, Vec<Problem>> {
    let mut asked = false;
    let bytes = match origin {
        Origin::OpenApi(location) => {
            draft_from_openapi(args, location, id, prompter, asking, &mut asked)?
        }
        Origin::Url(url) => draft_from_url(args, url, id, prompter, asking, &mut asked)?,
        Origin::Manifest(_) => return Err(refused("a manifest that exists is not drafted")),
    };
    let none = Block::default();
    prompter.keep(super::so_far(args, Some(origin), &none, &none));
    let scratch = Scratch::new(id, &bytes).map_err(refused)?;
    let document = scratch.document().map_err(refused)?;
    let mut to_fill = Vec::new();
    let (mut block, read_with) = source_values(
        args,
        id,
        &document,
        prompter,
        asking,
        &mut asked,
        &mut to_fill,
    )?;
    prompter.keep(super::so_far(args, Some(origin), &block, &none));
    block.config = read_with;
    let streams = chosen_streams(args, &document, prompter, asking, &mut asked)?;
    let url_given = matches!(origin, Origin::Url(_));
    named_to_fill(Role::Source, &block, &mut to_fill);
    // With a reference nobody has given a value yet, there is nothing to read the API with.
    let mut unset: Vec<String> = Vec::new();
    for value in to_fill
        .iter()
        .filter(|value| !EnvSecrets::is_set(&value.reference))
    {
        // Two secrets may name one variable: it is asked once.
        if !unset.iter().any(|held| held == value.variable()) {
            unset.push(value.variable().to_owned());
        }
    }
    if asking && !args.plan && !unset.is_empty() {
        let saved: Vec<String> = unset
            .iter()
            .filter(|variable| ask_key::one(id, variable, prompter))
            .cloned()
            .collect();
        // A key saved now is not left to set; one given to this command alone still is.
        to_fill.retain(|value| !saved.iter().any(|name| name == value.variable()));
        unset.retain(|name| !EnvSecrets::is_set(&format!("env:{name}")));
    }
    // Stepped back: the API is not read with answers that are taken back.
    if prompter.abandoned() {
        return Err(Vec::new());
    }
    if unset.is_empty() {
        let given = args.records_path.is_some();
        look_at_the_api(
            args, &scratch, &block, &streams, url_given, prompter, asking,
        )?;
        asked |= !given && args.records_path.is_some();
    } else {
        prompter.tell(&format!(
            "The API was not read, as {} is not set. Once it is, check `records_path` in the manifest and run `{CLI} detect pagination source {id}` and `{CLI} detect schema source {id}`.",
            unset.join(" and ")
        ));
    }
    let bytes = scratch.text().map_err(refused)?;
    Ok(Drafted {
        manifest: SourceManifest {
            id: id.to_owned(),
            bytes,
            path: Some(format!("manifests/{id}/manifest.yaml")),
            shadows_shipped: false,
            record: source_index::Index::default(),
        },
        asked,
        to_fill,
    })
}

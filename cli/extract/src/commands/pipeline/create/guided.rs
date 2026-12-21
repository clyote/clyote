//! The questions of the guided `pipeline create` about the Pipeline's name, source and
//! destination, and the manifest it writes from an OpenAPI document or an API URL before the
//! Pipeline that reads it.
//!
//! The manifest is drafted in a directory of the system's temporary folder, through the functions
//! behind `manifest import`, `manifest create`, `detect-pagination` and `infer-schema`, so a failure
//! or an interrupt leaves no file in the bundle.
use super::super::{
    Problem, install::Stage, interactive::Prompter, interactive::ask_with_attempts,
};
use super::{
    Block, CreateArgs, ask_value, check_block, leaves, missing_problem, read_flags, refused,
    render_pipeline,
};
use crate::commands::{
    manifest::{create as manifest_create, detect_pagination, infer_schema, openapi},
    source::{self, SourceManifest},
    values::{Role, values_of},
};
use serde_json::{Map, Value, json};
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
}

/// The most streams whose pagination and schema are looked for, so that a large API description
/// does not send a request for every one of its operations.
const MAX_PROBED_STREAMS: usize = 3;

/// The usual names of the field that holds the records of a response.
const RECORD_FIELDS: [&str; 8] = [
    "data", "results", "items", "records", "values", "value", "entries", "result",
];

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
    option: &str,
    check: impl FnMut(&str) -> Result<T, String>,
) -> Result<T, Vec<Problem>> {
    let eof = format!("input ended before the question was answered; give {option}");
    ask_with_attempts(prompter, question, &eof, check).map_err(refused)
}

fn confirm(prompter: &mut dyn Prompter, question: &str) -> bool {
    prompter
        .ask(&format!("{question} [y/N]"))
        .is_some_and(|answer| matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes"))
}

/// The Pipeline's name, from `NAME`, `--pipeline` or the terminal.
pub(super) fn name(
    args: &CreateArgs,
    prompter: &mut dyn Prompter,
    asking: bool,
) -> Result<(String, bool), Vec<Problem>> {
    if let Some(given) = args.name.as_ref().or(args.pipeline.as_ref()) {
        return Ok((given.clone(), false));
    }
    if !asking {
        return Err(missing(
            "/id",
            "Give the Pipeline's name, as `pipeline create NAME`.",
        ));
    }
    let given = ask(
        prompter,
        "Name of the pipeline (its folder under pipelines/):",
        "NAME",
        |answer| {
            if clyote_core::valid_document_id(answer) {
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
        Origin::Manifest(source.clone())
    } else if let Some(location) = &args.from_openapi {
        Origin::OpenApi(location.clone())
    } else if let Some(url) = &args.url {
        Origin::Url(url.clone())
    } else if asking {
        asked = true;
        ask_origin(args, prompter)?
    } else {
        return Err(missing(
            "/source",
            "Give the source: --source ID, --from-openapi FILE|URL, or --url URL with --stream NAME.",
        ));
    };
    if !matches!(origin, Origin::Url(_))
        && (args.auth.is_some()
            || args.auth_header.is_some()
            || args.auth_param.is_some()
            || args.records_path.is_some()
            || !args.header.is_empty())
    {
        return Err(refused(
            "--auth, --auth-header, --auth-param, --header and --records-path go with --url",
        ));
    }
    if matches!(origin, Origin::Manifest(_)) {
        return Ok((origin, asked));
    }
    if source::shipped(id).is_some() {
        return Err(vec![Problem::new(
            "CLY-MANIFEST-ID-AMBIGUOUS",
            "source",
            "/source",
            format!(
                "{id} is a manifest this binary ships: read it with --source {id}, or choose another name."
            ),
        )]);
    }
    let manifest = format!("manifests/{id}/manifest.yaml");
    if args.dir.join(&manifest).exists() && !args.force {
        if asking
            && confirm(
                prompter,
                &format!("{manifest} exists. Use it as the source?"),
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

fn is_address(text: &str) -> bool {
    text.starts_with("https://") || text.starts_with("http://")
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

fn ask_origin(args: &CreateArgs, prompter: &mut dyn Prompter) -> Result<Origin, Vec<Problem>> {
    let known: Vec<String> = source::collect(&args.dir)
        .map_err(refused)?
        .into_iter()
        .map(|manifest| manifest.id)
        .collect();
    prompter.tell(&format!("Sources here: {}", known.join(", ")));
    let origin = ask(
        prompter,
        "Source: one of these ids, an OpenAPI document (file or URL), or the URL of one list of an API:",
        "--source, --from-openapi or --url",
        |answer| {
            if known.iter().any(|id| id == answer) {
                Ok(Origin::Manifest(answer.to_owned()))
            } else if is_address(answer) {
                Ok(Origin::Url(answer.to_owned()))
            } else if !answer.is_empty() && Path::new(answer).is_file() {
                Ok(Origin::OpenApi(answer.to_owned()))
            } else {
                Err("not an id of the list, a file that exists or a URL".to_owned())
            }
        },
    )?;
    match origin {
        Origin::Url(url) if looks_like_description(&url) => {
            let answer = prompter.ask("Is this an OpenAPI document? [Y/n]");
            let no = answer.is_some_and(|answer| {
                matches!(answer.trim().to_ascii_lowercase().as_str(), "n" | "no")
            });
            Ok(if no {
                Origin::Url(url)
            } else {
                Origin::OpenApi(url)
            })
        }
        other => Ok(other),
    }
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
    let default = available.iter().copied().find(|id| *id == "local");
    let shown = default.map_or_else(String::new, |id| format!(" [{id}]"));
    prompter.tell(&format!("Destinations: {}", available.join(", ")));
    ask(
        prompter,
        &format!("Destination, or none to add it later{shown}:"),
        "--destination",
        |answer| match answer {
            "" => Ok(default.map(str::to_owned)),
            "none" => Ok(None),
            id if available.contains(&id) => Ok(Some(id.to_owned())),
            _ => Err("not a destination of the list".to_owned()),
        },
    )
}

/// The base URL and the request path of an address: everything up to its last segment, and that
/// segment with its query.
pub(super) fn split_url(url: &str) -> Option<(String, String)> {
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
fn stream_name_of(path: &str) -> String {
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

/// Where the records are in a response: `Ok(None)` when the response is the records, or one
/// record; `Err` with the fields when more than one could hold them.
pub(super) fn records_field(body: &Value) -> Result<Option<String>, Vec<String>> {
    let Value::Object(fields) = body else {
        return Ok(None);
    };
    // A response with an id of its own is one record, whatever lists it holds.
    if fields.contains_key("id") {
        return Ok(None);
    }
    let holds_records = |name: &str, value: &Value| {
        value.as_array().is_some_and(|items| {
            if items.is_empty() {
                RECORD_FIELDS.contains(&name)
            } else {
                items.iter().all(Value::is_object)
            }
        })
    };
    let mut found = Vec::new();
    for (name, value) in fields {
        if holds_records(name, value) {
            found.push(name.clone());
        } else if let Value::Object(inner) = value {
            found.extend(
                inner
                    .iter()
                    .filter(|(inner_name, value)| holds_records(inner_name, value))
                    .map(|(inner_name, _)| format!("{name}.{inner_name}")),
            );
        }
    }
    if found.len() < 2 {
        return Ok(found.pop());
    }
    match RECORD_FIELDS
        .iter()
        .find(|usual| found.iter().any(|field| field == **usual))
    {
        Some(usual) => Ok(Some((*usual).to_owned())),
        None => Err(found),
    }
}

/// The bytes of an OpenAPI document at an address, in a file of the scratch directory.
#[cfg(feature = "http")]
fn fetch_description(url: &str, scratch: &Path) -> Result<PathBuf, String> {
    use crate::commands::source_pull::{FetchFault, download};
    let bytes = download(url, 16 * 1024 * 1024, true).map_err(|fault| match fault {
        FetchFault::Unreachable => format!("{url} could not be read"),
        FetchFault::Status(status) => format!("{url} answered with status {status}"),
        FetchFault::TooLarge => format!("{url} is larger than 16 MiB"),
    })?;
    let json = bytes
        .iter()
        .find(|byte| !byte.is_ascii_whitespace())
        .is_some_and(|first| *first == b'{');
    let file = scratch.join(if json { "openapi.json" } else { "openapi.yaml" });
    std::fs::write(&file, bytes).map_err(|_| "the OpenAPI document could not be staged")?;
    Ok(file)
}

#[cfg(not(feature = "http"))]
fn fetch_description(_url: &str, _scratch: &Path) -> Result<PathBuf, String> {
    Err("this build reads no URL: download the document and give the file".to_owned())
}

/// The draft of an OpenAPI document, under the Pipeline's name.
fn draft_from_openapi(
    location: &str,
    id: &str,
    scratch: &Path,
    prompter: &mut dyn Prompter,
) -> Result<Vec<u8>, Vec<Problem>> {
    let file = if is_address(location) {
        prompter.tell(&format!("Reading the OpenAPI document at {location}"));
        fetch_description(location, scratch).map_err(refused)?
    } else {
        PathBuf::from(location)
    };
    let (_, bytes, gaps) = openapi::bootstrap_manifest(&file, Some(id)).map_err(|message| {
        vec![Problem::new(
            "CLY-MANIFEST-INVALID",
            "source",
            "/source",
            format!("{location}: {message}"),
        )]
    })?;
    for gap in gaps {
        prompter.tell(&format!("openapi gap: {gap}"));
    }
    Ok(bytes)
}

/// The draft of the address of one list, as `manifest create` writes it.
fn draft_from_url(
    args: &mut CreateArgs,
    url: &str,
    id: &str,
    prompter: &mut dyn Prompter,
    asking: bool,
    asked: &mut bool,
) -> Result<Vec<u8>, Vec<Problem>> {
    let (base_url, path) = split_url(url).ok_or_else(|| {
        refused(
            "--url takes the address of one list, for example https://api.example.com/v1/orders",
        )
    })?;
    if args.stream.is_empty() {
        if !asking {
            return Err(missing("/streams", "Give --stream NAME with --url."));
        }
        let usual = stream_name_of(&path);
        let name = ask(
            prompter,
            &format!("Name of the stream this URL lists [{usual}]:"),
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
        return Err(refused("--url writes one stream: give --stream once"));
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
            "--auth",
            |answer| match answer {
                "" => Ok("none".to_owned()),
                "none" | "bearer" | "api_key" | "basic" => Ok(answer.to_owned()),
                _ => Err("one of none, bearer, api_key, basic".to_owned()),
            },
        )?;
        if auth == "api_key" && args.auth_header.is_none() && args.auth_param.is_none() {
            let place = ask(
                prompter,
                "Header that carries the key, or ?name for a query parameter [X-Api-Key]:",
                "--auth-header or --auth-param",
                |answer| Ok(answer.to_owned()),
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
        id: id.to_owned(),
        base_url,
        stream: vec![format!("{stream}={path}")],
        records_path: args
            .records_path
            .iter()
            .map(|field| format!("{stream}={field}"))
            .collect(),
        param: Vec::new(),
        header: args.header.clone(),
        primary_key: Vec::new(),
        auth: args.auth.clone().unwrap_or_else(|| "none".to_owned()),
        auth_header: args.auth_header.clone(),
        auth_param: args.auth_param.clone(),
        documentation: Vec::new(),
        out: None,
        force: false,
        report_json: false,
    };
    let manifest = manifest_create::build(&created)?;
    crate::commands::manifest::serialize_yaml_clean(&manifest)
        .map(String::into_bytes)
        .map_err(refused)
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
        for value in &descriptions {
            let wanted = lacking.iter().any(|lacking| lacking.name == value.name)
                || (args.interactive && value.default.is_none());
            if wanted
                && !block.holds(value)
                && let Some(given) = ask_value(prompter, Role::Source, value).map_err(refused)?
            {
                block.put(value, given);
                *asked = true;
            }
        }
    }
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
    // The defaults of the schema, so the templates of the manifest render while it is read.
    let mut read_with = block.config.clone();
    if let Some(properties) = schema["properties"].as_object() {
        for (key, field) in properties {
            let secret = descriptions
                .iter()
                .any(|value| value.secret && value.name.split('.').next() == Some(key));
            if !secret && let Some(default) = field.get("default") {
                read_with
                    .entry(key.clone())
                    .or_insert_with(|| default.clone());
            }
        }
    }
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
            "--stream",
            |answer| {
                let names: Vec<String> = answer
                    .split(',')
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned)
                    .collect();
                match names.iter().find(|name| !declared.contains(name)) {
                    Some(unknown) => Err(format!("{unknown} is not a stream of the list")),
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

/// The scratch bundle the draft is read in.
struct Scratch {
    bundle: Stage,
    manifest: PathBuf,
    pipeline: PathBuf,
}

impl Scratch {
    /// Write the Pipeline that reads `streams` of the draft, with the values given.
    fn write_pipeline(&self, id: &str, block: &Block, streams: &[String]) -> Result<(), String> {
        let mut source = json!({"manifest": id});
        if !block.config.is_empty() {
            source["config"] = Value::Object(block.config.clone());
        }
        if !block.secrets.is_empty() {
            source["secrets"] = Value::Object(block.secrets.clone());
        }
        let manifest = self.document()?;
        let streams: Vec<Value> = streams
            .iter()
            .map(|name| {
                let mut stream = json!({"name": name, "sync_mode": "full_refresh"});
                if declared_stream(&manifest, name)
                    .is_none_or(|declared| declared.get("schema").is_none())
                {
                    stream["schema"] = json!({"type": "object"});
                }
                stream
            })
            .collect();
        let pipeline = json!({"id": id, "source": source, "streams": streams});
        std::fs::create_dir_all(self.pipeline.parent().expect("a Pipeline has a folder"))
            .and_then(|()| std::fs::write(&self.pipeline, render_pipeline(&pipeline)))
            .map_err(|_| "the draft Pipeline could not be staged".to_owned())
    }

    fn document(&self) -> Result<Value, String> {
        let bytes = std::fs::read(&self.manifest).map_err(|_| "the draft could not be read")?;
        clyote_core::parse_config_yaml(&bytes).map_err(|_| "the draft is not YAML".to_owned())
    }
}

fn declared_stream<'a>(manifest: &'a Value, name: &str) -> Option<&'a Value> {
    manifest["streams"]
        .as_array()?
        .iter()
        .find(|stream| stream["name"].as_str() == Some(name))
}

/// One page of one stream of the draft.
struct Page {
    records: Vec<Value>,
    /// The body of the first response.
    body: Value,
    more: bool,
}

fn read_page(pipeline: &Path, stream: &str) -> Result<Page, String> {
    use clyote_core::execution::{Limits, SystemClock};
    crate::register_for_validation().map_err(|failure| failure.to_string())?;
    let (manifest, mut selected) =
        clyote_core::read_pipeline_source(pipeline).map_err(|failure| failure.to_string())?;
    if let Some(streams) = selected.get_mut("streams").and_then(Value::as_array_mut) {
        streams.retain(|entry| entry["name"].as_str() == Some(stream));
    }
    let limits = Limits {
        pages: 1,
        records: 1_000,
        ..Limits::default()
    };
    let client =
        crate::commands::source_client(clyote_core::read_pipeline_transport(Some(pipeline)))
            .map_err(|error| error.to_string())?;
    let mut http = detect_pagination::GetProbeHttpPort::new(client, 2);
    let mut secrets = crate::commands::composition::secrets().map_err(|error| error.to_string())?;
    let mut clock = SystemClock::default();
    let loaded = clyote_core::load_source_read_with_ports(
        &manifest,
        selected,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|failure| failure.to_string())?;
    let (records, more) = infer_schema::sample_records(
        &loaded.plan,
        &loaded.resolver_secret_pins,
        loaded.remaining_execution_limits(&limits),
        &mut http,
        &mut secrets,
        &mut clock,
    )?;
    Ok(Page {
        records: records.into_iter().map(|(_, record)| record).collect(),
        body: http
            .first_body()
            .and_then(|body| serde_json::from_slice(body).ok())
            .unwrap_or(Value::Null),
        more,
    })
}

/// Set where the records of `stream` are, from the field a response holds them in.
fn set_records_path(scratch: &Scratch, stream: &str, field: &str) -> Result<(), String> {
    let mut manifest = scratch.document()?;
    let segments: Vec<&str> = field.split('.').collect();
    if let Some(found) = manifest["streams"].as_array_mut().and_then(|streams| {
        streams
            .iter_mut()
            .find(|declared| declared["name"].as_str() == Some(stream))
    }) {
        found["records_path"] = json!(segments);
    }
    let yaml = crate::commands::manifest::serialize_yaml_clean(&manifest)?;
    std::fs::write(&scratch.manifest, yaml).map_err(|_| "the draft could not be staged".to_owned())
}

/// Read the draft once, find where the records are, how the API pages and what a record holds, and
/// show a sample. Each step says what it tried and found.
fn look_at_the_api(
    args: &CreateArgs,
    scratch: &Scratch,
    block: &Block,
    streams: &[String],
    url_given: bool,
    prompter: &mut dyn Prompter,
    asking: bool,
) -> Result<(), Vec<Problem>> {
    let first = &streams[0];
    scratch
        .write_pipeline(&manifest_id(scratch), block, streams)
        .map_err(refused)?;
    prompter.tell(&format!("Reading one page of stream {first}"));
    let page = match read_page(&scratch.pipeline, first) {
        Ok(page) => page,
        Err(message) => return without_sample(first, &message, prompter, asking),
    };
    if url_given && args.records_path.is_none() {
        let field = match records_field(&page.body) {
            Ok(field) => field,
            Err(fields) if asking => Some(ask(
                prompter,
                &format!(
                    "Which field holds the records: {}? [{}]",
                    fields.join(", "),
                    fields[0]
                ),
                "--records-path",
                |answer| match answer {
                    "" => Ok(fields[0].clone()),
                    field if fields.iter().any(|known| known == field) => Ok(field.to_owned()),
                    _ => Err("not a field of the list".to_owned()),
                },
            )?),
            Err(fields) => {
                return Err(missing(
                    "/streams",
                    &format!(
                        "The response holds several lists ({}): give --records-path FIELD.",
                        fields.join(", ")
                    ),
                ));
            }
        };
        if let Some(field) = field {
            prompter.tell(&format!("The records are under `{field}`"));
            set_records_path(scratch, first, &field).map_err(refused)?;
        }
    }
    let id = manifest_id(scratch);
    for stream in streams.iter().take(MAX_PROBED_STREAMS) {
        let manifest = scratch.document().map_err(refused)?;
        let declared = declared_stream(&manifest, stream);
        if declared.is_none_or(|declared| declared.get("pagination").is_none()) {
            prompter.tell(&format!("Looking for the pagination of stream {stream}"));
            let found = detect_pagination::run(detect_pagination::DetectPaginationArgs {
                pipeline: scratch.pipeline.clone(),
                stream: stream.clone(),
                max_requests: 2,
                write: true,
                output: None,
            });
            if let Err(message) = found {
                prompter.tell(&message);
            }
        }
        if declared.is_none_or(|declared| declared["schema"].get("properties").is_none()) {
            prompter.tell(&format!("Inferring the schema of stream {stream}"));
            let inferred = infer_schema::run(infer_schema::InferSchemaArgs {
                pipeline: scratch.pipeline.clone(),
                stream: Some(stream.clone()),
                max_pages: 3,
                max_records: 500,
                write: true,
                output: None,
            });
            if let Err(message) = inferred {
                prompter.tell(&message);
            }
        }
    }
    if streams.len() > MAX_PROBED_STREAMS {
        prompter.tell(&format!(
            "Looked at the first {MAX_PROBED_STREAMS} streams; use `manifest detect-pagination` and `manifest infer-schema` for the others."
        ));
    }
    // The sample is read with what was written above, so it is what a run reads.
    scratch
        .write_pipeline(&id, block, streams)
        .map_err(refused)?;
    match read_page(&scratch.pipeline, first) {
        Ok(page) => {
            show_sample(first, &page, prompter, asking);
            Ok(())
        }
        Err(message) => without_sample(first, &message, prompter, asking),
    }
}

/// The id of the draft: the name of the folder that holds it.
fn manifest_id(scratch: &Scratch) -> String {
    scratch
        .manifest
        .parent()
        .and_then(Path::file_name)
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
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
    prompter.tell(&format!(
        "Sample of stream {stream}: {} record(s) from one page{more}. Fields: {}{rest}",
        page.records.len(),
        fields[..shown].join(", ")
    ));
    if asking
        && let Some(record) = page.records.first()
        && confirm(prompter, "Show the first record?")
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
        if confirm(prompter, "Write the files without a sample?") {
            return Ok(());
        }
    }
    Err(vec![Problem::new(
        "CLY-PIPELINE-SAMPLE-FAILED",
        "pipeline",
        "/source",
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
    let temporary = std::env::temp_dir();
    let temporary = temporary.canonicalize().unwrap_or(temporary);
    let bundle = Stage::new(&temporary).map_err(refused)?;
    let manifest = bundle.0.join(format!("manifests/{id}/manifest.yaml"));
    let pipeline = bundle.0.join(format!("pipelines/{id}/pipeline.yaml"));
    let scratch = Scratch {
        bundle,
        manifest,
        pipeline,
    };
    let bytes = match origin {
        Origin::OpenApi(location) => draft_from_openapi(location, id, &scratch.bundle.0, prompter)?,
        Origin::Url(url) => draft_from_url(args, url, id, prompter, asking, &mut asked)?,
        Origin::Manifest(_) => return Err(refused("a manifest that exists is not drafted")),
    };
    std::fs::create_dir_all(scratch.manifest.parent().expect("a manifest has a folder"))
        .and_then(|()| std::fs::write(&scratch.manifest, &bytes))
        .map_err(|_| refused("the manifest could not be staged"))?;
    let document = scratch.document().map_err(refused)?;
    let (mut block, read_with) = source_values(args, id, &document, prompter, asking, &mut asked)?;
    block.config = read_with;
    let streams = chosen_streams(args, &document, prompter, asking, &mut asked)?;
    let url_given = matches!(origin, Origin::Url(_));
    look_at_the_api(
        args, &scratch, &block, &streams, url_given, prompter, asking,
    )?;
    let bytes = std::fs::read(&scratch.manifest)
        .map_err(|_| refused("the draft manifest could not be read"))?;
    Ok(Drafted {
        manifest: SourceManifest {
            id: id.to_owned(),
            bytes,
            path: Some(format!("manifests/{id}/manifest.yaml")),
            shadows_shipped: false,
        },
        asked,
    })
}

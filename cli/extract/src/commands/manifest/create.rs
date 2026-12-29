//! `clyote create source MANIFEST --url URL`: write a valid native manifest from flags.
//!
//! The flags give the keys a first manifest needs (`id`, `version`, `base_url`, `auth`,
//! `config_schema`, `check`, `streams`). The API is then read for how it pages and what a record
//! holds (see `look`), unless `--offline`. No documentation the command is given is opened. A
//! credential is never a value here: it is a `config_schema` entry marked secret, so that
//! `clyote create pipeline` asks for it as a reference.
use super::look::{self, Api};
use crate::commands::pipeline::create::{split_url, stream_name_of};
use crate::commands::pipeline::{Problem, manifest_yaml};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use clyote_core::authoring::{MAX_DOCUMENTATION, MAX_STREAMS};
use clyote_core::product::command::CLI;

const ID_INVALID: &str = "CLY-MANIFEST-CREATE-ID-INVALID";
const BASE_URL_INVALID: &str = "CLY-MANIFEST-CREATE-BASE-URL-INVALID";
const STREAM_INVALID: &str = "CLY-MANIFEST-CREATE-STREAM-INVALID";
const AUTH_INVALID: &str = "CLY-MANIFEST-CREATE-AUTH-INVALID";
const DOCUMENTATION_INVALID: &str = "CLY-MANIFEST-CREATE-DOCUMENTATION-INVALID";
const REQUEST_INVALID: &str = "CLY-MANIFEST-CREATE-REQUEST-INVALID";
const FILE_EXISTS: &str = "CLY-MANIFEST-CREATE-FILE-EXISTS";

#[derive(clap::Args, Default)]
pub(crate) struct CreateArgs {
    /// The `id` of the manifest: a lowercase letter, then lowercase letters, digits, hyphens or
    /// underscores, at most 64 characters. With a document as --from it defaults to the file's name,
    /// and with --from to the published id.
    #[arg(id = "name", value_name = "SOURCE")]
    pub(crate) id: Option<String>,
    /// The base URL of the API, `https://` only, without user information, query or fragment.
    /// Without --stream it may be the address of one list: see --stream. With a document as --from it
    /// replaces the servers of the document.
    #[arg(long = "url", value_name = "URL")]
    pub(crate) base_url: Option<String>,
    /// One stream, NAME=PATH: its name and its request path relative to the base URL, which may
    /// end in a query (`orders=orders?status=open`). Repeatable. Without it, the last part of the
    /// path of --url is the one stream and names it. With a document as --from, NAME alone: only that
    /// stream of the document is written.
    #[arg(long = "stream", value_name = "NAME=PATH")]
    pub(crate) stream: Vec<String>,
    /// Where the records are inside a stream's response, NAME=FIELD[.FIELD...]; with one stream,
    /// FIELD alone. Repeatable; without
    /// it the response is read as the records, or as the document says. With a document as --from, one
    /// stream must be written.
    #[arg(long = "records-path", value_name = "NAME=FIELD[.FIELD...]")]
    pub(crate) records_path: Vec<String>,
    /// A query parameter every stream sends, KEY=VALUE, as written. Repeatable.
    #[arg(long = "param", value_name = "KEY=VALUE")]
    pub(crate) param: Vec<String>,
    /// A header every request sends, NAME=VALUE, as written. Repeatable.
    #[arg(long = "header", value_name = "NAME=VALUE")]
    pub(crate) header: Vec<String>,
    /// The primary key of a stream, NAME=FIELD[,FIELD...]; several fields make a composite key.
    /// Repeatable. With a document as --from, one stream must be written.
    #[arg(long = "primary-key", value_name = "NAME=FIELD[,FIELD...]")]
    pub(crate) primary_key: Vec<String>,
    /// How the API authenticates a request: none unless given, or with a document as --from what the
    /// document declares. Every credential becomes a `config_schema` entry marked secret; the value
    /// is given as a reference to `clyote create pipeline`.
    #[arg(long, value_parser = ["none", "bearer", "api_key", "basic"])]
    pub(crate) auth: Option<String>,
    /// With `--auth api_key`: the header that carries the key.
    #[arg(long = "auth-header", value_name = "HEADER")]
    pub(crate) auth_header: Option<String>,
    /// With `--auth api_key`: the query parameter that carries the key.
    #[arg(long = "auth-param", value_name = "PARAMETER")]
    pub(crate) auth_param: Option<String>,
    /// Documentation the manifest is written from, an `https://` URL without user information, query
    /// or fragment, or a relative path. It is recorded in the manifest's `description` and never
    /// opened or fetched. Repeatable.
    #[arg(long, value_name = "REFERENCE")]
    pub(crate) documentation: Vec<String>,
    /// Write the manifest to this file, not to `manifests/MANIFEST/manifest.yaml` of the project.
    #[arg(short = 'o', long, value_name = "FILE")]
    pub(crate) out: Option<PathBuf>,
    /// Replace the manifest when its file exists.
    #[arg(long)]
    pub(crate) force: bool,
    /// `--json`: the report is one JSON document on standard output, with the manifest in it, and
    /// a refusal is one JSON array of diagnostics, each with `code`, `document`, `path` and
    /// `message`.
    #[arg(skip)]
    pub(crate) report_json: bool,
}

impl CreateArgs {
    /// Whether any flag says what to write the manifest from, or where.
    pub(crate) fn drafts(&self) -> bool {
        self.base_url.is_some()
            || self.auth.is_some()
            || self.auth_header.is_some()
            || self.auth_param.is_some()
            || self.out.is_some()
            || [
                &self.stream,
                &self.records_path,
                &self.param,
                &self.header,
                &self.primary_key,
                &self.documentation,
            ]
            .iter()
            .any(|given| !given.is_empty())
    }
}

/// One refusal in the document the manifest would be.
fn refusal(code: &'static str, path: impl Into<String>, message: impl Into<String>) -> Problem {
    Problem::new(code, "manifest", path, message)
}

/// Where `create source` writes: the file `--out` names, or the manifest's place in the bundle.
pub(crate) fn target(dir: &Path, out: Option<&Path>, id: &str) -> PathBuf {
    if let Some(out) = out {
        return out.to_path_buf();
    }
    let home = Path::new("manifests").join(id).join("manifest.yaml");
    if dir == Path::new(".") {
        home
    } else {
        dir.join(home)
    }
}

/// Why `create source` did not write its file.
pub(crate) enum Undelivered {
    /// Something holds the path; a regular file is replaced with `--force`.
    Occupied { file: bool },
    /// The write failed, with its diagnostic.
    Failed(String),
}

impl Undelivered {
    /// The refusal of a path that is taken, or the diagnostic of the write.
    pub(crate) fn problem(self, target: &Path) -> Result<Problem, String> {
        let shown = target.display();
        match self {
            Self::Occupied { file } => Ok(refusal(
                FILE_EXISTS,
                "",
                if file {
                    format!("{shown} exists; nothing was written. Use --force to replace it.")
                } else {
                    format!("{shown} exists and is not a regular file; nothing was written.")
                },
            )),
            Self::Failed(message) => Err(message),
        }
    }
}

/// Refuses, before the API is read, the id of a source type of this binary: a new manifest under it
/// would make the id mean two things, and `create pipeline` would use it in place of the type.
pub(crate) fn check_id(id: &str) -> Result<(), Vec<Problem>> {
    if id == clyote_core::official::FOLDER {
        return Err(vec![refusal(
            "CLY-MANIFEST-ID-AMBIGUOUS",
            "/id",
            format!(
                "{id} is the folder of the published manifests, manifests/{id}/: choose another name."
            ),
        )]);
    }
    if crate::commands::create::is_reserved(id) {
        return Err(vec![refusal(
            "CLY-DOCUMENT-ID-INVALID",
            "/id",
            crate::commands::create::reserved_message(id),
        )]);
    }
    if !crate::commands::source::ships(id) {
        return Ok(());
    }
    Err(vec![refusal(
        "CLY-MANIFEST-ID-AMBIGUOUS",
        "/id",
        format!(
            "{id} is a source type of this program: choose another name, or read it with `{CLI} create pipeline PIPELINE --source {id}`."
        ),
    )])
}

/// Refuses, before the API is read, a target that [`deliver`] could not write: a path that is taken
/// without `--force`, or a folder no file can be made in. Nothing is left behind.
pub(crate) fn check_target(target: &Path, force: bool) -> Result<(), Vec<Problem>> {
    if let Ok(found) = std::fs::symlink_metadata(target)
        && (!force || !found.is_file())
    {
        let taken = Undelivered::Occupied {
            file: found.is_file(),
        };
        return Err(taken.problem(target).into_iter().collect());
    }
    let folder = target
        .ancestors()
        .skip(1)
        .find(|folder| !folder.as_os_str().is_empty() && folder.symlink_metadata().is_ok())
        .unwrap_or_else(|| Path::new("."));
    let probe = folder.join(format!(".manifest-check-{}.tmp", uuid::Uuid::new_v4()));
    match std::fs::File::create_new(&probe) {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
            Ok(())
        }
        Err(_) => Err(vec![refusal(
            "CLY-MANIFEST-WRITE-FAILED",
            "",
            format!("No file can be written in {}.", folder.display()),
        )]),
    }
}

/// The end of `create source`: the text in the file `target`, or with `plan` on standard output
/// with nothing written.
pub(crate) fn deliver(
    target: &Path,
    yaml: &str,
    force: bool,
    plan: bool,
) -> Result<(), Undelivered> {
    if plan {
        clyote_runtime::out!("{yaml}");
        return Ok(());
    }
    // The check is early advice; the publication is what decides, atomically.
    let found = std::fs::symlink_metadata(target).ok();
    if let Some(found) = &found
        && (!force || !found.is_file())
    {
        return Err(Undelivered::Occupied {
            file: found.is_file(),
        });
    }
    if force {
        return super::write_or_print_manifest(target, Some(target), false, yaml)
            .map_err(Undelivered::Failed);
    }
    super::publish_manifest_without_replacing(target, yaml).map_err(|failure| match failure {
        super::PublishFailure::Exists => Undelivered::Occupied { file: true },
        super::PublishFailure::Failed(message) => Undelivered::Failed(message),
    })
}

/// What a plan says of its file, after the manifest it printed.
pub(crate) fn planned(target: &Path, force: bool) -> String {
    let shown = clyote_core::home::shown(target);
    if target.exists() && !force {
        format!("Nothing was written. {shown} exists: replacing it needs --force.")
    } else {
        format!("Nothing was written. Without --plan this is written to {shown}.")
    }
}

/// The refusal of a call that gives no `--url`, as `create source` prints it.
pub(crate) fn missing_url(message: &str, report_json: bool) -> String {
    render(
        &[refusal(BASE_URL_INVALID, "/base_url", message.to_owned())],
        report_json,
    )
}

/// The refusals as `create source` prints them: one line each, or with `--json` one JSON
/// array.
pub(super) fn render(problems: &[Problem], report_json: bool) -> String {
    if report_json {
        let all: Vec<Value> = problems.iter().map(Problem::to_json).collect();
        Value::Array(all).to_string()
    } else {
        problems
            .iter()
            .map(Problem::text)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// What the flags say over a manifest derived from a document. Each rule is the one of a manifest
/// written from flags alone.
pub(super) struct Given {
    pub(super) base_url: Option<String>,
    /// The `auth` block and its `config_schema`, when an authentication flag is given.
    pub(super) auth: Option<(Value, Value)>,
    pub(super) headers: Map<String, Value>,
    pub(super) params: Map<String, Value>,
    pub(super) description: Option<String>,
}

pub(super) fn given(args: &CreateArgs, problems: &mut Vec<Problem>) -> Given {
    let base_url = args.base_url.as_deref().and_then(|url| {
        clyote_core::authoring::base_url(url)
            .map_err(|message| {
                problems.push(refusal(BASE_URL_INVALID, "/base_url", message));
            })
            .ok()
    });
    let asked = args.auth.is_some() || args.auth_header.is_some() || args.auth_param.is_some();
    let auth = if asked {
        auth(args).map_err(|found| problems.extend(found)).ok()
    } else {
        None
    };
    Given {
        base_url,
        auth,
        headers: headers(&args.header, problems),
        params: params(0, "", &args.param, problems),
        description: description(&args.documentation, problems),
    }
}

/// Without `--stream`, `--url` is the address of one list, as `create pipeline --source` reads it:
/// everything up to its last part is the base URL, and that part is the stream. The stream's name,
/// or nothing when the flags are left as given.
fn stream_from_url(args: &mut CreateArgs) -> Option<String> {
    if !args.stream.is_empty() {
        return None;
    }
    let (base_url, path) = split_url(args.base_url.as_deref()?)?;
    let name = stream_name_of(&path);
    args.stream.push(format!("{name}={path}"));
    args.base_url = Some(base_url);
    Some(name)
}

pub(crate) fn run(mut args: CreateArgs, dir: &Path, plan: bool, api: &Api) -> Result<(), String> {
    let report_json = args.report_json;
    let named = stream_from_url(&mut args);
    let manifest = build(&args).map_err(|problems| render(&problems, report_json))?;
    if let Some(name) = named.filter(|_| !report_json) {
        clyote_runtime::view::step(
            "Stream",
            &name,
            "(after the path of --url; --stream NAME=PATH gives another)",
            &format!(
                "The stream is named `{name}`, after the path of --url; --stream NAME=PATH gives another."
            ),
        );
    }
    let yaml = manifest_yaml(&manifest);
    if clyote_core::parse_config_yaml(yaml.as_bytes())
        .as_ref()
        .ok()
        != Some(&manifest)
    {
        return Err(
            "CLY-MANIFEST-SERIALIZE-FAILED: the YAML written did not preserve the manifest."
                .to_owned(),
        );
    }
    let id = manifest["id"].as_str().unwrap_or_default();
    let target = target(dir, args.out.as_deref(), id);
    let looked = look::before_writing(api, id, &yaml, &target, args.force, plan, report_json)
        .map_err(|problems| render(&problems, report_json))?;
    let yaml = looked.as_ref().map_or(&yaml, |found| &found.yaml);
    // A plan of `--json` prints no YAML of its own: the document holds it.
    if !(plan && report_json) {
        deliver(&target, yaml, args.force, plan).map_err(|undelivered| {
            match undelivered.problem(&target) {
                Ok(problem) => render(&[problem], report_json),
                Err(message) => message,
            }
        })?;
    }
    if report_json {
        let mut report = json!({"status": "ok", "id": manifest["id"]});
        describe(&mut report, &manifest);
        if let Some(found) = &looked {
            report["looked_at"] = found.report();
        }
        print_document(report, yaml, plan);
    } else if let Some(found) = &looked {
        eprintln!("{}", found.closing(&target, id, args.force, plan));
    } else if plan {
        eprintln!("{}", planned(&target, args.force));
    } else {
        eprintln!("{}", super::import::closing(&target, id));
    }
    Ok(())
}

/// The one JSON document of `create source --json` on standard output: `report`, and under
/// `content` the manifest as written, or as it would be.
pub(super) fn print_document(mut report: Value, yaml: &str, plan: bool) {
    report["schema_version"] = json!(1);
    report["content"] = json!(yaml);
    if plan {
        report["plan"] = json!(true);
    }
    clyote_runtime::outln!(
        "{}",
        serde_json::to_string_pretty(&report).expect("a report serializes")
    );
}

/// The keys of a report that say what `manifest` holds.
pub(super) fn describe(report: &mut Value, manifest: &Value) {
    report["streams"] = json!(manifest["streams"].as_array().map_or(0, Vec::len));
    report["auth"] = manifest["auth"]["type"].clone();
    report["secrets"] = json!(secret_names(manifest));
}

/// The `config_schema` entries the manifest marks secret, in name order.
fn secret_names(manifest: &Value) -> Vec<String> {
    let mut names: Vec<String> = manifest["config_schema"]["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, property)| property["secret"] == true)
        .map(|(name, _)| name.clone())
        .collect();
    names.sort();
    names
}

/// The manifest the flags describe, or every refusal of them.
pub(crate) fn build(args: &CreateArgs) -> Result<Value, Vec<Problem>> {
    let mut problems = Vec::new();
    let id = args.id.as_deref().unwrap_or_default();
    if !valid_id(id) {
        problems.push(refusal(
            ID_INVALID,
            "/id",
            "A manifest id is a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters.",
        ));
    }
    let given_url = args.base_url.as_deref().unwrap_or_default();
    let base_url = match clyote_core::authoring::base_url(given_url) {
        Ok(url) => url,
        Err(message) => {
            problems.push(refusal(BASE_URL_INVALID, "/base_url", message));
            String::new()
        }
    };
    // A base URL that was refused still lets each stream path be checked, against a stand-in.
    let path_base = if base_url.is_empty() {
        "https://example.invalid/"
    } else {
        &base_url
    };
    let streams = streams(args, path_base, &mut problems);
    if args.stream.is_empty() {
        problems.push(refusal(
            STREAM_INVALID,
            "/streams",
            "--url has no path to name a stream after; add --stream NAME=PATH, for example --stream orders=v1/orders.",
        ));
    }
    let headers = headers(&args.header, &mut problems);
    let (auth, config_schema) = match auth(args) {
        Ok(found) => found,
        Err(found) => {
            problems.extend(found);
            (Value::Null, Value::Null)
        }
    };
    let description = description(&args.documentation, &mut problems);
    if !problems.is_empty() {
        return Err(problems);
    }
    let first = streams[0]["name"].clone();
    let mut manifest = Map::new();
    manifest.insert(
        "api_version".into(),
        json!(clyote_core::product::document::API_VERSION),
    );
    manifest.insert("kind".into(), json!("manifest"));
    manifest.insert("id".into(), json!(id));
    manifest.insert("version".into(), json!("0.1.0"));
    if let Some(description) = description {
        manifest.insert("description".into(), json!(description));
    }
    if !config_schema.is_null() {
        manifest.insert("config_schema".into(), config_schema);
    }
    manifest.insert("base_url".into(), json!(base_url));
    manifest.insert("auth".into(), auth);
    if !headers.is_empty() {
        manifest.insert("headers".into(), Value::Object(headers));
    }
    manifest.insert("check".into(), json!({"stream_names": [first]}));
    manifest.insert("streams".into(), Value::Array(streams));
    Ok(Value::Object(manifest))
}

fn valid_id(id: &str) -> bool {
    let mut characters = id.chars();
    id.len() <= 64
        && characters.next().is_some_and(|c| c.is_ascii_lowercase())
        && characters
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'))
}

/// `NAME=VALUE` as one flag gives it.
fn pair<'a>(flag: &str, shape: &str, text: &'a str) -> Result<(&'a str, &'a str), String> {
    text.split_once('=')
        .ok_or_else(|| format!("{flag} takes {shape}, and `{text}` has no `=`."))
}

fn valid_stream_name(name: &str) -> bool {
    name.len() <= 64
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

/// A field name of a record or a response: one or more characters, none of the separators of the
/// flags.
fn valid_field(field: &str) -> bool {
    !field.is_empty()
        && field.len() <= 128
        && !field
            .bytes()
            .any(|b| b.is_ascii_control() || b == b' ' || matches!(b, b'.' | b',' | b'='))
}

fn streams(args: &CreateArgs, base_url: &str, problems: &mut Vec<Problem>) -> Vec<Value> {
    if args.stream.len() > MAX_STREAMS {
        problems.push(refusal(
            STREAM_INVALID,
            "/streams",
            "A manifest declares at most 256 streams.",
        ));
        return Vec::new();
    }
    let mut streams: Vec<Map<String, Value>> = Vec::new();
    let mut at: BTreeMap<String, usize> = BTreeMap::new();
    for (index, text) in args.stream.iter().enumerate() {
        let (name, path) = match pair("--stream", "NAME=PATH", text) {
            Ok(found) => found,
            Err(message) => {
                problems.push(refusal(
                    STREAM_INVALID,
                    format!("/streams/{index}"),
                    message,
                ));
                continue;
            }
        };
        if !valid_stream_name(name) {
            problems.push(refusal(
                STREAM_INVALID,
                format!("/streams/{index}/name"),
                "A stream name is a letter or digit, then letters, digits, hyphens or underscores, at most 64 characters.",
            ));
            continue;
        }
        if at.contains_key(name) {
            problems.push(refusal(
                STREAM_INVALID,
                format!("/streams/{index}/name"),
                "Two streams have this name; every stream name must be unique.",
            ));
            continue;
        }
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        if !clyote_core::authoring::stream_path(base_url, path) {
            problems.push(refusal(
                STREAM_INVALID,
                format!("/streams/{index}/path"),
                "A stream path is a non-empty path relative to the base URL that stays below the base path on its origin, with no scheme, fragment, template, space or `.` or `..` segment, even percent-encoded.",
            ));
            continue;
        }
        let params = params(index, query, &args.param, problems);
        at.insert(name.to_owned(), streams.len());
        let mut stream = Map::new();
        stream.insert("name".into(), json!(name));
        stream.insert("path".into(), json!(path.trim_start_matches('/')));
        stream.insert("method".into(), json!("GET"));
        if !params.is_empty() {
            stream.insert("params".into(), Value::Object(params));
        }
        streams.push(stream);
    }
    keys(args, &mut streams, &at, &unknown_stream, problems);
    streams
        .into_iter()
        .map(|mut stream| {
            // A schema `detect schema` replaces; `{type: object}` accepts every record.
            stream.insert("schema".into(), json!({"type": "object"}));
            Value::Object(stream)
        })
        .collect()
}

/// `--records-path` and `--primary-key`, each on the stream it names. `at` finds a stream by its
/// name, and `unknown` is the refusal of a flag that names another.
pub(super) fn keys(
    args: &CreateArgs,
    streams: &mut [Map<String, Value>],
    at: &BTreeMap<String, usize>,
    unknown: &dyn Fn(&str, &str) -> Problem,
    problems: &mut Vec<Problem>,
) {
    for text in &args.records_path {
        // With one stream the field alone says enough. Its own name alone is a `=FIELD` forgotten.
        let alone = at
            .keys()
            .next()
            .filter(|name| at.len() == 1 && !text.contains('=') && *name != text)
            .map(|name| (name.as_str(), text.as_str()));
        match alone.map_or_else(|| pair("--records-path", "NAME=FIELD[.FIELD...]", text), Ok) {
            Ok((name, fields)) => {
                let Some(&index) = at.get(name) else {
                    problems.push(unknown("--records-path", name));
                    continue;
                };
                let fields: Vec<&str> = fields.split('.').collect();
                if !fields.iter().all(|field| valid_field(field)) {
                    problems.push(refusal(
                        STREAM_INVALID,
                        format!("/streams/{index}/records_path"),
                        "A records path is field names joined by `.`; none may be empty or hold a space, `,` or `=`.",
                    ));
                } else if streams[index].contains_key("records_path") {
                    problems.push(refusal(
                        STREAM_INVALID,
                        format!("/streams/{index}/records_path"),
                        "This stream has two records paths; give one.",
                    ));
                } else {
                    streams[index].insert("records_path".into(), json!(fields));
                }
            }
            Err(message) => problems.push(refusal(STREAM_INVALID, "/streams", message)),
        }
    }
    for text in &args.primary_key {
        match pair("--primary-key", "NAME=FIELD[,FIELD...]", text) {
            Ok((name, fields)) => {
                let Some(&index) = at.get(name) else {
                    problems.push(unknown("--primary-key", name));
                    continue;
                };
                let fields: Vec<&str> = fields.split(',').collect();
                if !fields.iter().all(|field| valid_field(field))
                    || clyote_core::mapping::parse_primary_key(&json!(fields)).is_err()
                {
                    problems.push(refusal(
                        STREAM_INVALID,
                        format!("/streams/{index}/primary_key"),
                        "A primary key is field names joined by `,`, each once; none may be empty or hold a space, `.` or `=`.",
                    ));
                } else if streams[index].contains_key("primary_key") {
                    problems.push(refusal(
                        STREAM_INVALID,
                        format!("/streams/{index}/primary_key"),
                        "This stream has two primary keys; give one.",
                    ));
                } else {
                    streams[index].insert("primary_key".into(), json!(fields));
                }
            }
            Err(message) => problems.push(refusal(STREAM_INVALID, "/streams", message)),
        }
    }
}

/// The query parameters of one stream: those its path ends in, then those `--param` gives.
fn params(
    index: usize,
    query: &str,
    flags: &[String],
    problems: &mut Vec<Problem>,
) -> Map<String, Value> {
    let mut found = clyote_core::authoring::query_pairs(query);
    for text in flags {
        match pair("--param", "KEY=VALUE", text) {
            Ok((name, value)) => found.push((name.to_owned(), value.to_owned())),
            Err(message) => problems.push(refusal(REQUEST_INVALID, "/streams", message)),
        }
    }
    let mut params = Map::new();
    for (name, value) in found {
        let at = format!("/streams/{index}/params/{name}");
        if clyote_core::authoring::credential_name(&name) {
            problems.push(refusal(
                AUTH_INVALID,
                at,
                format!("`{name}` looks like a credential, and a manifest holds none: use --auth api_key --auth-param {name}."),
            ));
        } else if name.is_empty() || !literal(&name) || !literal(&value) {
            problems.push(refusal(
                REQUEST_INVALID,
                at,
                "A query parameter has a name, and its name and value are literal text: no template and no control character.",
            ));
        } else if params.insert(name.clone(), json!(value)).is_some() {
            problems.push(refusal(
                REQUEST_INVALID,
                at,
                format!("`{name}` is given twice; a parameter has one value."),
            ));
        }
    }
    params
}

/// The headers `--header` gives.
fn headers(flags: &[String], problems: &mut Vec<Problem>) -> Map<String, Value> {
    let mut headers = Map::new();
    for text in flags {
        let (name, value) = match pair("--header", "NAME=VALUE", text) {
            Ok(found) => found,
            Err(message) => {
                problems.push(refusal(REQUEST_INVALID, "/headers", message));
                continue;
            }
        };
        let at = format!("/headers/{name}");
        let framing = [
            "host",
            "content-length",
            "transfer-encoding",
            "connection",
            "upgrade",
        ];
        if clyote_core::authoring::credential_name(name) {
            problems.push(refusal(
                AUTH_INVALID,
                at,
                format!("`{name}` looks like a credential, and a manifest holds none: use --auth bearer, or --auth api_key --auth-header {name}."),
            ));
        } else if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            || framing.iter().any(|own| name.eq_ignore_ascii_case(own))
            || !literal(value)
        {
            problems.push(refusal(
                REQUEST_INVALID,
                at,
                "A header is a name of letters, digits, '-', '_' or '.' that Clyote does not set itself, and a literal value: no template, no control character.",
            ));
        } else if headers
            .keys()
            .any(|own: &String| own.eq_ignore_ascii_case(name))
        {
            problems.push(refusal(
                REQUEST_INVALID,
                at,
                format!("`{name}` is given twice; a header has one value."),
            ));
        } else {
            headers.insert(name.to_owned(), json!(value));
        }
    }
    headers
}

/// Whether text is sent as written: no template and no control character.
fn literal(text: &str) -> bool {
    !text.contains("{{") && !text.contains("{%") && !text.chars().any(char::is_control)
}

/// A refusal of a stream flag.
pub(super) fn stream_refusal(path: impl Into<String>, message: impl Into<String>) -> Problem {
    refusal(STREAM_INVALID, path, message)
}

fn unknown_stream(flag: &str, name: &str) -> Problem {
    refusal(
        STREAM_INVALID,
        "/streams",
        format!("{flag} names `{name}`, and no --stream has that name."),
    )
}

/// The `auth` block and the `config_schema` that holds its credentials.
fn auth(args: &CreateArgs) -> Result<(Value, Value), Vec<Problem>> {
    let secret =
        |description: &str| json!({"type": "string", "secret": true, "description": description});
    let schema = |properties: Vec<(&str, Value)>| {
        let required: Vec<&str> = properties.iter().map(|(name, _)| *name).collect();
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": required,
            "properties": properties.into_iter().map(|(name, property)| (name.to_owned(), property)).collect::<Map<String, Value>>(),
        })
    };
    let refuse = |path: &str, message: &str| Err(vec![refusal(AUTH_INVALID, path, message)]);
    let unused = |flag: &str, path: &str, value: &Option<String>| {
        value.as_ref().map(|_| {
            refusal(
                AUTH_INVALID,
                path,
                format!("{flag} applies only to --auth api_key."),
            )
        })
    };
    let kind = args.auth.as_deref().unwrap_or("none");
    match kind {
        "none" | "bearer" | "basic" => {
            let problems: Vec<Problem> = [
                unused("--auth-header", "/auth/header", &args.auth_header),
                unused("--auth-param", "/auth/param", &args.auth_param),
            ]
            .into_iter()
            .flatten()
            .collect();
            if !problems.is_empty() {
                return Err(problems);
            }
            Ok(match kind {
                "bearer" => (
                    json!({"type": "bearer", "token": "{{ config.api_token }}"}),
                    schema(vec![("api_token", secret("The bearer token."))]),
                ),
                "basic" => (
                    json!({
                        "type": "basic",
                        "username": "{{ config.username }}",
                        "password": "{{ config.password }}",
                    }),
                    schema(vec![
                        (
                            "username",
                            json!({"type": "string", "description": "The user name."}),
                        ),
                        ("password", secret("The password.")),
                    ]),
                ),
                _ => (json!({"type": "none"}), Value::Null),
            })
        }
        _ => match (&args.auth_header, &args.auth_param) {
            (Some(_), Some(_)) => refuse(
                "/auth",
                "--auth api_key takes --auth-header or --auth-param, not both.",
            ),
            (None, None) => refuse(
                "/auth/header",
                "--auth api_key needs --auth-header HEADER or --auth-param PARAMETER to say where the key goes.",
            ),
            (Some(header), None) => {
                if !names_a_header(header) {
                    return refuse(
                        "/auth/header",
                        "--auth-header takes the name of the header that carries the key, such as X-Api-Key, never the key itself; Host, Content-Length, Transfer-Encoding, Content-Type and Connection carry none.",
                    );
                }
                Ok((
                    json!({"type": "api_key", "header": header, "token": "{{ config.api_key }}"}),
                    schema(vec![("api_key", secret("The API key."))]),
                ))
            }
            (None, Some(param)) => {
                if !names_a_parameter(param) {
                    return refuse(
                        "/auth/param",
                        "--auth-param takes the name of the query parameter that carries the key, such as api_key, never the key itself: letters, digits, `-`, `_` and `.`, at most 64 characters.",
                    );
                }
                Ok((
                    json!({"type": "api_key", "param": param, "token": "{{ config.api_key }}"}),
                    schema(vec![("api_key", secret("The API key."))]),
                ))
            }
        },
    }
}

/// Whether `name` can be the header that carries a key.
pub(crate) fn names_a_header(name: &str) -> bool {
    valid_header(name) && !reads_as_a_key(name)
}

/// Whether `name` can be the query parameter that carries a key.
pub(crate) fn names_a_parameter(name: &str) -> bool {
    valid_param(name) && !reads_as_a_key(name)
}

/// Whether `text` reads as a key rather than as the name of the place that carries one: it starts
/// as the keys of common services do, or is long and full of digits.
fn reads_as_a_key(text: &str) -> bool {
    const STARTS: [&str; 15] = [
        "sk-",
        "sk_",
        "pk_",
        "rk_",
        "whsec_",
        "ghp_",
        "gho_",
        "ghs_",
        "github_pat_",
        "glpat-",
        "xoxb-",
        "xoxp-",
        "AKIA",
        "AIza",
        "eyJ",
    ];
    let digits = |part: &str| part.bytes().filter(u8::is_ascii_digit).count();
    let letters = |part: &str| part.bytes().any(|byte| byte.is_ascii_alphabetic());
    STARTS.iter().any(|start| text.starts_with(start))
        || text.len() > 64
        || (text.len() >= 32 && digits(text) >= 8)
        || text
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|word| {
                word.len() >= 32 || (word.len() >= 12 && digits(word) >= 3 && letters(word))
            })
}

fn valid_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        && !matches!(
            lower.as_str(),
            "host" | "content-length" | "transfer-encoding" | "content-type" | "connection"
        )
}

fn valid_param(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// The `description` that records the documentation: one `Documentation: REFERENCE` line each.
fn description(references: &[String], problems: &mut Vec<Problem>) -> Option<String> {
    if references.len() > MAX_DOCUMENTATION {
        problems.push(refusal(
            DOCUMENTATION_INVALID,
            "/description",
            "At most 16 documentation references are recorded.",
        ));
        return None;
    }
    let mut lines = Vec::new();
    for (index, reference) in references.iter().enumerate() {
        match clyote_core::authoring::documentation_reference(reference) {
            Ok(()) => {
                if lines.contains(reference) {
                    continue;
                }
                lines.push(reference.clone());
            }
            Err(message) => problems.push(refusal(
                DOCUMENTATION_INVALID,
                format!("/description/{index}"),
                message,
            )),
        }
    }
    (!lines.is_empty()).then(|| {
        lines
            .iter()
            .map(|reference| format!("Documentation: {reference}"))
            .collect::<Vec<_>>()
            .join("\n")
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/create/tests.rs"]
mod tests;

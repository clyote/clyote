//! Offline OpenAPI 3 manifest bootstrap for `clyote create manifest --from-openapi`.
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use clyote_core::{read_document_value, valid_document_id};
use serde_json::{Map, Value, json};

use super::create::{CreateArgs, Given};
use crate::commands::pipeline::{Problem, manifest_yaml};

/// The most manifest bytes an import reads.
const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;

const MAX_JSON_DEPTH: usize = 64;
const MAX_REF_DEPTH: usize = 32;

/// The base URL of a draft whose document names no `https` server: a placeholder to replace.
pub(crate) const NO_SERVER: &str = "https://api.example.invalid/";

/// Whether a document is named by its address and not by a file.
pub(crate) fn is_address(location: &str) -> bool {
    location.starts_with("https://") || location.starts_with("http://")
}

/// Refuses an address that carries a credential, before it is requested or printed: the message
/// does not repeat it.
pub(crate) fn check_address(url: &str) -> Result<(), String> {
    if clyote_core::authoring::address_holds_credential(url) {
        return Err(
            "The address of the document holds a credential (user information, or a parameter such as a token or a signature), so it was not requested. Download the document and give the file to --from-openapi."
                .to_owned(),
        );
    }
    Ok(())
}

/// A document read from an address, in a folder of its own that is removed with this value.
pub(crate) struct Fetched {
    folder: PathBuf,
    pub(crate) file: PathBuf,
}

impl Drop for Fetched {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

/// The OpenAPI document at `url`, under the rules of a download of a published manifest.
#[cfg(feature = "http")]
pub(crate) fn fetch(url: &str) -> Result<Fetched, String> {
    use crate::commands::source_pull::{FetchFault, download};
    check_address(url)?;
    let bytes = download(url, MAX_MANIFEST_BYTES, true).map_err(|fault| match fault {
        FetchFault::Unreachable => format!("{url} could not be read"),
        FetchFault::Status(status) => format!("{url} answered with status {status}"),
        FetchFault::TooLarge => format!("{url} is larger than 16 MiB"),
    })?;
    let json = bytes
        .iter()
        .find(|byte| !byte.is_ascii_whitespace())
        .is_some_and(|first| *first == b'{');
    let folder = std::env::temp_dir().join(format!(".openapi-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&folder).map_err(|_| "the OpenAPI document could not be staged")?;
    let file = folder.join(if json { "openapi.json" } else { "openapi.yaml" });
    let fetched = Fetched { folder, file };
    std::fs::write(&fetched.file, bytes).map_err(|_| "the OpenAPI document could not be staged")?;
    Ok(fetched)
}

#[cfg(not(feature = "http"))]
pub(crate) fn fetch(_url: &str) -> Result<Fetched, String> {
    Err("this build reads no URL: download the document and give the file".to_owned())
}

/// Why a document gave no draft.
pub(crate) enum Refusal {
    /// The document cannot be read, or gives no stream.
    Document(String),
    /// What the flags ask of it cannot be done.
    Flags(Vec<Problem>),
}

impl From<String> for Refusal {
    fn from(message: String) -> Self {
        Self::Document(message)
    }
}

impl From<&str> for Refusal {
    fn from(message: &str) -> Self {
        Self::Document(message.to_owned())
    }
}

/// One GET operation of the document that a stream can read.
struct Operation<'a> {
    /// The name its `operationId` gives, or its whole path: what `--stream` also selects it by.
    known_as: String,
    name: String,
    path: &'a str,
    /// The schema of its JSON response, when the document gives one.
    response: Option<&'a Value>,
    /// Where the document has the records and what a record is, when that is one thing.
    shape: Option<(Vec<String>, Value)>,
}

/// A draft manifest made from an OpenAPI 3 document.
pub(crate) struct Draft {
    pub(crate) id: String,
    pub(crate) bytes: Vec<u8>,
    /// What the draft could not carry over.
    pub(crate) gaps: Vec<String>,
    /// The streams whose records path the document gave, each with whether it has a list there.
    pub(crate) documented: BTreeMap<String, bool>,
}

/// A draft manifest from an OpenAPI 3 document, and what the draft could not carry over. `id` names
/// the manifest; without it the id comes from the file name. `address` is where the document was
/// read from, when it was not a file. What `flags` say wins over what the document says.
pub(crate) fn bootstrap_manifest(
    path: &Path,
    id: Option<&str>,
    address: Option<&str>,
    flags: &CreateArgs,
) -> Result<Draft, Refusal> {
    let mut problems = Vec::new();
    let given = super::create::given(flags, &mut problems);
    if !problems.is_empty() {
        return Err(Refusal::Flags(problems));
    }
    let raw = std::fs::read(path).map_err(|_| "openapi document could not be read")?;
    if raw.len() > MAX_MANIFEST_BYTES {
        return Err("openapi document exceeds 16 MiB".into());
    }
    let doc = read_document_value(path, "openapi").map_err(|failure| failure.to_string())?;
    check_depth(&doc, 0)?;

    let version = doc
        .get("openapi")
        .and_then(Value::as_str)
        .ok_or("openapi document must declare an `openapi: \"3.x\"` version")?;
    if !version.starts_with("3.") {
        // Only a text shaped like a version is repeated: the file may not be what it was given as.
        let numeric = version.len() <= 16
            && version
                .bytes()
                .all(|byte| byte.is_ascii_digit() || byte == b'.');
        let shown = if numeric {
            format!(" `{version}`")
        } else {
            String::new()
        };
        return Err(
            format!("unsupported OpenAPI version{shown}; only OpenAPI 3.x is supported").into(),
        );
    }
    let paths = doc
        .get("paths")
        .and_then(Value::as_object)
        .ok_or("openapi document must declare a `paths` object")?;

    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or("openapi path needs a valid file stem")?;
    let source_id = id.map_or_else(|| normalize_id(stem), str::to_owned);
    if !valid_document_id(&source_id) {
        return Err(
            "could not derive a valid source id from the OpenAPI file name; use lowercase letters, digits, '-' or '_'".into(),
        );
    }

    let mut gaps = Vec::new();
    let Given {
        base_url,
        auth,
        headers,
        params,
        description,
    } = given;
    let url_base = base_url.unwrap_or_else(|| derive_url_base(&doc, address, &mut gaps));
    let (authenticator, spec) = match auth {
        Some((auth, config_schema)) => (
            Some(auth),
            (!config_schema.is_null()).then_some(config_schema),
        ),
        None => derive_auth(&doc, &mut gaps),
    };

    let mut found = Vec::new();
    let sorted_paths: BTreeMap<&str, &Value> = paths.iter().map(|(k, v)| (k.as_str(), v)).collect();

    for (raw_path, path_item_raw) in sorted_paths {
        let path_item = resolve_ref(&doc, path_item_raw, &mut Vec::new())?;
        let Some(path_obj) = path_item.as_object() else {
            continue;
        };
        let Some(op_raw) = path_obj.get("get") else {
            continue;
        };
        let op = resolve_ref(&doc, op_raw, &mut Vec::new())?;
        if op.get("deprecated").and_then(Value::as_bool) == Some(true) {
            gaps.push(format!("skipped GET {raw_path}: deprecated"));
            continue;
        }
        if raw_path.contains('{') {
            gaps.push(format!(
                "skipped GET {raw_path}: path parameter requires parent/partition router"
            ));
            continue;
        }
        if let Some(req_param) = required_parameter_name(&doc, path_obj, op)? {
            gaps.push(format!(
                "skipped GET {raw_path}: required parameter '{req_param}'"
            ));
            continue;
        }
        let response = response_schema(&doc, op)?;
        let shape = match response {
            Some(schema) => record_shape(&doc, schema)?,
            None => None,
        };
        found.push(Operation {
            name: path_name(raw_path),
            known_as: derive_stream_name(op, raw_path),
            path: raw_path,
            response,
            shape,
        });
    }

    name_streams(&mut found, &flags.stream);
    // The operations with records take their names first, so that one without never changes them.
    let mut used_names = BTreeSet::new();
    for shaped in [true, false] {
        for operation in found.iter_mut().filter(|one| one.shape.is_some() == shaped) {
            operation.name = unique_name(std::mem::take(&mut operation.name), &mut used_names);
        }
    }
    let written = select(&found, flags, &gaps)?;
    for operation in &found {
        if operation.shape.is_none() && !written.iter().any(|one| one.name == operation.name) {
            gaps.push(format!(
                "skipped GET {}: response schema has no unambiguous record shape (stream {})",
                operation.path, operation.name
            ));
        }
    }
    if written.is_empty() {
        return Err(no_stream(&gaps).into());
    }

    let mut streams: Vec<Map<String, Value>> = Vec::new();
    let mut at = BTreeMap::new();
    for operation in &written {
        at.insert(operation.name.clone(), streams.len());
        let mut stream = Map::new();
        stream.insert("name".into(), json!(operation.name));
        stream.insert("path".into(), json!(operation.path.trim_start_matches('/')));
        stream.insert("method".into(), json!("GET"));
        if !params.is_empty() {
            stream.insert("params".into(), Value::Object(params.clone()));
        }
        streams.push(stream);
    }
    super::create::keys(
        flags,
        &mut streams,
        &at,
        &|flag, name| {
            super::create::stream_refusal(
                "/streams",
                format!(
                    "{flag} names `{name}`, and the stream written is `{}`.",
                    written[0].name
                ),
            )
        },
        &mut problems,
    );
    if !problems.is_empty() {
        return Err(Refusal::Flags(problems));
    }
    let mut documented = BTreeMap::new();
    for (stream, operation) in streams.iter_mut().zip(&written) {
        // A records path the flags gave is where the records are; the schema follows it.
        let hand: Option<Vec<String>> = stream.get("records_path").and_then(|fields| {
            fields
                .as_array()?
                .iter()
                .map(|field| field.as_str().map(str::to_owned))
                .collect()
        });
        let schema = match (hand, &operation.shape) {
            (Some(fields), _) => schema_at(&doc, operation, &fields, &mut gaps)?,
            (None, Some((fields, schema))) => {
                stream.insert("records_path".into(), json!(fields));
                let array = operation
                    .response
                    .is_some_and(|response| response["type"] == "array");
                documented.insert(operation.name.clone(), array || !fields.is_empty());
                schema.clone()
            }
            (None, None) => json!({"type": "object"}),
        };
        stream.insert("schema".into(), schema);
    }

    gaps.push(
        "pagination: not derived from OpenAPI; add a paginator if endpoints return multiple pages"
            .into(),
    );
    gaps.push("cursor_sync: not derived from OpenAPI; add a cursor for incremental streams".into());
    // A gap holds words of the document, and goes into a comment of the draft and to the terminal.
    for gap in &mut gaps {
        *gap = one_line(gap);
    }

    let mut manifest = Map::new();
    manifest.insert(
        "api_version".into(),
        json!(clyote_core::product::document::API_VERSION),
    );
    manifest.insert("kind".into(), json!("manifest"));
    manifest.insert("id".into(), json!(source_id));
    manifest.insert("version".into(), json!("0.1.0"));
    if let Some(description) = description {
        manifest.insert("description".into(), json!(description));
    }
    manifest.insert("base_url".into(), json!(url_base));
    if let Some(auth) = authenticator {
        manifest.insert("auth".into(), auth);
    }
    if let Some(config_schema) = spec {
        manifest.insert("config_schema".into(), config_schema);
    }
    if !headers.is_empty() {
        manifest.insert("headers".into(), Value::Object(headers));
    }
    manifest.insert(
        "streams".into(),
        Value::Array(streams.into_iter().map(Value::Object).collect()),
    );

    let body = manifest_yaml(&Value::Object(manifest));
    let mut out =
        String::from("# Generated by clyote create manifest --from-openapi (draft manifest)\n");
    for gap in &gaps {
        out.push_str(&format!("# GAP: {gap}\n"));
    }
    out.push_str(&body);
    Ok(Draft {
        id: source_id,
        bytes: out.into_bytes(),
        gaps,
        documented,
    })
}

/// The operations the manifest is written from: those `--stream` names, or every one whose records
/// the document shows. `--records-path` and `--primary-key` are of one stream.
fn select<'found, 'doc>(
    found: &'found [Operation<'doc>],
    flags: &CreateArgs,
    gaps: &[String],
) -> Result<Vec<&'found Operation<'doc>>, Refusal> {
    let refuse =
        |message: String| Refusal::Flags(vec![super::create::stream_refusal("/streams", message)]);
    let names = |list: &[&Operation]| {
        const SHOWN: usize = 20;
        let mut text = list
            .iter()
            .take(SHOWN)
            .map(|one| one.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        if list.len() > SHOWN {
            text.push_str(&format!(" and {} more", list.len() - SHOWN));
        }
        text
    };
    // The streams `--records-path` gives a place for.
    let placed: BTreeSet<&str> = flags
        .records_path
        .iter()
        .filter_map(|text| text.split_once('=').map(|(name, _)| name))
        .collect();
    let mut written: Vec<&Operation> = Vec::new();
    for name in &flags.stream {
        if name.contains('=') {
            return Err(refuse(format!(
                "With --from-openapi, --stream NAME selects a stream of the document and takes no path: `{name}` has one."
            )));
        }
        let Some(one) = found.iter().find(|one| one.name == *name) else {
            let all: Vec<&Operation> = found.iter().collect();
            if all.is_empty() {
                return Err(no_stream(gaps).into());
            }
            return Err(refuse(format!(
                "--stream names `{name}`, and the document has no such stream. It has: {}.",
                names(&all)
            )));
        };
        if one.shape.is_none() && !placed.contains(name.as_str()) {
            return Err(refuse(format!(
                "The document does not show one list of records for `{name}`: say where they are with --records-path {name}=FIELD."
            )));
        }
        if !written.iter().any(|own| own.name == one.name) {
            written.push(one);
        }
    }
    if flags.stream.is_empty() {
        written = found.iter().filter(|one| one.shape.is_some()).collect();
        // With no list found, a records path can name the one operation to read.
        if written.is_empty() {
            written = found
                .iter()
                .filter(|one| placed.contains(one.name.as_str()))
                .collect();
        }
    }
    if (!flags.records_path.is_empty() || !flags.primary_key.is_empty()) && written.len() > 1 {
        let named = flags
            .records_path
            .iter()
            .chain(&flags.primary_key)
            .filter_map(|text| text.split_once('=').map(|(name, _)| name))
            .find(|name| found.iter().any(|one| one.name == *name))
            .unwrap_or(written[0].name.as_str());
        return Err(refuse(format!(
            "Several streams would be written ({}), and --records-path and --primary-key are for one: select it with --stream NAME, such as --stream {named}.",
            names(&written)
        )));
    }
    Ok(written)
}

/// The schema of the records at `fields`, where the flags say they are.
fn schema_at(
    doc: &Value,
    operation: &Operation,
    fields: &[String],
    gaps: &mut Vec<String>,
) -> Result<Value, String> {
    let (path, shown) = (operation.path, fields.join("."));
    let mut node = match operation.response {
        Some(schema) => Some(resolve_ref(doc, schema, &mut Vec::new())?),
        None => None,
    };
    for field in fields {
        node = match node.and_then(|at| at.get("properties")?.get(field)) {
            Some(next) => Some(resolve_ref(doc, next, &mut Vec::new())?),
            None => None,
        };
    }
    if let Some(node) = node {
        let records = match node.get("items") {
            Some(items) if node.get("type").and_then(Value::as_str) == Some("array") => items,
            _ => node,
        };
        if let Some(schema) = convert_object_schema(doc, records, 0)? {
            return Ok(schema);
        }
    } else if let Some((_, schema)) = &operation.shape {
        // The document knows what a record is and has it in another place.
        let mut schema = schema.clone();
        if let Some(object) = schema.as_object_mut() {
            object.remove("required");
        }
        gaps.push(format!(
            "records_path: the document has no `{shown}` in the response of GET {path}; the fields of its records were kept, none required"
        ));
        return Ok(schema);
    }
    gaps.push(format!(
        "records_path: the document does not describe the records at `{shown}` of GET {path}; the schema accepts any object"
    ));
    Ok(json!({"type": "object"}))
}

/// The refusal of a document that gives no stream: what to do, then one reason on each line.
fn no_stream(gaps: &[String]) -> String {
    const SHOWN: usize = 20;
    let cli = clyote_core::product::command::CLI;
    let mut text = format!(
        "Write the manifest from the address of one list instead: `{cli} create manifest MANIFEST --url URL --stream NAME=PATH`."
    );
    let skipped: Vec<&String> = gaps
        .iter()
        .filter(|gap| gap.starts_with("skipped "))
        .collect();
    if skipped.iter().any(|gap| gap.contains(" (stream ")) {
        text.push_str("\nOr say where the records of one stream below are: --records-path NAME=FIELD, with --stream NAME.");
    }
    text.push_str("\nNo stream could be derived from the OpenAPI document:");
    if skipped.is_empty() {
        text.push_str("\n  it declares no GET operation");
    }
    for reason in skipped.iter().take(SHOWN) {
        text.push_str("\n  ");
        text.push_str(&one_line(reason));
    }
    if skipped.len() > SHOWN {
        text.push_str(&format!("\n  and {} more", skipped.len() - SHOWN));
    }
    text
}

/// `text` of the document on one line: each control character, and each of the two Unicode line
/// ends that older YAML readers take as one, is a space.
fn one_line(text: &str) -> String {
    text.replace(
        |character: char| character.is_control() || matches!(character, '\u{2028}' | '\u{2029}'),
        " ",
    )
}

fn check_depth(value: &Value, depth: usize) -> Result<(), String> {
    if depth > MAX_JSON_DEPTH {
        return Err("openapi document exceeds maximum nesting depth".into());
    }
    match value {
        Value::Array(items) => {
            for item in items {
                check_depth(item, depth + 1)?;
            }
        }
        Value::Object(map) => {
            for v in map.values() {
                check_depth(v, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn normalize_id(stem: &str) -> String {
    let mut out = String::new();
    for ch in stem.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() || lower == '-' || lower == '_' {
            out.push(lower);
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    out.trim_matches(['-', '_']).to_owned()
}

fn derive_url_base(doc: &Value, address: Option<&str>, gaps: &mut Vec<String>) -> String {
    let server = doc
        .pointer("/servers/0/url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|url| !url.is_empty() && !url.contains('{'));
    // A relative server URL is relative to where the document is.
    let absolute = server.and_then(|url| {
        if url.contains("://") {
            Some(url.to_owned())
        } else {
            clyote_core::authoring::resolved_address(address?, url)
        }
    });
    if let Some(url) = absolute.filter(|url| url.starts_with("https://")) {
        if url.ends_with('/') {
            url
        } else {
            format!("{url}/")
        }
    } else {
        gaps.push(
            "url_base: servers[0].url is absent, non-https, templated, or relative in a file; replace placeholder"
                .into(),
        );
        NO_SERVER.into()
    }
}

fn derive_auth(doc: &Value, gaps: &mut Vec<String>) -> (Option<Value>, Option<Value>) {
    let Some(schemes) = doc
        .pointer("/components/securitySchemes")
        .and_then(Value::as_object)
    else {
        return (None, None);
    };
    if schemes.is_empty() {
        return (None, None);
    }
    let sorted: BTreeMap<&str, &Value> = schemes.iter().map(|(k, v)| (k.as_str(), v)).collect();
    if sorted.len() > 1 {
        let names = sorted.keys().copied().collect::<Vec<_>>().join(", ");
        gaps.push(format!(
            "authenticator: multiple securitySchemes ({names}) found; configure manually"
        ));
        return (None, None);
    }
    let (name, scheme) = sorted.into_iter().next().unwrap();
    let kind = scheme.get("type").and_then(Value::as_str).unwrap_or("");
    let http_scheme = scheme
        .get("scheme")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    match (kind, http_scheme.as_str()) {
        ("http", "bearer") => (
            Some(json!({
                "type": "bearer",
                "token": "{{ config['api_token'] }}",
            })),
            Some(spec_with(
                vec![("api_token", json!({"type": "string", "secret": true}))],
                vec!["api_token"],
            )),
        ),
        ("http", "basic") => (
            Some(json!({
                "type": "basic",
                "username": "{{ config['username'] }}",
                "password": "{{ config['password'] }}",
            })),
            Some(spec_with(
                vec![
                    ("password", json!({"type": "string", "secret": true})),
                    ("username", json!({"type": "string"})),
                ],
                vec!["username", "password"],
            )),
        ),
        ("apiKey", _)
            if scheme.get("in").and_then(Value::as_str) == Some("header")
                && scheme
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|h| !h.is_empty()) =>
        {
            let header = scheme["name"].as_str().unwrap();
            (
                Some(json!({
                    "type": "api_key",
                    "token": "{{ config['api_key'] }}",
                    "header": header,
                })),
                Some(spec_with(
                    vec![("api_key", json!({"type": "string", "secret": true}))],
                    vec!["api_key"],
                )),
            )
        }
        _ => {
            gaps.push(format!(
                "authenticator: unsupported securityScheme '{name}' (type={kind}); configure manually"
            ));
            (None, None)
        }
    }
}

fn spec_with(props: Vec<(&str, Value)>, required: Vec<&str>) -> Value {
    let mut properties = Map::new();
    for (k, v) in props {
        properties.insert(k.to_owned(), v);
    }
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": required,
        "properties": properties,
    })
}

fn required_parameter_name(
    doc: &Value,
    path_obj: &Map<String, Value>,
    op: &Value,
) -> Result<Option<String>, String> {
    let path_params = path_obj
        .get("parameters")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    let op_params = op
        .get("parameters")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    for param_raw in path_params.chain(op_params) {
        let param = resolve_ref(doc, param_raw, &mut Vec::new())?;
        if param.get("required").and_then(Value::as_bool) == Some(true) {
            let name = param
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("parameter")
                .to_owned();
            return Ok(Some(name));
        }
    }
    Ok(None)
}

/// The schema of the JSON response of `op`, when the document gives one.
fn response_schema<'a>(doc: &'a Value, op: &'a Value) -> Result<Option<&'a Value>, String> {
    let Some(responses) = op.get("responses").and_then(Value::as_object) else {
        return Ok(None);
    };
    let Some(resp_raw) = responses.get("200").or_else(|| responses.get("201")) else {
        return Ok(None);
    };
    let resp = resolve_ref(doc, resp_raw, &mut Vec::new())?;
    let Some(content) = resp.get("content").and_then(Value::as_object) else {
        return Ok(None);
    };
    let json_media = content.get("application/json").or_else(|| {
        content
            .iter()
            .find(|(k, _)| k.ends_with("+json"))
            .map(|(_, v)| v)
    });
    let Some(schema_raw) = json_media.and_then(|m| m.get("schema")) else {
        return Ok(None);
    };
    Ok(Some(resolve_ref(doc, schema_raw, &mut Vec::new())?))
}

/// Where a response has its records and what one is, when the schema shows one list or one record.
fn record_shape(doc: &Value, schema: &Value) -> Result<Option<(Vec<String>, Value)>, String> {
    let kind = schema.get("type").and_then(Value::as_str);
    if kind == Some("array")
        && let Some(items_raw) = schema.get("items")
    {
        let items = resolve_ref(doc, items_raw, &mut Vec::new())?;
        if let Some(obj) = convert_object_schema(doc, items, 0)? {
            return Ok(Some((Vec::new(), obj)));
        }
    }
    if (kind == Some("object") || schema.get("properties").is_some())
        && let Some(props) = schema.get("properties").and_then(Value::as_object)
    {
        let mut array_props = Vec::new();
        for (prop_name, prop_raw) in props {
            let prop = resolve_ref(doc, prop_raw, &mut Vec::new())?;
            if prop.get("type").and_then(Value::as_str) == Some("array")
                && let Some(items_raw) = prop.get("items")
            {
                let items = resolve_ref(doc, items_raw, &mut Vec::new())?;
                if let Some(obj) = convert_object_schema(doc, items, 0)? {
                    array_props.push((prop_name.clone(), obj));
                }
            }
        }
        if array_props.len() == 1 {
            let (prop_name, obj) = array_props.into_iter().next().unwrap();
            return Ok(Some((vec![prop_name], obj)));
        }
        if array_props.is_empty()
            && !props.is_empty()
            && let Some(obj) = convert_object_schema(doc, schema, 0)?
        {
            return Ok(Some((Vec::new(), obj)));
        }
    }
    Ok(None)
}

fn convert_object_schema(
    doc: &Value,
    schema: &Value,
    depth: usize,
) -> Result<Option<Value>, String> {
    if depth > MAX_REF_DEPTH {
        return Err("openapi schema exceeds maximum nesting depth".into());
    }
    let resolved = resolve_ref(doc, schema, &mut Vec::new())?;
    let Some(props) = resolved.get("properties").and_then(Value::as_object) else {
        return Ok(None);
    };
    let sorted: BTreeMap<&str, &Value> = props.iter().map(|(k, v)| (k.as_str(), v)).collect();
    let mut out_props = Map::new();
    for (name, prop_raw) in sorted {
        out_props.insert(
            name.to_owned(),
            convert_field_schema(doc, prop_raw, depth + 1)?,
        );
    }
    let mut out = Map::new();
    out.insert("type".into(), json!("object"));
    out.insert("properties".into(), Value::Object(out_props));
    if let Some(req) = resolved.get("required").and_then(Value::as_array) {
        let mut req_names: Vec<String> = req
            .iter()
            .filter_map(Value::as_str)
            .filter(|name| props.contains_key(*name))
            .map(str::to_owned)
            .collect();
        req_names.sort();
        if !req_names.is_empty() {
            out.insert("required".into(), json!(req_names));
        }
    }
    Ok(Some(Value::Object(out)))
}

fn convert_field_schema(doc: &Value, raw: &Value, depth: usize) -> Result<Value, String> {
    if depth > MAX_REF_DEPTH {
        return Err("openapi field schema exceeds maximum depth".into());
    }
    let field = resolve_ref(doc, raw, &mut Vec::new())?;
    let nullable = field.get("nullable").and_then(Value::as_bool) == Some(true);
    let mut out = Map::new();
    if let Some(kind) = field.get("type").and_then(Value::as_str) {
        if nullable {
            out.insert("type".into(), json!([kind, "null"]));
        } else {
            out.insert("type".into(), json!(kind));
        }
    } else if let Some(kinds) = field.get("type").and_then(Value::as_array) {
        out.insert("type".into(), Value::Array(kinds.clone()));
    } else {
        out.insert("type".into(), json!("string"));
    }
    if let Some(format) = field.get("format").and_then(Value::as_str)
        && matches!(format, "date" | "date-time")
    {
        out.insert("format".into(), json!(format));
    }
    Ok(Value::Object(out))
}

fn resolve_ref<'a>(
    doc: &'a Value,
    value: &'a Value,
    visited: &mut Vec<String>,
) -> Result<&'a Value, String> {
    let mut current = value;
    while let Some(reference) = current.get("$ref").and_then(Value::as_str) {
        if visited.len() >= MAX_REF_DEPTH {
            return Err("openapi $ref chain exceeds maximum depth".into());
        }
        if visited.iter().any(|seen| seen == reference) {
            return Err(format!(
                "openapi $ref cycle detected at {}",
                one_line(reference)
            ));
        }
        let pointer = reference
            .strip_prefix('#')
            .ok_or_else(|| format!("unsupported external $ref `{}`", one_line(reference)))?;
        visited.push(reference.to_owned());
        current = doc
            .pointer(pointer)
            .ok_or_else(|| format!("unresolved $ref `{}`", one_line(reference)))?;
    }
    Ok(current)
}

fn derive_stream_name(op: &Value, path: &str) -> String {
    let raw = op
        .get("operationId")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(path);
    let mut out = String::new();
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else if !out.ends_with('_') && !out.is_empty() {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "stream".into()
    } else {
        trimmed.to_owned()
    }
}

/// The last part of a path as a stream's name, `orders` for `/v1/orders.json`; empty where that
/// part starts with no letter.
fn path_name(path: &str) -> String {
    let last = path
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or_default();
    let stem = last.split('.').next().unwrap_or_default();
    let name: String = stem
        .chars()
        .map(|one| {
            if one.is_ascii_alphanumeric() {
                one.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    let name = name.trim_matches('_');
    if name.starts_with(|first: char| first.is_ascii_lowercase()) {
        name.to_owned()
    } else {
        String::new()
    }
}

/// A stream is named after its path, and by what else the document calls it where two paths end
/// alike. A name `--stream` gives that is that other one stays the stream's name.
fn name_streams(found: &mut [Operation], asked: &[String]) {
    let mut ends: BTreeMap<String, usize> = BTreeMap::new();
    for operation in found.iter() {
        *ends.entry(operation.name.clone()).or_default() += 1;
    }
    let names: BTreeSet<String> = ends.keys().cloned().collect();
    for operation in found {
        let by_hand = asked.contains(&operation.known_as) && !names.contains(&operation.known_as);
        if by_hand || operation.name.is_empty() || ends[&operation.name] > 1 {
            operation.name.clone_from(&operation.known_as);
        }
    }
}

fn unique_name(base: String, used: &mut BTreeSet<String>) -> String {
    if used.insert(base.clone()) {
        return base;
    }
    let mut n = 2usize;
    loop {
        let candidate = format!("{base}_{n}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        n += 1;
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/openapi/tests.rs"]
mod tests;

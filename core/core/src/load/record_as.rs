//! `destination.record_as`: which columns a record becomes. The key is taken off the merged
//! destination and `schema` and `stream_schemas` are rewritten before any destination reads them,
//! so no destination has to know it.
use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

use crate::diagnostics::{Diagnostic, ValidationFailure, diagnostic, dynamic_message};
use crate::documents::{RECORD_AS_FIELD, pointer_segment, shared_output_schema};
use crate::mapping::{PATH_KEYWORD, non_null_types};
use crate::output_contract::COLUMN_PREFIX;
use crate::protect::Action;

const CODE_INVALID: &str = "CLY-RECORD-AS-INVALID";
const CODE_UNSUPPORTED: &str = "CLY-RECORD-AS-UNSUPPORTED";
const CODE_NAME_TAKEN: &str = "CLY-RECORD-AS-NAME-TAKEN";
const CODE_NAME_TOO_LONG: &str = "CLY-RECORD-AS-NAME-TOO-LONG";
/// Where the errors of this step are: the merged destination's key, which the loader shows as
/// `destination.record_as` of the Pipeline.
const AT: &str = "/record_as";
/// The most names a column that `flat` opens is made of.
const MAX_PATH: usize = 5;

/// How a record becomes the columns of its table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RecordAs {
    /// The primary-key and cursor columns, beside the whole record.
    Json,
    /// One column for each top-level field.
    Fields,
    /// One column for each field inside the objects a schema declares.
    Flat,
}

impl RecordAs {
    pub(super) fn word(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Fields => "fields",
            Self::Flat => "flat",
        }
    }
}

/// One selected stream, as the schemas are rewritten for it.
pub(super) struct Stream {
    /// What its per-stream settings are looked up by.
    name: String,
    /// The source's schema of the stream, without what `protect` removes, when it declares one.
    declared: Option<Value>,
    /// The top-level fields of its primary key and its cursor. Each stays a column as it is.
    keys: BTreeSet<String>,
    /// What `protect` does, by path: the rewrite of the schema does not follow a reference, so
    /// the columns `flat` opens are checked again.
    protected: Vec<(Vec<String>, Action)>,
}

impl Stream {
    pub(super) fn new(
        name: &str,
        mut declared: Option<Value>,
        primary_key: &[Vec<String>],
        cursor_field: Option<&str>,
        protected: &crate::protect::Declared,
    ) -> Self {
        if let Some(schema) = &mut declared {
            protected.rewrite_stream_schema(name, schema);
        }
        Self {
            name: name.to_owned(),
            declared,
            keys: primary_key
                .iter()
                .filter_map(|path| path.first().map(String::as_str))
                .chain(cursor_field)
                .map(str::to_owned)
                .collect(),
            protected: protected
                .streams
                .iter()
                .filter(|stream| crate::destinations::is_stream(&stream.stream, name))
                .flat_map(|stream| &stream.fields)
                .map(|field| (field.output.clone(), field.action))
                .collect(),
        }
    }
}

/// What a Pipeline selects, as far as `record_as` is concerned.
pub(super) struct Selection<'a> {
    pub(super) source_type: &'a str,
    /// The value belongs to a stage, whose tables declare their own columns.
    pub(super) stage: bool,
    /// The destination takes one schema for each stream of this source.
    pub(super) per_stream: bool,
    /// The destination takes one for each stream, which `json` uses only for keys that one
    /// schema cannot hold.
    pub(super) split_if_needed: bool,
    pub(super) streams: Vec<Stream>,
}

/// Take `record_as` off the merged `destination`.
pub(super) fn take(destination: &mut Value) -> Option<Value> {
    destination.as_object_mut()?.remove(RECORD_AS_FIELD)
}

/// Rewrite the schemas of `destination` for `word`, the value [`take`] gave. Returns how the
/// records are written and whether `destination` differs from the one that was read, so that its
/// bytes are written again.
pub(super) fn apply(
    destination: &mut Value,
    word: Option<Value>,
    selection: &Selection<'_>,
) -> Result<(RecordAs, bool), ValidationFailure> {
    let record_as = match word.as_ref().map(Value::as_str) {
        None | Some(Some("fields")) => RecordAs::Fields,
        Some(Some("json")) => RecordAs::Json,
        Some(Some("flat")) => RecordAs::Flat,
        Some(_) => return Err(refuse(CODE_INVALID, "record_as is json, fields or flat.")),
    };
    // Only this step writes the annotation: a schema read from a table that an earlier `flat` run
    // wrote brings paths that no record of this run has.
    let stripped = strip_paths(destination);
    if record_as == RecordAs::Fields {
        return Ok((record_as, stripped || word.is_some()));
    }
    let declared = destination
        .get("type")
        .and_then(Value::as_str)
        .and_then(crate::destinations::catalog_entry)
        .and_then(|entry| entry.manifest.get(RECORD_AS_FIELD).cloned());
    let offered = declared
        .as_ref()
        .and_then(|declared| declared.get("values"))
        .and_then(Value::as_array)
        .is_none_or(|values| values.iter().any(|value| value == record_as.word()));
    if !offered {
        return Err(refuse(
            CODE_UNSUPPORTED,
            "This destination writes no table: each message holds the whole record. Remove record_as.",
        ));
    }
    if crate::sources::committed_record_key_of(selection.source_type).is_some() {
        return Err(refuse(
            CODE_UNSUPPORTED,
            "A view source reads a table whose columns are already chosen. Set record_as in the pipeline that writes it.",
        ));
    }
    if record_as == RecordAs::Flat && crate::sources::gives_objects_as_text(selection.source_type) {
        return Err(refuse(
            CODE_UNSUPPORTED,
            "This source gives an object as text, so flat has nothing to open. Use record_as: fields or json.",
        ));
    }
    // A stage reads its source itself and writes only its own tables.
    if selection.stage {
        return Ok((RecordAs::Fields, true));
    }
    if record_as == RecordAs::Json {
        keys_only_schemas(destination, selection)?;
    } else {
        let limit = declared
            .as_ref()
            .and_then(|declared| declared.get("column_name_bytes"))
            .and_then(Value::as_u64)
            .and_then(|bytes| usize::try_from(bytes).ok())
            .unwrap_or(usize::MAX);
        let errors = flatten(destination, selection, limit);
        if !errors.is_empty() {
            return Err(ValidationFailure(errors));
        }
    }
    Ok((record_as, true))
}

/// With `json`, each selected stream with its key and cursor fields that have no column in
/// `destination` as [`apply`] wrote it: no schema declares them.
pub(super) fn keys_without_column(
    record_as: RecordAs,
    destination: &Value,
    selection: &Selection<'_>,
) -> Vec<(String, Vec<String>)> {
    if record_as != RecordAs::Json {
        return Vec::new();
    }
    selection
        .streams
        .iter()
        .filter_map(|stream| {
            let columns = own_schema(destination, stream)
                .or_else(|| destination.get("schema"))
                .and_then(|schema| schema.get("properties"));
            let missing: Vec<String> = stream
                .keys
                .iter()
                .filter(|key| columns.is_none_or(|columns| columns.get(key.as_str()).is_none()))
                .cloned()
                .collect();
            (!missing.is_empty()).then(|| (crate::commit::stream_label(&stream.name), missing))
        })
        .collect()
}

fn refuse(code: &'static str, message: &'static str) -> ValidationFailure {
    ValidationFailure(vec![diagnostic(code, "destination", AT, message)])
}

/// Remove every path annotation from the schemas of `destination`; whether there was one.
fn strip_paths(destination: &mut Value) -> bool {
    let mut found = false;
    if let Some(schema) = destination.get_mut("schema") {
        found |= strip_schema(schema);
    }
    if let Some(schemas) = destination
        .get_mut("stream_schemas")
        .and_then(Value::as_object_mut)
    {
        for schema in schemas.values_mut() {
            found |= strip_schema(schema);
        }
    }
    found
}

fn strip_schema(schema: &mut Value) -> bool {
    let mut found = schema
        .as_object_mut()
        .is_some_and(|object| object.remove(PATH_KEYWORD).is_some());
    for child in subschemas(schema) {
        found |= strip_schema(child);
    }
    found
}

/// Every schema written directly inside `schema`.
fn subschemas(schema: &mut Value) -> Vec<&mut Value> {
    let mut found = Vec::new();
    for (keyword, value) in schema
        .as_object_mut()
        .into_iter()
        .flat_map(|object| object.iter_mut())
    {
        match keyword.as_str() {
            "properties" | "patternProperties" | "$defs" | "definitions" => {
                found.extend(value.as_object_mut().into_iter().flat_map(Map::values_mut));
            }
            "items" | "additionalProperties" => found.push(value),
            "allOf" | "anyOf" | "oneOf" | "prefixItems" => {
                found.extend(value.as_array_mut().into_iter().flatten());
            }
            _ => {}
        }
    }
    found
}

/// The schema of its own `destination` gives `stream`.
fn own_schema<'a>(destination: &'a Value, stream: &Stream) -> Option<&'a Value> {
    let schemas = destination.get("stream_schemas")?.as_object()?;
    crate::destinations::stream_entry(schemas, &stream.name).map(|(_, schema)| schema)
}

/// The key of the entry of `stream_schemas` that `stream` is written with, when it has one.
fn entry_of(destination: &Value, stream: &Stream) -> Option<String> {
    let schemas = destination.get("stream_schemas")?.as_object()?;
    crate::destinations::stream_entry(schemas, &stream.name).map(|(key, _)| key.clone())
}

/// The selected streams of a name, or those that one schema of `stream_schemas` is written for:
/// two namespaces may each hold a stream of the name.
fn named<'a>(selection: &'a Selection<'_>, name: &str) -> Vec<&'a Stream> {
    selection
        .streams
        .iter()
        .filter(|stream| crate::destinations::name_of(&stream.name) == name)
        .collect()
}

/// The keys and cursors of all of `streams`.
fn keys_of(streams: &[&Stream]) -> BTreeSet<String> {
    streams
        .iter()
        .flat_map(|stream| stream.keys.iter().cloned())
        .collect()
}

/// `json`: each schema keeps the columns of the keys and cursors. A destination that takes one
/// schema for all streams gets the columns of all of them; one that takes a schema for each gives
/// each stream its own, also where two namespaces hold a stream of the name.
fn keys_only_schemas(
    destination: &mut Value,
    selection: &Selection<'_>,
) -> Result<(), ValidationFailure> {
    let kept_with = |apart: bool| -> Vec<Value> {
        selection
            .streams
            .iter()
            .map(|stream| {
                let written = own_schema(destination, stream)
                    .or_else(|| destination.get("schema"))
                    .or(stream.declared.as_ref());
                if apart {
                    keys_only(written, &stream.keys)
                } else {
                    let name = crate::destinations::name_of(&stream.name);
                    keys_only(written, &keys_of(&named(selection, &name)))
                }
            })
            .collect()
    };
    let mut kept = kept_with(selection.per_stream);
    let split = selection.split_if_needed
        && shared_output_schema(&kept.iter().map(Some).collect::<Vec<_>>()).is_err();
    if split {
        kept = kept_with(true);
    }
    let per_stream = split || selection.per_stream;
    let entries: Vec<Option<String>> = selection
        .streams
        .iter()
        .map(|stream| entry_of(destination, stream))
        .collect();
    let (Some(first), Some(object)) = (kept.first(), destination.as_object_mut()) else {
        return Ok(());
    };
    let apiece = per_stream
        && (object.contains_key("stream_schemas") || kept.iter().any(|schema| schema != first));
    if apiece {
        let schemas = object
            .entry("stream_schemas")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(schemas) = schemas.as_object_mut() {
            for (stream, schema) in selection.streams.iter().zip(&kept) {
                schemas.insert(stream.name.clone(), schema.clone());
            }
        }
    } else if let Some(schemas) = object
        .get_mut("stream_schemas")
        .and_then(Value::as_object_mut)
    {
        for (entry, schema) in entries.iter().zip(&kept) {
            if let Some(written) = entry.as_deref().and_then(|key| schemas.get_mut(key)) {
                *written = schema.clone();
            }
        }
    }
    let shared = if per_stream {
        None
    } else {
        let declared: Vec<Option<&Value>> = kept.iter().map(Some).collect();
        shared_output_schema(&declared).map_err(|column| {
            ValidationFailure(vec![diagnostic(
                "CLY-DESTINATION-SCHEMA-INCOMPATIBLE",
                "destination",
                AT,
                dynamic_message(
                    format!(
                        "The streams give key column {column} types one column cannot hold. Select them in separate pipelines."
                    ),
                    "The streams give a key column types one column cannot hold. Select them in separate pipelines.",
                ),
            )])
        })?
    };
    object.insert("schema".to_owned(), shared.unwrap_or_else(|| first.clone()));
    Ok(())
}

/// `schema` with only the columns of `keys`. Its other keywords stay, and `properties` is written
/// even when empty. A reference to a column that goes is written in full.
fn keys_only(schema: Option<&Value>, keys: &BTreeSet<String>) -> Value {
    let mut kept = schema
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    kept.entry("type").or_insert_with(|| json!("object"));
    // The references are read from the schema as it was.
    let root = Value::Object(kept.clone());
    let properties: Map<String, Value> = kept
        .get("properties")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(name, _)| keys.contains(*name))
        .map(|(name, column)| (name.clone(), column.clone()))
        .collect();
    kept.insert("properties".to_owned(), Value::Object(properties));
    require_only(&mut kept, |name| keys.contains(name));
    let mut kept = Value::Object(kept);
    inline_property_refs(&root, &mut kept, &mut Vec::new());
    kept
}

/// Keep the names of `required` that `stays` accepts.
fn require_only(schema: &mut Map<String, Value>, stays: impl Fn(&str) -> bool) {
    let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) else {
        return;
    };
    required.retain(|name| name.as_str().is_none_or(&stays));
    if required.is_empty() {
        schema.remove("required");
    }
}

/// `flat`: in each schema, every object with declared properties becomes one column for each
/// field inside it. `limit` is the longest column name the destination takes, in bytes. Returns
/// the columns that cannot be named.
fn flatten(destination: &mut Value, selection: &Selection<'_>, limit: usize) -> Vec<Diagnostic> {
    let kind = destination
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let uncovered: Vec<&Stream> = selection
        .streams
        .iter()
        .filter(|stream| own_schema(destination, stream).is_none())
        .collect();
    let written_shared: Vec<&Stream> = if uncovered.is_empty() {
        selection.streams.first().into_iter().collect()
    } else {
        uncovered.clone()
    };
    // The shared schema is written for the streams without one of their own; when each has one,
    // it is the first stream's.
    let shared: BTreeSet<String> = if uncovered.is_empty() {
        selection
            .streams
            .first()
            .map(|stream| stream.keys.clone())
            .unwrap_or_default()
    } else {
        uncovered
            .iter()
            .flat_map(|stream| stream.keys.iter().cloned())
            .collect()
    };
    let mut errors = Vec::new();
    // The streams each entry of `stream_schemas` is written for. Each entry is opened once: a
    // second pass would open what the first left closed.
    let mut written: BTreeMap<String, Vec<&Stream>> = BTreeMap::new();
    for stream in &selection.streams {
        if let Some(key) = entry_of(destination, stream) {
            written.entry(key).or_default().push(stream);
        }
    }
    if let Some(schemas) = destination
        .get_mut("stream_schemas")
        .and_then(Value::as_object_mut)
    {
        for (key, streams) in &written {
            if let Some(schema) = schemas.get_mut(key) {
                let keys = keys_of(streams);
                open_schema(schema, &keys, streams, limit, &kind, &mut errors);
            }
        }
    }
    if let Some(schema) = destination.get_mut("schema") {
        open_schema(schema, &shared, &written_shared, limit, &kind, &mut errors);
    }
    errors
}

/// Whether every one of `streams` drops the field at `path`: one that keeps it needs its column.
fn dropped(streams: &[&Stream], path: &[&str]) -> bool {
    !streams.is_empty()
        && streams.iter().all(|stream| {
            stream.protected.iter().any(|(field, action)| {
                *action == Action::Drop
                    && field.len() <= path.len()
                    && field.iter().zip(path).all(|(name, part)| name == part)
            })
        })
}

/// Whether one of `streams` hashes the field at `path`, which its column then holds as text.
fn hashed(streams: &[&Stream], path: &[&str]) -> bool {
    streams.iter().any(|stream| {
        stream.protected.iter().any(|(field, action)| {
            *action == Action::Hash
                && field.len() == path.len()
                && field.iter().zip(path).all(|(name, part)| name == part)
        })
    })
}

/// Replace the objects of one schema, but for those of `keys`, with their fields. `streams`
/// are the streams it is written for.
fn open_schema(
    schema: &mut Value,
    keys: &BTreeSet<String>,
    streams: &[&Stream],
    limit: usize,
    kind: &str,
    errors: &mut Vec<Diagnostic>,
) {
    // The references of the fields are read from the schema as it was.
    let root = schema.clone();
    let Some(properties) = root.get("properties").and_then(Value::as_object) else {
        return;
    };
    let mut leaves: Vec<(Vec<&str>, &Value)> = Vec::new();
    for (name, property) in properties {
        let mut path = vec![name.as_str()];
        if keys.contains(name) {
            leaves.push((path, property));
        } else {
            open(
                &root,
                streams,
                &mut path,
                property,
                &mut Vec::new(),
                &mut leaves,
            );
        }
    }
    let mut columns: Map<String, Value> = Map::new();
    // The path that took each name, in lower case.
    let mut taken: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    // A key or cursor the schema does not declare is a column of the table all the same.
    for key in keys.iter().filter(|key| !properties.contains_key(*key)) {
        taken.insert(key.to_lowercase(), vec![key.as_str()]);
    }
    let mut opened: BTreeSet<&str> = BTreeSet::new();
    for (path, leaf) in leaves {
        let column = path.join("_");
        let inner = path.len() > 1;
        let mut property = inner
            .then(|| column_of(&root, leaf))
            .flatten()
            .unwrap_or_else(|| leaf.clone());
        inline_property_refs(&root, &mut property, &mut Vec::new());
        match taken.get(&column.to_lowercase()) {
            // Two top-level fields are written as they are with `fields`, so they are here.
            Some(other) if inner || other.len() > 1 => push(
                errors,
                CODE_NAME_TAKEN,
                dynamic_message(
                    format!(
                        "{} and {} both give column {column}. Leave one out of the stream's schema, or use record_as: fields.",
                        other.join("."),
                        path.join(".")
                    ),
                    "Two fields give one column name. Leave one out of the stream's schema, or use record_as: fields.",
                ),
            ),
            _ => {
                taken.insert(column.to_lowercase(), path.clone());
            }
        }
        if inner {
            if hashed(streams, &path) {
                property = crate::protect::hashed_property(&property);
            }
            if let Some(&name) = path.first() {
                opened.insert(name);
            }
            // Asked here: not every destination looks at the names of its schema's columns. No
            // opened column is one an enrich stage declares, so the whole prefix is refused.
            if column.to_lowercase().starts_with(COLUMN_PREFIX) {
                push(
                    errors,
                    CODE_NAME_TAKEN,
                    dynamic_message(
                        format!(
                            "{} gives column {column}, a reserved name. Leave the field out of the stream's schema, or use record_as: fields.",
                            path.join(".")
                        ),
                        "A field gives a reserved column name. Leave it out of the stream's schema, or use record_as: fields.",
                    ),
                );
            }
            if column.len() > limit {
                push(
                    errors,
                    CODE_NAME_TOO_LONG,
                    dynamic_message(
                        format!(
                            "Column of {} has {} bytes; {kind} takes {limit}. Leave the field out of the stream's schema, or use record_as: fields.",
                            path.join("."),
                            column.len()
                        ),
                        "A column name of flat is longer than this destination takes. Leave the field out of the stream's schema, or use record_as: fields.",
                    ),
                );
            }
            // The schema `true` allows any value; an object is needed to hold the path.
            if !property.is_object() {
                property = Value::Object(Map::new());
            }
            if let Some(object) = property.as_object_mut() {
                allow_null(object);
                object.insert(PATH_KEYWORD.to_owned(), Value::from(path));
            }
        }
        columns.insert(column, property);
    }
    // Nothing to open: the schema stays as it was read.
    if opened.is_empty() {
        return;
    }
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    object.insert("properties".to_owned(), Value::Object(columns));
    require_only(object, |name| !opened.contains(name));
    for keyword in ["$defs", "definitions"] {
        let definitions = object.get_mut(keyword).and_then(Value::as_object_mut);
        for definition in definitions.into_iter().flat_map(Map::values_mut) {
            inline_property_refs(&root, definition, &mut Vec::new());
        }
    }
}

/// Write in full every reference into `properties` that `schema` holds: the property it names may
/// be opened. A reference that leads back to itself says nothing more.
fn inline_property_refs(root: &Value, schema: &mut Value, followed: &mut Vec<String>) {
    let before = followed.len();
    while let Some(reference) = schema
        .get("$ref")
        .and_then(Value::as_str)
        .filter(|reference| reference.starts_with("#/properties/"))
        .map(str::to_owned)
    {
        let Some(object) = schema.as_object_mut() else {
            break;
        };
        object.remove("$ref");
        if followed.contains(&reference) {
            break;
        }
        if let Some(Value::Object(target)) = root.pointer(&reference[1..]) {
            for (keyword, value) in target {
                object
                    .entry(keyword.clone())
                    .or_insert_with(|| value.clone());
            }
        }
        followed.push(reference);
    }
    for child in subschemas(schema) {
        inline_property_refs(root, child, followed);
    }
    followed.truncate(before);
}

/// The schema of a column taken from inside an object, written in full, so that a destination reads
/// the type of the column from the column itself. `None` when the field says no one kind of value a
/// column holds: no type, several, or one a composition gives.
fn column_of<'a>(root: &'a Value, schema: &'a Value) -> Option<Value> {
    let mut followed = Vec::new();
    let mut found = dereferenced(root, schema, &mut followed)?;
    let branch = beside_null(found);
    if let Some(branch) = branch {
        found = dereferenced(root, branch, &mut followed)?;
    }
    if !one_kind(found) {
        return None;
    }
    let mut column = found.clone();
    if let Some(column) = column.as_object_mut() {
        // What was said beside a `$ref` or a composition is said of the column too.
        if !std::ptr::eq(found, schema) {
            for (keyword, value) in schema.as_object().into_iter().flatten() {
                if !["$ref", "anyOf", "oneOf"].contains(&keyword.as_str()) {
                    column.insert(keyword.clone(), value.clone());
                }
            }
        }
    }
    Some(column)
}

/// Say that a column taken from inside an object holds null too: the object may be null or
/// missing, whatever the field says of itself.
fn allow_null(column: &mut Map<String, Value>) {
    column.remove("nullable");
    match column.get_mut("type") {
        Some(Value::String(kind)) if kind != "null" => {
            let kind = std::mem::take(kind);
            column.insert("type".to_owned(), json!([kind, "null"]));
        }
        Some(Value::Array(kinds)) if !kinds.iter().any(|kind| kind == "null") => {
            kinds.push(Value::from("null"));
        }
        _ => {}
    }
    if let Some(only) = column.remove("const") {
        column.insert("enum".to_owned(), Value::Array(vec![only]));
    }
    if let Some(values) = column.get_mut("enum").and_then(Value::as_array_mut)
        && !values.contains(&Value::Null)
    {
        values.push(Value::Null);
    }
}

/// Whether `schema` says one kind of value a column holds, alone or beside `null`.
fn one_kind(schema: &Value) -> bool {
    fn held(kind: &str) -> bool {
        matches!(
            kind,
            "string" | "integer" | "number" | "boolean" | "object" | "array"
        )
    }
    if ["allOf", "anyOf", "oneOf"]
        .iter()
        .any(|keyword| schema.get(*keyword).is_some())
    {
        return false;
    }
    match schema.get("type") {
        Some(Value::String(kind)) => held(kind),
        Some(Value::Array(kinds)) => {
            let mut kinds = non_null_types(kinds);
            kinds.next().is_some_and(held) && kinds.next().is_none()
        }
        _ => false,
    }
}

/// Add one error, once for all the schemas that have it.
fn push(errors: &mut Vec<Diagnostic>, code: &'static str, message: &'static str) {
    if !errors
        .iter()
        .any(|error| error.code == code && error.message == message)
    {
        errors.push(diagnostic(code, "destination", AT, message));
    }
}

/// Add to `leaves` the columns of the value at `path`: the fields inside it when it is an object
/// that can be opened, else the value itself. `followed` holds the references on the way to it.
/// A field every stream of `streams` drops gives no column, and a hashed one is not opened.
fn open<'a>(
    root: &'a Value,
    streams: &[&Stream],
    path: &mut Vec<&'a str>,
    schema: &'a Value,
    followed: &mut Vec<&'a str>,
    leaves: &mut Vec<(Vec<&'a str>, &'a Value)>,
) {
    let before = followed.len();
    let properties = if path.len() < MAX_PATH && !hashed(streams, path) {
        object_of(root, schema, followed)
    } else {
        None
    };
    match properties {
        // An object whose fields are all dropped stays one column, as it is written.
        Some(properties)
            if !properties
                .keys()
                .all(|name| dropped(streams, &[path.as_slice(), &[name.as_str()]].concat())) =>
        {
            for (name, property) in properties {
                path.push(name);
                if !dropped(streams, path) {
                    open(root, streams, path, property, followed, leaves);
                }
                path.pop();
            }
        }
        _ => leaves.push((path.clone(), schema)),
    }
    followed.truncate(before);
}

/// The declared properties of `schema`, when it is one object: written as such, through a local
/// reference, or as one of two branches of which the other is `null`. `None` keeps the value in
/// one column.
fn object_of<'a>(
    root: &'a Value,
    schema: &'a Value,
    followed: &mut Vec<&'a str>,
) -> Option<&'a Map<String, Value>> {
    let mut schema = dereferenced(root, schema, followed)?;
    if let Some(branch) = beside_null(schema) {
        schema = dereferenced(root, branch, followed)?;
    }
    if ["allOf", "anyOf", "oneOf"]
        .iter()
        .any(|keyword| schema.get(*keyword).is_some())
    {
        return None;
    }
    let object = match schema.get("type")? {
        Value::String(kind) => kind == "object",
        Value::Array(kinds) => {
            kinds.iter().any(|kind| kind == "object")
                && kinds.iter().all(|kind| kind == "object" || kind == "null")
        }
        _ => false,
    };
    if !object {
        return None;
    }
    // One field a column cannot be made of keeps the whole object in one column, as `fields`
    // writes it: a destination could refuse the column that `fields` never made.
    schema.get("properties")?.as_object().filter(|properties| {
        !properties.is_empty()
            && properties
                .values()
                .all(|property| column_of(root, property).is_some())
    })
}

/// `schema`, or what its `$ref` names when it says nothing of its own about the shape. `None` for
/// a reference that was already followed on the way here, or that names nothing.
fn dereferenced<'a>(
    root: &'a Value,
    schema: &'a Value,
    followed: &mut Vec<&'a str>,
) -> Option<&'a Value> {
    let Some(reference) = schema.get("$ref").and_then(Value::as_str) else {
        return Some(schema);
    };
    if ["type", "properties", "allOf", "anyOf", "oneOf"]
        .iter()
        .any(|keyword| schema.get(*keyword).is_some())
    {
        return Some(schema);
    }
    if followed.contains(&reference) {
        return None;
    }
    followed.push(reference);
    crate::resolve_local_ref(root, schema)
}

/// The other branch of an `anyOf` or `oneOf` of two, one of them `null`.
fn beside_null(schema: &Value) -> Option<&Value> {
    if ["type", "properties", "allOf"]
        .iter()
        .any(|keyword| schema.get(*keyword).is_some())
    {
        return None;
    }
    let branches = match (schema.get("anyOf"), schema.get("oneOf")) {
        (Some(branches), None) | (None, Some(branches)) => branches.as_array()?,
        _ => return None,
    };
    let null = |branch: &Value| branch.get("type").is_some_and(|kind| kind == "null");
    match branches.as_slice() {
        [first, second] if null(first) && !null(second) => Some(second),
        [first, second] if null(second) && !null(first) => Some(first),
        _ => None,
    }
}

/// Move each refusal of an opened column to the place its schema declared the field at, such as
/// `properties/customer/properties/name`, where [`super::manifest_schemas::as_authored`] finds it
/// in the manifest.
pub(super) fn nested_places(diagnostics: &mut [Diagnostic], destination: &Value) {
    const PROPERTIES: &str = "/properties/";
    for diagnostic in diagnostics {
        if diagnostic.document != "destination" {
            continue;
        }
        let Some(found) = diagnostic.path.find(PROPERTIES) else {
            continue;
        };
        let start = found + PROPERTIES.len();
        let end = diagnostic.path[start..]
            .find('/')
            .map_or(diagnostic.path.len(), |length| start + length);
        let Some(parts) = destination
            .pointer(&diagnostic.path[..end])
            .and_then(|column| column.get(PATH_KEYWORD))
            .and_then(Value::as_array)
        else {
            continue;
        };
        let nested = parts
            .iter()
            .filter_map(Value::as_str)
            .map(pointer_segment)
            .collect::<Vec<_>>()
            .join(PROPERTIES);
        diagnostic.path = format!(
            "{}{nested}{}",
            &diagnostic.path[..start],
            &diagnostic.path[end..]
        );
    }
}

#[cfg(test)]
#[path = "../../tests/unit/load/record_as/tests.rs"]
mod tests;

//! What a Pipeline writes under `protect` and `protect_key`, read before its plan is compiled.
use serde_json::{Map, Value, json};

use super::{
    Action, CODE_FIELD_IN_USE, CODE_INVALID, CODE_KEY_INVALID, CODE_KEY_REQUIRED, FIELD, Field,
    KEY_FIELD, MAX_FIELDS, MAX_PATH_CHARS, schema,
};
use crate::commit::{stream_key, stream_label};
use crate::destinations::{is_stream, stream_entry};
use crate::documents::pointer_segment;
use crate::{Diagnostic, StreamDescriptor, diagnostic, stream_descriptor};

/// The protected fields of one item of `streams`.
pub(crate) struct DeclaredStream {
    pub(crate) stream: StreamDescriptor,
    /// Its place in `streams`.
    pub(crate) position: usize,
    pub(crate) fields: Vec<Field>,
}

#[derive(Default)]
pub(crate) struct Declared {
    pub(crate) streams: Vec<DeclaredStream>,
    pub(crate) key_reference: Option<String>,
    /// The source writes a nested value as one text column.
    pub(crate) flat: bool,
    /// The source gives an object as text, though its schema may say object.
    pub(crate) text_objects: bool,
    /// The number of items of `streams`, protected or not.
    selections: usize,
    /// The number of items of each name, which two namespaces may hold.
    named: std::collections::BTreeMap<String, usize>,
}

impl Declared {
    /// The `protect` of each stream of the merged `pipeline`, and its `protect_key`.
    pub(crate) fn parse(pipeline: &Value) -> Result<Self, Vec<Diagnostic>> {
        let mut declared = Self::default();
        let mut errors = Vec::new();
        let selections = pipeline.get("streams").and_then(Value::as_array);
        for (position, selection) in selections.into_iter().flatten().enumerate() {
            declared.selections += 1;
            if let Some(name) = selection.get("name").and_then(Value::as_str) {
                *declared.named.entry(name.to_owned()).or_default() += 1;
            }
            let Some(value) = selection.get(FIELD) else {
                continue;
            };
            let path = format!("/streams/{position}/{FIELD}");
            let fields = fields(value, &path, &mut errors);
            if let Some(stream) = stream_descriptor(selection) {
                declared.streams.push(DeclaredStream {
                    stream,
                    position,
                    fields,
                });
            }
        }
        // The merged Pipeline holds the key at its top; a caller that built its own may not have
        // merged it.
        let key = pipeline
            .get(KEY_FIELD)
            .or_else(|| pipeline.get("output")?.get(KEY_FIELD));
        let hashes = declared
            .streams
            .iter()
            .flat_map(|stream| &stream.fields)
            .any(|field| field.action == Action::Hash);
        match key {
            None if hashes => errors.push(diagnostic(
                CODE_KEY_REQUIRED,
                "pipeline",
                format!("/output/{KEY_FIELD}"),
                "A field is hashed and there is no protect_key. Add output.protect_key with the name of a secret, such as env:NAME.",
            )),
            None => {}
            Some(value) => match value
                .as_str()
                .filter(|reference| crate::secrets::reference_is_valid(reference))
            {
                Some(reference) => declared.key_reference = Some(reference.to_owned()),
                None => errors.push(diagnostic(
                    CODE_KEY_INVALID,
                    "pipeline",
                    format!("/output/{KEY_FIELD}"),
                    "protect_key does not name a secret. Write a name such as env:NAME, never the key itself.",
                )),
            },
        }
        if errors.is_empty() {
            Ok(declared)
        } else {
            Err(errors)
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    /// The source's schema of the stream of `key`, its name or its stream key, as its records
    /// are written.
    pub(crate) fn rewrite_stream_schema(&self, key: &str, document: &mut Value) {
        if let Some(stream) = self
            .streams
            .iter()
            .find(|stream| is_stream(&stream.stream, key))
        {
            schema::rewrite(document, &stream.fields);
        }
    }

    /// The columns one shared `output.schema` would take from a stream that keeps them: dropped
    /// by another, or turned into text by another's hash. `selected` is every selected stream
    /// with the source's schema of it; a stream with no schema may hold any column. Read before
    /// [`Self::rewrite_destination`] changes them.
    pub(crate) fn shared_drops(
        &self,
        destination: &Value,
        per_stream: bool,
        selected: &[(&str, Option<&Value>)],
    ) -> Vec<Diagnostic> {
        let Some(shared) = destination.get("schema").filter(|_| !per_stream) else {
            return Vec::new();
        };
        let has_own = |key: &str| {
            destination
                .get("stream_schemas")
                .and_then(Value::as_object)
                .is_some_and(|schemas| stream_entry(schemas, key).is_some())
        };
        // Whether the stream does to the column what `action` does, so that nothing changes
        // for it.
        let agrees = |key: &str, path: &[String], action: Action| {
            self.streams
                .iter()
                .filter(|stream| is_stream(&stream.stream, key))
                .flat_map(|stream| &stream.fields)
                .any(|field| {
                    (field.action == Action::Drop && path.starts_with(&field.output))
                        || (action == Action::Hash && field.output == path)
                })
        };
        let mut errors = Vec::new();
        for stream in &self.streams {
            let name = stream.stream.name.as_str();
            if has_own(&stream_key(stream.stream.namespace.as_deref(), name)) {
                continue;
            }
            for field in &stream.fields {
                let Some(column) = schema::property(shared, &field.output) else {
                    continue;
                };
                if field.action == Action::Hash && schema::is_text(column) {
                    continue;
                }
                // The source's schema names the field before a rename, the shared one after.
                let may_hold = |declared: &Value| {
                    [&field.output, &field.source]
                        .into_iter()
                        .any(|path| schema::declares(declared, path) != Some(false))
                };
                let keeper = selected.iter().find(|(other, declared)| {
                    !has_own(other)
                        && !agrees(other, &field.output, field.action)
                        && declared.is_none_or(&may_hold)
                });
                let Some((keeper, declared)) = keeper else {
                    continue;
                };
                let keeper = &stream_label(keeper);
                let path = &field.path;
                let message = match (field.action, declared) {
                    (Action::Hash, _) => format!(
                        "{name} hashes {path}, which makes the column text for {keeper} in output.schema too. Hash it there, or use two Pipelines."
                    ),
                    (Action::Drop, Some(_)) => format!(
                        "{name} drops {path} from the output.schema that {keeper} shares. Drop it in {keeper} too, or use two Pipelines."
                    ),
                    (Action::Drop, None) => format!(
                        "{keeper} declares no schema and shares output.schema, which loses {path}. Drop it in {keeper} too, or use two Pipelines."
                    ),
                };
                let message = crate::dynamic_message(
                    message,
                    "This protect changes a column of the output.schema another stream shares. Protect it there too, or use two Pipelines.",
                );
                errors.push(diagnostic(
                    CODE_FIELD_IN_USE,
                    "pipeline",
                    format!(
                        "/streams/{}/{FIELD}/{}",
                        stream.position,
                        pointer_segment(path)
                    ),
                    message,
                ));
            }
        }
        errors
    }

    /// Rewrite the schemas the merged `destination` declares. One `output.schema` for streams
    /// that protect different fields is split into one schema per stream, where the destination
    /// takes them. Returns whether anything changed.
    pub(crate) fn rewrite_destination(&self, destination: &mut Value, per_stream: bool) -> bool {
        let shared = destination.get("schema").cloned();
        let uniform = self.streams.len() == self.selections
            && self
                .streams
                .windows(2)
                .all(|pair| alike_fields(&pair[0].fields, &pair[1].fields));
        let mut changed = false;
        for stream in &self.streams {
            let name = stream.stream.name.as_str();
            let key = stream_key(stream.stream.namespace.as_deref(), name);
            // What one of two namespaces protects is written under its own key, so that the
            // other keeps its columns.
            let written_as = if self.alike_for_every(name) {
                name
            } else {
                &key
            };
            let own = destination
                .get("stream_schemas")
                .and_then(Value::as_object)
                .and_then(|schemas| stream_entry(schemas, &key))
                .map(|(_, schema)| schema.clone());
            if let Some(mut own) = own {
                schema::rewrite(&mut own, &stream.fields);
                if let Some(schemas) = destination
                    .get_mut("stream_schemas")
                    .and_then(Value::as_object_mut)
                {
                    schemas.insert(written_as.to_owned(), own);
                }
            } else if let Some(shared) = &shared {
                if per_stream && !uniform {
                    let mut own = shared.clone();
                    schema::rewrite(&mut own, &stream.fields);
                    if let Some(schemas) = destination.as_object_mut().and_then(|object| {
                        object
                            .entry("stream_schemas")
                            .or_insert_with(|| json!({}))
                            .as_object_mut()
                    }) {
                        schemas.insert(written_as.to_owned(), own);
                    }
                } else if let Some(document) = destination.get_mut("schema") {
                    schema::rewrite(document, &stream.fields);
                }
            } else {
                continue;
            }
            changed = true;
        }
        changed
    }

    /// Whether every selected stream of `name` protects the same fields the same way.
    fn alike_for_every(&self, name: &str) -> bool {
        let protected: Vec<&DeclaredStream> = self
            .streams
            .iter()
            .filter(|stream| stream.stream.name == name)
            .collect();
        self.named.get(name) == Some(&protected.len())
            && protected
                .windows(2)
                .all(|pair| alike_fields(&pair[0].fields, &pair[1].fields))
    }
}

fn alike_fields(left: &[Field], right: &[Field]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| left.output == right.output && left.action == right.action)
}

/// The entries of one `protect` map.
fn fields(value: &Value, path: &str, errors: &mut Vec<Diagnostic>) -> Vec<Field> {
    let invalid =
        |path: String, message: &'static str| diagnostic(CODE_INVALID, "pipeline", path, message);
    let Some(entries) = value
        .as_object()
        .filter(|entries: &&Map<String, Value>| !entries.is_empty() && entries.len() <= MAX_FIELDS)
    else {
        errors.push(invalid(
            path.to_owned(),
            "protect is a map of 1 to 64 field paths, each to hash or drop.",
        ));
        return Vec::new();
    };
    let mut fields: Vec<Field> = Vec::with_capacity(entries.len());
    for (name, action) in entries {
        let entry = format!("{path}/{}", pointer_segment(name));
        let action = match action.as_str() {
            Some("hash") => Action::Hash,
            Some("drop") => Action::Drop,
            _ => {
                errors.push(invalid(
                    entry,
                    "A protected field is written as hash or drop.",
                ));
                continue;
            }
        };
        if name.chars().count() > MAX_PATH_CHARS
            || name.chars().any(char::is_control)
            || name.split('.').any(str::is_empty)
        {
            errors.push(invalid(
                entry,
                "A field path is names joined by dots, of at most 256 characters.",
            ));
            continue;
        }
        let field = Field::new(name, action);
        if fields.iter().any(|other| {
            field.source.starts_with(&other.source) || other.source.starts_with(&field.source)
        }) {
            errors.push(invalid(
                entry,
                "One protected path is inside another. Name only one of them.",
            ));
            continue;
        }
        fields.push(field);
    }
    fields
}

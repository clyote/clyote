//! `protect` on a compiled plan: what cannot be protected, the rewritten schemas and the rules
//! by stream index. A field is refused when its value would be kept or sent outside the record:
//! in the state, a request, a file or a check.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::Value;

use super::ExecutionPlan;
use super::cursor::Partition;
use super::plan::Stream;
use super::transform::RecordTransform;
use crate::documents::pointer_segment;
use crate::protect::{
    Action, CODE_CURSOR, CODE_FIELD_IN_USE, CODE_FIELD_UNKNOWN, CODE_PRIMARY_KEY, Declared, Field,
    Protection, Rules, declares,
};
use crate::{Diagnostic, diagnostic};

/// What a field at `path`, as the source sends it, is called after the key renames of the
/// stream `declaration`.
pub(crate) fn protect_output_path(declaration: &Value, path: &[String]) -> Vec<String> {
    let mut path = path.to_vec();
    // A declaration that does not compile is refused by the compiler, not here.
    if let Ok(transforms) =
        super::compile_transformations::compile(declaration.get("transformations"))
    {
        for transform in &transforms {
            transform.rename_path(&mut path);
        }
    }
    path
}

impl ExecutionPlan {
    /// What this plan protects. A plan of a stage protects nothing: the rows it reads were
    /// protected when they were written.
    #[must_use]
    pub fn protection(&self) -> &Protection {
        &self.protection
    }

    /// Check `declared` against the compiled streams, rewrite their schemas and keep the rules.
    /// `destination` is the merged destination, when the Pipeline has one.
    pub(crate) fn bind_protection(
        &mut self,
        declared: Declared,
        source: &Value,
        pipeline: &Value,
        destination: Option<&Value>,
    ) -> Result<(), Vec<Diagnostic>> {
        if declared.is_empty() {
            return Ok(());
        }
        // Read from the destination: the plan's continuation policy is set after this.
        let continues = destination
            .is_some_and(|value| value.get("resume_full_refresh") == Some(&Value::Bool(true)));
        let selected = self.selected_stream_descriptors();
        let mut rules = BTreeMap::new();
        let mut errors = Vec::new();
        for entry in declared.streams {
            let key =
                crate::commit::stream_key(entry.stream.namespace.as_deref(), &entry.stream.name);
            let Some(index) = selected
                .iter()
                .find(|stream| stream.stream_key == key)
                .map(|stream| stream.source_index)
            else {
                continue;
            };
            let stream = Rules {
                stream: entry.stream.name.clone(),
                fields: entry.fields,
            };
            let mut refusals = Refusals {
                position: entry.position,
                errors: &mut errors,
            };
            self.refuse_compiled(index, &stream, &mut refusals);
            if let Some(declaration) = crate::validation::declared_stream(source, &entry.stream) {
                let selection = pipeline
                    .get("streams")
                    .and_then(|streams| streams.get(entry.position));
                self.refuse_declared(
                    index,
                    &stream,
                    declaration,
                    selection,
                    continues,
                    &mut refusals,
                );
            }
            if let Some(destination) = destination {
                refuse_written(&stream, destination, &mut refusals);
            }
            rules.insert(index, stream);
        }
        if !errors.is_empty() {
            return Err(errors);
        }
        self.protection = Protection::new(rules, declared.key_reference.as_deref());
        self.rewrite_protected_schemas();
        Ok(())
    }

    /// The compiled forms of one stream: its declaration, and what an incremental run of a
    /// delegating stream reads instead.
    fn forms(&self, index: usize) -> impl Iterator<Item = &Stream> {
        self.streams.get(index).into_iter().chain(
            self.delegated_incremental
                .get(&index)
                .map(|delegation| &*delegation.incremental),
        )
    }

    /// The selected streams and the parents they read.
    fn streams_read(&self) -> BTreeSet<usize> {
        let mut pending = self.selected.clone();
        let mut read = BTreeSet::new();
        while let Some(index) = pending.pop() {
            if !read.insert(index) {
                continue;
            }
            for stream in self.forms(index) {
                if let Some(partition) = &stream.partition {
                    pending.extend(partition.parent_indices());
                }
            }
        }
        read
    }

    fn refuse_compiled(&self, index: usize, rules: &Rules, refusals: &mut Refusals<'_>) {
        for stream in self.forms(index) {
            // A flattened schema names nested fields differently, so only top-level names are
            // held against it.
            let flattens = stream.transformations.iter().any(|transform| {
                matches!(
                    transform,
                    RecordTransform::FieldFlatten { .. } | RecordTransform::PathFieldFlatten { .. }
                )
            });
            let cursor = stream.cursor.as_ref().map(|cursor| dotted(&cursor.field));
            let position = stream.streaming.as_ref().and_then(|streaming| {
                match &streaming.settings.position {
                    crate::streaming::PositionSource::Field(path) => Some(path.clone()),
                    _ => None,
                }
            });
            let reads_page = stream
                .transformations
                .iter()
                .any(RecordTransform::reads_whole_page);
            for field in &rules.fields {
                if !(flattens && field.output.len() > 1)
                    && stream
                        .schema_document
                        .as_deref()
                        .is_some_and(|schema| declares(schema, &field.output) == Some(false))
                {
                    refusals.refuse(
                        field,
                        CODE_FIELD_UNKNOWN,
                        "The stream's schema has no such field. Correct the name, or declare the field in the manifest.",
                    );
                }
                if field.action == Action::Drop
                    && stream.primary_key.iter().any(|key| touches(field, key))
                {
                    refusals.refuse(
                        field,
                        CODE_PRIMARY_KEY,
                        "A primary key field cannot be dropped. Use hash, which keeps rows matching.",
                    );
                }
                if cursor
                    .iter()
                    .chain(&position)
                    .any(|path| touches(field, path))
                {
                    refusals.refuse(
                        field,
                        CODE_CURSOR,
                        "A cursor field cannot be protected: its value is kept in the state.",
                    );
                }
                if reads_page {
                    refusals.refuse(
                        field,
                        CODE_FIELD_IN_USE,
                        "An added field of this stream reads the response or the last record, which hold the values as sent.",
                    );
                }
            }
        }
        for child in self.streams_read() {
            for stream in self.forms(child) {
                let Some(partition) = &stream.partition else {
                    continue;
                };
                for field in &rules.fields {
                    if parent_reads(partition, index)
                        .iter()
                        .any(|path| touches(field, path))
                    {
                        refusals.refuse(
                            field,
                            CODE_FIELD_IN_USE,
                            "Another stream reads this field from this stream to build its requests or records.",
                        );
                    }
                }
            }
        }
    }

    /// The uses that show in the manifest's text: the record filter, the file landing, the
    /// paginator of a stream that continues, and the quality checks.
    fn refuse_declared(
        &self,
        index: usize,
        rules: &Rules,
        declaration: &Value,
        selection: Option<&Value>,
        continues: bool,
        refusals: &mut Refusals<'_>,
    ) {
        let filtered = self
            .forms(index)
            .any(|stream| stream.record_filter.is_some());
        let paginates_on_records = self.forms(index).any(|stream| {
            stream
                .pagination
                .as_ref()
                .is_some_and(super::pagination::Pagination::reads_last_record)
        });
        let filter = find(declaration, "record_filter");
        let paginator = find(declaration, "paginator");
        let lands =
            selection.is_some_and(|selection| selection.get(crate::files::FILES_FIELD).is_some());
        let uploader = find(declaration, crate::files::FILE_UPLOADER_FIELD).filter(|_| lands);
        for field in &rules.fields {
            let names = [&field.source[0], &field.output[0]];
            let named = |value: &Value| names.iter().any(|name| mentions(value, name));
            if filtered && filter.is_none_or(named) {
                refusals.refuse(
                    field,
                    CODE_FIELD_IN_USE,
                    "The record filter of the stream reads this field.",
                );
            }
            if let Some(Value::Object(uploader)) = uploader
                && uploader.iter().any(|(key, value)| {
                    // A file's name may hold the hash, which is what the record holds.
                    !(key == "filename_extractor" && field.action == Action::Hash) && named(value)
                })
            {
                refusals.refuse(
                    field,
                    CODE_FIELD_IN_USE,
                    "The file landing of the stream reads this field.",
                );
            }
            for block in [
                selection.and_then(|value| value.get(crate::quality::QUALITY_FIELD)),
                declaration.get(crate::quality::QUALITY_FIELD),
            ]
            .into_iter()
            .flatten()
            {
                if checked(block, field) {
                    refusals.refuse(
                        field,
                        CODE_FIELD_IN_USE,
                        "A quality check of the stream reads this field.",
                    );
                }
            }
        }
        // A continued read saves its paginator's token, which a record's value may be.
        if continues && paginates_on_records {
            for field in &rules.fields {
                let names = [&field.source[0], &field.output[0]];
                if paginator.is_none_or(|value| names.iter().any(|name| mentions(value, name))) {
                    refusals.refuse(
                        field,
                        CODE_FIELD_IN_USE,
                        "The paginator reads this field and resume_full_refresh saves its position.",
                    );
                }
            }
        }
    }

    fn rewrite_protected_schemas(&mut self) {
        let protection = self.protection.clone();
        let rewrite = |index: usize, stream: &mut Stream| {
            let Some(document) = stream.schema_document.as_mut() else {
                return;
            };
            let mut rewritten = Value::clone(document);
            protection.rewrite_schema(index, &mut rewritten);
            if rewritten != **document {
                stream.schema = jsonschema::validator_for(&rewritten).ok().map(Arc::new);
                *document = Arc::new(rewritten);
            }
        };
        for index in self.selected.clone() {
            if let Some(stream) = self.streams.get_mut(index) {
                rewrite(index, stream);
            }
            if let Some(delegation) = self.delegated_incremental.get_mut(&index) {
                rewrite(index, &mut delegation.incremental);
            }
        }
    }
}

/// The refusals of one item of `streams`, each once.
struct Refusals<'a> {
    position: usize,
    errors: &'a mut Vec<Diagnostic>,
}

impl Refusals<'_> {
    fn refuse(&mut self, field: &Field, code: &'static str, message: &'static str) {
        let path = format!(
            "/streams/{}/protect/{}",
            self.position,
            pointer_segment(&field.path)
        );
        if !self
            .errors
            .iter()
            .any(|error| error.code == code && error.path == path)
        {
            self.errors
                .push(diagnostic(code, "pipeline", path, message));
        }
    }
}

/// The destination's date partitioning reads one field of each record.
fn refuse_written(rules: &Rules, destination: &Value, refusals: &mut Refusals<'_>) {
    let own = destination
        .get("stream_overrides")
        .and_then(|overrides| overrides.get(&rules.stream))
        .and_then(|own| own.get("date_partitioning"));
    let policy = own.or_else(|| destination.get("date_partitioning"));
    let Some(path) = policy
        .and_then(|policy| policy.get("source_path"))
        .and_then(Value::as_array)
    else {
        return;
    };
    let path: Vec<String> = path
        .iter()
        .filter_map(|part| part.as_str().map(str::to_owned))
        .collect();
    for field in &rules.fields {
        if touches(field, &path) {
            refusals.refuse(
                field,
                CODE_FIELD_IN_USE,
                "The destination partitions rows by the date in this field.",
            );
        }
    }
}

/// Whether one path is the other or inside it, by either name of the field.
fn touches(field: &Field, path: &[String]) -> bool {
    !path.is_empty()
        && [&field.source, &field.output]
            .into_iter()
            .any(|own| own.starts_with(path) || path.starts_with(own))
}

fn dotted(name: &str) -> Vec<String> {
    name.split('.').map(str::to_owned).collect()
}

/// The paths a partition router reads from the rows of the stream at `parent`.
fn parent_reads(partition: &Partition, parent: usize) -> Vec<Vec<String>> {
    let mut read = Vec::new();
    for router in partition.routers() {
        let (first, others, key, extras) = match router {
            Partition::Parent {
                index,
                key,
                others,
                extras,
                ..
            }
            | Partition::ParentGrouped {
                index,
                key,
                others,
                extras,
                ..
            } => (*index, others, key, extras),
            _ => continue,
        };
        let parents =
            std::iter::once((first, key)).chain(others.iter().map(|(index, key)| (*index, key)));
        for (position, (index, key)) in parents.enumerate() {
            if index == parent {
                read.push(dotted(key));
                read.extend(extras.get(position).into_iter().flatten().cloned());
            }
        }
    }
    read
}

/// Whether a quality block's `not_null` reads a dropped field, or its `freshness` a protected
/// one.
fn checked(block: &Value, field: &Field) -> bool {
    let reads = |text: &Value| {
        text.as_str()
            .and_then(crate::quality::FieldPath::parse)
            .is_some_and(|path| touches(field, path.segments()))
    };
    let not_null = field.action == Action::Drop
        && block
            .pointer("/not_null/fields")
            .and_then(Value::as_array)
            .is_some_and(|fields| fields.iter().any(reads));
    not_null || block.pointer("/freshness/field").is_some_and(reads)
}

/// The first value under the key `name`, at any depth.
fn find<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    match value {
        Value::Object(object) => object
            .get(name)
            .or_else(|| object.values().find_map(|child| find(child, name))),
        Value::Array(items) => items.iter().find_map(|item| find(item, name)),
        _ => None,
    }
}

/// Whether a text under `value` holds `name` as a whole word.
fn mentions(value: &Value, name: &str) -> bool {
    match value {
        Value::String(text) => text.match_indices(name).any(|(at, _)| {
            let apart = |letter: Option<char>| {
                letter.is_none_or(|letter| !(letter.is_alphanumeric() || letter == '_'))
            };
            apart(text[..at].chars().next_back()) && apart(text[at + name.len()..].chars().next())
        }),
        Value::Array(items) => items.iter().any(|item| mentions(item, name)),
        Value::Object(object) => object.values().any(|child| mentions(child, name)),
        _ => false,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/protect_plan/tests.rs"]
mod tests;

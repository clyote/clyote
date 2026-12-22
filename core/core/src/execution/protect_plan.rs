//! `protect` on a compiled plan: what cannot be protected, the rewritten schemas and the rules
//! by stream index. A field is refused when its value would be kept or sent outside the record:
//! in the state, a request, a file or a check.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use super::cursor::Partition;
use super::plan::Stream;
use super::transform::RecordTransform;
use super::{ExecutionError, ExecutionPlan, SecretPort};
use crate::documents::pointer_segment;
use crate::protect::{
    Action, CODE_CURSOR, CODE_FIELD_IN_USE, CODE_FIELD_UNKNOWN, CODE_INVALID, CODE_PRIMARY_KEY,
    Declared, Field, Protection, Rules, declares,
};
use crate::sources::SourceDocumentPlan;
use crate::{Diagnostic, StreamDescriptor, diagnostic};

/// What a field at `path`, as the source sends it, is called after the key renames of the
/// stream `declaration`.
fn output_path(declaration: &Value, path: &[String]) -> Vec<String> {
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

impl Declared {
    /// Give each field the name it is written with: the renames its stream declares in `source`.
    pub(crate) fn follow_renames(&mut self, source: &Value) {
        for stream in &mut self.streams {
            let Some(declaration) = crate::validation::declared_stream(source, &stream.stream)
            else {
                continue;
            };
            for field in &mut stream.fields {
                field.output = output_path(declaration, &field.source);
            }
        }
    }
}

impl ExecutionPlan {
    /// What this plan protects. A plan of a stage protects nothing: the rows it reads were
    /// protected when they were written.
    #[must_use]
    pub fn protection(&self) -> &Protection {
        &self.protection
    }

    /// The protection a committed run writes through, and the version of the key it read. The key
    /// is read here, before the run is claimed: the stored check of it is compared before any
    /// request.
    pub(super) fn source_protection(
        &self,
        pins: &BTreeMap<String, String>,
        secrets: &mut dyn SecretPort,
        timeout: Duration,
    ) -> Result<(Protection, Option<String>), ExecutionError> {
        Ok(match self.protection.resolve(pins, secrets, timeout)? {
            Some((protection, version)) => (protection, Some(version)),
            None => (self.protection.clone(), None),
        })
    }

    /// Record what the rows just committed were written under. A record that cannot be written
    /// keeps the old one, and the next run compares with that.
    pub(super) fn record_protections(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        pipeline_id: &str,
        updates: &[(String, crate::schema_drift::StreamDefinition)],
        timeout: Duration,
    ) {
        for (stream, definition) in updates {
            let _ = crate::commit::record_stream_protection(
                store,
                pipeline_id,
                stream,
                definition,
                timeout,
            );
        }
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
        let mut positions = BTreeMap::new();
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
            let mut fields = entry.fields;
            for field in &mut fields {
                field.undeclared = !self.forms(index).any(|stream| {
                    stream
                        .schema_document
                        .as_deref()
                        .is_some_and(|schema| declares(schema, &field.output) == Some(true))
                });
            }
            let stream = Rules {
                stream: entry.stream.name.clone(),
                fields,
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
            positions.insert(index, entry.position);
            rules.insert(index, stream);
        }
        if !errors.is_empty() {
            return Err(errors);
        }
        self.protection = Protection::new(rules, declared.key_reference.as_deref());
        self.rewrite_protected_schemas().map_err(|index| {
            vec![diagnostic(
                CODE_INVALID,
                "pipeline",
                format!("/streams/{}/protect", positions[&index]),
                "The stream's schema does not compile without the protected fields, so records could not be checked. Remove what refers to them from the schema.",
            )]
        })
    }

    /// [`bind_protection`](Self::bind_protection) for a source family, whose streams are the
    /// ones its document compiled. A family builds no request from a field and checks none, so
    /// only keys, cursors and the destination's partitioning are held.
    pub(crate) fn bind_family_protection(
        &mut self,
        declared: Declared,
        destination: Option<&Value>,
    ) -> Result<(), Vec<Diagnostic>> {
        let Some(plan) = self.source_document_plan.as_mut() else {
            return Ok(());
        };
        if declared.is_empty() {
            return Ok(());
        }
        let mut rules = BTreeMap::new();
        let mut errors = Vec::new();
        for entry in declared.streams {
            let found = named_streams(plan, &entry.stream);
            // Never skipped: a stream that is read and not bound would be written as sent.
            if found.is_empty() {
                errors.push(diagnostic(
                    CODE_INVALID,
                    "pipeline",
                    format!("/streams/{}/protect", entry.position),
                    "protect is on a stream the source does not read. Write the stream's name as the source lists it.",
                ));
            }
            for index in found {
                let mut refusals = Refusals {
                    position: entry.position,
                    errors: &mut errors,
                };
                let stream = &plan.streams[index];
                for field in &entry.fields {
                    if stream
                        .json_schema
                        .as_ref()
                        .is_some_and(|schema| declares(schema, &field.output) == Some(false))
                    {
                        refusals.refuse(
                            field,
                            CODE_FIELD_UNKNOWN,
                            "The stream's schema has no such field. Correct the name, or declare the field in the source.",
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
                    if stream
                        .cursor_field
                        .as_deref()
                        .is_some_and(|cursor| touches(field, &dotted(cursor)))
                    {
                        refusals.refuse(
                            field,
                            CODE_CURSOR,
                            "A cursor field cannot be protected: its value is kept in the state.",
                        );
                    }
                }
                let mut fields = entry.fields.clone();
                for field in &mut fields {
                    field.undeclared = stream
                        .json_schema
                        .as_ref()
                        .and_then(|schema| declares(schema, &field.output))
                        != Some(true);
                }
                let bound = Rules {
                    stream: entry.stream.name.clone(),
                    fields,
                };
                if let Some(destination) = destination {
                    refuse_written(&bound, destination, &mut refusals);
                }
                rules.insert(index, bound);
            }
        }
        if !errors.is_empty() {
            return Err(errors);
        }
        let protected: Vec<usize> = rules.keys().copied().collect();
        self.protection = Protection::new(rules, declared.key_reference.as_deref());
        for index in protected {
            if let Some(schema) = plan
                .streams
                .get_mut(index)
                .and_then(|stream| stream.json_schema.as_mut())
            {
                self.protection.rewrite_schema(index, schema);
            }
        }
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

    /// The index of a stream whose schema does not compile once rewritten: it would be read
    /// with no check at all.
    fn rewrite_protected_schemas(&mut self) -> Result<(), usize> {
        let protection = self.protection.clone();
        let rewrite = |index: usize, stream: &mut Stream| -> Result<(), usize> {
            let Some(document) = stream.schema_document.as_mut() else {
                return Ok(());
            };
            let mut rewritten = Value::clone(document);
            protection.rewrite_schema(index, &mut rewritten);
            if rewritten != **document {
                let validator = jsonschema::validator_for(&rewritten).map_err(|_| index)?;
                stream.schema = Some(Arc::new(validator));
                *document = Arc::new(rewritten);
            }
            Ok(())
        };
        for index in self.selected.clone() {
            if let Some(stream) = self.streams.get_mut(index) {
                rewrite(index, stream)?;
            }
            if let Some(delegation) = self.delegated_incremental.get_mut(&index) {
                rewrite(index, &mut delegation.incremental)?;
            }
        }
        Ok(())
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

/// The selected streams of a family that a Pipeline's `name` and `namespace` mean. A table is
/// listed as a name in a namespace, and a Pipeline may write the two joined by a dot. Too many
/// is safe: a stream without the field stops at its first page.
fn named_streams(plan: &SourceDocumentPlan, wanted: &StreamDescriptor) -> Vec<usize> {
    let found: Vec<usize> = plan
        .selected_streams
        .iter()
        .map(|selected| selected.source_index)
        .filter(|&index| {
            let stream = &plan.streams[index];
            let joined = stream.namespace.as_deref().and_then(|namespace| {
                wanted
                    .name
                    .strip_prefix(namespace)
                    .and_then(|rest| rest.strip_prefix('.'))
            });
            stream.name == wanted.name || joined == Some(stream.name.as_str())
        })
        .collect();
    let in_namespace: Vec<usize> = found
        .iter()
        .copied()
        .filter(|&index| {
            wanted.namespace.is_some() && plan.streams[index].namespace == wanted.namespace
        })
        .collect();
    if in_namespace.is_empty() {
        found
    } else {
        in_namespace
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

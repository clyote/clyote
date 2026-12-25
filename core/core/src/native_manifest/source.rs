//! Compiles a checked manifest into the source document: its streams with their conditions and
//! parents, the dynamic streams and stream groups, and what the whole source shares.
use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::retry::lower_budget;
use super::stream::lower_stream;
use super::{config_rules, copy_fields, dynamic, invalid};
use crate::Diagnostic;

pub(super) fn lower_validated(document: &Value) -> Result<Value, Diagnostic> {
    let streams = document["streams"].as_array().unwrap();
    if streams.is_empty() && document.get("dynamic_streams").is_none() {
        return Err(invalid(
            "/streams",
            "A manifest declares at least one stream or one group of dynamic_streams.",
        ));
    }
    let mut descriptors = BTreeSet::new();
    let mut source = json!({
        "type": "ManifestSource",
        "version": document["version"],
        "metadata": {"clyote_manifest_id": document["id"]},
        "check": {
            "type": "StreamCheck",
            "stream_names": document.pointer("/check/stream_names")
                .cloned().unwrap_or_else(|| {
                    streams.first().map_or_else(|| json!([]), |stream| json!([stream["name"]]))
                })
        }
    });
    copy_fields(
        document,
        &mut source,
        &[("description", "description"), ("schemas", "schemas")],
    );
    if let Some(schema) = document.get("config_schema") {
        source["spec"] = json!({"type": "Spec", "connection_specification": schema});
    }
    if let Some(rules) = document.get("config_normalization") {
        if document.get("config_schema").is_none() {
            return Err(invalid(
                "/config_normalization",
                "config_normalization needs a config_schema to check the normalized config against.",
            ));
        }
        source["spec"]["config_normalization_rules"] =
            config_rules::lower(rules, "/config_normalization")?;
    }
    if let Some(budget) = document.get("api_budget") {
        lower_budget(budget, &mut source)?;
    }
    if let Some(concurrency) = document.get("concurrency") {
        if source.get("concurrency_level").is_some() {
            return Err(invalid(
                "/concurrency",
                "Set concurrency or api_budget.max_concurrency, not both.",
            ));
        }
        let mut level = json!({
            "type": "ConcurrencyLevel", "default_concurrency": concurrency["default"]
        });
        copy_fields(concurrency, &mut level, &[("max", "max_concurrency")]);
        source["concurrency_level"] = level;
    }

    // A small document can otherwise expand to gigabytes by inheriting large headers
    // or auth templates in every stream, before the graph resolver applies its own budget.
    let inherited_bytes: usize = ["base_url", "headers", "auth", "retry"]
        .iter()
        .filter_map(|key| document.get(key))
        .map(|value| value.to_string().len())
        .sum();
    let parents = document
        .get("parent_streams")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let request_count = streams
        .iter()
        .map(|stream| {
            stream.get("job").map_or(1, |job| {
                2 + usize::from(job.get("abort").is_some())
                    + usize::from(job.get("delete").is_some())
            })
        })
        .sum::<usize>()
        + parents.len();
    if inherited_bytes.saturating_mul(request_count) > 16 * 1024 * 1024 {
        return Err(invalid(
            "/streams",
            "Inherited HTTP defaults exceed the manifest size limit.",
        ));
    }

    // A stream with `when` is wrapped in a ConditionalStreams entry, together with the streams
    // that follow it under the same condition. `pointers` names where each stream ends up, for
    // the references of partitions and stream groups.
    let mut entries: Vec<(Option<&Value>, Vec<usize>)> = Vec::new();
    for (index, stream) in streams.iter().enumerate() {
        let when = stream.get("when");
        match entries.last_mut() {
            Some((last, members)) if when.is_some() && *last == when => members.push(index),
            _ => entries.push((when, vec![index])),
        }
    }
    let mut pointers = vec![String::new(); streams.len()];
    for (position, (when, members)) in entries.iter().enumerate() {
        for (offset, &index) in members.iter().enumerate() {
            pointers[index] = if when.is_some() {
                format!("#/streams/{position}/streams/{offset}")
            } else {
                format!("#/streams/{position}")
            };
        }
    }
    // A parent stream that no pipeline selects is written into each child that reads it. A
    // parent that has a parent of its own is lowered after it.
    let mut hidden: BTreeMap<String, Value> = BTreeMap::new();
    let mut pending: Vec<usize> = (0..parents.len()).collect();
    while !pending.is_empty() {
        let before = pending.len();
        let mut waiting = Vec::new();
        for index in pending {
            let parent = &parents[index];
            let path = format!("/parent_streams/{index}");
            let name = parent["name"].as_str().unwrap_or_default();
            let needs = parent
                .pointer("/partitions/resolve/parent_stream")
                .and_then(Value::as_str);
            if needs.is_some_and(|needed| {
                !hidden.contains_key(needed) && parents.iter().any(|other| other["name"] == needed)
            }) {
                waiting.push(index);
                continue;
            }
            if hidden.contains_key(name) || streams.iter().any(|stream| stream["name"] == name) {
                return Err(invalid(
                    format!("{path}/name"),
                    "A parent stream name must differ from every other stream name.",
                ));
            }
            let lowered = lower_stream(document, streams, &pointers, &hidden, parent, &path)?;
            hidden.insert(name.to_owned(), lowered);
        }
        if waiting.len() == before {
            return Err(invalid(
                "/parent_streams",
                "Parent streams must not depend on each other in a cycle.",
            ));
        }
        pending = waiting;
    }
    let mut lowered = Vec::with_capacity(streams.len());
    let mut quality_defaults = Vec::new();
    for (index, stream) in streams.iter().enumerate() {
        let path = format!("/streams/{index}");
        let descriptor = (stream["namespace"].as_str(), stream["name"].as_str());
        if !descriptors.insert(descriptor) {
            return Err(invalid(
                format!("{path}/name"),
                "Stream name and namespace must be unique.",
            ));
        }
        lowered.push(lower_stream(
            document, streams, &pointers, &hidden, stream, &path,
        )?);
        if let Some(quality) = stream.get(crate::quality::QUALITY_FIELD) {
            quality_defaults.push(json!({
                "namespace": stream["namespace"], "name": stream["name"], "quality": quality
            }));
        }
    }
    if !quality_defaults.is_empty() {
        source["metadata"][crate::quality::DEFAULTS_METADATA] = Value::Array(quality_defaults);
    }
    let mut lowered = lowered.into_iter();
    source["streams"] = Value::Array(
        entries
            .iter()
            .map(|(when, members)| {
                let members: Vec<Value> = members.iter().map(|_| lowered.next().unwrap()).collect();
                match when {
                    Some(condition) => json!({
                        "type": "ConditionalStreams", "condition": condition, "streams": members
                    }),
                    None => members.into_iter().next().unwrap(),
                }
            })
            .collect(),
    );
    if let Some(groups) = document.get("dynamic_streams").and_then(Value::as_array) {
        source["dynamic_streams"] = Value::Array(dynamic::lower(groups, |stream, path| {
            lower_stream(document, streams, &pointers, &hidden, stream, path)
        })?);
        let configs = dynamic::check_configs(groups);
        if !configs.is_empty() {
            source["check"]["dynamic_streams_check_configs"] = Value::Array(configs);
        }
    }
    if let Some(groups) = document.get("stream_groups").and_then(Value::as_array) {
        let mut lowered_groups = serde_json::Map::new();
        for (index, group) in groups.iter().enumerate() {
            let path = format!("/stream_groups/{index}");
            let name = group["name"].as_str().unwrap();
            let members = group["streams"]
                .as_array()
                .unwrap()
                .iter()
                .map(|member| {
                    let mut found = streams
                        .iter()
                        .enumerate()
                        .filter(|(_, stream)| stream["name"] == *member);
                    match (found.next(), found.next()) {
                        (Some((position, _)), None) => Ok(json!({"$ref": pointers[position]})),
                        _ => Err(invalid(
                            format!("{path}/streams"),
                            "A stream group names declared streams, each by a unique name.",
                        )),
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            if lowered_groups
                .insert(
                    name.to_owned(),
                    json!({"streams": members, "action": {"type": "BlockParallelRuns"}}),
                )
                .is_some()
            {
                return Err(invalid(
                    format!("{path}/name"),
                    "Stream group names must be unique.",
                ));
            }
        }
        source["stream_groups"] = Value::Object(lowered_groups);
    }
    Ok(source)
}

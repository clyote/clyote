//! Compiles one stream of a manifest: its reader, pagination, partitions, schema, cursor and
//! transformations.
use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::incremental::lower_incremental;
use super::pagination::lower_pagination;
use super::partitions::{lower_partitions, shares_one_cursor};
use super::records::{lower_decoder, lower_transformations};
use super::requester::{endpoint_requester, lower_requester};
use super::{conditional_get, copy_fields, files, invalid, job, streaming, unsupported};
use crate::Diagnostic;

/// Whether a template of `value` reads the end of the request window.
fn reads_window_end(value: &Value) -> bool {
    match value {
        Value::String(text) => {
            text.contains("end_time")
                && (text.contains("stream_interval") || text.contains("stream_slice"))
        }
        Value::Array(items) => items.iter().any(reads_window_end),
        Value::Object(fields) => fields.values().any(reads_window_end),
        _ => false,
    }
}

pub(super) fn lower_stream(
    document: &Value,
    streams: &[Value],
    pointers: &[String],
    hidden: &BTreeMap<String, Value>,
    stream: &Value,
    path: &str,
) -> Result<Value, Diagnostic> {
    let streaming = stream.get("streaming");
    if streaming.is_some() {
        streaming::check_stream(stream, path)?;
    }
    // The compiler reads a key it cannot parse as no key at all, so a key that repeats a field or
    // mixes the two forms is refused here, with the path of the key, by the parser it reads with.
    if let Some(key) = stream.get("primary_key")
        && crate::mapping::parse_primary_key(key).is_err()
    {
        return Err(invalid(
            format!("{path}/primary_key"),
            "A primary key names each field once, as a list of top-level fields or a list of nested field paths, not both.",
        ));
    }
    let mut retriever = if let Some(job) = stream.get("job") {
        job::lower_job(document, stream, job, path)?
    } else {
        let mut retriever = json!({
            "type": "PageReader",
            "request": lower_requester(document, stream, path)?,
        });
        if let Some(decoder) = lower_decoder(stream.get("decoder"), &format!("{path}/decoder"))? {
            retriever["decoder"] = decoder;
        }
        retriever
    };
    retriever["record_select"] = json!({
        "type": "RecordSelect",
        "extractor": {
            "type": "PathExtractor",
            "field_path": if streaming.is_some() {
                json!([streaming::RECORDS_FIELD])
            } else {
                stream.get("records_path").cloned().unwrap_or_else(|| json!([]))
            }
        }
    });
    if let Some(flag) = stream.get("transform_before_filtering") {
        retriever["record_select"]["transform_before_filtering"] = flag.clone();
    }
    if let Some(norm) = stream.get("schema_normalization").and_then(Value::as_str) {
        retriever["record_select"]["schema_normalization"] = json!(match norm {
            "none" => "None",
            "default" => "Default",
            _ =>
                return Err(invalid(
                    format!("{path}/schema_normalization"),
                    "schema_normalization must be 'none' or 'default'."
                )),
        });
    }
    if let Some(pagination) = stream.get("pagination")
        && let Some(paginator) = lower_pagination(
            pagination,
            &format!("{path}/pagination"),
            stream.get("body"),
        )?
    {
        if let Some(reduce) = pagination.get("reduce_page_size") {
            for key in ["page_size", "limit_param"] {
                if pagination.get(key).is_none() {
                    return Err(invalid(
                        format!("{path}/pagination/{key}"),
                        "reduce_page_size needs a page size that is sent: set page_size and limit_param.",
                    ));
                }
            }
            if pagination["type"] == "page_number" {
                return Err(unsupported(
                    format!("{path}/pagination/reduce_page_size"),
                    "A smaller page moves every later page boundary, so page-number pagination cannot reduce its page size.",
                ));
            }
            let mut policy = json!({"type": "PageSizeReduction"});
            copy_fields(
                reduce,
                &mut policy,
                &[
                    ("divisor", "reduction_factor"),
                    ("min_page_size", "minimum_page_size"),
                    ("max_attempts", "max_attempts"),
                    ("backoff_seconds", "backoff_seconds"),
                    ("retries_at_min_page_size", "retries_at_minimum_page_size"),
                    ("failure_message", "failure_message"),
                ],
            );
            if let Some(policy_name) = reduce.get("reset_policy").and_then(Value::as_str) {
                policy["reset_policy"] = json!(policy_name.to_ascii_uppercase());
            }
            retriever["page_size_reduction"] = policy;
        }
        retriever["paging_rule"] = paginator;
        if let Some(reset) = pagination.get("reset") {
            let mut node = json!({"type": "PagingReset", "action": "RESET"});
            if let Some(limit) = reset.get("after_records") {
                node["limits"] = json!({"type": "PagingResetLimits", "number_of_records": limit});
            }
            retriever["paging_reset"] = node;
        }
    }
    if let Some(partitions) = stream.get("partitions") {
        retriever["partition_by"] = lower_partitions(
            partitions,
            streams,
            pointers,
            hidden,
            stream,
            &format!("{path}/partitions"),
        )?;
        copy_fields(
            partitions,
            &mut retriever,
            &[("concurrency", "partition_concurrency")],
        );
    }
    let mut lowered = json!({"type": "ManifestStream", "reader": retriever});
    copy_fields(
        stream,
        &mut lowered,
        &[
            ("name", "name"),
            ("namespace", "namespace"),
            ("primary_key", "primary_key"),
        ],
    );
    if let Some(schema) = stream.get("schema") {
        lowered["schema_source"] = if let Some(ep) = schema.get("from_endpoint") {
            let requester = lower_requester(document, stream, path)?;
            let ep_req =
                endpoint_requester(&requester, ep, &format!("{path}/schema/from_endpoint"))?;
            let mut identifier = json!({
                "type": "SchemaTypeIdentifier",
                "key_pointer": ep["key_path"],
                "type_pointer": ep["type_path"],
            });
            // The compiler reads an ordered list of `TypesMap` entries, not an object.
            if let Some(types_map) = ep.get("types_map").and_then(Value::as_object) {
                identifier["types_mapping"] = Value::Array(
                    types_map
                        .iter()
                        .map(|(raw, target)| {
                            json!({"type": "TypesMap", "current_type": raw, "target_type": target})
                        })
                        .collect(),
                );
            }
            json!({
                "type": "DynamicSchema",
                "reader": {
                    "type": "PageReader",
                    "request": ep_req,
                    "record_select": {"type": "RecordSelect", "extractor": {"type": "PathExtractor", "field_path": []}}
                },
                "schema_type_identifier": identifier
            })
        } else if schema.is_object() {
            json!({"type": "InlineSchema", "schema": schema})
        } else {
            json!({"type": "FileSchema", "file_path": schema})
        };
    }
    if let Some(streaming) = streaming {
        lowered["cursor_sync"] = streaming::lower_cursor(streaming, path)?;
        lowered["streaming"] = streaming.clone();
    }
    if let Some(incremental) = stream.get("incremental") {
        lowered["cursor_sync"] = lower_incremental(incremental, &format!("{path}/incremental"))?;
        // Every window would send the same request: without the end of the window, sent to the
        // source or applied by a template here, each one reads the same records again.
        if incremental.get("step").is_some()
            && incremental.get("end_param").is_none()
            && !reads_window_end(stream)
        {
            return Err(invalid(
                format!("{path}/incremental/end_param"),
                "A step without end_param reads the same records once for each window: set end_param, or remove step and granularity.",
            ));
        }
        if let Some(split) = incremental.get("split_window") {
            for key in ["step", "start_param", "end_param"] {
                if incremental.get(key).is_none() {
                    return Err(invalid(
                        format!("{path}/incremental/{key}"),
                        "split_window needs a stepped window that sends both bounds: set step, start_param and end_param.",
                    ));
                }
            }
            // The two halves of a window end and begin one granularity apart, so a split needs
            // one that is a span of time: with none, the first split would fail.
            if incremental
                .get("granularity")
                .and_then(Value::as_str)
                .and_then(|text| crate::time::parse_iso_duration(text).ok())
                .is_some_and(|span| span.micros == 0)
            {
                return Err(invalid(
                    format!("{path}/incremental/granularity"),
                    "split_window cuts a window between two moments one granularity apart: give a granularity of fixed length above zero, such as PT1S or P1D.",
                ));
            }
            let mut node = json!({"type": "WindowSplit"});
            copy_fields(
                split,
                &mut node,
                &[
                    ("min_window", "min_split_window"),
                    ("failure_message", "failure_message"),
                ],
            );
            lowered["reader"]["window_split"] = node;
        }
    }
    if let Some(partitions) = stream.get("partitions")
        && shares_one_cursor(partitions, &format!("{path}/partitions"))?
    {
        match lowered.get_mut("cursor_sync") {
            Some(cursor) if cursor["type"] == "DatetimeCursor" => {
                cursor["global_substream_cursor"] = json!(true);
            }
            _ => {
                return Err(invalid(
                    format!("{path}/partitions/resolve/scope"),
                    "scope: stream keeps one datetime cursor for all partitions; set a datetime incremental.",
                ));
            }
        }
    }
    if stream.get("conditional_get").is_some() {
        conditional_get::lower(stream, &mut lowered, path)?;
    }
    if let Some(transforms) = stream.get("transformations") {
        lower_transformations(transforms, &mut lowered, &format!("{path}/transformations"))?;
    }
    if let Some(files) = stream.get("files") {
        // `auth: "inherit"` names the stream's own lowered authenticator, the one its requester sends.
        let inherited = lowered["reader"]["request"].get("request_auth").cloned();
        lowered["file_uploader"] =
            files::lower_files(files, &format!("{path}/files"), inherited.as_ref())?;
    }
    // The block is validated here; `lower_validated` keeps it in the source's metadata as the
    // default of every Pipeline that selects the stream.
    if let Some(quality) = stream.get(crate::quality::QUALITY_FIELD) {
        crate::quality::QualityConfig::parse(
            quality,
            &format!("{path}/{}", crate::quality::QUALITY_FIELD),
        )
        .map_err(|errors| {
            let mut first = errors
                .into_iter()
                .next()
                .expect("a failed parse reports a diagnostic");
            first.document = "source";
            first
        })?;
    }
    Ok(lowered)
}

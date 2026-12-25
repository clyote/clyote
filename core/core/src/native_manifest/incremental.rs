//! Translation of a native stream's `incremental` block into the cursor the engine reads.
use serde_json::{Value, json};

use super::{allow_fields, copy_fields, invalid, refuse_fields, request_option, require_fields};
use crate::Diagnostic;

pub(super) fn lower_incremental(incremental: &Value, path: &str) -> Result<Value, Diagnostic> {
    match incremental.get("type").and_then(Value::as_str) {
        Some("incrementing_count") => {
            allow_fields(
                incremental,
                path,
                &[
                    "cursor_field",
                    "start",
                    "start_param",
                    "start_offset",
                    "inject_into",
                    "oldest_first",
                ],
            )?;
            require_fields(incremental, path, &["cursor_field"])?;
            if incremental.get("start").is_some_and(Value::is_object) {
                return Err(invalid(
                    format!("{path}/start"),
                    "An incrementing_count cursor starts at a number.",
                ));
            }
            if incremental.get("inject_into").is_some() && incremental.get("start_param").is_none()
            {
                return Err(invalid(
                    format!("{path}/inject_into"),
                    "inject_into applies to start_param; set start_param.",
                ));
            }
            let start_offset = match incremental.get("start_offset") {
                None => 0,
                Some(offset) => match offset.as_u64() {
                    Some(offset @ (0 | 1)) => offset,
                    _ => {
                        return Err(invalid(
                            format!("{path}/start_offset"),
                            "start_offset is 0 (the API filter includes the value sent) or 1 (it excludes it).",
                        ));
                    }
                },
            };
            if start_offset != 0 && incremental.get("start_param").is_none() {
                return Err(invalid(
                    format!("{path}/start_offset"),
                    "start_offset applies to start_param; set start_param.",
                ));
            }
            let mut cursor = json!({"type": "CountCursor"});
            // Zero is the default and stays out of the lowered cursor, so a manifest that spells
            // it keeps the cursor identity of one that does not.
            if start_offset != 0 {
                cursor["start_offset"] = json!(start_offset);
            }
            copy_fields(
                incremental,
                &mut cursor,
                &[
                    ("cursor_field", "cursor_field"),
                    ("start", "start_value"),
                    ("oldest_first", "oldest_first"),
                ],
            );
            if let Some(param) = incremental.get("start_param") {
                let location = incremental["inject_into"]
                    .as_str()
                    .unwrap_or("request_parameter");
                cursor["start_value_option"] = request_option(param, location);
            }
            return Ok(cursor);
        }
        Some("sync_token") => {
            if incremental.get("oldest_first").is_some() {
                return Err(invalid(
                    format!("{path}/oldest_first"),
                    "oldest_first needs a datetime or incrementing_count cursor: a sync_token cursor has no order.",
                ));
            }
            allow_fields(
                incremental,
                path,
                &[
                    "cursor_field",
                    "token_path",
                    "token_param",
                    "completion_condition",
                    "initial_token",
                    "inject_into",
                ],
            )?;
            require_fields(incremental, path, &["token_path", "token_param"])?;
            let location = incremental["inject_into"]
                .as_str()
                .unwrap_or("request_parameter");
            let mut cursor = json!({
                "type": "TokenCursor",
                "token_option": request_option(&incremental["token_param"], location),
            });
            copy_fields(
                incremental,
                &mut cursor,
                &[
                    ("cursor_field", "cursor_field"),
                    ("token_path", "token_path"),
                    ("completion_condition", "completion_condition"),
                    ("initial_token", "initial_token"),
                ],
            );
            return Ok(cursor);
        }
        _ => {}
    }
    require_fields(incremental, path, &["cursor_field", "format", "start"])?;
    refuse_fields(
        incremental,
        path,
        &[
            "token_path",
            "token_param",
            "completion_condition",
            "initial_token",
            "start_offset",
        ],
    )?;
    if incremental.get("oldest_first") == Some(&Value::Bool(true))
        && incremental.get("is_data_feed") == Some(&Value::Bool(true))
    {
        return Err(invalid(
            format!("{path}/oldest_first"),
            "oldest_first and is_data_feed say opposite orders: a data feed lists the newest records first. Remove one.",
        ));
    }
    let mut cursor = json!({"type": "DatetimeCursor"});
    copy_fields(
        incremental,
        &mut cursor,
        &[
            ("cursor_field", "cursor_field"),
            ("format", "datetime_format"),
            ("read_formats", "cursor_datetime_formats"),
            ("step", "step"),
            ("granularity", "cursor_granularity"),
            ("lookback", "lookback_window"),
            ("beyond", "beyond"),
            ("is_data_feed", "is_data_feed"),
            ("oldest_first", "oldest_first"),
            ("is_client_side_incremental", "is_client_side_incremental"),
        ],
    );
    for (field, target) in [("start", "start_datetime"), ("end", "end_datetime")] {
        if let Some(bound) = incremental.get(field) {
            // `%ms` is how the cursor is written; a start or end read in it would be taken for
            // seconds, thousands of years out.
            let own_format = bound.is_object().then(|| bound["format"].as_str());
            if incremental["format"] == "%ms"
                && bound.get("template").is_none()
                && own_format.is_none_or(|format| format == Some("%ms"))
            {
                return Err(invalid(
                    format!("{path}/{field}"),
                    "With format %ms, write this date as {datetime: \"2026-01-01T00:00:00Z\"}: an ISO date, with no format of its own.",
                ));
            }
            if bound.is_number() {
                return Err(invalid(
                    format!("{path}/{field}"),
                    "A datetime cursor takes a date string or template; a number is for an incrementing_count cursor.",
                ));
            }
            cursor[target] = if let Some(template) = bound.get("template") {
                template.clone()
            } else if bound.is_object() {
                let mut definition =
                    json!({"type": "DatetimeLimits", "datetime": bound["datetime"]});
                copy_fields(bound, &mut definition, &[("format", "datetime_format")]);
                definition
            } else {
                json!({
                    "type": "DatetimeLimits", "datetime": bound, "datetime_format": incremental["format"]
                })
            };
        }
    }
    let location = incremental["inject_into"]
        .as_str()
        .unwrap_or("request_parameter");
    for (field, target) in [
        ("start_param", "start_time_option"),
        ("end_param", "end_time_option"),
    ] {
        if let Some(param) = incremental.get(field) {
            cursor[target] = request_option(param, location);
        }
    }
    Ok(cursor)
}

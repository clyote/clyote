//! Compiles the pagination block of a stream.
use serde_json::{Value, json};

use super::{allow_fields, copy_fields, invalid, request_option, require_fields, unsupported};
use crate::Diagnostic;

/// Whether the request sends no body of its own, or a JSON object, so that a body option can join
/// it: a form, a GraphQL document or a text body has no keys to nest into.
fn json_object_body(body: Option<&Value>) -> bool {
    match body {
        None => true,
        Some(Value::Object(object)) => {
            !(object.len() == 1 && (object.contains_key("form") || object.contains_key("graphql")))
        }
        Some(_) => false,
    }
}

/// The request option a pagination field names: one name, or a path of keys into the JSON body.
/// A path is lowered to `field_path`, which the execution engine merges into the body (an object
/// the body already holds keeps its other keys).
fn pagination_option(
    pagination: &Value,
    key: &str,
    location: &str,
    body: Option<&Value>,
    path: &str,
) -> Result<Value, Diagnostic> {
    let name = &pagination[key];
    let Some(keys) = name.as_array() else {
        return Ok(request_option(name, location));
    };
    let field = format!("{path}/{key}");
    if !(1..=8).contains(&keys.len())
        || keys
            .iter()
            .any(|part| !matches!(part.as_str(), Some(part) if !part.is_empty()))
    {
        return Err(invalid(
            field,
            "A path of body keys holds one to eight non-empty names.",
        ));
    }
    if location != "body_json" {
        return Err(invalid(
            field,
            "A path of body keys needs the option injected into the JSON body: set inject_into (limit_inject_into for limit_param) to body_json.",
        ));
    }
    if !json_object_body(body) {
        return Err(invalid(
            field,
            "A path of body keys needs a request body that is a JSON object, or none; a form, GraphQL or text body has no keys to nest into.",
        ));
    }
    Ok(json!({"type": "RequestOption", "field_path": name, "inject_into": "body_json"}))
}

/// `body` is the request body the stream declares, if any.
pub(super) fn lower_pagination(
    pagination: &Value,
    path: &str,
    body: Option<&Value>,
) -> Result<Option<Value>, Diagnostic> {
    let kind = pagination["type"].as_str().unwrap();
    let location = pagination["inject_into"]
        .as_str()
        .unwrap_or("request_parameter");
    if pagination.get("limit_inject_into").is_some() && pagination.get("limit_param").is_none() {
        return Err(invalid(
            format!("{path}/limit_inject_into"),
            "limit_inject_into says where the page size goes: set limit_param and page_size.",
        ));
    }
    let mut paginator = json!({"type": "Paginator"});
    let mut strategy = match kind {
        "none" => {
            allow_fields(pagination, path, &["explicit"])?;
            return Ok((pagination["explicit"] == true).then(|| json!({"type": "NoPaging"})));
        }
        "offset" | "page_number" => {
            let offset = kind == "offset";
            let param = if offset { "offset_param" } else { "page_param" };
            let mut fields = vec![
                "page_size",
                param,
                "limit_param",
                "limit_inject_into",
                "inject_into",
                "stop_on_empty",
                "inject_on_first_request",
                "stop_condition",
            ];
            fields.extend(["reduce_page_size", "reset"]);
            if !offset {
                fields.push("start_page");
            }
            allow_fields(pagination, path, &fields)?;
            require_fields(pagination, path, &[param])?;
            if location == "path" || pagination["stop_on_empty"] == false {
                return Err(unsupported(
                    path,
                    "Count pagination requires a request option and stops on empty pages.",
                ));
            }
            if pagination["stop_on_empty"] == true && pagination.get("page_size").is_some() {
                return Err(unsupported(
                    format!("{path}/stop_on_empty"),
                    "Count pagination with a page size also stops on short pages.",
                ));
            }
            paginator["paging_token"] = pagination_option(pagination, param, location, body, path)?;
            let mut count = json!({
                "type": if offset { "OffsetPaging" } else { "PageNumberPaging" }
            });
            match pagination.get("inject_on_first_request") {
                None => count["inject_on_first_request"] = json!(true),
                Some(Value::Null) => {}
                Some(setting) => count["inject_on_first_request"] = setting.clone(),
            }
            copy_fields(
                pagination,
                &mut count,
                &[
                    ("start_page", "start_from_page"),
                    ("stop_condition", "stop_condition"),
                ],
            );
            count
        }
        "cursor" | "next_url" | "link_header" => {
            let mut fields = vec![
                "page_size",
                "limit_param",
                "limit_inject_into",
                "inject_into",
                "stop_on_empty",
                "stop_condition",
                "reduce_page_size",
                "reset",
            ];
            let expression = match kind {
                "cursor" => {
                    fields.extend(["cursor_path", "param", "start_cursor"]);
                    fields.push("expression");
                    pagination_expression(pagination, "cursor_path", path)?
                }
                "next_url" => {
                    fields.push("next_url_path");
                    fields.push("expression");
                    pagination_expression(pagination, "next_url_path", path)?
                }
                _ => "{{ headers.link.next.url }}".to_owned(),
            };
            allow_fields(pagination, path, &fields)?;
            if pagination.get("start_cursor").is_some() && location == "path" {
                return Err(invalid(
                    format!("{path}/start_cursor"),
                    "A next URL already starts at the request path. Remove start_cursor or send the cursor as a parameter.",
                ));
            }
            if kind == "cursor" && location != "path" {
                require_fields(pagination, path, &["param"])?;
                paginator["paging_token"] =
                    pagination_option(pagination, "param", location, body, path)?;
            } else {
                if pagination.get("param").is_some()
                    || (pagination.get("inject_into").is_some() && location != "path")
                {
                    return Err(invalid(path, "Next URLs replace the request path."));
                }
                paginator["paging_token"] = json!({"type": "RequestPath"});
            }
            let mut cursor = json!({"type": "CursorPaging", "cursor_value": expression});
            if pagination["stop_on_empty"] == true {
                if pagination.get("stop_condition").is_some() {
                    return Err(invalid(
                        path,
                        "Choose a stop condition or stop on empty pages.",
                    ));
                }
                cursor["stop_condition"] = json!("{{ last_page_size == 0 }}");
            }
            copy_fields(
                pagination,
                &mut cursor,
                &[
                    ("stop_condition", "stop_condition"),
                    ("start_cursor", "start_cursor"),
                ],
            );
            cursor
        }
        _ => return Err(invalid(path, "Unknown pagination type.")),
    };
    copy_fields(pagination, &mut strategy, &[("page_size", "page_size")]);
    if pagination.get("limit_param").is_some() {
        require_fields(pagination, path, &["page_size", "limit_param"])?;
        let limit_location = pagination["limit_inject_into"]
            .as_str()
            .unwrap_or("request_parameter");
        paginator["paging_size"] =
            pagination_option(pagination, "limit_param", limit_location, body, path)?;
    }
    paginator["paging_mode"] = strategy;
    Ok(Some(paginator))
}

fn pagination_expression(
    pagination: &Value,
    field: &str,
    path: &str,
) -> Result<String, Diagnostic> {
    match (pagination.get(field), pagination["expression"].as_str()) {
        (Some(segments), None) => Ok(response_expression(segments)),
        (None, Some(expression)) => Ok(expression.to_owned()),
        _ => Err(invalid(
            path,
            "Choose a response path or a cursor expression.",
        )),
    }
}

fn response_expression(path: &Value) -> String {
    let mut expression = String::from("{{ response");
    for segment in path.as_array().unwrap() {
        expression.push('[');
        expression.push_str(&segment.to_string());
        expression.push(']');
    }
    expression.push_str(" }}");
    expression
}

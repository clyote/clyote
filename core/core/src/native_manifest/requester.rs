//! Compiles the request of a stream: address, headers, body, authentication, retry rules and
//! query properties, and the side request for properties or a schema.
use serde_json::{Value, json};

use super::auth::lower_auth;
use super::records::lower_body;
use super::retry::lower_retry;
use super::{copy_fields, invalid, require_fields, timeout};
use crate::Diagnostic;

pub(super) fn lower_requester(
    document: &Value,
    stream: &Value,
    path: &str,
) -> Result<Value, Diagnostic> {
    let mut requester = json!({"type": "Request"});
    if let Some(url) = stream.get("url") {
        if stream.get("base_url").is_some() || stream.get("path").is_some() {
            return Err(invalid(
                format!("{path}/url"),
                "A complete URL replaces the base URL and path.",
            ));
        }
        requester["url"] = url.clone();
    } else {
        let base_url = stream
            .get("base_url")
            .or_else(|| document.get("base_url"))
            .ok_or_else(|| {
                invalid(
                    "/base_url",
                    "HTTP manifests require a base URL or a complete stream URL.",
                )
            })?;
        requester["url_base"] = base_url.clone();
    }
    copy_fields(
        stream,
        &mut requester,
        &[
            ("path", "path"),
            ("method", "http_method"),
            ("params", "request_parameters"),
            ("use_cache", "use_cache"),
        ],
    );
    if let Some(body) = stream.get("body") {
        let (key, value) = lower_body(body, &format!("{path}/body"))?;
        requester[key] = value;
    }
    if let Some(headers) = document["headers"]
        .as_object()
        .or_else(|| stream["headers"].as_object())
    {
        let mut merged = headers.clone();
        if let Some(overrides) = stream["headers"].as_object() {
            for (name, value) in overrides {
                merged.retain(|key, _| !key.eq_ignore_ascii_case(name));
                merged.insert(name.clone(), value.clone());
            }
        }
        requester["request_headers"] = Value::Object(merged);
    }
    let header_shorthand = stream["auth_header_shorthand"] == true;
    if header_shorthand
        && (stream["auth"]["type"] != "api_key"
            || stream["auth"].get("header").is_none()
            || stream["auth"].get("param").is_some())
    {
        return Err(invalid(
            format!("{path}/auth_header_shorthand"),
            "Header shorthand requires a stream API key authenticator with a header.",
        ));
    }
    if let Some(auth) = stream.get("auth").or_else(|| document.get("auth")) {
        requester["request_auth"] = lower_auth(
            auth,
            &field_path(document, stream, path, "auth"),
            header_shorthand,
        )?;
    }
    if let Some(retry) = stream.get("retry").or_else(|| document.get("retry")) {
        requester["error_rules"] =
            lower_retry(retry, &field_path(document, stream, path, "retry"))?;
    }
    timeout::lower(document, stream, &mut requester);
    if let Some(qp) = stream.get("query_properties") {
        let mut node = json!({"type": "QueryProperties"});
        if let Some(props) = qp.get("properties") {
            node["property_list"] = props.clone();
        } else if let Some(ep) = qp.get("from_endpoint") {
            let ep_req = endpoint_requester(
                &requester,
                ep,
                &format!("{path}/query_properties/from_endpoint"),
            )?;
            node["property_list"] = json!({
                "type": "PropertiesFromEndpoint",
                "property_field_path": ep["property_field_path"],
                "reader": {
                    "type": "PageReader",
                    "request": ep_req,
                    "record_select": {"type": "RecordSelect", "extractor": {"type": "PathExtractor", "field_path": []}}
                }
            });
        }
        copy_fields(
            qp,
            &mut node,
            &[("always_include", "always_include_properties")],
        );
        if let Some(chunking) = qp.get("chunking") {
            require_fields(
                chunking,
                &format!("{path}/query_properties/chunking"),
                &["limit_type"],
            )?;
            let mut c = json!({"type": "PropertyChunking"});
            copy_fields(
                chunking,
                &mut c,
                &[
                    ("limit_type", "property_limit_type"),
                    ("limit", "property_limit"),
                ],
            );
            if let Some(merge_key) = chunking.get("merge_key") {
                c["record_merge_strategy"] = json!({"type": "GroupMerge", "key": merge_key});
            }
            node["property_chunking"] = c;
        }
        requester["request_parameters"]["properties"] = node;
    }

    Ok(requester)
}

/// The requester of a side request (properties or a schema) that shares the stream's base URL
/// and authentication.
pub(super) fn endpoint_requester(
    requester: &Value,
    endpoint: &Value,
    path: &str,
) -> Result<Value, Diagnostic> {
    let Some(base) = requester.get("url_base") else {
        return Err(invalid(
            path,
            "A side request needs a base URL; a stream with a complete url cannot have one.",
        ));
    };
    let mut side = json!({
        "type": "Request",
        "url_base": base,
        "path": endpoint["path"],
        "http_method": endpoint.get("method").and_then(Value::as_str).unwrap_or("GET"),
    });
    if let Some(auth) = requester.get("request_auth") {
        side["request_auth"] = auth.clone();
    }
    Ok(side)
}

fn field_path(document: &Value, stream: &Value, path: &str, key: &str) -> String {
    if stream.get(key).is_some() || document.get(key).is_none() {
        format!("{path}/{key}")
    } else {
        format!("/{key}")
    }
}

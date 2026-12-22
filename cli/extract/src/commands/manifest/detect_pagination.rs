//! `clyote detect pagination`: GET-only bounded pagination detector.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clyote_core::execution::{
    ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits,
};
use clyote_core::read_document_value;
use serde_json::{Value, json};

const MAX_REQUESTS_CAP: usize = 3;

#[derive(clap::Args)]
pub(crate) struct DetectPaginationArgs {
    #[command(flatten)]
    pub(crate) subject: super::subject::SubjectArgs,
    /// Target stream to probe and annotate: its name, or `NAMESPACE/NAME` when streams of several
    /// namespaces share the name. Default: every stream.
    #[arg(long)]
    pub(crate) stream: Option<String>,
    /// Maximum GET requests allowed (default 2, max 3).
    #[arg(long, default_value_t = 2)]
    pub(crate) max_requests: usize,
    /// Replace the pagination a stream already declares.
    #[arg(long)]
    pub(crate) force: bool,
    /// Say what would be written, and write nothing. The manifest goes to standard output.
    #[arg(long)]
    pub(crate) plan: bool,
    /// Write the completed manifest to this file, not over the manifest read.
    #[arg(long, conflicts_with = "plan")]
    pub(crate) out: Option<PathBuf>,
}

/// Probe and write. `Ok` names the file written; `None` with `--plan`.
pub(crate) fn run(args: DetectPaginationArgs) -> Result<Option<PathBuf>, String> {
    if args.max_requests == 0 || args.max_requests > MAX_REQUESTS_CAP {
        return Err(format!(
            "CLY-MANIFEST-DETECT-LIMIT: --max-requests must be between 1 and {MAX_REQUESTS_CAP}."
        ));
    }

    let super::subject::Subject {
        manifest: source,
        pipeline: selected,
        pipeline_file,
    } = super::subject::open(&args.subject)?;
    let mut manifest =
        read_document_value(&source, "source").map_err(|failure| failure.to_string())?;
    clyote_core::adapters::require_clyote_manifest(&manifest).map_err(|error| {
        clyote_core::ValidationFailure(vec![error])
            .to_string()
            .trim_end()
            .to_owned()
    })?;
    let before = manifest.clone();
    let targets: Vec<String> = match &args.stream {
        Some(stream) => vec![stream.clone()],
        None => declared_streams(&manifest),
    };
    // What a stream declares is kept: the command completes a manifest, and replaces only when told.
    let mut wanted = Vec::new();
    for target in &targets {
        let (_, _, position) = super::locate_stream(&manifest, target)?;
        if args.force
            || super::stream_at(&manifest, position)
                .get("pagination")
                .is_none()
        {
            wanted.push(target);
        } else if args.stream.is_some() {
            return Err(super::already_declared(target, "a pagination"));
        } else {
            eprintln!(
                "stream '{target}' already declares pagination: left as it is, and no request was sent for it"
            );
        }
    }
    if wanted.is_empty() && !targets.is_empty() {
        eprintln!("Nothing to do: every stream already declares its pagination.");
    }
    let mut gap_header = String::new();
    let mut failures = Vec::new();
    for target in &wanted {
        match detect_stream(
            &source,
            &selected,
            pipeline_file.as_deref(),
            args.max_requests,
            target,
            &mut manifest,
        ) {
            Ok(Some(gap)) => gap_header.push_str(&gap),
            Ok(None) => {}
            // With one stream the failure is the command's; with several, the others are tried.
            Err(message) if wanted.len() > 1 => {
                eprintln!("{message}");
                failures.push(message);
            }
            Err(message) => return Err(message),
        }
    }
    if !wanted.is_empty() && failures.len() == wanted.len() {
        return Err(failures.remove(0));
    }

    super::write_completed(
        &source,
        args.out,
        args.plan,
        super::Completed {
            before: &before,
            after: &manifest,
            header: &gap_header,
        },
        &selected,
    )
}

/// Every declared stream, as `--stream` names it.
fn declared_streams(manifest: &Value) -> Vec<String> {
    super::every_declared_stream(manifest)
        .into_iter()
        .map(|(namespace, name, _)| match namespace {
            Some(namespace) => format!("{namespace}/{name}"),
            None => name,
        })
        .collect()
}

/// Probe one stream and write the pagination found into `manifest`. `Some` is the comment that
/// records that none was found.
fn detect_stream(
    source: &Path,
    selected: &Value,
    pipeline_file: Option<&Path>,
    max_requests: usize,
    target: &str,
    manifest: &mut Value,
) -> Result<Option<String>, String> {
    let (namespace, stream_name, position) = super::locate_stream(manifest, target)?;
    ensure_get_only_stream(manifest, position, &stream_name)?;

    let limits = Limits {
        pages: 1,
        records: 500,
        requests: max_requests,
        ..Limits::default()
    };

    let inner_http =
        crate::commands::source_client(clyote_core::read_pipeline_transport(pipeline_file))
            .map_err(|error| error.to_string())?;
    let mut http = GetProbeHttpPort::new(inner_http, max_requests);
    let mut secrets = crate::commands::composition::secrets().map_err(|error| error.to_string())?;
    let mut clock = clyote_core::execution::SystemClock::default();

    let mut selection = json!({"name": stream_name, "sync_mode": "full_refresh"});
    if let Some(namespace) = &namespace {
        selection["namespace"] = json!(namespace);
    }
    let mut pipeline = selected.clone();
    pipeline["streams"] = json!([selection]);

    let loaded = clyote_core::load_source_execution_with_ports(
        source,
        pipeline,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|failure| failure.to_string())?;
    crate::commands::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());

    let _ = crate::commands::read::execute_source_only_read(
        &loaded,
        BTreeMap::new(),
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|error| error.to_string())?;

    let captured = http.first_exchange.take().ok_or_else(|| {
        "CLY-MANIFEST-DETECT-NO-RESPONSE: stream probe did not issue a GET request.".to_owned()
    })?;

    let body_json: Value = serde_json::from_slice(&captured.response_body).map_err(|_| {
        "CLY-MANIFEST-DETECT-NON-JSON: first page response is not valid JSON.".to_owned()
    })?;

    let mut detected = detect_paginator(&captured.response_headers, &body_json);
    if let Some(candidate) = &detected
        && let Some(probe_query) = &candidate.verify_query
        && http.requests_sent < max_requests
        && !verify_followup_get(&mut http, &captured, probe_query, &limits)
    {
        detected = None;
    }

    match detected {
        Some(found) => {
            let stream_obj = manifest
                .get_mut("streams")
                .and_then(Value::as_array_mut)
                .ok_or_else(|| "CLY-MANIFEST-INVALID: streams must be an array.".to_owned())?
                .get_mut(position)
                .ok_or_else(|| {
                    format!("CLY-MANIFEST-STREAM-NOT-FOUND: stream '{target}' is not declared.")
                })?;
            let mut completed = stream_obj.clone();
            completed["pagination"] = found.paginator;
            let moved = match absorb_params(&mut completed) {
                Ok(moved) => moved,
                Err(why) => {
                    eprintln!(
                        "pagination '{}' was detected for stream '{target}', and {why}: the stream was left as it is",
                        found.label
                    );
                    return Ok(Some(format!(
                        "# GAP: pagination for stream '{target}' was not added: {why}\n"
                    )));
                }
            };
            *stream_obj = completed;
            eprintln!(
                "detected pagination '{}' for stream '{target}' using {} GET request(s)",
                found.label, http.requests_sent
            );
            for name in moved {
                eprintln!("parameter '{name}' of stream '{target}' is now sent by its pagination");
            }
            Ok(None)
        }
        None => {
            eprintln!(
                "pagination for stream '{target}' was not detected after {} GET request(s); tried: Link rel=\"next\" header, body next URL, body cursor token, offset/limit, page/total_pages",
                http.requests_sent
            );
            Ok(Some(format!(
                "# GAP: pagination for stream '{target}' was not detected (tried: Link rel=\"next\" header, body next URL, body cursor token, offset/limit, page/total_pages)\n"
            )))
        }
    }
}

/// Takes out of a stream's `params` what its pagination now sends, which would collide with it,
/// and tells the pagination to start where the parameter did: a page size becomes `page_size`, a
/// page number `start_page`, a first cursor `start_cursor`. Returns the names taken out. `Err`
/// says which value a pagination cannot express; the stream is then not to be changed.
fn absorb_params(stream: &mut Value) -> Result<Vec<String>, String> {
    let Some(fields) = stream.as_object_mut() else {
        return Ok(Vec::new());
    };
    let Some(mut params) = fields.get("params").and_then(Value::as_object).cloned() else {
        return Ok(Vec::new());
    };
    let Some(pagination) = fields.get_mut("pagination") else {
        return Ok(Vec::new());
    };
    let mut moved = Vec::new();
    for key in ["offset_param", "page_param", "limit_param", "param"] {
        let Some(name) = pagination[key].as_str().map(str::to_owned) else {
            continue;
        };
        let Some(value) = params.remove(&name) else {
            continue;
        };
        let text = value
            .as_str()
            .map_or_else(|| value.to_string(), str::to_owned);
        let number = text.parse::<u64>().ok();
        match (key, number) {
            ("limit_param", Some(size)) if size > 0 => pagination["page_size"] = json!(size),
            ("page_param", Some(page)) => pagination["start_page"] = json!(page),
            // An offset starts at 0 and no setting moves it.
            ("offset_param", Some(0)) => {}
            ("param", _) if pagination["type"] == "cursor" && !text.is_empty() => {
                pagination["start_cursor"] = value.clone();
            }
            _ => {
                return Err(format!(
                    "the pagination cannot express its parameter `{name}: {text}`"
                ));
            }
        }
        moved.push(name);
    }
    if params.is_empty() {
        fields.remove("params");
    } else {
        fields.insert("params".to_owned(), Value::Object(params));
    }
    Ok(moved)
}

fn ensure_get_only_stream(
    manifest: &Value,
    position: usize,
    stream_name: &str,
) -> Result<(), String> {
    let stream = manifest
        .get("streams")
        .and_then(Value::as_array)
        .and_then(|streams| streams.get(position))
        .ok_or_else(|| {
            format!("CLY-MANIFEST-STREAM-NOT-FOUND: stream '{stream_name}' is not declared in the manifest.")
        })?;
    let stream = super::resolve_local_ref(manifest, stream);
    let method = stream
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("GET")
        .trim()
        .to_ascii_uppercase();
    if method != "GET" {
        return Err(format!(
            "CLY-MANIFEST-DETECT-GET-ONLY: detect pagination only probes GET streams; stream '{stream_name}' uses {method}."
        ));
    }
    Ok(())
}

struct CapturedExchange {
    request_url: String,
    request_headers: BTreeMap<String, String>,
    request_transport: clyote_core::execution::HttpTransportOptions,
    response_headers: BTreeMap<String, String>,
    response_body: Vec<u8>,
}

pub(crate) struct GetProbeHttpPort<H> {
    inner: H,
    max_requests: usize,
    requests_sent: usize,
    first_exchange: Option<CapturedExchange>,
}

impl<H> GetProbeHttpPort<H> {
    pub(crate) fn new(inner: H, max_requests: usize) -> Self {
        Self {
            inner,
            max_requests,
            requests_sent: 0,
            first_exchange: None,
        }
    }

    /// The body of the first response.
    pub(crate) fn first_body(&self) -> Option<&[u8]> {
        self.first_exchange
            .as_ref()
            .map(|exchange| exchange.response_body.as_slice())
    }
}

impl<H: HttpPort> HttpPort for GetProbeHttpPort<H> {
    fn supports_transport_options(
        &self,
        options: &clyote_core::execution::HttpTransportOptions,
    ) -> bool {
        self.inner.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        if request.method != HttpMethod::Get {
            return Err(ExecutionError::Configuration);
        }
        if self.requests_sent >= self.max_requests {
            return Err(ExecutionError::Budget);
        }
        self.requests_sent += 1;
        let response = self.inner.send(request, max_bytes, timeout)?;
        if self.first_exchange.is_none() {
            self.first_exchange = Some(CapturedExchange {
                request_url: request.url.clone(),
                request_headers: request.headers.clone(),
                request_transport: request.transport,
                response_headers: response.headers.clone(),
                response_body: response.body.clone(),
            });
        }
        Ok(response)
    }
}

fn verify_followup_get<H: HttpPort>(
    http: &mut GetProbeHttpPort<H>,
    base: &CapturedExchange,
    query_pairs: &[(&str, String)],
    limits: &Limits,
) -> bool {
    let url = append_query_params(&base.request_url, query_pairs);
    let followup = HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: base.request_headers.clone(),
        body: None,
        json_rpc_id: None,
        transport: base.request_transport,
    };
    matches!(
        http.send(&followup, limits.response_bytes, limits.elapsed),
        Ok(resp) if (200..300).contains(&resp.status)
    )
}

fn append_query_params(base_url: &str, pairs: &[(&str, String)]) -> String {
    if pairs.is_empty() {
        return base_url.to_owned();
    }
    let (without_fragment, fragment) = match base_url.split_once('#') {
        Some((left, right)) => (left, Some(right)),
        None => (base_url, None),
    };
    // A parameter the probe sets replaces the one the request already carries.
    let (path, query) = without_fragment
        .split_once('?')
        .unwrap_or((without_fragment, ""));
    let kept: Vec<&str> = query
        .split('&')
        .filter(|pair| {
            let name = pair.split('=').next().unwrap_or_default();
            !pair.is_empty() && !pairs.iter().any(|(own, _)| *own == name)
        })
        .collect();
    let mut out = path.to_owned();
    if !kept.is_empty() {
        out.push('?');
        out.push_str(&kept.join("&"));
    }
    let mut has_query = !kept.is_empty();
    for (k, v) in pairs {
        out.push(if has_query { '&' } else { '?' });
        has_query = true;
        out.push_str(k);
        out.push('=');
        out.push_str(&percent_encode_query(v));
    }
    if let Some(frag) = fragment {
        out.push('#');
        out.push_str(frag);
    }
    out
}

fn percent_encode_query(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    out
}

struct DetectedPaging {
    label: &'static str,
    paginator: Value,
    verify_query: Option<Vec<(&'static str, String)>>,
}

fn detect_paginator(headers: &BTreeMap<String, String>, body: &Value) -> Option<DetectedPaging> {
    if has_link_next(headers) {
        let paginator = json!({ "type": "link_header" });
        return Some(DetectedPaging {
            label: "Link rel=next",
            paginator,
            verify_query: None,
        });
    }

    if let Some(expr) = find_next_url_expr(body) {
        let paginator = json!({
            "type": "next_url",
            "expression": format!("{{{{ {expr} }}}}"),
            "stop_condition": format!("{{{{ not {expr} }}}}"),
        });
        return Some(DetectedPaging {
            label: "body next URL",
            paginator,
            verify_query: None,
        });
    }

    if let Some((expr, param_name, token_val)) = find_cursor_token(body) {
        let paginator = json!({
            "type": "cursor",
            "expression": format!("{{{{ {expr} }}}}"),
            "stop_condition": format!("{{{{ not {expr} }}}}"),
            "param": param_name,
            "inject_into": "request_parameter",
        });
        return Some(DetectedPaging {
            label: "cursor token",
            paginator,
            verify_query: Some(vec![(param_name, token_val)]),
        });
    }

    if let Some(page_size) = find_offset_limit(body) {
        let paginator = json!({
            "type": "offset",
            "page_size": page_size,
            "offset_param": "offset",
            "limit_param": "limit",
            "inject_into": "request_parameter",
        });
        return Some(DetectedPaging {
            label: "offset/limit",
            paginator,
            verify_query: Some(vec![
                ("offset", page_size.to_string()),
                ("limit", page_size.to_string()),
            ]),
        });
    }

    if let Some((page_param, page_size)) = find_page_increment(body) {
        let paginator = json!({
            "type": "page_number",
            "page_size": page_size,
            "start_page": 1,
            "page_param": page_param,
            "inject_into": "request_parameter",
        });
        return Some(DetectedPaging {
            label: "page increment",
            paginator,
            verify_query: Some(vec![(page_param, "2".to_owned())]),
        });
    }

    None
}

fn has_link_next(headers: &BTreeMap<String, String>) -> bool {
    headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("link")
            && v.split(',').any(|part| {
                part.contains('<')
                    && part.contains('>')
                    && (part.contains("rel=\"next\"")
                        || part.contains("rel='next'")
                        || part.contains("rel=next"))
            })
    })
}

fn candidate_containers(body: &Value) -> Vec<(String, &serde_json::Map<String, Value>)> {
    let mut out = Vec::new();
    let Some(root) = body.as_object() else {
        return out;
    };
    out.push(("response".to_owned(), root));
    for wrapper in [
        "meta",
        "pagination",
        "page_info",
        "pageInfo",
        "links",
        "_links",
    ] {
        if let Some(obj) = root.get(wrapper).and_then(Value::as_object) {
            out.push((format!("response['{wrapper}']"), obj));
        }
    }
    out
}

fn looks_like_url(s: &str) -> bool {
    s.starts_with("https://") || s.starts_with("http://") || s.starts_with('/')
}

fn find_next_url_expr(body: &Value) -> Option<String> {
    const URL_KEYS: &[&str] = &[
        "next",
        "next_url",
        "nextUrl",
        "next_page_url",
        "nextPageUrl",
        "nextUri",
        "next_uri",
    ];
    for (prefix, map) in candidate_containers(body) {
        for key in URL_KEYS {
            if let Some(val) = map.get(*key).and_then(Value::as_str)
                && looks_like_url(val)
            {
                return Some(format!("{prefix}['{key}']"));
            }
            if let Some(href) = map
                .get(*key)
                .and_then(Value::as_object)
                .and_then(|o| o.get("href"))
                .and_then(Value::as_str)
                && looks_like_url(href)
            {
                return Some(format!("{prefix}['{key}']['href']"));
            }
        }
    }
    None
}

fn find_cursor_token(body: &Value) -> Option<(String, &'static str, String)> {
    const CURSOR_KEYS: &[(&str, &str)] = &[
        ("next_cursor", "cursor"),
        ("nextCursor", "cursor"),
        ("next_page_token", "page_token"),
        ("nextPageToken", "pageToken"),
        ("next_token", "cursor"),
        ("cursor", "cursor"),
        ("after", "after"),
        ("endCursor", "after"),
    ];
    for (prefix, map) in candidate_containers(body) {
        for (key, param_name) in CURSOR_KEYS {
            if let Some(val) = map.get(*key).and_then(Value::as_str)
                && !val.is_empty()
                && !looks_like_url(val)
            {
                return Some((format!("{prefix}['{key}']"), *param_name, val.to_owned()));
            }
        }
    }
    None
}

fn find_offset_limit(body: &Value) -> Option<u64> {
    for (_, map) in candidate_containers(body) {
        let Some(_offset) = map.get("offset").and_then(Value::as_u64) else {
            continue;
        };
        let limit = map.get("limit").and_then(Value::as_u64).filter(|n| *n > 0);
        if let Some(page_size) = limit {
            return Some(page_size);
        }
        let has_total = ["total", "total_count", "totalCount", "count"]
            .iter()
            .any(|k| map.get(*k).and_then(Value::as_u64).is_some());
        if has_total {
            return Some(inferred_array_len(body).max(1));
        }
    }
    None
}

fn find_page_increment(body: &Value) -> Option<(&'static str, u64)> {
    for (_, map) in candidate_containers(body) {
        let page_key = if map.get("page").and_then(Value::as_u64).is_some() {
            Some("page")
        } else if map.get("pageNumber").and_then(Value::as_u64).is_some() {
            Some("pageNumber")
        } else if map.get("current_page").and_then(Value::as_u64).is_some() {
            Some("page")
        } else {
            None
        };
        let Some(param) = page_key else {
            continue;
        };
        let has_total_pages = ["total_pages", "totalPages", "pageCount", "total"]
            .iter()
            .any(|k| map.get(*k).and_then(Value::as_u64).is_some());
        if !has_total_pages {
            continue;
        }
        let page_size = ["page_size", "pageSize", "per_page", "perPage", "limit"]
            .iter()
            .find_map(|k| map.get(*k).and_then(Value::as_u64))
            .filter(|n| *n > 0)
            .unwrap_or_else(|| inferred_array_len(body).max(1));
        return Some((param, page_size));
    }
    None
}

fn inferred_array_len(body: &Value) -> u64 {
    if let Some(arr) = body.as_array() {
        return arr.len() as u64;
    }
    if let Some(obj) = body.as_object() {
        for key in ["data", "items", "results", "records", "entries", "rows"] {
            if let Some(arr) = obj.get(key).and_then(Value::as_array) {
                return arr.len() as u64;
            }
        }
        for val in obj.values() {
            if let Some(arr) = val.as_array() {
                return arr.len() as u64;
            }
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detect_paginator_emits_the_native_offset_paginator() {
        let headers = BTreeMap::new();
        let body = json!({
            "offset": 0,
            "limit": 25,
            "data": [{"id": 1}]
        });

        let native = detect_paginator(&headers, &body).expect("native offset");
        assert_eq!(native.paginator["type"], "offset");
        assert_eq!(native.paginator["page_size"], 25);
        assert_eq!(native.paginator["offset_param"], "offset");
        assert_eq!(native.paginator["limit_param"], "limit");
        assert!(native.paginator.get("paging_mode").is_none());
    }

    #[test]
    fn parameters_the_pagination_sends_leave_params() {
        let mut stream = json!({
            "params": {"limit": "100", "cursor": "*", "status": "open"},
            "pagination": {"type": "cursor", "param": "cursor", "limit_param": "limit"}
        });
        assert_eq!(absorb_params(&mut stream).unwrap(), ["limit", "cursor"]);
        assert_eq!(stream["params"], json!({"status": "open"}));
        assert_eq!(stream["pagination"]["page_size"], 100);
        assert_eq!(stream["pagination"]["start_cursor"], "*");

        let mut stream = json!({
            "params": {"page": "1"},
            "pagination": {"type": "page_number", "page_param": "page"}
        });
        assert_eq!(absorb_params(&mut stream).unwrap(), ["page"]);
        assert!(stream.get("params").is_none());
    }

    #[test]
    fn a_page_number_parameter_becomes_the_first_page() {
        for start in [json!("0"), json!(0), json!("3")] {
            let mut stream = json!({
                "params": {"page": start},
                "pagination": {"type": "page_number", "page_param": "page", "start_page": 1}
            });
            assert_eq!(absorb_params(&mut stream).unwrap(), ["page"]);
            let expected: u64 = start.to_string().trim_matches('"').parse().unwrap();
            assert_eq!(stream["pagination"]["start_page"], expected);
        }
    }

    #[test]
    fn a_parameter_the_pagination_cannot_express_is_said() {
        for (params, named) in [
            (json!({"offset": "100"}), "offset: 100"),
            (json!({"limit": "0"}), "limit: 0"),
            (json!({"limit": "all"}), "limit: all"),
        ] {
            let mut stream = json!({
                "params": params,
                "pagination": {"type": "offset", "offset_param": "offset", "limit_param": "limit"}
            });
            let why = absorb_params(&mut stream).unwrap_err();
            assert!(why.contains(named), "{why}");
        }
        let mut stream = json!({
            "params": {"offset": "0"},
            "pagination": {"type": "offset", "offset_param": "offset"}
        });
        assert_eq!(absorb_params(&mut stream).unwrap(), ["offset"]);
    }

    #[test]
    fn a_probe_replaces_a_parameter_the_request_carries() {
        assert_eq!(
            append_query_params(
                "https://api.example.test/x?limit=100&q=a",
                &[("limit", "25".to_owned())]
            ),
            "https://api.example.test/x?q=a&limit=25"
        );
        assert_eq!(
            append_query_params("https://api.example.test/x", &[("page", "2".to_owned())]),
            "https://api.example.test/x?page=2"
        );
    }
}

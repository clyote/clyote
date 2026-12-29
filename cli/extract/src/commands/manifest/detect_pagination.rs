//! `clyote detect pagination`: GET-only bounded pagination detector.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clyote_core::execution::{
    ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits,
};
use clyote_core::more_pages::{Signs, next_address, signs};
use clyote_core::read_document_value;
use clyote_runtime::view;
use serde_json::{Value, json};

mod same_page;
use same_page::Answer;

/// The first page, the second one asked for, and the first one asked for by its number.
pub(crate) const MAX_REQUESTS_CAP: usize = 3;

#[derive(clap::Args)]
pub(crate) struct DetectPaginationArgs {
    #[command(flatten)]
    pub(crate) subject: super::subject::SubjectArgs,
    /// Target stream to probe and annotate: its name, or `NAMESPACE/NAME` when streams of several
    /// namespaces share the name. Default: every stream.
    #[arg(long, value_name = "NAME")]
    pub(crate) stream: Option<String>,
    /// Maximum GET requests allowed (default 3, max 3).
    #[arg(long, default_value_t = 3)]
    pub(crate) max_requests: usize,
    /// Replace the pagination a stream already declares.
    #[arg(long)]
    pub(crate) force: bool,
    /// Say what would be written, and write nothing. The manifest goes to standard output.
    #[arg(long)]
    pub(crate) plan: bool,
    /// With `--plan`, print the manifest even when there is nothing to add to it.
    #[arg(long, requires = "plan")]
    pub(crate) print_unchanged: bool,
    /// Write the completed manifest to this file, not over the manifest read.
    #[arg(long, value_name = "FILE", conflicts_with = "plan")]
    pub(crate) out: Option<PathBuf>,
    /// Leave out the lines on standard error, for a command that says its own.
    #[arg(skip)]
    pub(crate) quiet: bool,
}

/// Probe and write. `Ok` names the file written; `None` with `--plan`.
pub(crate) fn run(args: DetectPaginationArgs) -> Result<Option<PathBuf>, String> {
    run_keeping(args, None)
}

/// [`run`], keeping in `said` what `--json` answers with.
pub(crate) fn run_keeping(
    args: DetectPaginationArgs,
    mut said: Option<&mut super::Said>,
) -> Result<Option<PathBuf>, String> {
    if args.max_requests == 0 || args.max_requests > MAX_REQUESTS_CAP {
        return Err(format!(
            "CLY-MANIFEST-DETECT-LIMIT: --max-requests must be between 1 and {MAX_REQUESTS_CAP}."
        ));
    }

    super::subject::refuse_published(&args.subject, "paging")?;
    let super::subject::Subject {
        manifest: source,
        pipeline: selected,
        pipeline_file,
    } = super::subject::open(&args.subject, args.quiet)?;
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
        } else if !args.quiet {
            if view::for_steps() {
                let detail = format!("(stream {target}; no request was sent)");
                eprintln!(
                    "{}",
                    view::skipped_line("Pagination", "already declared", &detail)
                );
            } else {
                eprintln!(
                    "stream '{target}' already declares pagination: left as it is, and no request was sent for it"
                );
            }
        }
    }
    if wanted.is_empty() && !targets.is_empty() && !args.quiet {
        eprintln!("Nothing to do: every stream already declares its pagination.");
    }
    if !wanted.is_empty() && !args.plan && args.out.is_none() {
        super::refuse_published(&source)?;
    }
    // Every secret with no value is named at once, before the first request.
    if !wanted.is_empty()
        && let Some(failure) = crate::commands::needed::to_probe(&selected)
    {
        return Err(failure.to_string().trim_end().to_owned());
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
            // Whether to say nothing, and whether a line has to say its stream.
            (args.quiet, wanted.len() > 1),
        ) {
            Ok(Some(gap)) => gap_header.push_str(&gap),
            Ok(None) => {}
            // With one stream the failure is the command's; with several, the others are tried.
            Err(message) if wanted.len() > 1 => {
                match said.as_deref_mut() {
                    Some(said) => said.errors.push(message.clone()),
                    None => eprintln!("{}", view::refusal(&message)),
                }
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
            notes: &[],
            print_unchanged: args.print_unchanged,
        },
        &selected,
        said,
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
    (quiet, several): (bool, bool),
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

    let read = crate::commands::read::execute_source_only_read(
        &loaded,
        BTreeMap::new(),
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    );
    if let Err(error) = read {
        // A stream that declares a pagination asks for a second page, which the one page of the
        // probe refuses. Detection looks at the first response, which was read.
        let code = error.code();
        // A request with no answer is retried until the probe's requests are spent: say which
        // host did not answer, not that they are.
        if let Some(ExecutionError::Http) = http.unanswered()
            && let Some(note) = clyote_core::execution::last_unanswered()
        {
            return Err(format!(
                "{}: stream '{target}' could not be probed. {note} {}",
                "CLY-SOURCE-HTTP",
                clyote_core::execution::UNANSWERED_ACTION
            ));
        }
        if code != "CLY-RUN-BUDGET" || http.first_exchange.is_none() {
            return Err(probe_failed(target, &code, error.to_string()));
        }
    }

    let captured = http.first_exchange.take().ok_or_else(|| {
        "CLY-MANIFEST-DETECT-NO-RESPONSE: stream probe did not issue a GET request.".to_owned()
    })?;

    let body_json: Value = serde_json::from_slice(&captured.response_body).map_err(|_| {
        "CLY-MANIFEST-DETECT-NON-JSON: first page response is not valid JSON.".to_owned()
    })?;

    let declared = super::resolve_local_ref(manifest, super::stream_at(manifest, position));
    let (records, items) = super::records::records_of(declared, &body_json);
    // A key that does not parse is left to `validate`: the records are then told apart without it.
    let key = declared
        .get("primary_key")
        .and_then(|key| clyote_core::mapping::parse_primary_key(key).ok())
        .unwrap_or_default();
    if let Some(said) =
        super::records::complete_records_path(manifest, position, target, &body_json)
        && !quiet
    {
        eprintln!("{said}");
    }
    let candidates = detect_paginator(
        &captured.response_headers,
        &body_json,
        &records,
        items,
        &captured.request_url,
    );
    let (detected, unproved) = confirm(
        candidates,
        &mut http,
        &captured,
        &records,
        &key,
        max_requests,
        &limits,
    );
    let unproved = if detected.is_none() {
        unproved
    } else {
        Vec::new()
    };
    for why in unproved.iter().filter(|_| !quiet) {
        eprintln!("stream '{target}': {why}.");
    }
    let unproved: String = unproved
        .iter()
        .map(|why| format!("# GAP: stream '{target}': {why}.\n"))
        .collect();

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
            let mut moved = take_replaced(&mut completed, &found.replaces);
            match absorb_params(&mut completed) {
                Ok(absorbed) => moved.extend(absorbed),
                Err(why) => {
                    if !quiet && view::for_steps() {
                        let detail = format!("(stream {target}: {why})");
                        eprintln!("{}", view::skipped_line("Pagination", "not added", &detail));
                    } else if !quiet {
                        eprintln!(
                            "pagination '{}' was detected for stream '{target}', and {why}: the stream was left as it is",
                            found.label
                        );
                    }
                    return Ok(Some(format!(
                        "# GAP: pagination for stream '{target}' was not added: {why}\n"
                    )));
                }
            }
            let kind = completed["pagination"]["type"]
                .as_str()
                .unwrap_or("found")
                .to_owned();
            *stream_obj = completed;
            if !quiet && view::for_steps() {
                let requests = view::counted(http.requests_sent as u64, "request");
                let detail = if several {
                    format!("({target}, {requests})")
                } else {
                    format!("({requests})")
                };
                eprintln!("{}", view::step_line("Pagination", &kind, &detail));
            } else if !quiet {
                eprintln!(
                    "detected pagination '{}' for stream '{target}' using {} GET request(s)",
                    found.label, http.requests_sent
                );
            }
            for name in moved.iter().filter(|_| !quiet) {
                view::step(
                    "Parameter",
                    name,
                    "is now sent by the pagination",
                    &format!(
                        "parameter '{name}' of stream '{target}' is now sent by its pagination"
                    ),
                );
            }
            Ok(None)
        }
        None => {
            if !quiet && view::for_steps() {
                let requests = view::counted(http.requests_sent as u64, "request");
                let detail = format!(
                    "(stream {target}, {requests}; tried a next link, a next URL or cursor in the body, offset and page numbers)"
                );
                eprintln!(
                    "{}",
                    view::skipped_line("Pagination", "not detected", &detail)
                );
                if let Some(seen) = seen(&signs(&body_json, &records), items) {
                    eprintln!("{}", by_hand(target, &seen));
                }
            } else if !quiet {
                eprintln!(
                    "pagination for stream '{target}' was not detected after {} GET request(s); tried: Link rel=\"next\" header, body next URL, body cursor token, offset/limit, page/total_pages",
                    http.requests_sent
                );
                if let Some(seen) = seen(&signs(&body_json, &records), items) {
                    eprintln!("{}", by_hand(target, &seen));
                }
            }
            Ok(Some(format!(
                "# GAP: pagination for stream '{target}' was not detected (tried: Link rel=\"next\" header, body next URL, body cursor token, offset/limit, page/total_pages)\n{unproved}"
            )))
        }
    }
}

/// Why `target` could not be probed. An error that says only its code gets what the code means.
fn probe_failed(target: &str, code: &str, said: String) -> String {
    match clyote_core::diagnostic_registry::lookup(code) {
        Some(entry) if said == code => {
            format!(
                "{code}: stream '{target}' could not be probed. {}",
                entry.summary
            )
        }
        _ => said,
    }
}

/// The first candidate the API proves: asked for its second page, it answers other records. A
/// parameter it was not asked for, or that answered the same records, is never proposed. With the
/// candidate, or without one, what was asked and proved nothing.
fn confirm<H: HttpPort>(
    candidates: Vec<DetectedPaging>,
    http: &mut GetProbeHttpPort<H>,
    first: &CapturedExchange,
    records: &[String],
    key: &[Vec<String>],
    max_requests: usize,
    limits: &Limits,
) -> (Option<DetectedPaging>, Vec<String>) {
    let mut unproved = Vec::new();
    let mut ask = |query: &[(String, String)], wanted: Answer| {
        let names: Vec<String> = query.iter().map(|(name, _)| format!("`{name}`")).collect();
        let names = names.join(" and ");
        if http.requests_sent >= max_requests {
            unproved.push(format!(
                "{names} could not be tried: no request was left (--max-requests)"
            ));
            return false;
        }
        let answer = answer_to(http, first, records, key, query, limits);
        if answer != wanted {
            unproved.push(format!("asked with {names}, {}", answer.said()));
        }
        answer == wanted
    };
    for candidate in candidates {
        let Some(query) = &candidate.proof else {
            return (Some(candidate), unproved);
        };
        // A page numbered by guess must also be the one already read, or a first page numbered 0
        // would be skipped.
        if ask(query, Answer::Other)
            && candidate
                .first_page
                .as_deref()
                .is_none_or(|query| ask(query, Answer::Same))
        {
            return (Some(candidate), unproved);
        }
    }
    (None, unproved)
}

/// What the response says of the rows it did not hold, in words; `None` when nothing does.
fn seen(signs: &Signs, items: usize) -> Option<String> {
    let evidence = signs.evidence(items)?;
    Some(match &signs.total {
        Some(total) if total.value > items as u64 => format!(
            "the API reports {} rows (`{}`); {items} were read",
            total.value,
            total.named()
        ),
        _ => format!("the response shows more pages ({evidence}); {items} rows were read"),
    })
}

/// What to write when the signs were seen and no pagination was proved.
fn by_hand(stream: &str, seen: &str) -> String {
    // No `page_size`: it is not known, and one the API does not keep ends the read early. The
    // first page is 1, and counting starts at 0 unless it says so.
    format!(
        "Warning: {seen}. A run would read only those. Add the pagination of stream '{stream}' to \
         its manifest by hand, with the parameter the API documents, for example:\n  pagination:\n    \
         type: page_number\n    page_param: page\n    start_page: 1\n\
         or type offset or cursor (see the manifest reference, pagination)."
    )
}

/// Removes from `params` the first-page values that the next-page address replaces.
fn take_replaced(stream: &mut Value, replaces: &[String]) -> Vec<String> {
    let Some(params) = stream.get_mut("params").and_then(Value::as_object_mut) else {
        return Vec::new();
    };
    let mut taken = Vec::new();
    for name in replaces {
        let first = params.get(name).is_some_and(|value| {
            matches!(value.as_str(), Some("0" | "1")) || matches!(value.as_u64(), Some(0 | 1))
        });
        if first {
            params.remove(name);
            taken.push(name.clone());
        }
    }
    if params.is_empty()
        && let Some(fields) = stream.as_object_mut()
    {
        fields.remove("params");
    }
    taken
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
    response_status: u16,
    response_headers: BTreeMap<String, String>,
    response_body: Vec<u8>,
}

pub(crate) struct GetProbeHttpPort<H> {
    inner: H,
    max_requests: usize,
    requests_sent: usize,
    first_exchange: Option<CapturedExchange>,
    failed: Option<ExecutionError>,
}

impl<H> GetProbeHttpPort<H> {
    pub(crate) fn new(inner: H, max_requests: usize) -> Self {
        Self {
            inner,
            max_requests,
            requests_sent: 0,
            first_exchange: None,
            failed: None,
        }
    }

    /// Why the transport failed, when no request was answered.
    pub(crate) fn unanswered(&self) -> Option<&ExecutionError> {
        self.failed
            .as_ref()
            .filter(|_| self.first_exchange.is_none())
    }

    /// The body of the first response.
    pub(crate) fn first_body(&self) -> Option<&[u8]> {
        self.first_exchange
            .as_ref()
            .map(|exchange| exchange.response_body.as_slice())
    }

    /// Whether the first response is a web page: see [`super::records::is_web_page`].
    pub(crate) fn web_page(&self) -> bool {
        self.first_exchange.as_ref().is_some_and(|exchange| {
            super::records::is_web_page(
                exchange.response_status,
                exchange
                    .response_headers
                    .get("content-type")
                    .map(String::as_str),
                &exchange.response_body,
            )
        })
    }
}

impl<H: HttpPort> HttpPort for GetProbeHttpPort<H> {
    fn supports_transport_options(
        &self,
        options: &clyote_core::execution::HttpTransportOptions,
    ) -> bool {
        self.inner.supports_transport_options(options)
    }

    // An OAuth grant and a session login are POSTs that read no data: without them a source that
    // takes one could never be probed. They are not a probe, so they count against no budget.
    fn send_for_token(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.inner
            .send_for_token(request, max_bytes, timeout)
            .inspect_err(|error| self.failed = Some(error.clone()))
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
        let response = self
            .inner
            .send(request, max_bytes, timeout)
            .inspect_err(|error| self.failed = Some(error.clone()))?;
        if self.first_exchange.is_none() {
            self.first_exchange = Some(CapturedExchange {
                request_url: request.url.clone(),
                request_headers: request.headers.clone(),
                request_transport: request.transport,
                response_status: response.status,
                response_headers: response.headers.clone(),
                response_body: response.body.clone(),
            });
        }
        Ok(response)
    }
}

/// Ask again with `query_pairs`, and compare the records.
fn answer_to<H: HttpPort>(
    http: &mut GetProbeHttpPort<H>,
    base: &CapturedExchange,
    records: &[String],
    key: &[Vec<String>],
    query_pairs: &[(String, String)],
    limits: &Limits,
) -> Answer {
    let url = append_query_params(&base.request_url, query_pairs);
    let followup = HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: base.request_headers.clone(),
        body: None,
        json_rpc_id: None,
        transport: base.request_transport,
    };
    let Ok(response) = http.send(&followup, limits.response_bytes, limits.elapsed) else {
        return Answer::Refused;
    };
    if !(200..300).contains(&response.status) {
        return Answer::Refused;
    }
    let read = |body: &[u8]| serde_json::from_slice::<Value>(body).ok();
    match (read(&base.response_body), read(&response.body)) {
        (Some(first), Some(second)) => same_page::compare(&first, &second, records, key),
        _ => Answer::Refused,
    }
}

fn append_query_params(base_url: &str, pairs: &[(String, String)]) -> String {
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
            !pair.is_empty() && !pairs.iter().any(|(own, _)| own == name)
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
    /// The query that asks for the second page, when it takes a request to prove the paginator.
    proof: Option<Vec<(String, String)>>,
    /// For a page numbered by guess, the query that must answer the page already read.
    first_page: Option<Vec<(String, String)>>,
    /// The parameters the next-page address carries its own value of.
    replaces: Vec<String>,
}

impl DetectedPaging {
    fn new(label: &'static str, paginator: Value) -> Self {
        Self {
            label,
            paginator,
            proof: None,
            first_page: None,
            replaces: Vec::new(),
        }
    }

    fn proved_by(mut self, query: Vec<(&str, String)>) -> Self {
        self.proof = Some(
            query
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect(),
        );
        self
    }
}

/// The ways the response says it pages, the surest first. `records` is where its records are and
/// `items` how many it holds.
///
/// A `page_size` ends the read at the first page shorter than it, so it is written only when the
/// request sends it or the response repeats it: the rows of the first page are not one. Without it
/// the read ends at the first empty page.
fn detect_paginator(
    headers: &BTreeMap<String, String>,
    body: &Value,
    records: &[String],
    items: usize,
    request_url: &str,
) -> Vec<DetectedPaging> {
    if has_link_next(headers) {
        return vec![DetectedPaging::new(
            "Link rel=next",
            json!({ "type": "link_header" }),
        )];
    }
    let signs = signs(body, records);
    let more = signs.evidence(items).is_some();
    // What ends a counted pagination when the response says so itself.
    let stop = signs
        .next_url
        .as_ref()
        .map(|next| format!("{{{{ not {} }}}}", response_expression(&next.path)))
        .or_else(|| {
            signs.more.as_ref().map(|flag| {
                let read = response_expression(&flag.path);
                if flag.value {
                    format!("{{{{ not {read} }}}}")
                } else {
                    format!("{{{{ {read} }}}}")
                }
            })
        });
    let counted = |label: &'static str, mut paginator: Value| {
        if let Some(stop) = &stop {
            paginator["stop_condition"] = json!(stop);
        }
        DetectedPaging::new(label, paginator)
    };
    let mut found = Vec::new();

    if let Some(next) = &signs.next_url
        && let Some(address) = next_address(request_url, &next.value)
    {
        // A place in a list has no name a manifest can count on.
        let named = !next.path.iter().any(|key| key.parse::<usize>().is_ok());
        if named && address.follows {
            let mut paging = DetectedPaging::new(
                "body next URL",
                json!({ "type": "next_url", "next_url_path": next.path }),
            );
            paging.replaces = address.changed.into_iter().map(|(name, _)| name).collect();
            return vec![paging];
        }
        for (name, value) in &address.changed {
            if value == "2" {
                found.push(
                    counted(
                        "page increment",
                        json!({ "type": "page_number", "page_param": name, "start_page": 1,
                                "inject_into": "request_parameter" }),
                    )
                    .proved_by(vec![(name.as_str(), value.clone())]),
                );
            } else if value.parse() == Ok(items) {
                found.push(
                    counted(
                        "offset/limit",
                        json!({ "type": "offset", "offset_param": name,
                                "inject_into": "request_parameter" }),
                    )
                    .proved_by(vec![(name.as_str(), value.clone())]),
                );
            }
        }
    }

    if let Some(offset) = signs.echo(&["offset", "skip", "start", "startat", "startindex"]) {
        let limit = signs
            .echo(&["limit", "maxresults", "perpage", "pagesize", "take", "top"])
            .filter(|limit| limit.value > 0)
            .or_else(|| {
                signs
                    .echo(&["count", "size"])
                    .filter(|limit| items > 0 && limit.value == items as u64)
            });
        if limit.is_some() || signs.total.is_some() || more {
            let offset_param = offset.key();
            let size = limit.map_or(items as u64, |limit| limit.value);
            // A first page shorter than the size asked, with more to read, is a size the API does
            // not keep: counting by it would end the read early.
            let short = more && (items as u64) < size;
            let mut paginator = json!({ "type": "offset", "offset_param": offset_param,
                                        "inject_into": "request_parameter" });
            let step = if short { items as u64 } else { size.max(1) };
            let mut proof = vec![(offset_param, step.to_string())];
            if !short && let Some(limit) = limit.filter(|_| size > 0) {
                paginator["page_size"] = json!(size);
                paginator["limit_param"] = json!(limit.key());
                proof.push((limit.key(), size.to_string()));
            }
            found.push(counted("offset/limit", paginator).proved_by(proof));
        }
    }

    if let Some(token) = &signs.token {
        push_token(&mut found, token.key(), &token.path, &token.value, items);
    } else if let Some(lead) = &signs.lead {
        push_token(
            &mut found,
            lead.key(),
            &lead.path,
            &json!(lead.value),
            items,
        );
    }

    let page = signs.echo(&["page", "currentpage", "pagenumber", "pageindex", "number"]);
    let counted_pages = signs
        .total
        .as_ref()
        .is_some_and(|total| total.value > items as u64)
        || signs.pages.as_ref().is_some_and(|pages| pages.value > 1);
    if (page.is_some() || counted_pages) && items > 0 {
        let param = match page.map(|page| page.key()) {
            Some(key) if !matches!(key, "current_page" | "currentPage" | "number") => key,
            _ => "page",
        };
        let start = page.map_or(1, |page| if page.value <= 1 { page.value } else { 1 });
        let size = signs
            .echo(&["perpage", "pagesize", "limit", "size"])
            .filter(|size| size.value > 0)
            .map(|size| size.value);
        let mut paginator = json!({ "type": "page_number", "page_param": param,
                                    "start_page": start, "inject_into": "request_parameter" });
        // A first page shorter than the size it repeats, with more to read, is a size the API does
        // not keep.
        if let Some(size) = size.filter(|size| !(more && (items as u64) < *size)) {
            paginator["page_size"] = json!(size);
        }
        let mut paging =
            counted("page increment", paginator).proved_by(vec![(param, (start + 1).to_string())]);
        if page.is_none() {
            paging.first_page = Some(vec![(param.to_owned(), start.to_string())]);
        }
        found.push(paging);
    }
    found
}

/// The candidate a token or a next page number gives.
fn push_token(
    found: &mut Vec<DetectedPaging>,
    key: &str,
    path: &[String],
    value: &Value,
    items: usize,
) {
    if let Some(number) = value.as_u64() {
        let paginator = if number == 2 {
            json!({ "type": "page_number", "page_param": "page", "start_page": 1,
                    "inject_into": "request_parameter" })
        } else if number == items as u64 {
            json!({ "type": "offset", "offset_param": "offset",
                    "inject_into": "request_parameter" })
        } else {
            return;
        };
        let (label, param) = if number == 2 {
            ("page increment", "page")
        } else {
            ("offset/limit", "offset")
        };
        found.push(
            DetectedPaging::new(label, paginator).proved_by(vec![(param, number.to_string())]),
        );
        return;
    }
    let Some(token) = value.as_str() else {
        return;
    };
    let underscored = key.contains('_');
    let lower = key.replace(['_', '-'], "").to_ascii_lowercase();
    let param = match lower.as_str() {
        "nextpagetoken" if underscored => "page_token",
        "nextpagetoken" => "pageToken",
        "continuationtoken" | "nextcontinuationtoken" if underscored => "continuation_token",
        "continuationtoken" | "nextcontinuationtoken" => "continuationToken",
        "endcursor" | "after" => "after",
        "nextmarker" => "marker",
        "nextpage" => "page",
        _ => "cursor",
    };
    found.push(
        DetectedPaging::new(
            "cursor token",
            json!({ "type": "cursor", "cursor_path": path, "param": param,
                    "inject_into": "request_parameter" }),
        )
        .proved_by(vec![(param, token.to_owned())]),
    );
}

/// The template that reads `path` of the response.
fn response_expression(path: &[String]) -> String {
    path.iter().fold("response".to_owned(), |expression, key| {
        format!("{expression}[{}]", Value::String(key.clone()))
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    fn candidates(body: Value, field: &str, items: usize) -> Vec<DetectedPaging> {
        let records: Vec<String> = field.split('.').map(str::to_owned).collect();
        detect_paginator(
            &BTreeMap::new(),
            &body,
            &records,
            items,
            "https://api.example.test/v1/things",
        )
    }

    fn query(paging: &DetectedPaging) -> Vec<(&str, &str)> {
        paging
            .proof
            .iter()
            .flatten()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect()
    }

    #[test]
    fn detect_paginator_emits_the_native_offset_paginator() {
        let body = json!({"offset": 0, "limit": 25, "data": [{"id": 1}]});
        let native = &candidates(body, "data", 1)[0];
        assert_eq!(native.paginator["type"], "offset");
        assert_eq!(native.paginator["page_size"], 25);
        assert_eq!(native.paginator["offset_param"], "offset");
        assert_eq!(native.paginator["limit_param"], "limit");
        assert!(native.paginator.get("paging_mode").is_none());
    }

    #[test]
    fn a_next_address_under_an_envelope_object_is_followed() {
        let body = json!({
            "info": {"count": 826, "pages": 42, "next": "https://api.example.test/v1/things?page=2"},
            "results": [],
        });
        let found = candidates(body, "results", 20);
        assert_eq!(
            found[0].paginator,
            json!({"type": "next_url", "next_url_path": ["info", "next"]})
        );
        assert!(found[0].proof.is_none());
        let body = json!({"_links": {"next": {"href": "/v1/things?page=2"}}, "items": []});
        assert_eq!(
            candidates(body, "items", 20)[0].paginator["next_url_path"],
            json!(["_links", "next", "href"])
        );
    }

    #[test]
    fn a_relative_next_address_gives_the_parameter_it_changes() {
        // `?page=2` means the request's path, which a next URL would lose.
        let body = json!({"info": {"next": "?page=2"}, "results": []});
        let found = candidates(body, "results", 20);
        assert_eq!(
            found[0].paginator,
            json!({"type": "page_number", "page_param": "page", "start_page": 1,
                   "inject_into": "request_parameter",
                   "stop_condition": "{{ not response[\"info\"][\"next\"] }}"})
        );
        assert_eq!(query(&found[0]), [("page", "2")]);
    }

    #[test]
    fn repeated_parameters_name_the_ones_to_try() {
        let body = json!({"products": [], "total": 194, "skip": 0, "limit": 30});
        let found = candidates(body, "products", 30);
        assert_eq!(
            found[0].paginator,
            json!({"type": "offset", "offset_param": "skip", "limit_param": "limit",
                   "page_size": 30, "inject_into": "request_parameter"})
        );
        assert_eq!(query(&found[0]), [("skip", "30"), ("limit", "30")]);
        let body = json!({"data": [], "meta": {"start": 0, "count": 10, "total": 99}});
        let found = candidates(body, "data", 10);
        assert_eq!(found[0].paginator["offset_param"], "start");
        assert_eq!(found[0].paginator["limit_param"], "count");
        let body = json!({"data": [], "page": 1, "per_page": 50, "total": 120});
        let found = candidates(body, "data", 50);
        assert_eq!(found[0].paginator["page_param"], "page");
        assert_eq!(found[0].paginator["page_size"], 50);
        assert!(found[0].first_page.is_none());
    }

    #[test]
    fn the_rows_of_the_first_page_are_never_a_page_size() {
        // A total alone, a token that is the number of the next page or of the next offset, and a
        // repeated offset with no limit: nothing sends or repeats a size.
        for body in [
            json!({"data": [], "total": 300}),
            json!({"data": [], "next_page": 2}),
            json!({"data": [], "next_page": 100}),
            json!({"data": [], "offset": 0, "total": 300}),
        ] {
            let found = candidates(body.clone(), "data", 100);
            assert!(!found.is_empty(), "{body}");
            for paging in found {
                assert!(
                    paging.paginator.get("page_size").is_none(),
                    "{body}: {}",
                    paging.paginator
                );
            }
        }
    }

    #[test]
    fn a_token_gives_the_parameter_it_is_usually_sent_as() {
        for (body, path, param) in [
            (
                json!({"response_metadata": {"next_cursor": "abc"}}),
                json!(["response_metadata", "next_cursor"]),
                "cursor",
            ),
            (
                json!({"paging": {"next": {"after": "25"}}}),
                json!(["paging", "next", "after"]),
                "after",
            ),
            (
                json!({"meta": {"page_info": {"nextPageToken": "t"}}}),
                json!(["meta", "page_info", "nextPageToken"]),
                "pageToken",
            ),
        ] {
            let found = candidates(body, "data", 25);
            assert_eq!(found[0].paginator["type"], "cursor", "{path}");
            assert_eq!(found[0].paginator["cursor_path"], path);
            assert_eq!(found[0].paginator["param"], param);
        }
    }

    #[test]
    fn a_total_alone_is_a_guess_that_must_be_proved() {
        let found = candidates(json!({"data": [], "total": 300}), "data", 100);
        assert_eq!(found[0].paginator["type"], "page_number");
        assert_eq!(query(&found[0]), [("page", "2")]);
        // Page 1 must be what was read, or the API numbers from 0.
        assert_eq!(
            found[0].first_page,
            Some(vec![("page".to_owned(), "1".to_owned())])
        );
        assert!(candidates(json!({"data": [], "total": 100}), "data", 100).is_empty());
        assert!(candidates(json!({"data": []}), "data", 100).is_empty());
    }

    #[test]
    fn a_page_object_that_numbers_from_zero_keeps_its_first_page() {
        let body = json!({
            "content": [],
            "page": {"size": 20, "number": 0, "totalElements": 100, "totalPages": 5},
        });
        let found = candidates(body, "content", 20);
        assert_eq!(found[0].paginator["type"], "page_number");
        assert_eq!(found[0].paginator["page_param"], "page");
        assert_eq!(found[0].paginator["start_page"], 0);
        assert_eq!(query(&found[0]), [("page", "1")]);
    }

    #[test]
    fn a_size_the_api_does_not_keep_is_not_counted_by() {
        let body = json!({"data": [], "offset": 0, "limit": 100, "total": 500});
        let found = candidates(body, "data", 30);
        assert_eq!(found[0].paginator["type"], "offset");
        assert!(found[0].paginator.get("page_size").is_none());
        assert!(found[0].paginator.get("limit_param").is_none());
        assert_eq!(query(&found[0]), [("offset", "30")]);
    }

    #[test]
    fn what_was_seen_is_said_with_what_to_write() {
        let body = json!({"info": {"count": 826}, "results": []});
        let seen = seen(&signs(&body, &["results".to_owned()]), 20).unwrap();
        assert_eq!(
            seen,
            "the API reports 826 rows (`info.count`); 20 were read"
        );
        let message = by_hand("character", &seen);
        assert!(message.contains("stream 'character'"), "{message}");
        assert!(message.contains("start_page: 1"), "{message}");
        assert!(!message.contains("page_size"), "{message}");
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
                &[("limit".to_owned(), "25".to_owned())]
            ),
            "https://api.example.test/x?q=a&limit=25"
        );
        assert_eq!(
            append_query_params(
                "https://api.example.test/x",
                &[("page".to_owned(), "2".to_owned())]
            ),
            "https://api.example.test/x?page=2"
        );
    }

    const FIRST: &str = "https://api.example.test/v1/things?q=vesta";

    /// A stand-in for an API: `answer` gives the body of the response to a URL.
    struct Api<F>(F);

    impl<F: FnMut(&str) -> Value> HttpPort for Api<F> {
        fn send(
            &mut self,
            request: &HttpRequest,
            _max_bytes: usize,
            _timeout: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: (self.0)(&request.url).to_string().into_bytes(),
            })
        }
    }

    #[test]
    fn the_probe_refuses_a_post_but_not_the_request_of_a_token() {
        let post = HttpRequest {
            url: "https://auth.example.test/token".to_owned(),
            method: HttpMethod::Post,
            headers: BTreeMap::new(),
            body: None,
            json_rpc_id: None,
            transport: Default::default(),
        };
        let mut http = GetProbeHttpPort::new(Api(|_: &str| json!({})), 1);
        let wait = Duration::from_secs(1);
        assert!(http.send(&post, 1024, wait).is_err());
        assert!(http.send_for_token(&post, 1024, wait).is_ok());
        assert!(
            http.first_exchange.is_none(),
            "a token is not the probed page"
        );
        assert_eq!(http.requests_sent, 0);
    }

    /// The number a query parameter of `url` carries.
    fn asked(url: &str, name: &str) -> Option<u64> {
        url.split(['?', '&'])
            .filter_map(|pair| pair.split_once('='))
            .find(|(own, _)| *own == name)
            .and_then(|(_, value)| value.parse().ok())
    }

    /// The pagination detection writes for an API that answers each URL with `answer`.
    fn detected(mut answer: impl FnMut(&str) -> Value, key: &[&str]) -> Option<Value> {
        let key: Vec<Vec<String>> = key.iter().map(|name| vec![(*name).to_owned()]).collect();
        let first = answer(FIRST);
        let records = vec!["data".to_owned()];
        let items = first["data"].as_array().map_or(0, Vec::len);
        let captured = CapturedExchange {
            request_url: FIRST.to_owned(),
            request_headers: BTreeMap::new(),
            request_transport: Default::default(),
            response_status: 200,
            response_headers: BTreeMap::new(),
            response_body: first.to_string().into_bytes(),
        };
        let candidates = detect_paginator(&BTreeMap::new(), &first, &records, items, FIRST);
        let mut http = GetProbeHttpPort::new(Api(answer), MAX_REQUESTS_CAP);
        http.requests_sent = 1;
        let limits = Limits::default();
        confirm(
            candidates,
            &mut http,
            &captured,
            &records,
            &key,
            MAX_REQUESTS_CAP,
            &limits,
        )
        .0
        .map(|found| found.paginator)
    }

    /// A search that pages by `page`, repeats `offset` and `limit`, ignores an `offset` it is sent,
    /// and scores the same record a little differently each time.
    fn search(honours_page: bool) -> impl FnMut(&str) -> Value {
        let mut request = 0_u32;
        move |url: &str| {
            request += 1;
            let page = asked(url, "page").filter(|_| honours_page).unwrap_or(1);
            let data: Vec<Value> = (0..3)
                .map(|row| {
                    let id = (page - 1) * 3 + row;
                    json!({"_score": f64::from(request) + 0.5, "id": id, "title": format!("work {id}")})
                })
                .collect();
            json!({
                "pagination": {"total": 130, "limit": 3, "offset": (page - 1) * 3,
                               "total_pages": 44, "current_page": page},
                "data": data,
            })
        }
    }

    #[test]
    fn a_parameter_the_api_ignores_is_not_proposed_when_scores_move() {
        let found = detected(search(true), &["id"]).unwrap();
        assert_eq!(found["type"], "page_number", "{found}");
        assert_eq!(found["page_param"], "page");
        assert_eq!(found["page_size"], 3);
    }

    #[test]
    fn nothing_is_proposed_for_an_api_that_ignores_every_parameter() {
        assert_eq!(detected(search(false), &["id"]), None);
        assert_eq!(detected(search(false), &[]), None);
    }

    /// Records with no key: a title stays, and the time of the answer does not.
    #[test]
    fn without_a_key_the_fields_that_stay_tell_two_pages_apart() {
        let stamped = |honours_offset: bool| {
            let mut request = 0_u32;
            move |url: &str| {
                request += 1;
                let from = asked(url, "offset").filter(|_| honours_offset).unwrap_or(0);
                let data: Vec<Value> = (from..from + 3)
                    .map(|row| json!({"title": format!("work {row}"), "served": format!("answer {request}, row {row}")}))
                    .collect();
                json!({"offset": from, "limit": 3, "total": 90, "data": data})
            }
        };
        assert_eq!(detected(stamped(false), &[]), None);
        assert_eq!(detected(stamped(true), &[]).unwrap()["type"], "offset");
    }

    #[test]
    fn the_declared_key_names_a_record() {
        // Every field but the key changes from one answer to the next.
        let mut request = 0_u32;
        let answer = move |_: &str| {
            request += 1;
            let data: Vec<Value> = (0..3)
                .map(|row| json!({"sku": format!("A{row}"), "note": format!("{request}-{row}")}))
                .collect();
            json!({"offset": 0, "limit": 3, "total": 90, "data": data})
        };
        assert_eq!(detected(answer, &["sku"]), None);
    }
}

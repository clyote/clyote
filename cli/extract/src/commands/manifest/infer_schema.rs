//! `clyote detect schema`: infer Draft-07 JSON Schema from a bounded sample read.
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use chrono::{DateTime, NaiveDate};
use clyote_core::execution::Limits;
use clyote_core::read_document_value;
use clyote_runtime::view;
use serde_json::{Map, Value, json};

const MAX_PAGES_CAP: usize = 10;
const MAX_RECORDS_CAP: usize = 5_000;
const MAX_SCHEMA_DEPTH: usize = 32;

#[derive(clap::Args)]
pub(crate) struct InferSchemaArgs {
    #[command(flatten)]
    pub(crate) subject: super::subject::SubjectArgs,
    /// Infer schema only for this stream: its name, or NAMESPACE/NAME. Default: every stream.
    #[arg(long, value_name = "NAME")]
    pub(crate) stream: Option<String>,
    /// Maximum pages to read per stream (default 3, max 10).
    #[arg(long = "pages", value_name = "N", default_value_t = 3)]
    pub(crate) max_pages: usize,
    /// Maximum total records to sample (default 500, max 5000).
    #[arg(long, default_value_t = 500)]
    pub(crate) max_records: usize,
    /// Replace the schema a stream already declares.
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

/// Sample and write. `Ok` names the file written; `None` with `--plan`.
pub(crate) fn run(args: InferSchemaArgs) -> Result<Option<PathBuf>, String> {
    run_keeping(args, None)
}

/// [`run`], keeping in `said` what `--json` answers with.
pub(crate) fn run_keeping(
    args: InferSchemaArgs,
    said: Option<&mut super::Said>,
) -> Result<Option<PathBuf>, String> {
    if args.max_pages == 0 || args.max_pages > MAX_PAGES_CAP {
        return Err(format!(
            "CLY-MANIFEST-INFER-LIMIT: --pages must be between 1 and {MAX_PAGES_CAP}."
        ));
    }
    if args.max_records == 0 || args.max_records > MAX_RECORDS_CAP {
        return Err(format!(
            "CLY-MANIFEST-INFER-LIMIT: --max-records must be between 1 and {MAX_RECORDS_CAP}."
        ));
    }

    super::subject::refuse_published(&args.subject, "schema")?;
    let super::subject::Subject {
        manifest: source,
        pipeline,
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
    // `--stream` names one stream, or NAMESPACE/NAME; a bare name that streams of several namespaces
    // share names all of them, each inferred from its own records.
    let targets = args
        .stream
        .as_deref()
        .map(|target| super::locate_streams(&manifest, target))
        .transpose()?;
    let asked = targets.unwrap_or_else(|| {
        super::every_declared_stream(&manifest)
            .into_iter()
            .filter(|(namespace, name, _)| selects(&pipeline, namespace.as_deref(), name))
            .collect()
    });
    // What a stream declares is kept: the command completes a manifest, and replaces only when told.
    let mut wanted = Vec::new();
    let mut kept = 0;
    for (namespace, name, position) in asked {
        if args.force || !declares_schema(&manifest, position) {
            wanted.push((namespace, name, position));
            continue;
        }
        let label = namespace.map_or(name.clone(), |namespace| format!("{namespace}/{name}"));
        if args.stream.is_some() {
            return Err(super::already_declared(&label, "a schema"));
        }
        if !args.quiet && view::for_steps() {
            let detail = format!("(stream {label}; no request was sent)");
            eprintln!(
                "{}",
                view::skipped_line("Schema", "already declared", &detail)
            );
        } else if !args.quiet {
            eprintln!(
                "stream '{label}' already declares a schema: left as it is, and no request was sent for it"
            );
        }
        kept += 1;
    }
    if !wanted.is_empty() && !args.plan && args.out.is_none() {
        super::refuse_published(&source)?;
    }
    if wanted.is_empty() && kept > 0 {
        if !args.quiet {
            eprintln!("Nothing to do: every stream already declares its schema.");
        }
        return super::write_completed(
            &source,
            args.out,
            args.plan,
            super::Completed {
                before: &before,
                after: &before,
                header: "",
                notes: &[],
                print_unchanged: args.print_unchanged,
            },
            &pipeline,
            said,
        );
    }

    // Every secret with no value is named at once, before the first request.
    if let Some(failure) = crate::commands::needed::to_probe(&pipeline) {
        return Err(failure.to_string().trim_end().to_owned());
    }
    let transport = clyote_core::read_pipeline_transport(pipeline_file.as_deref());
    let mut http = crate::commands::source_client(transport).map_err(|error| error.to_string())?;
    let mut secrets = crate::commands::composition::secrets().map_err(|error| error.to_string())?;
    let mut clock = clyote_core::execution::SystemClock::default();

    // A stream that does not say where its records are is read once to find them: without that the
    // schema would be the one of the whole response.
    for (namespace, name, position) in &wanted {
        let client = crate::commands::source_client(clyote_core::read_pipeline_transport(
            pipeline_file.as_deref(),
        ))
        .map_err(|error| error.to_string())?;
        let first = first_response(
            &source,
            &manifest,
            &pipeline,
            (namespace.as_deref(), name, *position),
            client,
        );
        match first {
            Some(First::WebPage) => {
                if let Some(stream) = manifest
                    .get_mut("streams")
                    .and_then(|streams| streams.get_mut(*position))
                {
                    super::records::set_text_decoder(stream);
                    if !args.quiet {
                        eprintln!(
                            "The response of stream {name} is an HTML page, not JSON: it is read with `decoder: text`, one record with the column `text`."
                        );
                    }
                }
            }
            Some(First::Json(body)) => {
                if let Some(said) =
                    super::records::complete_records_path(&mut manifest, *position, name, &body)
                    && !args.quiet
                {
                    eprintln!("{said}");
                }
            }
            None => {}
        }
    }
    // The sample is read as the completed manifest reads.
    let completed = if manifest == before {
        None
    } else {
        let yaml = crate::commands::pipeline::manifest_yaml(&manifest);
        Some(clyote_core::candidate::hold([(
            source.clone(),
            yaml.into_bytes(),
        )]))
    };

    // Each selected stream is sampled on its own: one read of all of them would spend the pages
    // of the sample on the first.
    let selections = selections(&pipeline, &wanted);
    let mut records_out = Vec::new();
    // The streams whose sample ended at a limit, by key.
    let mut stopped = BTreeSet::new();
    let mut warned = false;
    for (position, selection) in selections.iter().enumerate() {
        let left = args.max_records.saturating_sub(records_out.len());
        if left == 0 {
            break;
        }
        let limits = Limits {
            pages: args.max_pages,
            records: left.div_ceil(selections.len() - position),
            ..Limits::default()
        };
        let loaded = clyote_core::load_source_read_with_ports(
            &source,
            selection.clone(),
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .map_err(|failure| failure.to_string())?;
        if !warned {
            crate::commands::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());
            warned = true;
        }
        let (records, at_limit) = sample_records(
            &loaded.plan,
            &loaded.resolver_secret_pins,
            loaded.remaining_execution_limits(&limits),
            &mut http,
            &mut secrets,
            &mut clock,
        )?;
        if at_limit {
            stopped.extend(records.iter().map(|(key, _)| key.clone()));
        }
        records_out.extend(records);
    }

    drop(completed);

    // Records are grouped by the stream's full key, its namespace and its name: two streams of one
    // name in different namespaces have schemas of their own.
    let mut grouped: BTreeMap<(Option<String>, String), Vec<Value>> = BTreeMap::new();
    let stopped: BTreeSet<(Option<String>, String)> = stopped
        .iter()
        .map(|key| crate::commands::read::decode_stream_key(key))
        .collect();
    for (key, record) in records_out {
        let (namespace, name) = crate::commands::read::decode_stream_key(&key);
        if !wanted
            .iter()
            .any(|(own, declared, _)| *own == namespace && *declared == name)
        {
            continue;
        }
        grouped.entry((namespace, name)).or_default().push(record);
    }

    if let Some(target) = args.stream.as_deref()
        && grouped.is_empty()
    {
        return Err(format!(
            "CLY-MANIFEST-INFER-NO-RECORDS: sample read returned 0 records for stream '{target}'."
        ));
    }
    if grouped.is_empty() {
        return Err(
            "CLY-MANIFEST-INFER-NO-RECORDS: sample read returned 0 records; cannot detect schema."
                .to_owned(),
        );
    }

    let mut summaries = Vec::new();
    let mut guessed = Vec::new();
    let streams = manifest
        .get_mut("streams")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| "CLY-MANIFEST-INVALID: manifest must contain a streams array.".to_owned())?;

    for (namespace, name, position) in &wanted {
        let Some(records) = grouped.get(&(namespace.clone(), name.clone())) else {
            continue;
        };
        let inferred = infer_stream_schema(records);
        // Only the columns that were written: a declared schema keeps what it says.
        guessed.extend(guesses(name, records));
        let prop_count = inferred
            .get("properties")
            .and_then(Value::as_object)
            .map_or(0, Map::len);
        let schema = if args.force {
            inferred
        } else {
            completed_schema(super::stream_at(&before, *position).get("schema"), inferred)
        };
        streams[*position]["schema"] = schema;
        let at_limit = stopped.contains(&(namespace.clone(), name.clone()));
        let label = namespace
            .as_ref()
            .map_or(name.clone(), |namespace| format!("{namespace}.{name}"));
        summaries.push((label, records.len(), prop_count, at_limit));
    }

    let written = super::write_completed(
        &source,
        args.out,
        args.plan,
        super::Completed {
            before: &before,
            after: &manifest,
            header: "",
            notes: &guessed,
            print_unchanged: args.print_unchanged,
        },
        &pipeline,
        said,
    )?;

    for said in guessed.iter().filter(|_| !args.quiet) {
        if view::for_steps() {
            eprintln!("  {}", view::ticked(said));
        } else {
            eprintln!("{said}");
        }
    }
    let several = summaries.len() > 1;
    for (name, record_count, prop_count, at_limit) in summaries.into_iter().filter(|_| !args.quiet)
    {
        if view::for_steps() {
            let mut value = format!(
                "{} from {}",
                view::counted(prop_count as u64, "field"),
                view::counted(record_count as u64, "record")
            );
            if at_limit {
                value.push_str("; the source may have more");
            }
            let detail = if several {
                format!("({name})")
            } else {
                String::new()
            };
            eprintln!("{}", view::step_line("Schema", &value, &detail));
            continue;
        }
        let more = if at_limit {
            "; the sample stopped at its limit, so the source may have more"
        } else {
            ""
        };
        eprintln!(
            "inferred schema for stream '{name}' from {record_count} records ({prop_count} top-level properties){more}"
        );
    }
    Ok(written)
}

/// What the first response of a stream is.
enum First {
    Json(Value),
    /// A web page, where the stream names no decoder of its own.
    WebPage,
}

/// The first response of a stream that declares no `records_path`, from one page read. `None` when
/// the stream says where its records are, is not read by GET, or could not be read: the sample
/// that follows says why.
fn first_response(
    source: &std::path::Path,
    manifest: &Value,
    pipeline: &Value,
    (namespace, name, position): (Option<&str>, &str, usize),
    client: impl clyote_core::execution::HttpPort,
) -> Option<First> {
    let declared = super::resolve_local_ref(manifest, super::stream_at(manifest, position));
    let decodes = declared.get("decoder").is_some();
    if declared.get("records_path").is_some()
        || declared["method"]
            .as_str()
            .is_some_and(|method| method != "GET")
    {
        return None;
    }
    let mut selection = json!({"name": name, "sync_mode": "full_refresh"});
    if let Some(namespace) = namespace {
        selection["namespace"] = json!(namespace);
    }
    let mut one = pipeline.clone();
    one["streams"] = json!([selection]);
    let limits = Limits {
        pages: 1,
        records: MAX_RECORDS_CAP,
        ..Limits::default()
    };
    let mut http = super::records::FirstBody::new(client);
    let mut secrets = crate::commands::composition::secrets().ok()?;
    let mut clock = clyote_core::execution::SystemClock::default();
    let loaded = clyote_core::load_source_read_with_ports(
        source,
        one,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .ok()?;
    let _ = sample_records(
        &loaded.plan,
        &loaded.resolver_secret_pins,
        loaded.remaining_execution_limits(&limits),
        &mut http,
        &mut secrets,
        &mut clock,
    );
    if !decodes && http.web_page() {
        return Some(First::WebPage);
    }
    http.json().map(First::Json)
}

/// Whether the Pipeline reads the stream: it lists it, or lists none.
fn selects(pipeline: &Value, namespace: Option<&str>, name: &str) -> bool {
    pipeline
        .get("streams")
        .and_then(Value::as_array)
        .is_none_or(|entries| {
            entries.iter().any(|entry| {
                entry["name"].as_str() == Some(name)
                    && entry["namespace"]
                        .as_str()
                        .is_none_or(|own| namespace == Some(own))
            })
        })
}

/// Whether the stream at `position` has a schema a person or a document wrote: a file, a reference,
/// or one that says what a record holds. `{type: object}` says nothing.
fn declares_schema(manifest: &Value, position: usize) -> bool {
    match super::stream_at(manifest, position).get("schema") {
        None => false,
        Some(Value::String(_)) => true,
        Some(schema) => {
            [
                "$ref",
                "allOf",
                "anyOf",
                "oneOf",
                "items",
                "patternProperties",
            ]
            .iter()
            .any(|key| schema.get(key).is_some())
                || schema
                    .get("properties")
                    .and_then(Value::as_object)
                    .is_some_and(|properties| !properties.is_empty())
        }
    }
}

/// `declared`, a schema that names no property, with what `inferred` adds to it: nothing it says
/// is replaced.
fn completed_schema(declared: Option<&Value>, inferred: Value) -> Value {
    let (Some(Value::Object(declared)), Value::Object(found)) = (declared, &inferred) else {
        return inferred;
    };
    let mut schema = declared.clone();
    for (key, value) in found {
        if key == "properties" || !schema.contains_key(key) {
            schema.insert(key.clone(), value.clone());
        }
    }
    Value::Object(schema)
}

/// The Pipeline once for each stream it selects among `wanted`, so that each is read with its own
/// bounds. A Pipeline that lists no stream is read as it is.
fn selections(pipeline: &Value, wanted: &[(Option<String>, String, usize)]) -> Vec<Value> {
    let Some(entries) = pipeline.get("streams").and_then(Value::as_array) else {
        return vec![pipeline.clone()];
    };
    let text = |entry: &Value, key: &str| entry.get(key).and_then(Value::as_str).map(str::to_owned);
    entries
        .iter()
        .filter(|entry| {
            wanted.iter().any(|(namespace, name, _)| {
                text(entry, "namespace").is_none_or(|own| namespace.as_ref() == Some(&own))
                    && Some(name.as_str()) == text(entry, "name").as_deref()
            })
        })
        .map(|entry| {
            let mut one = pipeline.clone();
            one["streams"] = json!([entry]);
            one
        })
        .collect()
}

pub(crate) fn sample_records(
    plan: &clyote_core::execution::ExecutionPlan,
    resolver_secret_pins: &BTreeMap<String, String>,
    remaining_limits: Limits,
    http: &mut dyn clyote_core::execution::HttpPort,
    secrets: &mut dyn clyote_core::execution::SecretPort,
    clock: &mut dyn clyote_core::execution::Clock,
) -> Result<(Vec<(String, Value)>, bool), String> {
    let stream_descriptors = plan.selected_stream_descriptors();
    let stream_names: BTreeMap<usize, &str> = stream_descriptors
        .iter()
        .map(|d| (d.source_index, d.stream_key.as_str()))
        .collect();
    let mut sink = SampleSink::new(remaining_limits.records);
    let context = clyote_core::sources::SourceRunContext {
        config: plan.source_config(),
        secret_references: plan.secret_references(),
        selected_streams: stream_descriptors.clone(),
        adapter_plan: plan.source_adapter_plan(),
        committed_cursor_states: BTreeMap::new(),
        limits: &remaining_limits,
        mode: clyote_core::execution::Mode::Read,
        allow_incremental: false,
        pins: resolver_secret_pins,
        http,
        secrets,
        clock,
        sink: clyote_core::protect::SourceSink::new(&mut sink, plan.protection()),
        lease_supervisor: None,
        cancellation: None,
    };
    let outcome = clyote_core::sources::execute_selected(plan, plan.source_type(), context);
    // A sample ends where its page or record bound does: what was read by then is the sample.
    let at_limit = match outcome {
        Ok(_) => false,
        Err(error)
            if matches!(
                error.primary_error(),
                clyote_core::execution::ExecutionError::Budget
            ) || (sink.hit_limit
                && matches!(
                    error.primary_error(),
                    clyote_core::execution::ExecutionError::Sink
                )) =>
        {
            if sink.records.is_empty() {
                return Err(format!(
                    "{error} The sample read no record within its limits: raise --pages."
                ));
            }
            true
        }
        Err(error) => {
            let diagnostic = error.source_http_diagnostic();
            let mut said = error.to_string();
            for note in clyote_core::execution::unanswered_note(diagnostic)
                .or_else(|| clyote_core::execution::credential_note(diagnostic))
                .into_iter()
                .chain(clyote_core::execution::source_message_note(diagnostic))
            {
                said.push('\n');
                said.push_str(&note);
            }
            return Err(said);
        }
    };
    let mut out = Vec::new();
    for (index, record) in sink.records {
        if let Some(key) = stream_names.get(&index) {
            out.push(((*key).to_owned(), record));
        }
    }
    Ok((out, at_limit))
}

struct SampleSink {
    records: Vec<(usize, Value)>,
    max_records: usize,
    hit_limit: bool,
}

impl SampleSink {
    fn new(max_records: usize) -> Self {
        Self {
            records: Vec::new(),
            max_records,
            hit_limit: false,
        }
    }
}

impl clyote_core::execution::RecordSink for SampleSink {
    fn page(
        &mut self,
        stream_index: usize,
        records: &[Value],
    ) -> Result<(), clyote_core::execution::ExecutionError> {
        for record in records {
            if self.records.len() >= self.max_records {
                self.hit_limit = true;
                return Err(clyote_core::execution::ExecutionError::Budget);
            }
            self.records.push((stream_index, record.clone()));
        }
        if self.records.len() >= self.max_records {
            self.hit_limit = true;
            return Err(clyote_core::execution::ExecutionError::Budget);
        }
        Ok(())
    }
}

/// Structural JSON Schema accumulator. Never retains sample values, enums, or examples.
#[derive(Default)]
struct SchemaAcc {
    nullable: bool,
    types: BTreeSet<PrimitiveType>,
    string_format: StringFormatState,
    object_count: usize,
    properties: BTreeMap<String, (usize, SchemaAcc)>,
    saw_array: bool,
    array_items: Option<Box<SchemaAcc>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PrimitiveType {
    Boolean,
    Integer,
    Number,
    String,
}

impl PrimitiveType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Integer => "integer",
            Self::Number => "number",
            Self::String => "string",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum StringFormatState {
    #[default]
    Unseen,
    Date,
    DateTime,
    Plain,
}

impl StringFormatState {
    fn observe(&mut self, value: &str) {
        let detected = classify_string_format(value);
        *self = match (*self, detected) {
            (Self::Unseen, next) => next,
            (a, b) if a == b => a,
            // A format holds only when every value has it: a date is no date-time.
            _ => Self::Plain,
        };
    }

    fn as_format(self) -> Option<&'static str> {
        match self {
            Self::Date => Some("date"),
            Self::DateTime => Some("date-time"),
            Self::Unseen | Self::Plain => None,
        }
    }
}

fn classify_string_format(s: &str) -> StringFormatState {
    if s.len() == 10 && NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok() {
        return StringFormatState::Date;
    }
    // The parser takes a space between the date and the time; the run's check does not.
    if s.len() >= 20
        && s.as_bytes()[10].eq_ignore_ascii_case(&b'T')
        && DateTime::parse_from_rfc3339(s).is_ok()
    {
        return StringFormatState::DateTime;
    }
    StringFormatState::Plain
}

impl SchemaAcc {
    fn observe(&mut self, value: &Value, depth: usize) {
        if depth >= MAX_SCHEMA_DEPTH {
            return;
        }
        match value {
            Value::Null => {
                self.nullable = true;
            }
            Value::Bool(_) => {
                self.types.insert(PrimitiveType::Boolean);
            }
            Value::Number(num) => {
                if num.is_i64() || num.is_u64() {
                    if !self.types.contains(&PrimitiveType::Number) {
                        self.types.insert(PrimitiveType::Integer);
                    }
                } else {
                    self.types.remove(&PrimitiveType::Integer);
                    self.types.insert(PrimitiveType::Number);
                }
            }
            Value::String(text) => {
                self.types.insert(PrimitiveType::String);
                self.string_format.observe(text);
            }
            Value::Array(items) => {
                self.saw_array = true;
                let item_acc = self
                    .array_items
                    .get_or_insert_with(|| Box::new(SchemaAcc::default()));
                for item in items {
                    item_acc.observe(item, depth + 1);
                }
            }
            Value::Object(map) => {
                self.object_count += 1;
                for (key, field_val) in map {
                    let entry = self
                        .properties
                        .entry(key.clone())
                        .or_insert_with(|| (0, SchemaAcc::default()));
                    entry.0 += 1;
                    entry.1.observe(field_val, depth + 1);
                }
            }
        }
    }

    /// `level` is 0 for the record and 1 for its fields, which are the columns.
    fn to_json_schema(&self, level: usize) -> Value {
        let mut type_names: Vec<&'static str> = self.types.iter().map(|t| t.as_str()).collect();
        if self.saw_array {
            type_names.push("array");
        }
        if self.object_count > 0 {
            type_names.push("object");
        }

        let mut out = Map::new();
        if level == 0 {
            out.insert(
                "$schema".to_owned(),
                Value::String("http://json-schema.org/draft-07/schema#".to_owned()),
            );
        }

        if type_names.is_empty() {
            // No value was seen: `string` is a guess a destination can write, which `"null"` alone
            // is not. [`SchemaAcc::guessed`] names these columns.
            if self.nullable {
                out.insert("type".to_owned(), json!(["string", "null"]));
            }
            return Value::Object(out);
        }

        if type_names.len() == 1 && !self.nullable {
            out.insert("type".to_owned(), Value::String(type_names[0].to_owned()));
        } else {
            let mut arr: Vec<Value> = type_names
                .iter()
                .map(|t| Value::String((*t).to_owned()))
                .collect();
            if self.nullable {
                arr.push(Value::String("null".to_owned()));
            }
            out.insert("type".to_owned(), Value::Array(arr));
        }

        // Only a column takes its type from a format. Inside one, the value is stored as JSON:
        // a format there changes nothing and fails a run on the first value the sample lacked.
        if level <= 1
            && self.types.len() == 1
            && self.types.contains(&PrimitiveType::String)
            && !self.saw_array
            && self.object_count == 0
            && let Some(fmt) = self.string_format.as_format()
        {
            out.insert("format".to_owned(), Value::String(fmt.to_owned()));
        }

        if self.saw_array {
            let items_schema = self
                .array_items
                .as_ref()
                .map_or_else(|| json!({}), |acc| acc.to_json_schema(level + 1));
            out.insert("items".to_owned(), items_schema);
        }

        if self.object_count > 0 {
            let mut props = Map::new();
            for (key, (seen_count, acc)) in &self.properties {
                let mut field_schema = acc.to_json_schema(level + 1);
                if *seen_count < self.object_count {
                    mark_nullable(&mut field_schema);
                }
                props.insert(key.clone(), field_schema);
            }
            out.insert("properties".to_owned(), Value::Object(props));
            out.insert("additionalProperties".to_owned(), Value::Bool(true));
        }

        Value::Object(out)
    }
}

impl SchemaAcc {
    /// The columns every sampled value of which was null, `a.b` inside an object and `a[]` in a
    /// list, below `path`.
    fn guessed(&self, path: &str, found: &mut Vec<String>) {
        if self.types.is_empty() && self.object_count == 0 && !self.saw_array {
            if self.nullable && !path.is_empty() {
                found.push(path.to_owned());
            }
            return;
        }
        if let Some(items) = &self.array_items {
            items.guessed(&format!("{path}[]"), found);
        }
        for (name, (_, column)) in &self.properties {
            if path.is_empty() {
                column.guessed(name, found);
            } else {
                column.guessed(&format!("{path}.{name}"), found);
            }
        }
    }
}

fn mark_nullable(schema: &mut Value) {
    let Some(obj) = schema.as_object_mut() else {
        return;
    };
    match obj.get_mut("type") {
        Some(Value::String(single)) if single != "null" => {
            let first = Value::String(single.clone());
            obj.insert(
                "type".to_owned(),
                Value::Array(vec![first, Value::String("null".to_owned())]),
            );
        }
        Some(Value::Array(arr)) if !arr.iter().any(|v| v.as_str() == Some("null")) => {
            arr.push(Value::String("null".to_owned()));
        }
        _ => {}
    }
}

pub(crate) fn infer_stream_schema(records: &[Value]) -> Value {
    accumulate(records).to_json_schema(0)
}

fn accumulate(records: &[Value]) -> SchemaAcc {
    let mut acc = SchemaAcc::default();
    for record in records {
        acc.observe(record, 0);
    }
    acc
}

/// The columns of `records` whose type is a guess, in the words of the command's output and of the
/// comment in the manifest; `None` when there is none.
fn guesses(stream: &str, records: &[Value]) -> Option<String> {
    let mut columns = Vec::new();
    accumulate(records).guessed("", &mut columns);
    // A name is the source's text: one that would leave the comment line is not repeated.
    columns.retain(|name| !name.chars().any(char::is_control));
    (!columns.is_empty()).then(|| {
        format!(
            "Stream '{stream}': every sampled value of {} was null, so its type is a guess (string or null); change it where the API documents another.",
            columns.join(", ")
        )
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/infer_schema/tests.rs"]
mod tests;

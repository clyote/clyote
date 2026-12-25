//! The source manifests of a bundle and the ones this binary ships: `list manifests`,
//! `show manifest` and `create manifest --from-registry`. The first two read files only and write
//! nothing; the last writes one manifest.
use super::source_index::{Index, MANIFEST_FILE, Version};
#[cfg(feature = "http")]
use super::source_pull;
use super::values::{Role, text_of, values_of};
use clyote_core::digest::sha256_hex;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::outln;
use clyote_runtime::table;
use serde_json::{Value, json};
use std::{path::Path, process::ExitCode};

/// A source manifest, shipped with the binary or found in the bundle.
pub(crate) struct SourceManifest {
    pub(crate) id: String,
    pub(crate) bytes: Vec<u8>,
    /// Relative to the project; `None` for a shipped manifest.
    pub(crate) path: Option<String>,
    pub(crate) shadows_shipped: bool,
}

impl SourceManifest {
    pub(crate) fn origin(&self) -> &'static str {
        if self.path.is_some() {
            "local"
        } else {
            "shipped"
        }
    }

    pub(crate) fn document(&self) -> Option<Value> {
        clyote_core::parse_config_yaml(&self.bytes).ok()
    }

    /// `experimental` or `stable`, of the id this manifest is a version of: a shipped manifest, or
    /// a local file with the bytes of a published version. A later version of an experimental id
    /// (see [`is_later_version`]) keeps that word. `None` for a source type and for any other
    /// manifest of the project's own.
    pub(crate) fn stability(&self, index: &Index) -> Option<&'static str> {
        let published =
            self.path.is_none() || is_published(index, &self.id, &sha256_hex(&self.bytes));
        index.stability(&self.id).filter(|stability| {
            published
                || (*stability == "experimental" && is_later_version(index, &self.id, &self.bytes))
        })
    }

    fn version(&self) -> Option<String> {
        self.document()?
            .get("version")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    fn kind(&self) -> String {
        match self.document() {
            None => "unreadable".to_owned(),
            Some(document) => match document.get("kind").and_then(Value::as_str) {
                Some(kind) => kind.to_owned(),
                None => foreign_kind(&document),
            },
        }
    }
}

/// The kind `list manifests` shows for a document that declares none: Clyote runs Clyote manifests
/// only, so a document without a kind is not one.
fn foreign_kind(_document: &Value) -> String {
    "unsupported".to_owned()
}

/// A source type that has no published manifest of its own: the database, file and spreadsheet
/// readers. This table is the one place that says what each is; the commands ask it and spell no
/// type.
pub(crate) struct SourceTypeEntry {
    /// The type, the `kind` of its manifest and the Cargo feature that compiles it.
    pub(crate) id: &'static str,
    /// The keys a manifest of the type takes beside `api_version`, `kind` and `config_schema`.
    pub(crate) document_keys: &'static [&'static str],
    built: bool,
    manifest: &'static [u8],
    /// Reads the tables of a database, which a Pipeline names by itself.
    pub(crate) tables: bool,
    /// Takes `schema.table`, or `database.table`, as the namespace and the name of a table.
    pub(crate) dotted_tables: bool,
    /// Reads a table by a date or time column as well as by an integer one.
    pub(crate) time_cursor: bool,
    /// The one mode it reads in, when it has one: a `files` source reads the files it has not
    /// read yet, and a tab of a spreadsheet is read whole.
    pub(crate) only_mode: Option<&'static str>,
}

/// The `view` and `derived` types are internal to the stages and are not listed.
const SOURCE_TYPES: [SourceTypeEntry; 7] = [
    SourceTypeEntry {
        id: "bigquery",
        document_keys: &["streams"],
        built: cfg!(feature = "bigquery"),
        manifest: include_bytes!("../../packaged/sources/bigquery/manifest.yaml"),
        tables: true,
        dotted_tables: false,
        time_cursor: true,
        only_mode: None,
    },
    SourceTypeEntry {
        id: "duckdb",
        document_keys: &["streams"],
        built: cfg!(feature = "duckdb"),
        manifest: include_bytes!("../../packaged/sources/duckdb/manifest.yaml"),
        tables: true,
        dotted_tables: false,
        time_cursor: false,
        only_mode: None,
    },
    SourceTypeEntry {
        id: "files",
        document_keys: &["format", "delimiter", "sheet", "streams"],
        built: clyote_destinations::READS_FILES,
        manifest: include_bytes!("../../packaged/sources/files/manifest.yaml"),
        tables: false,
        dotted_tables: false,
        time_cursor: false,
        only_mode: Some("incremental"),
    },
    SourceTypeEntry {
        id: "mssql",
        document_keys: &["streams"],
        built: cfg!(feature = "mssql"),
        manifest: include_bytes!("../../packaged/sources/mssql/manifest.yaml"),
        tables: true,
        dotted_tables: true,
        time_cursor: true,
        only_mode: None,
    },
    SourceTypeEntry {
        id: "mysql",
        document_keys: &["streams"],
        built: cfg!(feature = "mysql"),
        manifest: include_bytes!("../../packaged/sources/mysql/manifest.yaml"),
        tables: true,
        dotted_tables: true,
        time_cursor: true,
        only_mode: None,
    },
    SourceTypeEntry {
        id: "postgres",
        document_keys: &["streams"],
        built: cfg!(feature = "postgres"),
        manifest: include_bytes!("../../packaged/sources/postgres/manifest.yaml"),
        tables: true,
        dotted_tables: true,
        time_cursor: true,
        only_mode: None,
    },
    SourceTypeEntry {
        id: "sheets",
        document_keys: &["sheets"],
        built: cfg!(feature = "sheets"),
        manifest: include_bytes!("../../packaged/sources/sheets/manifest.yaml"),
        tables: false,
        dotted_tables: false,
        time_cursor: false,
        only_mode: Some("full_refresh"),
    },
];

/// What the table says of the source type `kind`, built or not.
pub(crate) fn source_type(kind: &str) -> Option<&'static SourceTypeEntry> {
    SOURCE_TYPES.iter().find(|entry| entry.id == kind)
}

/// The manifests of the source types this build reads, as (id, bytes).
fn built_types() -> impl Iterator<Item = (&'static str, &'static [u8])> {
    SOURCE_TYPES
        .iter()
        .filter(|entry| entry.built)
        .map(|entry| (entry.id, entry.manifest))
}

/// What to say of a source type that this build lacks, naming its Cargo feature; `None` for a
/// type this build reads and for a name that is no type.
pub(crate) fn not_built(id: &str) -> Option<String> {
    source_type(id)
        .is_some_and(|entry| !entry.built)
        .then(|| {
            format!(
                "The {id} source type is not compiled into this build; rebuild with the Cargo feature `{id}`."
            )
        })
}

/// The shipped manifest with `id`, as bytes.
pub(crate) fn shipped(id: &str) -> Option<&'static [u8]> {
    super::assets::CATALOG
        .iter()
        .map(|(known, _, bytes)| (*known, *bytes))
        .chain(built_types())
        .find(|(known, _)| *known == id)
        .map(|(_, bytes)| bytes)
}

/// Whether the local manifest `bytes` under the id of a shipped one makes the id mean two things.
/// A manifest of a source type is the operator's to edit, with their own tables or files, as long
/// as it stays of that type. Any other must be a published version.
fn shadows(index: &Index, id: &str, bytes: &[u8]) -> bool {
    if let Some((_, shipped)) = built_types().find(|(known, _)| *known == id) {
        let kind = |bytes: &[u8]| {
            clyote_core::parse_config_yaml(bytes)
                .ok()
                .and_then(|document| document.get("kind").cloned())
        };
        return kind(bytes) != kind(shipped);
    }
    let digest = sha256_hex(bytes);
    shipped(id).is_some_and(|shipped| sha256_hex(shipped) != digest)
        && !is_published(index, id, &digest)
}

/// Whether `digest` is the manifest of a published version of `id`: a project made by an earlier
/// release holds the version that release shipped.
fn is_published(index: &Index, id: &str, digest: &str) -> bool {
    index.versions(id).iter().any(|entry| {
        entry
            .files
            .iter()
            .any(|file| file.name == MANIFEST_FILE && file.sha256 == digest)
    })
}

/// Whether `bytes` say they are a version of `id` later than every one this release lists, as a
/// pull from the registry writes it. Nothing proves where such a file came from, so this keeps a
/// warning and nothing more: it is never a reason to call the file `stable`.
fn is_later_version(index: &Index, id: &str, bytes: &[u8]) -> bool {
    clyote_core::parse_config_yaml(bytes)
        .ok()
        .is_some_and(|document| {
            document["id"].as_str() == Some(id)
                && document["version"]
                    .as_str()
                    .and_then(Version::parse)
                    .is_some_and(|version| index.is_newer(id, version))
        })
}

/// The notice of an experimental source, for the manifest `bytes` under `id`; `None` when `id`
/// is not experimental or the bytes are no published or later version of it.
pub(crate) fn experimental_notice(id: &str, bytes: &[u8]) -> Option<String> {
    let index = Index::embedded();
    let reason = index.experimental_reason(id)?;
    let holds = is_published(&index, id, &sha256_hex(bytes)) || is_later_version(&index, id, bytes);
    holds.then(|| format!("source {id} is experimental: {reason}"))
}

/// The ids of `manifests`, as the guided question names them: an experimental one with the word.
pub(crate) fn named_with_stability(manifests: &[SourceManifest]) -> Vec<String> {
    let index = Index::embedded();
    manifests
        .iter()
        .map(|manifest| {
            if manifest.stability(&index) == Some("experimental") {
                format!("{} (Experimental)", manifest.id)
            } else {
                manifest.id.clone()
            }
        })
        .collect()
}

/// Every source manifest of the bundle and every shipped one, sorted by id. A local manifest under
/// a shipped id is listed once, as local; see [`shadows`] for when it shadows the shipped one.
pub(crate) fn collect(dir: &Path) -> Result<Vec<SourceManifest>, String> {
    let mut found: Vec<SourceManifest> = Vec::new();
    let folder = dir.join("manifests");
    let index = Index::embedded();
    if folder.is_dir() {
        let entries =
            std::fs::read_dir(&folder).map_err(|_| "the manifests folder could not be read")?;
        for entry in entries.flatten() {
            let Some(id) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let file = entry.path().join("manifest.yaml");
            if !std::fs::metadata(&file).is_ok_and(|metadata| metadata.is_file()) {
                continue;
            }
            let Ok(bytes) = std::fs::read(&file) else {
                continue;
            };
            let shadows_shipped = shadows(&index, &id, &bytes);
            found.push(SourceManifest {
                path: Some(format!("manifests/{id}/manifest.yaml")),
                id,
                bytes,
                shadows_shipped,
            });
        }
    }
    let published = super::assets::CATALOG
        .iter()
        .map(|(id, _, bytes)| (*id, *bytes));
    for (id, bytes) in published.chain(built_types()) {
        if found.iter().all(|local| local.id != id) {
            found.push(SourceManifest {
                id: id.to_owned(),
                bytes: bytes.to_vec(),
                path: None,
                shadows_shipped: false,
            });
        }
    }
    found.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(found)
}

/// `clyote list manifests`.
pub(crate) fn list_command(dir: &Path, json: bool) -> ExitCode {
    finish(list(dir, json))
}

/// `clyote show manifest ID`.
pub(crate) fn describe_command(id: &str, dir: &Path, json: bool) -> ExitCode {
    finish(describe(id, dir, json))
}

/// `clyote create manifest ID[@VERSION] --from-registry`.
#[cfg(feature = "http")]
pub(crate) fn pull_command(
    argument: &str,
    dir: &Path,
    replace: bool,
    plan: bool,
    json: bool,
) -> ExitCode {
    finish(pull_traced(argument, dir, replace, plan, json))
}

#[cfg(not(feature = "http"))]
pub(crate) fn pull_command(
    _argument: &str,
    _dir: &Path,
    _replace: bool,
    _plan: bool,
    json: bool,
) -> ExitCode {
    clyote_runtime::exit::command_not_compiled(
        clyote_core::product::binary::CLI,
        "create manifest --from-registry",
        "http",
        json,
    )
}

fn finish(result: Result<(), String>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(line) => {
            eprintln!("{line}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

fn list(dir: &Path, json: bool) -> Result<(), String> {
    let sources = collect(dir)?;
    let index = Index::embedded();
    let running = super::source_index::Version::running();
    if json {
        let sources: Vec<Value> = sources
            .iter()
            .map(|source| {
                let versions: Vec<Value> = index
                    .versions(&source.id)
                    .iter()
                    .map(|entry| {
                        json!({
                            "version": entry.version,
                            "min_clyote": entry.min_clyote,
                            "date": entry.date,
                            "supported": entry.supported_by(running),
                        })
                    })
                    .collect();
                json!({
                    "id": source.id,
                    "version": source.version(),
                    "kind": source.kind(),
                    "origin": source.origin(),
                    "path": source.path,
                    "shadows_shipped": source.shadows_shipped,
                    "versions": versions,
                    "stability": source.stability(&index),
                })
            })
            .collect();
        outln!(
            "{}",
            serde_json::to_string_pretty(&json!({"schema_version": 1, "sources": sources}))
                .expect("a source list serializes")
        );
        return Ok(());
    }
    let rows = sources
        .iter()
        .map(|source| {
            let origin = if source.shadows_shipped {
                "local (shadows shipped)"
            } else {
                source.origin()
            };
            let available: Vec<&str> = index
                .versions(&source.id)
                .iter()
                .map(|entry| entry.version.as_str())
                .collect();
            vec![
                source.id.to_string(),
                source.version().unwrap_or_else(|| "-".to_owned()),
                source.kind().to_string(),
                origin.to_string(),
                source.path.as_deref().unwrap_or("-").to_string(),
                if available.is_empty() {
                    "-".to_owned()
                } else {
                    available.join(",")
                },
                source.stability(&index).unwrap_or("-").to_owned(),
            ]
        })
        .collect();
    for line in table::listing(
        &[
            "ID",
            "VERSION",
            "KIND",
            "ORIGIN",
            "PATH",
            "AVAILABLE",
            "STABILITY",
        ],
        rows,
        table::at_terminal(),
    ) {
        clyote_runtime::result::print_line(&line);
    }
    Ok(())
}

/// The `config_schema` of a source document. A document of a Clyote kind (`manifest`, or a built-in
/// source kind such as `postgres`) carries its own `config_schema`, or needs no value (an empty
/// object). Any other document is not one Clyote runs: it is refused with the diagnostic of the
/// loader, which names the import command for a document in another manifest format.
pub(crate) fn schema_of(document: &Value) -> Result<Value, String> {
    let clyote_kind = document.get("api_version").and_then(Value::as_str)
        == Some(clyote_core::product::document::API_VERSION)
        && document.get("kind").and_then(Value::as_str).is_some();
    if clyote_kind {
        return Ok(match document.get("config_schema") {
            Some(schema) if schema.is_object() => schema.clone(),
            _ => json!({}),
        });
    }
    let refusal = clyote_core::adapters::require_clyote_manifest(document)
        .err()
        .unwrap_or_else(|| {
            clyote_core::diagnostic(
                "CLY-MANIFEST-INVALID",
                "source",
                "",
                "The manifest is not a Clyote manifest.",
            )
        });
    Err(clyote_core::ValidationFailure(vec![refusal])
        .to_string()
        .trim_end()
        .to_owned())
}

/// The streams a manifest declares, as `show manifest` lists them.
pub(crate) fn streams_of(document: &Value) -> Vec<Value> {
    let key_text = |key: &Value| -> Option<String> {
        match key {
            Value::String(text) => Some(text.clone()),
            Value::Array(parts) => Some(
                parts
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("."),
            ),
            _ => None,
        }
    };
    // The modes of a source type's stream are the type's, as `list streams` gives them.
    let by_type = clyote_core::sources::check_document(document).and_then(Result::ok);
    document
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            let name = stream.get("name").and_then(Value::as_str)?;
            let cursor = stream
                .pointer("/incremental/cursor_field")
                .or_else(|| stream.get("cursor_field"))
                .and_then(key_text);
            let mut modes = vec!["full_refresh"];
            let incremental = by_type.as_ref().is_some_and(|plan| {
                plan.streams.iter().any(|declared| {
                    declared.name == name
                        && declared
                            .supported_sync_modes
                            .contains(&clyote_core::execution::SyncMode::Incremental)
                })
            });
            if stream.get("incremental").is_some() || cursor.is_some() || incremental {
                modes.push("incremental");
            }
            let primary_key: Vec<String> = match stream.get("primary_key") {
                Some(Value::Array(keys)) => keys.iter().filter_map(key_text).collect(),
                Some(single) => key_text(single).into_iter().collect(),
                None => Vec::new(),
            };
            Some(json!({
                "name": name,
                "namespace": stream.get("namespace").and_then(Value::as_str),
                "sync_modes": modes,
                "primary_key": primary_key,
                "cursor_field": cursor,
                // A `files` stream declares its schema as `columns`.
                "schema_declared": stream.get("schema").is_some_and(Value::is_object)
                    || stream.get("json_schema").is_some_and(Value::is_object)
                    || stream.get("columns").is_some_and(Value::is_array),
            }))
        })
        .collect()
}

/// `clyote create manifest --from-registry` under the span `clyote.source.pull`, with the process telemetry the other
/// one-shot commands use (`clyote repair`): the exporters start only when an endpoint is set. A
/// pull that fails ends the span as failed with the diagnostic code, counts one start failure of
/// its closed class, and writes the `clyote_source_pull_failed` event inside the span.
#[cfg(feature = "http")]
fn pull_traced(
    argument: &str,
    dir: &Path,
    replace: bool,
    plan: bool,
    json: bool,
) -> Result<(), String> {
    use clyote_runtime::telemetry::{Operation, ProcessTelemetry, record_start_failure};
    let _telemetry = ProcessTelemetry::from_environment(
        clyote_core::product::binary::CLI,
        env!("CARGO_PKG_VERSION"),
    );
    let operation = Operation::start("clyote.source.pull", &[]);
    match pull(argument, dir, replace, plan, json) {
        Ok(()) => {
            operation.finish("succeeded");
            Ok(())
        }
        Err(refusal) => {
            operation.finish_with("failed", &[("code", refusal.code)]);
            record_start_failure(refusal.class());
            Err(refusal.line())
        }
    }
}

/// `clyote create manifest --from-registry`: see [`source_pull`]. A failure is a [`source_pull::Refusal`], which the
/// caller prints as one diagnostic line on standard error with exit code 2.
#[cfg(feature = "http")]
fn pull(
    argument: &str,
    dir: &Path,
    replace: bool,
    plan: bool,
    json: bool,
) -> Result<(), source_pull::Refusal> {
    let fail = |request: Option<&source_pull::Request>, refusal: source_pull::Refusal| {
        clyote_runtime::log::emit(&source_pull::failure_event(request, &refusal));
        refusal
    };
    let mut request =
        source_pull::Request::parse(argument).map_err(|refusal| fail(None, refusal))?;
    request.plan = plan;
    let environment = std::env::var(source_pull::SOURCES_URL).ok();
    let base = source_pull::base_url(environment.as_deref());
    let fetch = |url: &str, limit: usize| {
        let custom = environment
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty());
        source_pull::download(url, limit, custom)
    };
    let pulled = source_pull::pull(
        &request,
        dir,
        replace,
        &base,
        super::source_index::Version::running(),
        &fetch,
    )
    .map_err(|refusal| fail(Some(&request), refusal))?;
    if json {
        let mut report = pulled.to_json();
        if plan {
            report["plan"] = json!(true);
        }
        outln!(
            "{}",
            serde_json::to_string_pretty(&report).expect("a pull report serializes")
        );
    } else if plan {
        outln!("{}", pulled.plan_text());
    } else {
        outln!("{}", pulled.text());
    }
    Ok(())
}

/// The example questions of a manifest, as `show manifest` prints them.
pub(super) fn print_questions(questions: &[&str]) {
    if !questions.is_empty() {
        outln!("\nquestions (examples from the manifest's author):");
        for question in questions {
            outln!("  - {question}");
        }
    }
}

fn describe(id: &str, dir: &Path, json: bool) -> Result<(), String> {
    let manifest = collect(dir)?
        .into_iter()
        .find(|manifest| manifest.id == id)
        .ok_or_else(|| match not_built(id) {
            Some(message) => clyote_core::diagnostic_text_line(
                clyote_core::adapters::ADAPTER_NOT_COMPILED,
                "source",
                &message,
                "",
            ),
            None => clyote_core::diagnostic_text_line(
                "CLY-MANIFEST-NOT-FOUND",
                "source",
                "No manifest has this id: run `clyote list manifests` to see the ids.",
                "",
            ),
        })?;
    let document = manifest.document().ok_or_else(|| {
        clyote_core::diagnostic_text_line(
            "CLY-MANIFEST-INVALID",
            "source",
            "The manifest is not a readable document.",
            "",
        )
    })?;
    let schema = schema_of(&document)?;
    // A manifest that `validate` refuses is not described as if it were one.
    // A type this build lacks is still described: its values are in the document.
    if document["kind"] == "manifest" || clyote_core::sources::check_document(&document).is_some() {
        super::validate::check_manifest(&document)
            .map_err(|failure| failure.to_string().trim_end().to_owned())?;
    }
    let values = values_of(&schema, Role::Source);
    let streams = streams_of(&document);
    let questions = clyote_core::native_manifest::questions(&document);
    let stability = manifest.stability(&Index::embedded());
    if json {
        let mut described = json!({
            "schema_version": 1,
            "role": "source",
            "id": manifest.id,
            "version": manifest.version(),
            "kind": manifest.kind(),
            "origin": manifest.origin(),
            "path": manifest.path,
            "stability": stability,
            "streams": streams,
            "values": values.iter().map(|value| value.to_json()).collect::<Vec<_>>(),
        });
        if !questions.is_empty() {
            described["questions"] = json!(questions);
        }
        outln!(
            "{}",
            serde_json::to_string_pretty(&described).expect("a source description serializes")
        );
        return Ok(());
    }
    outln!(
        "source {} (version {}, kind {}, {})",
        manifest.id,
        manifest.version().unwrap_or_else(|| "-".to_owned()),
        manifest.kind(),
        match &manifest.path {
            Some(path) => format!("local {path}"),
            None => "shipped".to_owned(),
        }
    );
    if let Some(word) = stability {
        outln!("stability: {word}");
    }
    outln!("\nstreams:");
    for stream in &streams {
        let list = |key: &str| {
            let items: Vec<&str> = stream[key]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            if items.is_empty() {
                "-".to_owned()
            } else {
                items.join(", ")
            }
        };
        outln!(
            "  {}  sync modes: {}  primary key: {}  cursor field: {}  schema: {}",
            stream["name"].as_str().unwrap_or("-"),
            list("sync_modes"),
            list("primary_key"),
            stream["cursor_field"].as_str().unwrap_or("-"),
            if stream["schema_declared"] == json!(true) {
                "declared"
            } else {
                "not declared"
            }
        );
    }
    outln!("\nvalues:");
    if values.is_empty() {
        outln!("  none: the manifest asks for no value");
    }
    for value in &values {
        let text = text_of(value);
        clyote_runtime::result::print_line(text.strip_suffix('\n').unwrap_or(&text));
    }
    print_questions(&questions);
    Ok(())
}

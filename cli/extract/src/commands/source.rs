//! The source manifests of a project, the source types this binary ships and the manifests the
//! registry publishes: `list sources`, `show source` and `create source <id>`. The first two
//! write nothing; the last writes one manifest.
use super::source_index::{Index, Published, Refusal, Version, is_id};
#[cfg(feature = "http")]
use super::source_pull;
use super::source_record;
use super::values::{Role, text_of, values_of};
use clyote_core::official::{self, Official, SourceName};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::outln;
use clyote_runtime::table;
use serde_json::{Value, json};
use std::{path::Path, process::ExitCode};

/// A source manifest: a file of the project, a source type this binary ships, or one the registry
/// publishes.
pub(crate) struct SourceManifest {
    pub(crate) id: String,
    /// Empty for a manifest the registry lists and nothing has downloaded.
    pub(crate) bytes: Vec<u8>,
    /// Relative to the project; `None` for one that is not a file of it.
    pub(crate) path: Option<String>,
    pub(crate) shadows_shipped: bool,
    /// What is known of the id (see [`source_record`]); empty for a source type.
    pub(crate) record: Index,
}

impl SourceManifest {
    /// A manifest the registry lists, not downloaded.
    fn listed(id: &str, index: &Index) -> Self {
        Self {
            id: id.to_owned(),
            bytes: Vec::new(),
            path: None,
            shadows_shipped: false,
            record: index.clone(),
        }
    }

    /// A version downloaded from the registry, held in memory.
    pub(crate) fn downloaded(published: &Published) -> Self {
        Self {
            id: published.id.clone(),
            bytes: published.manifest().to_vec(),
            path: None,
            shadows_shipped: false,
            record: Index::parse(&published.record).unwrap_or_default(),
        }
    }

    /// A published version the project holds, at `path`.
    pub(crate) fn held(id: &str, bytes: Vec<u8>, path: String, record: Index) -> Self {
        Self {
            id: id.to_owned(),
            bytes,
            path: Some(path),
            shadows_shipped: false,
            record,
        }
    }

    fn is_listed_only(&self) -> bool {
        self.path.is_none() && self.bytes.is_empty()
    }

    /// The published version this is, when the project holds it under `manifests/official/`.
    fn official(&self) -> Option<Official> {
        clyote_core::official::of_file(Path::new(self.path.as_deref()?))
    }

    pub(crate) fn origin(&self) -> &'static str {
        if self.official().is_some() {
            "official"
        } else if self.path.is_some() {
            "local"
        } else if self.record.knows(&self.id) {
            "registry"
        } else {
            "shipped"
        }
    }

    pub(crate) fn document(&self) -> Option<Value> {
        clyote_core::parse_config_yaml(&self.bytes).ok()
    }

    /// `experimental` or `stable` for a published version of the id, and for a later version of an
    /// experimental one; `None` for a source type and for any other manifest of the project's own.
    pub(crate) fn stability(&self) -> Option<&'static str> {
        if self.is_listed_only() {
            return self.record.stability(&self.id);
        }
        source_record::stability(&self.record, &self.id, &self.bytes)
    }

    /// The version the manifest declares; for one not downloaded, the newest this binary supports.
    pub(crate) fn version(&self) -> Option<String> {
        if self.is_listed_only() {
            return self
                .record
                .newest_supported(&self.id, Version::running())
                .map(|entry| entry.version.clone());
        }
        self.document()?
            .get("version")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    fn kind(&self) -> String {
        if self.is_listed_only() {
            return "manifest".to_owned();
        }
        match self.document() {
            None => "unreadable".to_owned(),
            Some(document) => match document.get("kind").and_then(Value::as_str) {
                Some(kind) => kind.to_owned(),
                None => foreign_kind(&document),
            },
        }
    }
}

/// The kind `list sources` shows for a document that declares none: Clyote runs Clyote manifests
/// only, so a document without a kind is not one.
fn foreign_kind(_document: &Value) -> String {
    "unsupported".to_owned()
}

/// A source type this binary ships the manifest of: the database, file and spreadsheet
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
    /// The key of `config` that names a database file of this machine, when the type reads one.
    pub(crate) local_file: Option<&'static str>,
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
        local_file: None,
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
        local_file: Some("path"),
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
        local_file: None,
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
        local_file: None,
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
        local_file: None,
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
        local_file: None,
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
        local_file: None,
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

/// What to say of a database that no source type reads, or that is read under another name;
/// `None` for any other id. Asked once the registry has no source of the id either.
pub(crate) fn no_such_database(id: &str) -> Option<String> {
    let written = match id {
        "postgresql" => "postgres",
        "sqlserver" => "mssql",
        "sqlite" | "sqlite3" | "oracle" | "mariadb" | "db2" | "cassandra" | "mongodb"
        | "snowflake" | "redshift" | "clickhouse" => {
            let read: Vec<&str> = built_types()
                .map(|(known, _)| known)
                .filter(|known| !matches!(*known, "files" | "sheets"))
                .collect();
            return Some(format!(
                "{} does not read {id}. Databases it reads: {}.",
                clyote_core::product::DISPLAY_NAME,
                read.join(", ")
            ));
        }
        _ => return None,
    };
    Some(format!("No source is named {id}: write {written}."))
}

/// Whether this binary ships a manifest under `id`: a source type it reads.
pub(crate) fn ships(id: &str) -> bool {
    built_types().any(|(known, _)| known == id)
}

/// Whether `id` is a published manifest: one an earlier release shipped, known with no network, or
/// one the registry lists. A registry that cannot be read, or `offline`, adds nothing.
pub(crate) fn is_published(id: &str, offline: bool) -> bool {
    source_record::earlier().knows(id)
        || (!offline && published_index().is_ok_and(|index| index.knows(id)))
}

/// Whether the local manifest `bytes` under the id of a source type makes the id mean two things.
/// A manifest of a source type is the operator's to edit, with their own tables or files, as long
/// as it stays of that type.
fn shadows(id: &str, bytes: &[u8]) -> bool {
    let kind = |bytes: &[u8]| {
        clyote_core::parse_config_yaml(bytes)
            .ok()
            .and_then(|document| document.get("kind").cloned())
    };
    built_types()
        .find(|(known, _)| *known == id)
        .is_some_and(|(_, shipped)| kind(bytes) != kind(shipped))
}

/// The ids of `manifests`, as the guided question names them: an experimental one with the mark
/// `*`, which the list explains.
pub(crate) fn named_with_stability(manifests: &[SourceManifest]) -> Vec<String> {
    manifests
        .iter()
        .map(|manifest| {
            if manifest.stability() == Some("experimental") {
                format!("{}*", manifest.id)
            } else {
                manifest.id.clone()
            }
        })
        .collect()
}

/// Every source manifest of the bundle and every source type this build reads, sorted by id. A
/// local manifest under the id of a type is listed once, as local. No network.
pub(crate) fn collect(dir: &Path) -> Result<Vec<SourceManifest>, String> {
    let mut found: Vec<SourceManifest> = Vec::new();
    let folder = dir.join("manifests");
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
            found.push(SourceManifest {
                path: Some(format!("manifests/{id}/manifest.yaml")),
                shadows_shipped: shadows(&id, &bytes),
                record: source_record::of(Some(&entry.path()), &id),
                id,
                bytes,
            });
        }
    }
    // Then those 0.1.3 left at the top of the folder of one's own, under an id not taken.
    if let Some(top) = crate::commands::project_dir::before(dir) {
        for mut left in collect(&top)? {
            let Some(path) = left.path.take() else {
                continue;
            };
            if found.iter().all(|local| local.id != left.id) {
                left.path = Some(top.join(path).display().to_string());
                found.push(left);
            }
        }
    }
    for (id, bytes) in built_types() {
        if found.iter().all(|local| local.id != id) {
            found.push(SourceManifest {
                id: id.to_owned(),
                bytes: bytes.to_vec(),
                path: None,
                shadows_shipped: false,
                record: Index::default(),
            });
        }
    }
    found.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(found)
}

/// The published versions the project holds whole under `manifests/official/`, by id and version.
pub(crate) fn published_held(dir: &Path) -> Vec<Official> {
    let folder = dir.join("manifests").join(official::FOLDER);
    let names = |folder: &Path| -> Vec<String> {
        std::fs::read_dir(folder)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|entry| entry.file_name().into_string().ok())
            .collect()
    };
    let mut held: Vec<Official> = names(&folder)
        .into_iter()
        .flat_map(|id| {
            names(&folder.join(&id))
                .into_iter()
                .map(move |version| Official {
                    id: id.clone(),
                    version,
                })
        })
        .filter(|official| official::held(dir, official))
        .collect();
    held.sort();
    held
}

/// The newest version of `id` the project holds.
pub(crate) fn newest_held(dir: &Path, id: &str) -> Option<Official> {
    published_held(dir)
        .into_iter()
        .filter(|held| held.id == id)
        .filter_map(|held| Some((Version::parse(&held.version)?, held)))
        .max_by_key(|(number, _)| *number)
        .map(|(_, held)| held)
}

/// The published versions the project holds, as manifests.
fn taken(dir: &Path) -> Vec<SourceManifest> {
    published_held(dir)
        .into_iter()
        .filter_map(|official| version_of(dir, &official))
        .collect()
}

/// A published version the project holds.
fn version_of(dir: &Path, official: &Official) -> Option<SourceManifest> {
    let bytes = std::fs::read(dir.join(official.manifest())).ok()?;
    let record = source_record::of(Some(&dir.join(official.folder())), &official.id);
    Some(SourceManifest::held(
        &official.id,
        bytes,
        official.manifest(),
        record,
    ))
}

/// The manifest `official:<id>[@<version>]` names: the version the project holds, else the one
/// downloaded and not written.
fn published_named(dir: &Path, reference: &str) -> Result<SourceManifest, String> {
    let asked = match official::source_name(reference) {
        SourceName::Official(official) if official::held(dir, &official) => {
            if let Some(manifest) = version_of(dir, &official) {
                return Ok(manifest);
            }
            format!("{}@{}", official.id, official.version)
        }
        SourceName::Official(official) => format!("{}@{}", official.id, official.version),
        SourceName::Unversioned(id) => id,
        SourceName::Project(_) | SourceName::Invalid => {
            return Err(clyote_core::diagnostic_text_line(
                "CLY-SOURCE-PULL-ARGUMENT-INVALID",
                "source",
                "Write official:<id> or official:<id>@<version>, the version as x.y.z.",
                "",
            ));
        }
    };
    published(&asked)
        .map(|published| SourceManifest::downloaded(&published))
        .map_err(|refusal| refusal.line())
}

/// Adds to `manifests` the ids of `index` they do not hold, and gives a local manifest of a
/// published id what the index says of it when nothing else is known.
pub(crate) fn add_published(manifests: &mut Vec<SourceManifest>, index: &Index) {
    for manifest in manifests.iter_mut() {
        if manifest.path.is_some()
            && !manifest.record.knows(&manifest.id)
            && index.knows(&manifest.id)
        {
            manifest.record = index.clone();
        }
    }
    for id in index.ids() {
        if manifests.iter().all(|manifest| manifest.id != id) {
            manifests.push(SourceManifest::listed(id, index));
        }
    }
    manifests.sort_by(|left, right| left.id.cmp(&right.id));
}

/// The index of the registry, or why it cannot be read.
#[cfg(feature = "http")]
pub(crate) fn published_index() -> Result<Index, Refusal> {
    source_pull::with_registry(|base, fetch| {
        source_pull::index(base, fetch).map(|(index, _)| index)
    })
}

#[cfg(not(feature = "http"))]
pub(crate) fn published_index() -> Result<Index, Refusal> {
    Err(no_download())
}

/// The newest version of `id` this binary supports, as the index says; `None` when it cannot be
/// read or does not list one.
pub(crate) fn newest_published(id: &str) -> Option<String> {
    let index = published_index().ok()?;
    index
        .newest_supported(id, Version::running())
        .map(|entry| entry.version.clone())
}

/// The span of one download of a published manifest, whichever command asks for it.
#[cfg(feature = "http")]
pub(super) fn pull_span() -> clyote_runtime::telemetry::Operation {
    use clyote_runtime::telemetry::Operation;
    Operation::start("clyote.source.pull", &[])
}

/// The version `asked` names (`id` or `id@x.y.z`, the newest this binary supports without one),
/// downloaded into memory and verified, under the span `clyote.source.pull`. A failure ends the
/// span with its code, counts a start failure and writes the `clyote_source_pull_failed` event.
#[cfg(feature = "http")]
pub(crate) fn published(asked: &str) -> Result<Published, Refusal> {
    use clyote_runtime::telemetry::record_start_failure;
    let request = source_pull::Request::parse(asked)?;
    let operation = pull_span();
    let done = source_pull::with_registry(|base, fetch| {
        source_pull::version(&request, base, Version::running(), fetch)
    });
    match &done {
        Ok(_) => operation.finish("succeeded"),
        Err(refusal) => {
            clyote_runtime::log::emit(&source_pull::failure_event(Some(&request), refusal));
            operation.finish_with("failed", &[("code", refusal.code)]);
            record_start_failure(refusal.class());
        }
    }
    done
}

#[cfg(not(feature = "http"))]
pub(crate) fn published(_id: &str) -> Result<Published, Refusal> {
    Err(no_download())
}

#[cfg(not(feature = "http"))]
fn no_download() -> Refusal {
    Refusal::new(
        clyote_runtime::exit::COMMAND_NOT_COMPILED,
        "Reading the registry of manifests is not compiled into this build; rebuild with `--features http`.",
    )
}

/// `clyote list sources`.
pub(crate) fn list_command(dir: &Path, json: bool) -> ExitCode {
    finish(list(dir, json))
}

/// `clyote show source ID`.
pub(crate) fn describe_command(id: &str, dir: &Path, json: bool) -> ExitCode {
    finish(describe(id, dir, json))
}

/// `clyote create source [NAME] --from official:ID[@VERSION]`, and `--from-registry` of 0.1.x:
/// the published manifest copied into `manifests/` of the project, to be edited. `argument` is
/// `ID` or `ID@VERSION`; `name` names the copy, when it is not the id.
#[cfg(feature = "http")]
pub(crate) fn pull_command(
    argument: &str,
    name: Option<&str>,
    dir: &Path,
    replace: bool,
    plan: bool,
    json: bool,
) -> ExitCode {
    finish(pull_traced(argument, name, dir, replace, plan, json))
}

#[cfg(not(feature = "http"))]
pub(crate) fn pull_command(
    _argument: &str,
    _name: Option<&str>,
    _dir: &Path,
    _replace: bool,
    _plan: bool,
    json: bool,
) -> ExitCode {
    clyote_runtime::exit::command_not_compiled(
        clyote_core::product::binary::CLI,
        "create source <id>",
        "http",
        json,
    )
}

/// `create source NAME --from ID` where the project holds ID: its files in `folder` copied
/// under `NAME`, in the report of a copy of a published manifest.
#[cfg(feature = "http")]
pub(crate) fn copy_command(
    folder: &Path,
    from: &str,
    name: &str,
    dir: &Path,
    replace: bool,
    plan: bool,
    json: bool,
) -> ExitCode {
    finish(
        source_pull::copy_held(folder, from, name, dir, replace, plan)
            .map(|copied| {
                let origin = format!("manifests/{from}");
                let next = format!("This copy is yours. A Pipeline reads it with `manifest: {name}`.");
                if json {
                    let mut report = copied.to_json();
                    report["from"] = json!(origin);
                    report["next"] = json!(next);
                    if plan {
                        report["plan"] = json!(true);
                    }
                    outln!(
                        "{}",
                        serde_json::to_string_pretty(&report).expect("a copy report serializes")
                    );
                    return;
                }
                let done = match (copied.unchanged, plan, copied.replaced) {
                    (true, ..) => format!("manifests/{name} already is this copy of {origin}; nothing was written"),
                    (false, true, true) => format!("Would replace manifests/{name} with a copy of {origin}; nothing was written"),
                    (false, true, false) => format!("Would copy {origin} into manifests/{name}; nothing was written"),
                    (false, false, true) => format!("replaced manifests/{name} with a copy of {origin}"),
                    (false, false, false) => format!("copied {origin} into manifests/{name}"),
                };
                outln!("{done}\n{next}");
            })
            .map_err(|refusal| refusal.line()),
    )
}

#[cfg(not(feature = "http"))]
pub(crate) fn copy_command(
    _folder: &Path,
    _from: &str,
    _name: &str,
    _dir: &Path,
    _replace: bool,
    _plan: bool,
    json: bool,
) -> ExitCode {
    clyote_runtime::exit::command_not_compiled(
        clyote_core::product::binary::CLI,
        "create source --from",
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

/// The project's manifests, the source types and what the registry publishes. A registry that
/// cannot be read is said, and the rest is listed.
fn list(dir: &Path, json: bool) -> Result<(), String> {
    let mut sources = collect(dir)?;
    let (index, unavailable) = match published_index() {
        Ok(index) => (index, None),
        Err(refusal) => (Index::default(), Some(refusal)),
    };
    // What the project holds goes first: `registry` is only an id it lacks.
    sources.extend(taken(dir));
    if let Some(top) = crate::commands::project_dir::before(dir) {
        sources.extend(taken(&top));
    }
    add_published(&mut sources, &index);
    let running = Version::running();
    // The versions of an id: the registry's, else those its record names.
    let versions_of = |source: &SourceManifest| {
        if index.knows(&source.id) {
            index.versions(&source.id).to_vec()
        } else {
            source.record.versions(&source.id).to_vec()
        }
    };
    if json {
        let sources: Vec<Value> = sources
            .iter()
            .map(|source| {
                let versions: Vec<Value> = versions_of(source)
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
                let mut row = json!({
                    "id": source.id,
                    "version": source.version(),
                    "kind": source.kind(),
                    "origin": source.origin(),
                    "path": source.path,
                    "shadows_shipped": source.shadows_shipped,
                    "versions": versions,
                    "stability": source.stability(),
                });
                if let Some(official) = source.official() {
                    row["manifest"] = json!(official.key());
                }
                row
            })
            .collect();
        let mut listed = json!({"schema_version": 1, "sources": sources});
        if let Some(refusal) = unavailable {
            listed["registry_unavailable"] =
                json!({"code": refusal.code, "message": refusal.message});
        }
        outln!(
            "{}",
            serde_json::to_string_pretty(&listed).expect("a source list serializes")
        );
        return Ok(());
    }
    if let Some(refusal) = unavailable {
        eprintln!(
            "note: the published manifests are not listed. {}",
            refusal.line()
        );
    }
    let rows = sources
        .iter()
        .map(|source| {
            let origin = if source.shadows_shipped {
                "local (shadows shipped)"
            } else {
                source.origin()
            };
            let available: Vec<String> = versions_of(source)
                .into_iter()
                .map(|entry| entry.version)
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
                source.stability().unwrap_or("-").to_owned(),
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

/// The streams a manifest declares, as `show source` lists them.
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

/// The download of a published manifest under the span `clyote.source.pull`, with the process telemetry the other
/// one-shot commands use (`clyote repair`): the exporters start only when an endpoint is set. A
/// pull that fails ends the span as failed with the diagnostic code, counts one start failure of
/// its closed class, and writes the `clyote_source_pull_failed` event inside the span.
#[cfg(feature = "http")]
fn pull_traced(
    argument: &str,
    name: Option<&str>,
    dir: &Path,
    replace: bool,
    plan: bool,
    json: bool,
) -> Result<(), String> {
    use clyote_runtime::telemetry::{ProcessTelemetry, record_start_failure};
    let _telemetry = ProcessTelemetry::from_environment(
        clyote_core::product::binary::CLI,
        env!("CARGO_PKG_VERSION"),
    );
    let operation = pull_span();
    match pull(argument, name, dir, replace, plan, json) {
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

/// The download itself: see [`source_pull`]. A failure is a [`Refusal`], which the caller prints
/// as one diagnostic line on standard error with exit code 2.
#[cfg(feature = "http")]
fn pull(
    argument: &str,
    name: Option<&str>,
    dir: &Path,
    replace: bool,
    plan: bool,
    json: bool,
) -> Result<(), Refusal> {
    let fail = |request: Option<&source_pull::Request>, refusal: Refusal| {
        clyote_runtime::log::emit(&source_pull::failure_event(request, &refusal));
        refusal
    };
    let mut request =
        source_pull::Request::parse(argument).map_err(|refusal| fail(None, refusal))?;
    request.plan = plan;
    request.name = name.map(str::to_owned);
    // A version the project holds is copied as it is there, with what was changed in it.
    let held = request
        .version
        .map(|version| Official {
            id: request.id.clone(),
            version: version.to_string(),
        })
        .filter(|official| official::held(dir, official));
    let pulled = match held {
        Some(official) => held_copy(dir, &official)
            .and_then(|published| source_pull::place(published, &request, dir, replace)),
        None => source_pull::with_registry(|base, fetch| {
            source_pull::pull(&request, dir, replace, base, Version::running(), fetch)
        }),
    }
    .map_err(|refusal| fail(Some(&request), refusal))?;
    let origin = Official {
        id: request.id.clone(),
        version: pulled.version.clone(),
    };
    let next = format!(
        "This copy is yours: it gets no new versions. A Pipeline reads it with `manifest: {}`; Pipelines that name `{}{}@…` did not change.",
        pulled.id,
        official::PREFIX,
        request.id
    );
    if json {
        let mut report = pulled.to_json();
        report["from"] = json!(origin.key());
        report["next"] = json!(next);
        if plan {
            report["plan"] = json!(true);
        }
        outln!(
            "{}",
            serde_json::to_string_pretty(&report).expect("a pull report serializes")
        );
    } else if plan {
        outln!("{}\n{next}", pulled.plan_text());
    } else {
        outln!("{}\n{next}", pulled.text());
    }
    Ok(())
}

/// A published version the project holds, as the files and the record there.
#[cfg(feature = "http")]
fn held_copy(dir: &Path, official: &Official) -> Result<Published, Refusal> {
    use super::source_index::{MANIFEST_FILE, PublishedFile};
    let unreadable = || {
        Refusal::new(
            "CLY-SOURCE-PULL-WRITE-FAILED",
            format!(
                "A file of {}/ could not be read. Nothing was written.",
                official.folder()
            ),
        )
    };
    let folder = dir.join(official.folder());
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&folder).map_err(|_| unreadable())? {
        let entry = entry.map_err(|_| unreadable())?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name == official::RECORD_FILE || name.starts_with('.') {
            continue;
        }
        let bytes = std::fs::read(entry.path()).map_err(|_| unreadable())?;
        let sha256 = clyote_core::digest::sha256_hex(&bytes);
        let file = PublishedFile {
            name,
            bytes,
            sha256,
        };
        // The manifest goes first in the report and last into place.
        if file.name == MANIFEST_FILE {
            files.insert(0, file);
        } else {
            files.push(file);
        }
    }
    Ok(Published {
        id: official.id.clone(),
        version: official.version.clone(),
        files,
        record: std::fs::read(folder.join(official::RECORD_FILE)).map_err(|_| unreadable())?,
    })
}

/// The example questions of a manifest, as `show source` prints them.
pub(super) fn print_questions(questions: &[&str]) {
    if !questions.is_empty() {
        outln!("\nquestions (examples from the manifest's author):");
        for question in questions {
            outln!("  - {question}");
        }
    }
}

/// What is said of `written`, which names no source; `near` asks about the ids like it.
pub(super) fn unknown_source(written: &str, near: &str) -> String {
    format!(
        "No source is named `{written}`: run `{} list sources` to see the names.{near}",
        clyote_core::product::command::CLI
    )
}

/// The manifest `show source` describes: the project's, a source type's, or else the published
/// one, downloaded and not written.
fn described(id: &str, dir: &Path) -> Result<SourceManifest, String> {
    if id.starts_with(official::PREFIX) {
        return published_named(dir, id);
    }
    if let Some(manifest) = collect(dir)?.into_iter().find(|manifest| manifest.id == id) {
        return Ok(manifest);
    }
    if let Some(held) = newest_held(dir, id) {
        return published_named(dir, &held.key());
    }
    let not_found = |near: &str| {
        clyote_core::diagnostic_text_line(
            "CLY-MANIFEST-NOT-FOUND",
            "source",
            &unknown_source(id, near),
            "",
        )
    };
    if let Some(message) = not_built(id) {
        return Err(clyote_core::diagnostic_text_line(
            clyote_core::adapters::ADAPTER_NOT_COMPILED,
            "source",
            &message,
            "",
        ));
    }
    if !is_id(id) {
        return Err(not_found(""));
    }
    match published(id) {
        Ok(published) => Ok(SourceManifest::downloaded(&published)),
        Err(refusal) if refusal.code == "CLY-SOURCE-PULL-ID-UNKNOWN" => Err(no_such_database(id)
            .map_or_else(
                || not_found(&refusal.near),
                |message| {
                    clyote_core::diagnostic_text_line(
                        "CLY-MANIFEST-NOT-FOUND",
                        "source",
                        &message,
                        "",
                    )
                },
            )),
        Err(refusal) => Err(refusal.line()),
    }
}

fn describe(id: &str, dir: &Path, json: bool) -> Result<(), String> {
    let manifest = described(id, dir)?;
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
    let stability = manifest.stability();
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
            None => manifest.origin().to_owned(),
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

#[cfg(test)]
#[path = "../../tests/unit/commands/source/tests.rs"]
mod tests;

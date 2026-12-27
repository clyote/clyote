//! Loads a Pipeline document. Its `source` and `destination` blocks name a source manifest and a
//! destination manifest by id and carry the values that fill them. The loader merges the blocks into
//! the pipeline and destination values the validation and compilation steps read, so every
//! check and digest applies to one shape and no state identity depends on the form of the document.
//!
//! A source manifest id resolves to `<bundle>/manifests/<id>/manifest.yaml` only, where the bundle is
//! the parent of the nearest directory named `pipelines` above the Pipeline file. A destination
//! manifest id resolves to the catalog compiled into the binary only.
mod needs_destination;
mod one_stream;
use super::*;
use crate::destinations::{DynClock, DynHttp, DynSecrets};
use crate::document::parse_pipeline;
use crate::documents::{
    EXTRACT_FIELDS, check_destination_block, check_pipeline_blocks, destination_secret_names,
    merge_pipeline_blocks,
};
use crate::sources::SourceType;
use needs_destination::require_destination;
pub use one_stream::load_pipeline_stream_for_source;

/// How much of the source a load compiles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadScope {
    /// Every stream the manifest declares: what `validate` checks.
    All,
    /// The streams the pipeline selects and the streams they depend on: what a run executes.
    Selected,
}

/// The ports a load uses to resolve HTTP dynamic streams, and the limits that bound it.
pub struct LoadPorts<'a> {
    pub http: &'a mut dyn execution::HttpPort,
    pub secrets: &'a mut dyn execution::SecretPort,
    pub clock: &'a mut dyn execution::Clock,
    pub limits: &'a execution::Limits,
}

/// Load a Pipeline document, with the manifests its `source` and `destination` blocks name, as
/// one configuration. This is the one entry for a pipeline.
///
/// Without `ports` the load is offline: a source with HTTP dynamic streams is validated and
/// compiled up to the resolver, and its plan says it still needs resolution. With `ports` the
/// transport resolves those streams, after the complete offline preflight.
pub fn load_pipeline(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    load_with(path, scope, ports, None)
}

/// [`load_pipeline`] with the pipeline's stream selection narrowed to the one stream `stream`
/// names (`name`, or `namespace/name`), as `repair` needs: a repair is one stream's run, and its plan
/// selects that stream alone. The stream keeps its selection entry as written, so its cursor and
/// output identities are those of the full pipeline. A selection that does not hold the stream is
/// left as it is: the caller's own check refuses it with the stream named.
pub fn load_pipeline_stream(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
    stream: &str,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let selected_only = scope == LoadScope::Selected;
    let mut merged = read_pipeline(path, None)?;
    require_destination(&merged)?;
    let identity = Identity::of(&merged);
    let written = written_of(&merged);
    narrow_to_stream(&mut merged, stream)?;
    let data_folder = (merged.data_folder.clone(), merged.aliased);
    load_merged(merged, selected_only, ports)
        .map(|loaded| identity.apply(loaded))
        .map(|mut loaded| {
            place_folder(&mut loaded, data_folder.clone());
            loaded
        })
        .map_err(|failure| written.locate(failure))
}

/// The stream of the Pipeline at `path` that a `--stream` value names, as a label to pass on: a
/// bare name stands for the only selected stream that has it in any namespace, and `Err` lists the
/// labels when several have it. A value that names none, or a Pipeline that does not read, gives
/// the value back for the command's own refusal.
pub fn selected_stream_label(path: &Path, label: &str) -> Result<String, Vec<String>> {
    let Ok(merged) = read_pipeline(path, None) else {
        return Ok(label.to_owned());
    };
    let keys = merged
        .pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|selection| {
            let name = selection.get("name").and_then(Value::as_str)?;
            let namespace = selection.get("namespace").and_then(Value::as_str);
            Some(crate::commit::stream_key(namespace, name))
        })
        .collect::<Vec<_>>();
    let found = crate::commit::find_stream_key(label, keys.iter().map(String::as_str))?;
    Ok(found.map_or_else(|| label.to_owned(), |key| crate::commit::stream_label(&key)))
}

/// Keep the one selection entry that names `label` in the merged pipeline, when there is one.
fn narrow_to_stream(merged: &mut Merged, label: &str) -> Result<(), ValidationFailure> {
    let wanted = crate::commit::stream_key_of_label(label);
    let Some(selections) = merged
        .pipeline
        .get_mut("streams")
        .and_then(Value::as_array_mut)
    else {
        return Ok(());
    };
    let kept = selections
        .iter()
        .filter(|selection| {
            let name = selection.get("name").and_then(Value::as_str);
            let namespace = selection.get("namespace").and_then(Value::as_str);
            name.is_some_and(|name| crate::commit::stream_key(namespace, name) == wanted)
        })
        .cloned()
        .collect::<Vec<_>>();
    if kept.is_empty() {
        return Ok(());
    }
    *selections = kept;
    merged.pipeline_bytes = canonical(&merged.pipeline)?;
    Ok(())
}

/// [`load_pipeline`] for commands that only read or validate the source (`validate`, `read`,
/// `discover`, `check`, `sample`, `create pipeline`): a Pipeline without a `destination`
/// block loads its source side alone, with an empty `destination_type`.
pub fn load_pipeline_for_source(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let selected_only = scope == LoadScope::Selected;
    let merged = read_pipeline(path, None)?;
    let identity = Identity::of(&merged);
    let written = written_of(&merged);
    let data_folder = (merged.data_folder.clone(), merged.aliased);
    let loaded = if merged.has_destination {
        load_merged(merged, selected_only, ports)
    } else {
        load_source_only(merged, selected_only, ports)
    };
    loaded
        .map(|loaded| identity.apply(loaded))
        .map(|mut loaded| {
            place_folder(&mut loaded, data_folder.clone());
            loaded
        })
        .map_err(|failure| written.locate(failure))
}

/// [`load_pipeline`], reading the stage `stage` of the Pipeline as the Pipeline when it has
/// one: the Pipeline a companion reads over a `view` or `files` source (see [`load_stage`]).
fn load_with(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
    stage: Option<(crate::transform::Tool, &str)>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    load_read(read_pipeline(path, stage)?, scope, ports)
}

/// [`load_with`] for a Pipeline that is already read.
fn load_read(
    merged: Merged,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let selected_only = scope == LoadScope::Selected;
    require_destination(&merged)?;
    let identity = Identity::of(&merged);
    let written = written_of(&merged);
    let data_folder = (merged.data_folder.clone(), merged.aliased);
    load_merged(merged, selected_only, ports)
        .map(|loaded| identity.apply(loaded))
        .map(|mut loaded| {
            place_folder(&mut loaded, data_folder.clone());
            loaded
        })
        .map_err(|failure| written.locate(failure))
}

/// Say where the new tables of `loaded` go: the `path` of its destination, else `folder`, the
/// name the file gives (`aliased`: with `source.alias`).
fn place_folder(loaded: &mut ValidatedConfiguration, (folder, aliased): (Option<String>, bool)) {
    static SAID: std::sync::Once = std::sync::Once::new();
    let path = crate::destinations::destination_document(&loaded.destination_bytes)
        .and_then(|destination| crate::destinations::tables_path(&destination));
    if path.is_some() && aliased {
        SAID.call_once(|| {
            crate::errln!(
                "notice: the tables go to the destination's path: source.alias is not applied to them."
            );
        });
    }
    loaded.data_folder = path.or_else(|| {
        folder.map(|name| crate::raw_names::step_folder(crate::raw_names::STREAMS_STEP, &name))
    });
}

/// Where the diagnostics of the merged values belong in the file.
fn written_of(merged: &Merged) -> written::Written {
    written::Written::of(&merged.pipeline)
        .with_blocks(merged.destination_secrets.clone())
        .under_extract(merged.under_extract)
        .in_stage(merged.stage_destination.clone())
}

/// Loads the merged values. Its diagnostics name them, not the documents as written.
fn load_merged(
    merged: Merged,
    selected_only: bool,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    if merged.source_type != SourceType::API.as_str() {
        load_registered(merged)
    } else if let Some(ports) = ports {
        http_dynamic::load_merged_documents_with_ports(
            merged.source_bytes,
            &merged.source_path,
            merged.pipeline_bytes,
            &merged.pipeline_path,
            merged.destination_bytes,
            &merged.destination_path,
            &mut DynHttp(ports.http),
            &mut DynSecrets(ports.secrets),
            &mut DynClock(ports.clock),
            ports.limits,
            selected_only,
        )
    } else {
        load_merged_documents(
            merged.source_bytes,
            &merged.source_path,
            merged.pipeline_bytes,
            &merged.pipeline_path,
            merged.destination_bytes,
            &merged.destination_path,
            selected_only,
        )
    }
}

/// Loads a Pipeline that carries no `destination` block: compiles the source side only.
fn load_source_only(
    merged: Merged,
    selected_only: bool,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    if merged.source_type != SourceType::API.as_str() {
        return load_registered(merged);
    }
    let source_sha256 = sha256(&merged.source_bytes);
    let source_doc = parse_document(&merged.source_bytes, "source", &merged.source_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let source_semantic_sha256 =
        semantic_sha256(&source_doc).map_err(|error| ValidationFailure(vec![error]))?;
    let pipeline_semantic_sha256 =
        semantic_sha256(&merged.pipeline).map_err(|error| ValidationFailure(vec![error]))?;
    let loaded = match ports {
        Some(ports) if selected_only => load_source_read_with_ports(
            &merged.source_path,
            merged.pipeline.clone(),
            &mut DynHttp(ports.http),
            &mut DynSecrets(ports.secrets),
            &mut DynClock(ports.clock),
            ports.limits,
        )?,
        Some(ports) => load_source_execution_with_ports(
            &merged.source_path,
            merged.pipeline.clone(),
            &mut DynHttp(ports.http),
            &mut DynSecrets(ports.secrets),
            &mut DynClock(ports.clock),
            ports.limits,
        )?,
        None => load_source_execution(&merged.source_path, merged.pipeline.clone())?,
    };
    let selected_streams = loaded.plan.selected_stream_keys().len();
    let selections = merged
        .pipeline
        .get("streams")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let cursor_definition_sha256 = cursor_identity(&source_doc, &selections)
        .and_then(|digest| crate::validation::bind_source_identity(&merged.pipeline, digest))
        .unwrap_or_default();
    let mut plan = loaded.plan;
    let report = ValidationReport {
        manifest_policy: loaded.manifest_policy,
        applied_overlay: loaded.applied_overlay,
        source_type: merged.source_type.clone(),
        dynamic_source_origin: false,
        source_sha256: source_sha256.clone(),
        source_semantic_sha256: source_semantic_sha256.clone(),
        pipeline_sha256: merged.pipeline_sha256.clone(),
        pipeline_semantic_sha256: pipeline_semantic_sha256.clone(),
        destination_sha256: String::new(),
        destination_semantic_sha256: String::new(),
        cursor_definition_sha256,
        selected_streams,
        ignored_streams: loaded.ignored_streams,
    };
    plan.set_manifest_inputs(commit::ManifestInputs {
        schema_version: commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256,
        source_semantic_sha256,
        pipeline_sha256: merged.pipeline_sha256.clone(),
        pipeline_semantic_sha256,
        destination_sha256: String::new(),
        destination_semantic_sha256: String::new(),
        source_type: Some(merged.source_type.clone()),
        destination_type: String::new(),
        destination_bucket: String::new(),
        selected_streams,
        selected_stream_names: plan.selected_stream_keys().to_vec(),
        runtime_execution_id: None,
    });
    Ok(ValidatedConfiguration {
        report,
        plan,
        pipeline_id: loaded.pipeline_id,
        source_bytes: merged.source_bytes,
        pipeline_bytes: merged.pipeline_bytes,
        destination_bytes: Vec::new(),
        output_identity: mapping::OutputIdentity {
            schema: String::new(),
            format: String::new(),
        },
        destination_type: String::new(),
        commit_granularity: CommitGranularity::from_pipeline(&merged.pipeline),
        source_type: merged.source_type,
        external_destination: None,
        object_destination: None,
        resolver_secret_pins: loaded.resolver_secret_pins,
        resolver_report: loaded.resolver_report,
        resolver_elapsed: loaded.resolver_elapsed,
        pipeline_dir: None,
        normalized_config: Value::Null,
        file_sha256: None,
        stage_home: None,
        table_home: None,
        data_folder: None,
        stage_inputs: Vec::new(),
        write_parallelism: 1,
    })
}

/// One read of a Pipeline file.
#[derive(Clone)]
struct PipelineFile {
    /// The bytes as written.
    bytes: Vec<u8>,
    /// Their value, with the `extract` block lifted.
    value: Value,
    /// Whether they wrote the block.
    under_extract: bool,
}

/// A Pipeline document with its blocks merged.
struct Merged {
    /// The folder below `data/` the file gives its tables.
    data_folder: Option<String>,
    /// Whether that folder is one `source.alias` names.
    aliased: bool,
    source_type: String,
    /// Whether the Pipeline has a `destination` block. Without one the destination values below
    /// are empty and only the source side is read.
    has_destination: bool,
    destination_type: String,
    /// The manifest the `source` block names, unchanged.
    source_path: PathBuf,
    source_bytes: Vec<u8>,
    /// The merged values, canonical JSON, under a `.json` path for the parser.
    pipeline_path: PathBuf,
    pipeline_bytes: Vec<u8>,
    destination_path: PathBuf,
    destination_bytes: Vec<u8>,
    pipeline: Value,
    /// The digest of the Pipeline document's bytes as written, and that of the merged
    /// destination's bytes: a Pipeline has no Destination document to digest.
    pipeline_sha256: String,
    destination_sha256: String,
    /// The names the Pipeline writes under `destination.secrets`: where a diagnostic of the
    /// merged destination belongs in the document as written.
    destination_secrets: Vec<String>,
    /// The keys the file writes under `extract`, whose pointers name it; none for a file without
    /// the block.
    under_extract: &'static [&'static str],
    /// The pointer of the stage read in place whose own `destination` is the one loaded.
    stage_destination: Option<String>,
}

/// The document digests and adapter identity a load reports.
struct Identity {
    source_type: String,
    pipeline_sha256: String,
    destination_sha256: String,
}

impl Identity {
    fn of(composed: &Merged) -> Self {
        Self {
            source_type: composed.source_type.clone(),
            pipeline_sha256: composed.pipeline_sha256.clone(),
            destination_sha256: composed.destination_sha256.clone(),
        }
    }

    /// Report the Pipeline and Destination document bytes, not the merged bytes.
    fn apply(self, mut loaded: ValidatedConfiguration) -> ValidatedConfiguration {
        loaded.source_type = self.source_type.clone();
        loaded.report.source_type = self.source_type.clone();
        loaded.plan.set_source_type(self.source_type);
        loaded.report.pipeline_sha256 = self.pipeline_sha256.clone();
        loaded.report.destination_sha256 = self.destination_sha256.clone();
        let mut inputs = loaded.plan.manifest_inputs().clone();
        inputs.pipeline_sha256 = self.pipeline_sha256;
        inputs.destination_sha256 = self.destination_sha256;
        loaded.plan.set_manifest_inputs(inputs);
        loaded
    }
}

/// Whether a stage reads the source itself, as it is: a `view` or `files` source describes data at
/// rest. Any other source extracts, and a stage reads the Pipeline's committed view.
fn reads_in_place(source_type: &str) -> bool {
    matches!(source_type, "view" | "files")
}

/// Whether the stages of the Pipeline at `path` read its `source` as it is (a `view` or `files`
/// source), and not the Pipeline's own committed rows: the rule [`load_stage`] applies.
pub fn stage_reads_in_place(path: &Path) -> Result<bool, ValidationFailure> {
    Ok(reads_in_place(&read_pipeline(path, None)?.source_type))
}

/// The first stage a Pipeline writes in a map of stages: a `clyote-transform` one, else a `clyote enrich` one.
fn first_stage(pipeline: &Value) -> Option<(crate::transform::Tool, String)> {
    crate::transform::Tool::ALL.into_iter().find_map(|tool| {
        crate::transform::stages(pipeline, tool)
            .into_iter()
            .next()
            .map(|entry| (tool, entry.id.to_owned()))
    })
}

/// The most Pipeline files of a bundle the checks across files read.
const MAX_BUNDLE_PIPELINES: usize = 1024;

/// The other Pipeline files of the bundle of `path`, each with its path from the bundle: every
/// `pipelines/<name>.yaml` and `pipelines/<name>/pipeline.yaml`. A file that does not parse
/// is left to its own load.
fn bundle_pipelines(path: &Path) -> Vec<(String, Value)> {
    let Some(bundle) = bundle_root(path) else {
        return Vec::new();
    };
    let own = std::fs::canonicalize(path).ok();
    let mut files = Vec::new();
    for entry in std::fs::read_dir(bundle.join("pipelines"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let candidate = entry.path();
        let file = if candidate.is_dir() {
            candidate.join("pipeline.yaml")
        } else {
            candidate
        };
        let is_yaml = file
            .extension()
            .is_some_and(|extension| extension == "yaml" || extension == "yml");
        if is_yaml && file.is_file() && std::fs::canonicalize(&file).ok() != own {
            files.push(file);
        }
    }
    files.sort();
    files.truncate(MAX_BUNDLE_PIPELINES);
    files
        .into_iter()
        .filter_map(|file| {
            let value = read_file(&file).ok()?.value;
            (value.get("kind").and_then(Value::as_str) == Some("pipeline")).then(|| {
                let shown = file.strip_prefix(&bundle).unwrap_or(&file);
                (shown.display().to_string(), value)
            })
        })
        .collect()
}

fn read_pipeline(
    path: &Path,
    stage: Option<(crate::transform::Tool, &str)>,
) -> Result<Merged, ValidationFailure> {
    read_pipeline_from(path, read_file(path)?, stage)
}

/// The keys of `extract` a stage read in place takes from the file: its `output` and `limits` are
/// the stage's own.
const IN_PLACE_FIELDS: &[&str] = &[
    "source",
    "destination",
    "streams",
    "resources",
    "commit_granularity",
    "async_download_origins",
    "source_identity",
    "parallel",
];

/// [`read_pipeline`] for one read of the file.
fn read_pipeline_from(
    path: &Path,
    file: PipelineFile,
    stage: Option<(crate::transform::Tool, &str)>,
) -> Result<Merged, ValidationFailure> {
    let PipelineFile {
        bytes: pipeline_document,
        value: pipeline,
        under_extract,
    } = file;
    // A mapping of another kind, or of none, is not read as a Pipeline: the kind is the one
    // thing to say about it.
    if pipeline.is_object() && pipeline.get("kind").and_then(Value::as_str) != Some("pipeline") {
        return Err(ValidationFailure(vec![Diagnostic {
            code: "CLY-DOCUMENT-KIND-INVALID",
            document: "pipeline",
            path: "/kind".to_owned(),
            message: "Document kind is missing, unknown, or not the expected kind.",
            http_error: None,
        }]));
    }
    // The stages of a Pipeline are checked as written, and the extraction is read without them:
    // editing a stage must not change what identifies the extraction.
    let written = pipeline.clone();
    let (whole, in_place): (&'static [&str], &'static [&str]) = if under_extract {
        (EXTRACT_FIELDS, IN_PLACE_FIELDS)
    } else {
        (&[], &[])
    };
    // A stage read in place that names a destination of its own loads it as the Pipeline's.
    let own_destination = |tool: crate::transform::Tool, id: &str| {
        crate::transform::stages(&written, tool)
            .into_iter()
            .any(|entry| entry.id == id && entry.value.get("destination").is_some())
            .then(|| crate::transform::stage_pointer(tool, id))
    };
    let read = |extraction: Value, keys: &'static [&'static str], stage: Option<String>| {
        read_pipeline_blocks(path, &pipeline_document, extraction)
            .map(|mut merged| {
                merged.under_extract = keys;
                merged.data_folder = crate::raw_names::data_folder_of(&written);
                merged.aliased = ["/extract/source", "/source"].iter().any(|source| {
                    written.pointer(source).is_some_and(|source| {
                        source.get(crate::raw_names::SOURCE_ALIAS_FIELD).is_some()
                    })
                });
                merged.stage_destination.clone_from(&stage);
                merged
            })
            .map_err(|failure| {
                let failure = match &stage {
                    Some(stage) => written::in_stage(failure, stage),
                    None => failure,
                };
                written::authored(failure, keys)
            })
    };
    let merged = match stage {
        Some((tool, id)) => read(
            crate::transform::in_place(&written, tool, id).map_err(ValidationFailure)?,
            in_place,
            own_destination(tool, id),
        )?,
        None => {
            let mut extraction = pipeline;
            crate::transform::strip_stages(&mut extraction);
            let merged = read(extraction, whole, None)?;
            // A `view` or `files` source extracts nothing: its Pipeline is the companion of its
            // stages. It is read as its first stage, so that what is checked is something a tool
            // runs, and `clyote run` refuses it.
            match first_stage(&written).filter(|_| reads_in_place(&merged.source_type)) {
                Some((tool, id)) => read(
                    crate::transform::in_place(&written, tool, &id).map_err(ValidationFailure)?,
                    in_place,
                    own_destination(tool, &id),
                )?,
                None => merged,
            }
        }
    };
    let mut errors = Vec::new();
    crate::transform::check_stages(&written, Some(&merged.source_type), &mut errors);
    let written_as =
        serde_json::from_slice(&merged.destination_bytes).unwrap_or(serde_json::Value::Null);
    crate::transform::check_replacements(&written, &merged.source_type, &written_as, &mut errors);
    check_stage_destinations(&written, &mut errors);
    if first_stage(&written).is_some() {
        let view = (merged.source_type == "view")
            .then(|| parse_document(&merged.source_bytes, "source", &merged.source_path).ok())
            .flatten();
        crate::transform::check_bundle(
            &written,
            view.as_ref().and_then(|view| view.get("origin")),
            &bundle_pipelines(path),
            &mut errors,
        );
    }
    if errors.is_empty() {
        Ok(merged)
    } else {
        Err(ValidationFailure(errors))
    }
}

/// The source side of a Pipeline document, for a command that reads the source and annotates its
/// manifest: the manifest file the Pipeline names, and the merged pipeline the source loader
/// takes (the selection with the source's `config`, `secrets` and `network`). The document goes
/// through the same reading as [`load_pipeline`], so its values are checked against both
/// `config_schema`s before anything is contacted.
pub fn read_pipeline_source(path: &Path) -> Result<(PathBuf, Value), ValidationFailure> {
    let merged = read_pipeline(path, None)?;
    Ok((merged.source_path, merged.pipeline))
}

/// A Pipeline with `source` and `destination` blocks: both manifests are resolved by id, and the
/// blocks are merged into the pipeline and destination values.
fn read_pipeline_blocks(
    path: &Path,
    pipeline_document: &[u8],
    pipeline: Value,
) -> Result<Merged, ValidationFailure> {
    let ids = check_pipeline_blocks(&pipeline).map_err(ValidationFailure)?;
    // The blocks are read through the one resolver the MCP server confines paths with, so the load
    // and the confinement follow the same bundle and catalog rules.
    let resolved = resolve_pipeline_blocks(path, &pipeline);
    // A published version the project does not hold is brought, and one that it holds is checked.
    if let crate::official::SourceName::Official(official) =
        crate::official::source_name(&ids.source)
        && let Some(bundle) = bundle_root(path)
    {
        crate::official::ensure(&bundle, &official).map_err(|d| ValidationFailure(vec![d]))?;
    }
    let manifest = existing_source_manifest(
        resolved
            .as_ref()
            .and_then(|blocks| blocks.source_manifest_path.clone()),
    )
    .map_err(|d| ValidationFailure(vec![d]))?;
    let source_bytes = read_config_file(&manifest, "source")?;
    let source_type = source_type_of_manifest(&source_bytes, &manifest)?;
    let destination = match &ids.destination {
        Some(id) => Some(destination_manifest(id).map_err(|d| ValidationFailure(vec![d]))?),
        None => None,
    };
    check_block_values(
        &pipeline,
        &ids,
        &source_bytes,
        &manifest,
        destination
            .as_ref()
            .map(|(schema, connector)| (schema, connector.as_str())),
    )?;
    // Where this Pipeline's secrets may come from besides the environment. Only a Pipeline read
    // from a file says so: a document built in memory is read with the folder of the one the
    // person named.
    crate::secrets::dotenv::pipeline_of(bundle_root(path).as_deref(), path);
    crate::settings::keep(crate::settings::of_pipeline(path)?);
    let destination_type = destination.map(|(_, connector)| {
        resolved
            .and_then(|blocks| blocks.destination_type)
            .unwrap_or(connector)
    });
    merged_from_blocks(
        path,
        pipeline_document,
        pipeline,
        source_type,
        manifest,
        source_bytes,
        destination_type,
    )
}

/// The merged values of a Pipeline with blocks, once both manifests are in hand.
fn merged_from_blocks(
    path: &Path,
    pipeline_document: &[u8],
    pipeline: Value,
    source_type: String,
    source_path: PathBuf,
    source_bytes: Vec<u8>,
    destination_type: Option<String>,
) -> Result<Merged, ValidationFailure> {
    let has_destination = destination_type.is_some();
    let destination_type = destination_type.unwrap_or_default();
    let mut merged = merge_pipeline_blocks(&pipeline, &destination_type);
    super::destination_settings::default_settings(&pipeline, Some(path), &mut merged.destination);
    if has_destination && let Some(settings) = crate::settings::of_pipeline(path)? {
        settings.apply_to_destination(&destination_type, &mut merged.destination);
    }
    let destination_bytes = canonical(&merged.destination)?;
    crate::secrets::dotenv::destination(&destination_type, merged.destination.get("control"));
    // The destination's own document does not exist: its relative `path` of a local destination
    // binds to the Pipeline's directory.
    let directory = path.parent().unwrap_or_else(|| Path::new("."));
    Ok(Merged {
        data_folder: None,
        aliased: false,
        source_type,
        has_destination,
        destination_type,
        source_path,
        source_bytes,
        pipeline_path: path.with_extension("json"),
        pipeline_bytes: canonical(&merged.pipeline)?,
        destination_path: directory.join("destination.json"),
        destination_sha256: if has_destination {
            sha256(&destination_bytes)
        } else {
            String::new()
        },
        destination_bytes,
        pipeline: merged.pipeline,
        pipeline_sha256: sha256(pipeline_document),
        destination_secrets: destination_secret_names(&pipeline),
        under_extract: &[],
        stage_destination: None,
    })
}

/// Load a Pipeline with blocks that is built in memory, with the document of its source family
/// attached: no file is read and no manifest is resolved by id. The destination block names the
/// adapter that writes it, by type, as the destination manifest of a bundle does.
///
/// This is the entry of a tool that derives tables from another Pipeline's rows (`clyote-transform`, `clyote enrich`):
/// each output table is one Pipeline built as a value, and the family document is the one the
/// source adapter compiles. The values are those of the Pipeline; no `config_schema` is read,
/// because the Pipeline that holds them was checked when it was loaded.
pub fn load_pipeline_with_family(
    pipeline: &[u8],
    pipeline_path: &Path,
    family: &[u8],
    family_path: &Path,
    source_type: &str,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let value = parse_document(pipeline, "pipeline", pipeline_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let ids = check_pipeline_blocks(&value).map_err(ValidationFailure)?;
    if !sources::supports(source_type) || source_type == SourceType::API.as_str() {
        return Err(ValidationFailure(vec![diagnostic(
            "CLY-MANIFEST-LOADING-UNSUPPORTED",
            "pipeline",
            "/source/manifest",
            "Only a registered source type loads from a Pipeline in memory.",
        )]));
    }
    let merged = merged_from_blocks(
        pipeline_path,
        pipeline,
        value,
        source_type.to_owned(),
        family_path.to_path_buf(),
        family.to_vec(),
        ids.destination,
    )?;
    require_destination(&merged)?;
    let written = written_of(&merged);
    load_registered(merged).map_err(|failure| written.locate(failure))
}

/// Load the Pipeline a companion reads: the stage `wanted` (the only stage of the tool when none
/// is named) of the Pipeline document at `path`.
///
/// A Pipeline that holds no stage of the tool loads as [`load_pipeline`] loads it. Otherwise it
/// loads as the extraction loads, and the stage is rebuilt from it: the stage's id replaces the Pipeline's, and the
/// Pipeline a stage reads is its own committed view (a `view` source over the id, the store and the
/// prefix of the Pipeline), or the source itself when that is a `view` or `files` source. The
/// loaded configuration is equal to the one the separate companion Pipeline gave, so the state a
/// companion keeps (its pointer, its outputs, its runs) is the same.
pub fn load_stage(
    path: &Path,
    tool: crate::transform::Tool,
    wanted: Option<&str>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    // The file is read once: the stages, what is loaded and the digest a pin is compared with are
    // those of the same bytes.
    let document = read_file(path)?;
    let file_sha256 = sha256(&document.bytes);
    let of_file = |mut loaded: ValidatedConfiguration| {
        loaded.file_sha256 = Some(file_sha256.clone());
        loaded
    };
    let raw = document.value.clone();
    let read = |stage| read_pipeline_from(path, document.clone(), stage);
    let entries = crate::transform::stages(&raw, tool);
    crate::transform::note_stage(tool, None);
    let not_found = |code: &'static str| {
        ValidationFailure(vec![diagnostic(
            code,
            "pipeline",
            format!("/{}", tool.key()),
            if code == "CLY-STAGE-REQUIRED" {
                "The Pipeline holds several stages of this tool: name one as PIPELINE.STAGE."
            } else {
                "The Pipeline holds no such stage."
            },
        )])
    };
    // A Pipeline without a block is loaded as it is: the caller reports that it has no stage.
    if entries.is_empty() {
        let loaded = load_read(read(None)?, LoadScope::All, None)?;
        return match wanted {
            Some(_) => Err(not_found("CLY-STAGE-NOT-FOUND")),
            None => Ok(of_file(loaded)),
        };
    }
    let entry = crate::transform::select(&raw, tool, wanted).map_err(not_found)?;
    let id = entry.id.to_owned();
    crate::transform::note_stage(tool, Some(&id));
    let remap = |errors| ValidationFailure(crate::transform::remap_all(tool, &id, errors));
    if reads_in_place(&read(None)?.source_type) {
        // The Pipeline publishes no stream of its own: only its stages take folders.
        let raw_path = raw
            .pointer("/output/raw_path")
            .or_else(|| raw.get("id"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let home = stage_home(&raw, tool, &id, raw_path.to_owned(), Vec::new());
        return read(Some((tool, &id)))
            .and_then(|merged| load_read(merged, LoadScope::All, None))
            .map(of_file)
            .map(|mut loaded| {
                loaded.stage_home = Some(home);
                loaded
            })
            .map_err(|failure| remap(failure.0));
    }
    let extraction = read(None)?;
    // Of the companion's values only the destination is the file's own: the rest is rebuilt from
    // the stage. It is the stage's when it names one, else the extraction's.
    let own_block = entry.value.get("destination");
    let own_pointer = own_block.map(|_| crate::transform::stage_pointer(tool, &id));
    let under_extract: &[&str] = if document.under_extract {
        &["destination"]
    } else {
        &[]
    };
    let destination_path = extraction.destination_path.clone();
    let source_folder = extraction.data_folder.clone();
    let loaded = load_read(extraction, LoadScope::All, None)?;
    let mut merged: Value = serde_json::from_slice(&loaded.pipeline_bytes)
        .map_err(|_| not_found("CLY-STAGE-NOT-FOUND"))?;
    for tool in crate::transform::Tool::ALL {
        if let Some(stages) = raw.get(tool.key()) {
            merged[tool.key()] = stages.clone();
        }
    }
    // The loaded bytes keep a relative setting as written unless something else wrote them again,
    // and a stage reads its origin from the resolved one, as the extraction writes it.
    let destination = super::destination_settings::parse_destination(
        &loaded.destination_bytes,
        &destination_path,
    )
    .map_err(|_| not_found("CLY-STAGE-NOT-FOUND"))?;
    let resolve = |block: &Value, pointer: &str| {
        stage_destination(&raw, block, &destination_path)
            .map_err(|failure| written::in_stage(failure, pointer))
    };
    // What the stage writes to: its own destination, else the extraction's.
    let own = own_block
        .zip(own_pointer.as_deref())
        .map(|(block, pointer)| resolve(block, pointer))
        .transpose()?;
    // Each input is read from the store it was written to, which may be another stage's, under the
    // prefix it was written with. The merged values hold no `output`, so both come from the file.
    let origin = crate::transform::origin_of_stage(&raw, tool, &id);
    let written_to = origin
        .destination
        .map(|(pointer, block)| resolve(block, &pointer))
        .transpose()?;
    let read_from = written_to.as_ref().unwrap_or(&destination);
    let target = own.as_ref().unwrap_or(&destination);
    // The tables of a stage lie in `data/<step>/<source>/`; in a `path` of its own as written,
    // and in a `path` it shares with the Pipeline below the step.
    let step = if tool == crate::transform::Tool::Transform {
        crate::raw_names::TRANSFORMED_STEP
    } else {
        crate::raw_names::ENRICHED_STEP
    };
    let written_raw_path = crate::destinations::destination_document(&loaded.destination_bytes)
        .is_some_and(|destination| destination.get(crate::raw_names::RAW_PATH_FIELD).is_some());
    let folder = match crate::destinations::tables_path(target) {
        Some(path) if own.is_some() => path,
        Some(path) => {
            if loaded
                .raw_names()
                .values()
                .any(|name| name.eq_ignore_ascii_case(step))
            {
                return Err(remap(vec![diagnostic(
                    "CLY-DESTINATION-PATH-INVALID",
                    "destination",
                    "/path",
                    "A stream whose folder is named as a step would hold the stage's tables: give it another raw_name.",
                )]));
            }
            format!("{path}/{step}")
        }
        None => crate::raw_names::step_folder(
            step,
            &source_folder
                .filter(|_| !written_raw_path)
                .unwrap_or_else(|| loaded.raw_path()),
        ),
    };
    let home = stage_home(
        &raw,
        tool,
        &id,
        folder,
        loaded.raw_names().into_values().collect(),
    );
    let replacement = (tool == crate::transform::Tool::Transform
        && crate::transform::replaces_tables(entry.value))
    .then(|| crate::transform::Replacement {
        refuse_empty: target
            .get("reject_empty_overwrite")
            .and_then(Value::as_bool)
            .unwrap_or(true),
    });
    let companion =
        crate::transform::companion(&merged, read_from, origin.prefix, target, tool, &id)
            .map_err(remap)?;
    let destination_type = own
        .as_ref()
        .and_then(|own| own.get("type"))
        .and_then(Value::as_str)
        .map_or_else(|| loaded.destination_type.clone(), str::to_owned);
    let mut pipeline = companion.pipeline;
    pipeline["source"] = json!({"manifest": "clyote-view"});
    let mut config = companion
        .destination
        .as_object()
        .cloned()
        .unwrap_or_default();
    for key in ["api_version", "kind", "id", "type"] {
        config.remove(key);
    }
    pipeline["destination"] = json!({"manifest": destination_type, "config": config});
    let origin = canonical(&companion.origin)?;
    let pipeline = canonical(&pipeline)?;
    // An output without a schema takes its columns from the SQL, which is planned over these.
    let written = if tool == crate::transform::Tool::Transform && lacks_schema(entry.value) {
        stage_inputs(path, tool, &id)
    } else {
        Vec::new()
    };
    load_pipeline_with_family(
        &pipeline,
        path,
        &origin,
        &path.with_file_name("origin.yaml"),
        "view",
    )
    .map(|mut loaded| {
        loaded.stage_inputs = written;
        // A replacement is made of the whole of every input, so the run reads them from their
        // start and not from where the last one stopped.
        if let Some(replacement) = replacement {
            loaded.plan.set_replacement(replacement);
            loaded
                .plan
                .read_from(Some(std::collections::BTreeMap::new()));
        }
        loaded.stage_home = Some(home);
        of_file(loaded)
    })
    .map_err(|failure| {
        let failure = ValidationFailure(crate::transform::remap_all(tool, &id, failure.0));
        match &own_pointer {
            Some(pointer) => written::in_stage(failure, pointer),
            None => written::authored(failure, under_extract),
        }
    })
}

/// Whether an output of the stage names no `schema`.
fn lacks_schema(stage: &Value) -> bool {
    stage
        .get("outputs")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(serde_json::Map::values)
        .any(|output| output.get("schema").is_none())
}

/// Where the tables of the stage `id` of `tool` are published: beside the folders of the
/// Pipeline's `streams` under `raw_path`, unless a stream or a table of another stage of `file`
/// takes the name.
fn stage_home(
    file: &Value,
    tool: crate::transform::Tool,
    id: &str,
    raw_path: String,
    streams: Vec<String>,
) -> crate::raw_names::StageHome {
    let mut taken = streams;
    let mut own = Vec::new();
    for other in crate::transform::Tool::ALL {
        for entry in crate::transform::stages(file, other) {
            let tables = entry
                .value
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flat_map(serde_json::Map::keys)
                .map(|table| crate::raw_names::default_raw_name(None, table));
            if other == tool && entry.id == id {
                own.extend(tables);
            } else {
                taken.extend(tables);
            }
        }
    }
    crate::raw_names::StageHome::new(raw_path, id, taken, own)
}

/// Checks the `destination` each stage names: the shape and values of a Pipeline's `destination`
/// block, and a type a stage writes to.
fn check_stage_destinations(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    for tool in crate::transform::Tool::ALL {
        for entry in crate::transform::stages(pipeline, tool) {
            if entry.value.get("destination").is_none() {
                continue;
            }
            let pointer = crate::transform::stage_pointer(tool, entry.id);
            errors.extend(
                stage_destination_problems(pipeline, entry.value)
                    .into_iter()
                    .map(|mut problem| {
                        problem.path = format!("{pointer}{}", problem.path);
                        problem
                    }),
            );
        }
    }
}

/// What is wrong with the `destination` of `stage`, at pointers below the stage.
fn stage_destination_problems(pipeline: &Value, stage: &Value) -> Vec<Diagnostic> {
    let (id, found) = check_destination_block(stage);
    let Some(id) = id.filter(|_| found.is_empty()) else {
        return found;
    };
    let (manifest, connector) = match destination_manifest(&id) {
        Ok(known) => known,
        Err(unknown) => return vec![unknown],
    };
    if !crate::transform::writes_to(&connector) {
        return vec![diagnostic(
            "CLY-STAGE-DESTINATION-UNSUPPORTED",
            "pipeline",
            "/destination/manifest",
            "A stage writes its outputs to an object store or a local destination: name gcs or local.",
        )];
    }
    let Some(schema) = manifest.get("config_schema") else {
        return Vec::new();
    };
    let empty = serde_json::Map::new();
    let part = |key: &str| {
        stage
            .pointer(&format!("/destination/{key}"))
            .and_then(Value::as_object)
            .unwrap_or(&empty)
    };
    super::values::check_values(
        &id,
        schema,
        super::values::ValueRole::Destination,
        &super::destination_settings::with_defaults(pipeline, &connector, part("config")),
        part("secrets"),
    )
}

/// The merged values of the `destination` block of a stage, a relative setting of which is
/// resolved against the folder of `document_path` as the extraction's is.
fn stage_destination(
    whole: &Value,
    block: &Value,
    document_path: &Path,
) -> Result<Value, ValidationFailure> {
    let manifest = block
        .get("manifest")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let (_, connector) =
        destination_manifest(manifest).map_err(|unknown| ValidationFailure(vec![unknown]))?;
    let pipeline = json!({"destination": block});
    let mut destination = merge_pipeline_blocks(&pipeline, &connector).destination;
    // A stage is written by its Pipeline, so a default of the destination is that Pipeline's.
    super::destination_settings::default_settings(whole, Some(document_path), &mut destination);
    if let Some(settings) = crate::settings::of_pipeline(document_path)? {
        settings.apply_to_destination(&connector, &mut destination);
    }
    crate::secrets::dotenv::destination(&connector, destination.get("control"));
    let bytes = canonical(&destination)?;
    super::destination_settings::parse_destination(&bytes, document_path).map_err(|failure| {
        written::Written::of(&Value::Null)
            .with_blocks(destination_secret_names(&pipeline))
            .locate(failure)
    })
}

/// What a stage reads under one name, as far as its Pipeline says offline.
#[derive(Clone, Debug, PartialEq)]
pub struct StageInput {
    /// The name the stage reads the input under.
    pub relation: String,
    /// The stream's name where it was committed.
    pub stream: String,
    /// The Pipeline, or the output `<stage>--<table>`, that committed it, when that is not the
    /// stage's own Pipeline.
    pub pipeline: Option<String>,
    /// The schema of the rows the input is committed with, control columns included; `None` when
    /// only a run can know it.
    pub format_schema: Option<Value>,
}

/// The inputs of the stage `id` of `tool` in the Pipeline at `path`, each with the columns the
/// same document gives it: a stream of the extraction from its manifest and output schema, and an
/// output of another stage from that stage's declared schema. Offline; empty for a Pipeline that
/// cannot be read, whose load reports why.
#[must_use]
pub fn stage_inputs(path: &Path, tool: crate::transform::Tool, id: &str) -> Vec<StageInput> {
    let Ok(PipelineFile { value: raw, .. }) = read_file(path) else {
        return Vec::new();
    };
    let inputs = crate::transform::inputs_of(&raw, tool, id);
    let extraction = inputs
        .iter()
        .any(|input| input.pipeline.is_none())
        .then(|| load_pipeline(path, LoadScope::All, None).ok())
        .flatten()
        .filter(|loaded| !reads_in_place(&loaded.source_type));
    inputs
        .into_iter()
        .map(|input| {
            let format_schema = match &input.pipeline {
                None => extraction
                    .as_ref()
                    .and_then(|loaded| committed_schema(loaded, &input.stream)),
                Some(named) => stage_output_schema(&raw, named),
            };
            StageInput {
                relation: input.relation,
                stream: input.stream,
                pipeline: input.pipeline,
                format_schema,
            }
        })
        .collect()
}

/// The schema the rows of `stream` are written with by the loaded extraction.
fn committed_schema(loaded: &ValidatedConfiguration, stream: &str) -> Option<Value> {
    let selected = loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .find(|selected| {
            serde_json::from_str::<(Option<String>, String)>(&selected.stream_key)
                .is_ok_and(|(_, name)| name == stream)
        })?;
    loaded
        .plan
        .mapper_of(selected.source_index)
        .map(|mapper| mapper.format_schema().clone())
}

/// The schema the rows of the output `named`, `<stage>--<table>` of `pipeline`, are written with,
/// when the stage declares it.
fn stage_output_schema(pipeline: &Value, named: &str) -> Option<Value> {
    let (stage, table) = named.rsplit_once("--")?;
    let schema = crate::transform::Tool::ALL
        .into_iter()
        .flat_map(|tool| crate::transform::stages(pipeline, tool))
        .find(|entry| entry.id == stage)?
        .value
        .pointer(&format!(
            "/outputs/{}/schema",
            crate::documents::pointer_segment(table)
        ))?;
    crate::mapping::Mapper::compile_with_metadata(schema, "parquet")
        .ok()
        .map(|mapper| mapper.format_schema().clone())
}

/// The value check for both blocks, and the two defects a native manifest can have in
/// its `config_schema`. It runs on every load of a Pipeline, so a hand-edited Pipeline cannot
/// pass around the check made at creation.
fn check_block_values(
    pipeline: &Value,
    ids: &crate::documents::BlockManifests,
    source_bytes: &[u8],
    source_path: &Path,
    destination: Option<(&Value, &str)>,
) -> Result<(), ValidationFailure> {
    let mut found = Vec::new();
    // A native manifest and a family document both carry `config_schema`; only the manifest has
    // templates that read it.
    if let Ok(source) = parse_document(source_bytes, "source", source_path) {
        if let Some(schema) = source.get("config_schema") {
            found.extend(super::values::check_config_schema_closed(schema));
        }
        if source.get("kind").and_then(Value::as_str) == Some("manifest") {
            found.extend(super::values::check_config_keys_declared(&source));
        }
    }
    let mut blocks = vec![(super::values::ValueRole::Source, &ids.source, "source")];
    if let Some(id) = &ids.destination {
        blocks.push((super::values::ValueRole::Destination, id, "destination"));
    }
    for (role, id, block) in blocks {
        let manifest = match role {
            super::values::ValueRole::Source => {
                parse_document(source_bytes, "source", source_path).ok()
            }
            super::values::ValueRole::Destination => destination.map(|(schema, _)| schema.clone()),
        };
        let Some(schema) = manifest.as_ref().and_then(|m| m.get("config_schema")) else {
            continue;
        };
        let empty = serde_json::Map::new();
        let part = |key: &str| {
            pipeline
                .pointer(&format!("/{block}/{key}"))
                .and_then(Value::as_object)
                .unwrap_or(&empty)
        };
        // The manifest's `config_normalization` runs first, so the check sees the config a run
        // reads. A rule that cannot be applied is reported by the load that applies it.
        let mut config = part("config").clone();
        let mut secrets = part("secrets").clone();
        // A destination with a reason to refuse a `control` block says it, instead of calling
        // the block a setting it does not know.
        if role == super::values::ValueRole::Destination
            && let Some((_, connector)) = destination
            && let Some(reason) = crate::destinations::control_block_refusal(
                connector,
                config.keys().chain(secrets.keys()),
            )
        {
            for field in [
                crate::destinations::CONTROL_FIELD,
                crate::destinations::CONTROL_SECRET_FIELD,
            ] {
                config.remove(field);
                secrets.remove(field);
            }
            found.push(crate::diagnostics::diagnostic(
                crate::destinations::CONTROL_NOT_TAKEN,
                "pipeline",
                "/destination/config/control",
                reason,
            ));
        }
        let normalized = match (role, manifest.as_ref()) {
            (super::values::ValueRole::Source, Some(manifest))
                if manifest.get("config_normalization").is_some() =>
            {
                match super::normalized::normalize_block(manifest, &config, &secrets) {
                    Some(config) => Some(config),
                    None => continue,
                }
            }
            (super::values::ValueRole::Destination, _) => destination.map(|(_, connector)| {
                super::destination_settings::with_defaults(pipeline, connector, &config)
            }),
            _ => None,
        };
        found.extend(super::values::check_values(
            crate::official::id_of(id),
            schema,
            role,
            normalized.as_ref().unwrap_or(&config),
            &secrets,
        ));
    }
    if found.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(found))
    }
}

/// The directory that holds `manifests/` and `pipelines/`: the parent of the nearest directory
/// named `pipelines` above the Pipeline file.
pub(crate) fn bundle_root(pipeline: &Path) -> Option<PathBuf> {
    let absolute = std::path::absolute(pipeline).ok()?;
    absolute
        .parent()?
        .ancestors()
        .find(|directory| {
            directory
                .file_name()
                .is_some_and(|name| name == "pipelines")
        })?
        .parent()
        .map(Path::to_path_buf)
}

/// The resolved source manifest path and destination type of a block-form Pipeline document.
/// Shared by execution loading (`read_pipeline_blocks`) and MCP confinement so both follow the
/// exact same bundle and catalog resolution rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPipelineBlocks {
    pub source_manifest_path: Option<PathBuf>,
    pub destination_type: Option<String>,
}

/// Resolve a block-form Pipeline document's source manifest path
/// (`<bundle>/manifests/<id>/manifest.yaml`) and destination type (from the compiled destination
/// catalog). Returns `None` when neither `source` nor `destination` is an object block.
pub fn resolve_pipeline_blocks(
    pipeline_path: &Path,
    pipeline: &Value,
) -> Option<ResolvedPipelineBlocks> {
    let source_block = pipeline.get("source").and_then(Value::as_object);
    let destination_block = pipeline.get("destination").and_then(Value::as_object);
    if source_block.is_none() && destination_block.is_none() {
        return None;
    }
    let source_manifest_path = source_block
        .and_then(|block| block.get("manifest"))
        .and_then(Value::as_str)
        .and_then(|id| resolve_source_manifest_path(pipeline_path, id));
    let destination_type = destination_block
        .and_then(|block| block.get("manifest"))
        .and_then(Value::as_str)
        .map(|id| {
            destinations::catalog_entry(id)
                .map(|entry| entry.connector)
                .unwrap_or_else(|| id.to_owned())
        });
    Some(ResolvedPipelineBlocks {
        source_manifest_path,
        destination_type,
    })
}

/// `<bundle>/manifests/<id>/manifest.yaml` for a source manifest id, and
/// `<bundle>/manifests/official/<id>/<version>/manifest.yaml` for a published version, without
/// checking existence.
pub(super) fn resolve_source_manifest_path(pipeline: &Path, id: &str) -> Option<PathBuf> {
    let bundle = bundle_root(pipeline)?;
    if let crate::official::SourceName::Official(official) = crate::official::source_name(id) {
        return Some(bundle.join(official.manifest()));
    }
    Some(bundle.join("manifests").join(id).join("manifest.yaml"))
}

/// The source manifest the resolver named, as a regular readable file.
fn existing_source_manifest(resolved: Option<PathBuf>) -> Result<PathBuf, Diagnostic> {
    let Some(manifest) = resolved else {
        return Err(diagnostic(
            "CLY-PIPELINE-BUNDLE-MISSING",
            "pipeline",
            "",
            "A Pipeline document lives in a folder named pipelines, beside the manifests folder that holds its manifest.",
        ));
    };
    let readable = crate::candidate::held(&manifest).is_some()
        || std::fs::metadata(&manifest).is_ok_and(|metadata| metadata.is_file())
            && std::fs::File::open(&manifest).is_ok();
    if !readable {
        let expected = "No manifest has this id: expected manifests/<id>/manifest.yaml beside the pipelines folder.";
        let message = held_published(&manifest).map_or(expected, |official| {
            crate::dynamic_message(
                format!(
                    "No manifest has this id: the project holds the published `{}`, which a Pipeline names as `{}`.",
                    official.id,
                    official.key()
                ),
                expected,
            )
        });
        return Err(diagnostic(
            "CLY-MANIFEST-NOT-FOUND",
            "pipeline",
            "/source/manifest",
            message,
        ));
    }
    Ok(manifest)
}

/// The newest published version the project holds of the id that `manifest`, the path
/// `<bundle>/manifests/<id>/manifest.yaml`, was looked for under.
fn held_published(manifest: &Path) -> Option<crate::official::Official> {
    let folder = manifest.parent()?;
    let id = folder.file_name()?.to_str()?;
    let versions = folder.parent()?.join(crate::official::FOLDER).join(id);
    std::fs::read_dir(versions)
        .ok()?
        .flatten()
        .filter(|entry| entry.path().join("manifest.yaml").is_file())
        .filter_map(|entry| {
            let version = entry.file_name().into_string().ok()?;
            let numbers: Vec<u64> = version
                .split('.')
                .map(str::parse)
                .collect::<Result<_, _>>()
                .ok()?;
            Some((numbers, version))
        })
        .max()
        .map(|(_, version)| crate::official::Official {
            id: id.to_owned(),
            version,
        })
}

/// The destination manifest compiled into this binary under `id`, with the destination type it
/// describes. A destination that a caller of the library registered under `id` without a manifest
/// in the catalog declares no `config_schema`, so its values reach its own validation as written.
fn destination_manifest(id: &str) -> Result<(Value, String), Diagnostic> {
    if let Some(entry) = destinations::catalog_entry(id) {
        return Ok((entry.manifest, entry.connector));
    }
    if destinations::registered(id).is_some() {
        return Ok((Value::Null, id.to_owned()));
    }
    Err(diagnostic(
        "CLY-MANIFEST-NOT-FOUND",
        "pipeline",
        "/destination/manifest",
        "No destination has this id: destinations are compiled into the binary.",
    ))
}

/// The source type the manifest's `kind` selects: `kind: manifest` selects the built-in HTTP source,
/// and so does a document that declares none, which is refused unless it is a Clyote manifest; any
/// other kind is the document of a registered source family. A manifest that does not parse is left
/// to the loader of its type, which reports it.
fn source_type_of_manifest(bytes: &[u8], path: &Path) -> Result<String, ValidationFailure> {
    let unsupported = || {
        ValidationFailure(vec![diagnostic(
            "CLY-SOURCE-TYPE-UNSUPPORTED",
            "pipeline",
            "/source/manifest",
            "Selected source type is not registered in this build.",
        )])
    };
    let document = parse_document(bytes, "source", path).ok();
    let kind = document.as_ref().and_then(|manifest| {
        manifest
            .get("kind")
            .and_then(Value::as_str)
            .map(str::to_owned)
    });
    match kind.as_deref() {
        None | Some("manifest") => {
            // Only Clyote manifests run: the refusal comes before anything else of the load.
            if let Some(document) = &document {
                crate::adapters::require_clyote_manifest(document)
                    .map_err(|error| ValidationFailure(vec![error]))?;
            }
            match crate::adapters::source_not_compiled() {
                Some(message) => Err(ValidationFailure(vec![
                    crate::adapters::not_compiled_diagnostic(
                        "pipeline",
                        "/source/manifest",
                        message,
                    ),
                ])),
                None => Ok(SourceType::API.as_str().to_owned()),
            }
        }
        Some(kind) => sources::source_type_of_document_kind(kind)
            .map(str::to_owned)
            .ok_or_else(unsupported),
    }
}

/// A registered source family: its configuration is checked, then its own loader runs.
fn load_registered(composed: Merged) -> Result<ValidatedConfiguration, ValidationFailure> {
    validate_registered_configuration(&composed.source_type, &composed.pipeline)?;
    source_family::load_registered_source(
        &composed.source_path,
        &composed.source_type,
        composed.source_bytes,
        &composed.pipeline_path,
        composed.pipeline_bytes,
        &composed.destination_path,
        || Ok(composed.destination_bytes),
        &composed.destination_type,
    )
}

/// The check of a registered source's `config` against the adapter's own specification.
fn validate_registered_configuration(
    source_type: &str,
    pipeline: &Value,
) -> Result<(), ValidationFailure> {
    let config = pipeline
        .get("config")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let secret_reference_keys = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default();
    let diagnostics = sources::validate_configuration(source_type, &config, &secret_reference_keys);
    if diagnostics.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(diagnostics))
    }
}

fn read_file(path: &Path) -> Result<PipelineFile, ValidationFailure> {
    let bytes = read_config_file(path, "pipeline")?;
    let (value, under_extract) =
        parse_pipeline(&bytes, path).map_err(|error| ValidationFailure(vec![error]))?;
    Ok(PipelineFile {
        bytes,
        value,
        under_extract,
    })
}

/// The merged document as JSON bytes for the loader. `serde_json` keeps every number
/// exactly (the canonicalizer writes numbers as `f64`, which would round an integer above 2^53),
/// and keys stay sorted because the crate does not enable `preserve_order`.
fn canonical(value: &Value) -> Result<Vec<u8>, ValidationFailure> {
    serde_json::to_vec(value).map_err(|_| {
        ValidationFailure(vec![diagnostic(
            "CLY-DOCUMENT-CANONICALIZATION",
            "configuration",
            "",
            "Document cannot be represented as canonical JSON.",
        )])
    })
}

#[cfg(test)]
#[path = "../../tests/unit/load/pipeline_document/tests.rs"]
mod tests;

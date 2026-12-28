//! A stage of a Pipeline, loaded as the Pipeline its companion reads.
use super::*;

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
        let merged = read(Some((tool, &id)))?;
        let source_folder = merged.data_folder.clone();
        let loaded = load_read(merged, LoadScope::All, None).map_err(|failure| remap(failure.0))?;
        let destination = crate::destinations::destination_document(&loaded.destination_bytes)
            .unwrap_or_default();
        let raw_path = raw
            .pointer("/output/raw_path")
            .or_else(|| raw.get("id"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let folder = tables_folder(
            tool,
            &destination,
            entry.value.get("destination").is_some(),
            &Default::default(),
            source_folder,
            raw_path,
            &loaded.destination_bytes,
        )
        .map_err(|problem| remap(vec![problem]))?;
        let home = stage_home(&raw, tool, &id, folder, Vec::new());
        let mut loaded = of_file(loaded);
        loaded.stage_home = Some(home);
        return Ok(loaded);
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
    let folder = tables_folder(
        tool,
        target,
        own.is_some(),
        &loaded.raw_names(),
        source_folder,
        &loaded.raw_path(),
        &loaded.destination_bytes,
    )
    .map_err(|problem| remap(vec![problem]))?;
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
pub(super) fn lacks_schema(stage: &Value) -> bool {
    stage
        .get("outputs")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(serde_json::Map::values)
        .any(|output| output.get("schema").is_none())
}

/// The folder that holds the tables of a stage of `tool` which writes to `target`: in a `path`
/// of its own as written, in a `path` it shares with the Pipeline below the step, else
/// `data/<step>/<source>/`, with the raw path for the source where one is written.
fn tables_folder(
    tool: crate::transform::Tool,
    target: &Value,
    own: bool,
    streams: &std::collections::BTreeMap<String, String>,
    source_folder: Option<String>,
    raw_path: &str,
    destination: &[u8],
) -> Result<String, Diagnostic> {
    let step = if tool == crate::transform::Tool::Transform {
        crate::raw_names::TRANSFORMED_STEP
    } else {
        crate::raw_names::ENRICHED_STEP
    };
    match crate::destinations::tables_path(target) {
        Some(path) if own => Ok(path),
        Some(path) => {
            if streams.values().any(|name| name.eq_ignore_ascii_case(step)) {
                return Err(diagnostic(
                    "CLY-DESTINATION-PATH-INVALID",
                    "destination",
                    "/path",
                    "A stream whose folder is named as a step would hold the stage's tables: give it another raw_name.",
                ));
            }
            Ok(format!("{path}/{step}"))
        }
        None => {
            let written =
                crate::destinations::destination_document(destination).is_some_and(|destination| {
                    destination.get(crate::raw_names::RAW_PATH_FIELD).is_some()
                });
            let name = source_folder
                .filter(|_| !written)
                .unwrap_or_else(|| raw_path.to_owned());
            Ok(crate::raw_names::step_folder(step, &name))
        }
    }
}

/// Where the tables of the stage `id` of `tool` are published: beside the folders of the
/// Pipeline's `streams` under `raw_path`, unless a stream or a table of another stage of `file`
/// takes the name.
pub(super) fn stage_home(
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

/// One folder a table of a Pipeline takes, as the store it lies in and its segments below it.
struct TableFolder {
    store: String,
    folder: String,
}

impl TableFolder {
    fn new(destination: &Value, folder: &str, table: &str) -> Self {
        // A local destination has its directory where the others have a bucket, and its `path`
        // names no folder of tables.
        let local = destination.get("type").and_then(Value::as_str) == Some("local");
        let store = [
            "type",
            "bucket",
            "prefix",
            if local { "path" } else { "type" },
        ]
        .map(|key| {
            destination
                .get(key)
                .map(Value::to_string)
                .unwrap_or_default()
        })
        .join(" ");
        // `path` is a folder of the bucket itself; every other one is below `data/`.
        let folder = match folder.strip_prefix('/') {
            Some(path) => format!("{path}/{table}"),
            None => format!("data/{folder}/{table}"),
        };
        Self { store, folder }
    }

    /// Whether `other` lies inside this folder.
    fn holds(&self, other: &Self) -> bool {
        self.store == other.store
            && other
                .folder
                .to_ascii_lowercase()
                .starts_with(&format!("{}/", self.folder.to_ascii_lowercase()))
    }
}

/// No folder of one table of a Pipeline lies inside the folder of another: a query of the outer
/// one would read both. Only a written `path` or `raw_path` can bring that about.
pub(super) fn check_table_folders(
    pipeline: &Value,
    destination: &[u8],
    document_path: &Path,
    source_folder: Option<&str>,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(written) = crate::destinations::destination_document(destination) else {
        return;
    };
    let streams = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let name = entry.get("name").and_then(Value::as_str)?;
            let namespace = entry.get("namespace").and_then(Value::as_str);
            let found = crate::raw_names::raw_name_of(Some(entry), namespace, name);
            Some((found.clone(), found))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let raw_path = written
        .get(crate::raw_names::RAW_PATH_FIELD)
        .and_then(Value::as_str);
    let id = pipeline
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let extraction = crate::destinations::tables_path(&written).unwrap_or_else(|| {
        raw_path.map_or_else(
            || {
                source_folder.map_or_else(
                    || id.to_owned(),
                    |name| crate::raw_names::step_folder(crate::raw_names::STREAMS_STEP, name),
                )
            },
            str::to_owned,
        )
    });
    let mut folders = streams
        .values()
        .map(|table| TableFolder::new(&written, &extraction, table))
        .collect::<Vec<_>>();
    for tool in crate::transform::Tool::ALL {
        for entry in crate::transform::stages(pipeline, tool) {
            let own = entry.value.get("destination");
            let target = match own {
                Some(block) => match stage_destination(pipeline, block, document_path) {
                    Ok(target) => target,
                    Err(_) => continue,
                },
                None => written.clone(),
            };
            let Ok(folder) = tables_folder(
                tool,
                &target,
                own.is_some(),
                &streams,
                source_folder.map(str::to_owned),
                raw_path.unwrap_or(source_folder.unwrap_or(id)),
                destination,
            ) else {
                continue;
            };
            folders.extend(
                entry
                    .value
                    .get("outputs")
                    .and_then(Value::as_object)
                    .into_iter()
                    .flat_map(serde_json::Map::keys)
                    .map(|table| {
                        let table = crate::raw_names::default_raw_name(None, table);
                        TableFolder::new(&target, &folder, &table)
                    }),
            );
        }
    }
    let inside = folders.iter().find_map(|outer| {
        let inner = folders.iter().find(|inner| outer.holds(inner))?;
        Some((outer, inner))
    });
    if let Some((outer, inner)) = inside {
        const CODE: &str = "CLY-DESTINATION-PATH-INVALID";
        crate::errln!(
            "{CODE}: the table folder {}/ lies inside the table folder {}/.",
            inner.folder,
            outer.folder
        );
        errors.push(diagnostic(
            CODE,
            "destination",
            "/path",
            "The folder of one table lies inside the folder of another: change a path or a raw_name.",
        ));
    }
}

/// Checks the `destination` each stage names: the shape and values of a Pipeline's `destination`
/// block, and a type a stage writes to.
pub(super) fn check_stage_destinations(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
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
pub(super) fn stage_destination_problems(pipeline: &Value, stage: &Value) -> Vec<Diagnostic> {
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
pub(super) fn stage_destination(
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
    let bytes = canonical(&destination)?;
    super::destination_settings::parse_destination(&bytes, document_path).map_err(|failure| {
        written::Written::of(&Value::Null)
            .with_blocks(destination_secret_names(&pipeline))
            .locate(failure)
    })
}

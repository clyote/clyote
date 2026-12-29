//! A manifest that is not in the bundle yet, read through a Pipeline of a scratch folder: what the
//! guided `create pipeline` and `create source` find out before they write it.
//!
//! The scratch folder is in the system's temporary folder, so a failure or an interrupt leaves no
//! file in the bundle.
use super::{create::render_pipeline, install::Stage};
use crate::commands::manifest::{detect_pagination, edit, infer_schema, records, subject};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

/// The most streams whose pagination and schema are looked for, so that a large API description
/// does not send a request for every one of its operations.
pub(crate) const MAX_PROBED_STREAMS: usize = 3;

/// The scratch bundle a draft is read in.
pub(crate) struct Scratch {
    /// Removes the folder of the draft when the draft ends.
    _folder: Stage,
    /// The id of the draft.
    pub(crate) id: String,
    pub(crate) manifest: PathBuf,
    pub(crate) pipeline: PathBuf,
}

impl Scratch {
    /// A scratch bundle that holds `manifest` as the manifest `id`.
    pub(crate) fn new(id: &str, manifest: &[u8]) -> Result<Self, String> {
        let temporary = std::env::temp_dir();
        let temporary = temporary.canonicalize().unwrap_or(temporary);
        let folder = Stage::new(&temporary)?;
        let file = folder.0.join(format!("manifests/{id}/manifest.yaml"));
        let pipeline = folder.0.join(format!("pipelines/{id}/pipeline.yaml"));
        std::fs::create_dir_all(file.parent().expect("a manifest has a folder"))
            .and_then(|()| std::fs::write(&file, manifest))
            .map_err(|_| "the manifest could not be staged")?;
        Ok(Self {
            _folder: folder,
            id: id.to_owned(),
            manifest: file,
            pipeline,
        })
    }

    /// Write the Pipeline that reads `streams` of the draft, with the values given.
    pub(crate) fn write_pipeline(
        &self,
        config: &Map<String, Value>,
        secrets: &Map<String, Value>,
        streams: &[String],
    ) -> Result<(), String> {
        let mut source = json!({"manifest": self.id});
        if !config.is_empty() {
            source["config"] = Value::Object(config.clone());
        }
        if !secrets.is_empty() {
            source["secrets"] = Value::Object(secrets.clone());
        }
        let manifest = self.document()?;
        let streams: Vec<Value> = streams
            .iter()
            .map(|name| {
                let mut stream = json!({"name": name, "sync_mode": "full_refresh"});
                if declared_stream(&manifest, name)
                    .is_none_or(|declared| declared.get("schema").is_none())
                {
                    stream["schema"] = json!({"type": "object"});
                }
                stream
            })
            .collect();
        let extract = json!({"source": source, "streams": streams});
        std::fs::create_dir_all(self.pipeline.parent().expect("a Pipeline has a folder"))
            .and_then(|()| std::fs::write(&self.pipeline, render_pipeline(&self.id, &extract)))
            .map_err(|_| "the draft Pipeline could not be staged".to_owned())
    }

    /// The draft as it is now.
    pub(crate) fn text(&self) -> Result<Vec<u8>, String> {
        std::fs::read(&self.manifest).map_err(|_| "the draft could not be read".to_owned())
    }

    /// The draft as it is now, parsed.
    pub(crate) fn document(&self) -> Result<Value, String> {
        clyote_core::parse_config_yaml(&self.text()?)
            .map_err(|_| "the draft is not YAML".to_owned())
    }
}

/// The stream `name` as `manifest` declares it.
pub(crate) fn declared_stream<'a>(manifest: &'a Value, name: &str) -> Option<&'a Value> {
    manifest["streams"]
        .as_array()?
        .iter()
        .find(|stream| stream["name"].as_str() == Some(name))
}

/// One page of one stream of the draft.
pub(crate) struct Page {
    pub(crate) records: Vec<Value>,
    /// The body of the first response.
    pub(crate) body: Value,
    pub(crate) more: bool,
}

/// Why no page was read.
pub(crate) struct Unread {
    pub(crate) why: String,
    /// The API answered with a web page: see [`records::is_web_page`].
    pub(crate) web_page: bool,
}

impl From<String> for Unread {
    fn from(why: String) -> Self {
        Self {
            why,
            web_page: false,
        }
    }
}

/// Read one page of `stream` through the scratch Pipeline.
pub(crate) fn read_page(pipeline: &Path, stream: &str) -> Result<Page, Unread> {
    use clyote_core::execution::{Limits, SystemClock};
    crate::register_for_validation().map_err(|failure| failure.to_string())?;
    let (manifest, mut selected) =
        clyote_core::read_pipeline_source(pipeline).map_err(|failure| failure.to_string())?;
    if let Some(streams) = selected.get_mut("streams").and_then(Value::as_array_mut) {
        streams.retain(|entry| entry["name"].as_str() == Some(stream));
    }
    let limits = Limits {
        pages: 1,
        records: 1_000,
        ..Limits::default()
    };
    let client =
        crate::commands::source_client(clyote_core::read_pipeline_transport(Some(pipeline)))
            .map_err(|error| error.to_string())?;
    let mut http = detect_pagination::GetProbeHttpPort::new(client, 2);
    let mut secrets = crate::commands::composition::secrets().map_err(|error| error.to_string())?;
    let mut clock = SystemClock::default();
    let loaded = clyote_core::load_source_read_with_ports(
        &manifest,
        selected,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|failure| failure.to_string())?;
    let read = infer_schema::sample_records(
        &loaded.plan,
        &loaded.resolver_secret_pins,
        loaded.remaining_execution_limits(&limits),
        &mut http,
        &mut secrets,
        &mut clock,
    );
    // An API that never answered is retried until the two requests of the probe are spent: say
    // why it did not answer, not that they are.
    let (records, more) = read.map_err(|message| Unread {
        why: http.unanswered().map_or(message, |failure| {
            match clyote_core::execution::last_unanswered() {
                Some(note) => format!("{failure}: {note}"),
                None => failure.to_string(),
            }
        }),
        web_page: http.web_page(),
    })?;
    Ok(Page {
        records: records.into_iter().map(|(_, record)| record).collect(),
        body: http
            .first_body()
            .and_then(|body| serde_json::from_slice(body).ok())
            .unwrap_or(Value::Null),
        more,
    })
}

/// Whether `stream` of the draft reads its response as the JSON records it is by default, so
/// that a web page there takes `decoder: text`.
pub(crate) fn reads_json(scratch: &Scratch, stream: &str) -> Result<bool, String> {
    let manifest = scratch.document()?;
    Ok(declared_stream(&manifest, stream).is_some_and(|declared| {
        declared.get("decoder").is_none() && declared.get("records_path").is_none()
    }))
}

/// Have `stream` of the draft read a web page whole: `decoder: text` and its one column. The
/// comments of the draft stay.
pub(crate) fn set_text_page(scratch: &Scratch, stream: &str) -> Result<(), String> {
    change_stream(scratch, stream, |found| {
        records::set_text_decoder(found);
        found["schema"] = records::text_schema();
    })
}

/// Set where the records of `stream` are, from the field a response holds them in. The comments
/// of the draft stay.
pub(crate) fn set_records_path(scratch: &Scratch, stream: &str, field: &str) -> Result<(), String> {
    change_stream(scratch, stream, |found| {
        records::set_records_path(found, field);
    })
}

/// Change what the draft says of `stream`.
fn change_stream(
    scratch: &Scratch,
    stream: &str,
    change: impl FnOnce(&mut Value),
) -> Result<(), String> {
    let before = scratch.document()?;
    let mut manifest = before.clone();
    if let Some(found) = manifest["streams"].as_array_mut().and_then(|streams| {
        streams
            .iter_mut()
            .find(|declared| declared["name"].as_str() == Some(stream))
    }) {
        change(found);
    }
    let text =
        String::from_utf8(scratch.text()?).map_err(|_| "the draft is not text".to_owned())?;
    let yaml = edit::rewrite(&scratch.manifest, &text, &before, &manifest, false)?;
    std::fs::write(&scratch.manifest, yaml).map_err(|_| "the draft could not be staged".to_owned())
}

/// What completing a stream says as it goes.
pub(crate) enum Told {
    /// A step that starts.
    Step(String),
    /// The pagination could not be looked for, and why.
    NoPagination(String),
    /// The schema could not be inferred, and why.
    NoSchema(String),
}

/// Find how `stream` of the draft pages and what a record of it holds, where the draft does not
/// say, and write both into it, as `detect pagination` and `detect schema` do. `quiet` leaves out
/// the lines of those two.
pub(crate) fn complete_stream(
    scratch: &Scratch,
    stream: &str,
    quiet: bool,
    tell: &mut dyn FnMut(Told),
) -> Result<(), String> {
    let manifest = scratch.document()?;
    let declared = declared_stream(&manifest, stream);
    if declared.is_none_or(|declared| declared.get("pagination").is_none()) {
        tell(Told::Step(format!(
            "Looking for the pagination of stream {stream}"
        )));
        let found = detect_pagination::run(detect_pagination::DetectPaginationArgs {
            subject: subject::SubjectArgs::of_pipeline(scratch.pipeline.clone()),
            stream: Some(stream.to_owned()),
            max_requests: detect_pagination::MAX_REQUESTS_CAP,
            force: false,
            plan: false,
            print_unchanged: false,
            out: None,
            quiet,
        });
        if let Err(message) = found {
            tell(Told::NoPagination(message));
        }
    }
    if declared.is_none_or(|declared| declared["schema"].get("properties").is_none()) {
        tell(Told::Step(format!(
            "Inferring the schema of stream {stream}"
        )));
        let inferred = infer_schema::run(infer_schema::InferSchemaArgs {
            subject: subject::SubjectArgs::of_pipeline(scratch.pipeline.clone()),
            stream: Some(stream.to_owned()),
            max_pages: 3,
            max_records: 500,
            force: false,
            plan: false,
            print_unchanged: false,
            out: None,
            quiet,
        });
        if let Err(message) = inferred {
            tell(Told::NoSchema(message));
        }
    }
    Ok(())
}

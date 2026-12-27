//! The published sources the Pipelines of a project name, each with the newest version this
//! program supports and the line to write. A manifest of the project that is an unchanged published
//! one, as 0.1.x made them, is listed with the line that follows the published source. Reads files
//! only; writes nothing.
use crate::commands::pipeline::list::candidates;
use crate::commands::source_index::{Index, MANIFEST_FILE, Version};
use crate::commands::source_record;
use clyote_core::official::{self, Official, SourceName};
use clyote_core::product::document::MIN_VERSION_KEY;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::path::Path;

/// One Pipeline that names a published source.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Source {
    pub(super) pipeline: String,
    /// The file of the Pipeline, from the project.
    pub(super) path: String,
    /// `source.manifest` as the Pipeline writes it.
    pub(super) manifest: String,
    pub(super) id: String,
    /// The version the Pipeline names, or the published one the manifest of the project is.
    pub(super) version: String,
    /// Whether the Pipeline names it as `official:<id>@<version>`.
    pub(super) official: bool,
    /// The newest version this program supports, when the index was read.
    pub(super) newest: Option<String>,
    pub(super) newer: bool,
    /// A later version that needs a later program: the version and the release it needs.
    pub(super) needs: Option<(String, String)>,
}

impl Source {
    /// The line to write in the Pipeline: a newer version, or the published source in place of a
    /// copy of it.
    pub(super) fn write(&self) -> Option<String> {
        let newest = self.newest.as_ref()?;
        (self.newer || !self.official).then(|| {
            let official = Official {
                id: self.id.clone(),
                version: newest.clone(),
            };
            format!("manifest: {}", official.key())
        })
    }

    pub(super) fn to_json(&self) -> Value {
        let needs = self
            .needs
            .as_ref()
            .map(|(version, program)| json!({"version": version, (MIN_VERSION_KEY): program}));
        json!({
            "pipeline": self.pipeline,
            "path": self.path,
            "manifest": self.manifest,
            "id": self.id,
            "version": self.version,
            "origin": if self.official { "official" } else { "project" },
            "newest": self.newest,
            "newer": self.newer,
            "write": self.write(),
            "needs_program": needs,
        })
    }
}

/// What the Pipelines of a project name.
#[derive(Debug, Default)]
pub(super) struct Project {
    pub(super) sources: Vec<Source>,
    /// The Pipeline files that could not be read.
    pub(super) unreadable: Vec<String>,
}

impl Project {
    /// The published sources with a newer version, each counted once.
    pub(super) fn newer(&self) -> usize {
        self.sources
            .iter()
            .filter(|source| source.newer)
            .map(|source| source.id.as_str())
            .collect::<BTreeSet<_>>()
            .len()
    }
}

/// The published version the project's own `manifests/<id>/` is, when it is an unchanged one and
/// not a copy a person asked for. An id with no record in the folder and none shipped before is
/// looked up in `index`, as `list manifests` does.
fn published_copy(dir: &Path, id: &str, index: Option<&Index>) -> Option<String> {
    let folder = dir.join("manifests").join(id);
    let bytes = clyote_core::candidate::read(&folder.join(MANIFEST_FILE)).ok()?;
    let record = source_record::of(Some(&folder), id);
    let record = match index {
        Some(index) if !record.knows(id) => index.clone(),
        _ => record,
    };
    if record.is_copy(id) {
        return None;
    }
    source_record::published_version(&record, id, &bytes).map(str::to_owned)
}

fn source(
    dir: &Path,
    pipeline: String,
    path: String,
    manifest: &str,
    index: Option<&Index>,
    running: Version,
) -> Option<Source> {
    let (id, version, official) = match official::source_name(manifest) {
        SourceName::Official(found) => (found.id, found.version, true),
        SourceName::Project(id) => {
            let version = published_copy(dir, &id, index)?;
            (id, version, false)
        }
        SourceName::Unversioned(_) | SourceName::Invalid => return None,
    };
    let newest = index
        .and_then(|index| index.newest_supported(&id, running))
        .map(|entry| entry.version.clone());
    let held = Version::parse(&version);
    let later = |text: &str| Version::parse(text).is_some_and(|found| Some(found) > held);
    let newer = newest.as_deref().is_some_and(later);
    let needs = index
        .and_then(|index| index.versions(&id).last())
        .filter(|entry| !entry.supported_by(running) && later(&entry.version))
        .map(|entry| (entry.version.clone(), entry.min_clyote.clone()));
    Some(Source {
        pipeline,
        path,
        manifest: manifest.to_owned(),
        id,
        version,
        official,
        newest,
        newer,
        needs,
    })
}

/// The published sources the Pipelines of the project at `dir` name, by Pipeline.
pub(super) fn read(dir: &Path, index: Option<&Index>, running: Version) -> Project {
    let mut project = Project::default();
    for (name, path) in candidates(dir).unwrap_or_default() {
        let file = dir.join(&path);
        if !file.is_file() {
            continue;
        }
        let Ok(document) = clyote_core::read_document_value(&file, "pipeline") else {
            project.unreadable.push(path);
            continue;
        };
        let manifest = document.pointer("/source/manifest").and_then(Value::as_str);
        if let Some(found) =
            manifest.and_then(|manifest| source(dir, name, path, manifest, index, running))
        {
            project.sources.push(found);
        }
    }
    project
}

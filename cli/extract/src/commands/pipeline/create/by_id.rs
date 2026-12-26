//! The source `create pipeline` is given by id: the manifest of the project, or the published one
//! when the project has none, at the version asked for.
use super::{Problem, refused};
use crate::commands::{
    source::{self, SourceManifest},
    source_index::{self, Published},
};
use clyote_core::product::command::CLI;
use std::path::Path;

pub(super) struct Named {
    /// The id alone, without the version asked for.
    pub(super) id: String,
    /// The manifests of the project and, when it was downloaded, the published one.
    pub(super) manifests: Vec<SourceManifest>,
    /// The version of the registry downloaded, to be written with the pipeline.
    pub(super) downloaded: Option<Published>,
}

/// The manifests `--source` reads; `asked` is `id` or `id@x.y.z`.
pub(super) fn manifests_of(dir: &Path, asked: &str) -> Result<Named, Vec<Problem>> {
    let (id, wanted) = asked
        .split_once('@')
        .map_or((asked, None), |(id, version)| (id, Some(version)));
    if let Some(version) = wanted {
        check_version(id, version)?;
    }
    let mut manifests = source::collect(dir).map_err(refused)?;
    let mut downloaded = None;
    match manifests.iter().find(|manifest| manifest.id == id) {
        Some(held) => {
            if let Some(version) = wanted {
                held_version(held, version)?;
            }
        }
        None if source_index::is_id(id) && source::source_type(id).is_none() => {
            let published = source::published(asked).map_err(not_published)?;
            manifests.push(SourceManifest::downloaded(&published));
            downloaded = Some(published);
        }
        None => {}
    }
    Ok(Named {
        id: id.to_owned(),
        manifests,
        downloaded,
    })
}

/// The refusal of an id that names no manifest.
pub(super) fn no_such_manifest() -> Vec<Problem> {
    vec![Problem::new(
        "CLY-MANIFEST-NOT-FOUND",
        "source",
        "/extract/source",
        "No manifest has this id: run `clyote list manifests` to see the ids.",
    )]
}

/// Refuses `--source id@x.y.z` that names no version that could be had: not `x.y.z`, or a source
/// type, which has no versions.
fn check_version(id: &str, version: &str) -> Result<(), Vec<Problem>> {
    let message = if source::source_type(id).is_some() {
        format!("{id} is a source type, which has no versions: write --source {id}.")
    } else if source_index::Version::parse(version).is_none() {
        "Write --source <id> or --source <id>@<version>, the version as x.y.z.".to_owned()
    } else {
        return Ok(());
    };
    Err(vec![Problem::new(
        "CLY-SOURCE-PULL-ARGUMENT-INVALID",
        "source",
        "/extract/source",
        message,
    )])
}

/// Refuses a version other than the one the manifest of the project holds: other pipelines may
/// read that file, so it is not replaced here.
fn held_version(held: &SourceManifest, wanted: &str) -> Result<(), Vec<Problem>> {
    let version = held.version();
    if version.as_deref() == Some(wanted) {
        return Ok(());
    }
    let id = &held.id;
    let version = version.map_or_else(
        || "a manifest with no version".to_owned(),
        |version| format!("version {version}"),
    );
    Err(refused(format!(
        "manifests/{id}/manifest.yaml of this project is {version}, not {wanted}: --source {id} reads it. To take another version, run `{CLI} remove manifest {id}` first, when no Pipeline reads it."
    )))
}

/// Why the published manifest of the source could not be had. An id the registry does not list
/// names no manifest.
fn not_published(refusal: source_index::Refusal) -> Vec<Problem> {
    if refusal.code == "CLY-SOURCE-PULL-ID-UNKNOWN" {
        return no_such_manifest();
    }
    vec![Problem::new(
        refusal.code,
        "source",
        "/extract/source",
        refusal.message,
    )]
}

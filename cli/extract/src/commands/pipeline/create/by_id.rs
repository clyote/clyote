//! The source `create pipeline` is given by id: the manifest of the project, or a published
//! version, written as `official:<id>@<version>` to `manifests/official/<id>/<version>/`.
use super::{Problem, refused};
use crate::commands::{
    pipeline::interactive::Prompter,
    source::{self, SourceManifest},
    source_index::{self, Published, Version},
    source_record,
};
use clyote_core::official::{self, Official};
use std::path::Path;

pub(super) struct Named {
    /// The id alone.
    pub(super) id: String,
    /// The published version the Pipeline names; `None` for a manifest of the project.
    pub(super) official: Option<Official>,
    /// The manifests of the project, with the published one in place of its id.
    pub(super) manifests: Vec<SourceManifest>,
    /// The version of the registry downloaded, to be written with the pipeline.
    pub(super) downloaded: Option<Published>,
    pub(super) warning: Option<String>,
}

/// What the Pipeline names as its source manifest, as `--json` reports it.
#[derive(serde::Serialize)]
pub(super) struct Reported {
    manifest: String,
    version: Option<String>,
    origin: &'static str,
}

/// [`Reported`] for `manifest`; `None` for a source type, which the program holds.
pub(super) fn reported(
    id: &str,
    manifest: &SourceManifest,
    official: Option<&Official>,
) -> Option<Reported> {
    let origin = match official {
        Some(_) => "official",
        None if manifest.path.is_none() && source::ships(id) => return None,
        None => "project",
    };
    Some(Reported {
        manifest: official.map_or_else(|| id.to_owned(), Official::key),
        version: manifest.version(),
        origin,
    })
}

/// The manifests `--source` reads; `asked` is `id`, `id@x.y.z` or either after `official:`.
/// `terminal` is the person to ask, when there is one.
pub(super) fn manifests_of(
    dir: &Path,
    asked: &str,
    terminal: Option<&mut dyn Prompter>,
) -> Result<Named, Vec<Problem>> {
    let explicit = asked.strip_prefix(official::PREFIX);
    let text = explicit.unwrap_or(asked);
    let (id, wanted) = text
        .split_once('@')
        .map_or((text, None), |(id, version)| (id, Some(version)));
    if let Some(version) = wanted {
        check_version(id, version)?;
    }
    if explicit.is_some() && source::source_type(id).is_some() {
        return Err(argument(format!(
            "{id} is a source type of this program: write --source {id}."
        )));
    }
    let manifests = source::collect(dir).map_err(refused)?;
    let mine = manifests.iter().any(|manifest| manifest.id == id);
    let publishable = source_index::is_id(id) && source::source_type(id).is_none();
    let mut takes_published = publishable && (explicit.is_some() || wanted.is_some() || !mine);
    let mut warning = None;
    // A plain id the project holds means the project's file, also when one is published.
    if !takes_published && mine && publishable && published_too(dir, id, terminal.is_some()) {
        let question = format!(
            "manifests/{id}/manifest.yaml of this project has the id of a published source. Take the published one, {}{id}, instead?",
            official::PREFIX
        );
        match terminal {
            Some(prompter) if super::guided::confirm(prompter, &question) => {
                takes_published = true;
            }
            _ => {
                warning = Some(format!(
                    "manifests/{id}/manifest.yaml of this project is used: `--source {}{id}` takes the published one.",
                    official::PREFIX
                ));
            }
        }
    }
    let named = Named {
        id: id.to_owned(),
        official: None,
        manifests,
        downloaded: None,
        warning,
    };
    if takes_published {
        published(dir, named, wanted)
    } else {
        Ok(named)
    }
}

/// `named` with the published version of its id in place of what the project has under it: the
/// version `wanted`, else the newest this program supports. A version the project holds is read
/// there, and nothing is downloaded.
fn published(dir: &Path, mut named: Named, wanted: Option<&str>) -> Result<Named, Vec<Problem>> {
    let id = named.id.clone();
    let mut fetched = None;
    let version = match wanted {
        Some(version) => version.to_owned(),
        None => match source::published(&id) {
            Ok(published) => {
                let version = published.version.clone();
                fetched = Some(published);
                version
            }
            Err(refusal) => match newest_held(dir, &id) {
                Some(version) if refusal.code == "CLY-SOURCE-PULL-OFFLINE" => {
                    named.warning = Some(format!(
                        "The registry of manifests could not be reached: took {}{id}@{version}, which this project holds.",
                        official::PREFIX
                    ));
                    version
                }
                _ => return Err(not_published(refusal)),
            },
        },
    };
    let taken = Official {
        id: id.clone(),
        version,
    };
    let manifest = if official::held(dir, &taken) {
        official::verify(dir, &taken).map_err(|diagnostic| vec![Problem::of(&diagnostic)])?;
        let bytes = clyote_core::candidate::read(&dir.join(taken.manifest()))
            .map_err(|_| refused("the manifest of the source could not be read"))?;
        let record = source_record::of(Some(&dir.join(taken.folder())), &id);
        SourceManifest::held(&id, bytes, taken.manifest(), record)
    } else {
        let published = match fetched {
            Some(published) => published,
            None => source::published(&format!("{id}@{}", taken.version)).map_err(not_published)?,
        };
        check_files(dir, &taken, &published)?;
        let manifest = SourceManifest::downloaded(&published);
        named.downloaded = Some(published);
        manifest
    };
    named.manifests.retain(|manifest| manifest.id != id);
    named.manifests.push(manifest);
    named.official = Some(taken);
    Ok(named)
}

/// Refuses a download that the project says is not the published version: another digest than
/// `product.lock` keeps, or another file already under one of its names.
fn check_files(dir: &Path, taken: &Official, published: &Published) -> Result<(), Vec<Problem>> {
    let digest = clyote_core::digest::sha256_hex(published.manifest());
    if official::locked(dir, taken).is_some_and(|kept| kept != digest) {
        return Err(vec![Problem::new(
            "CLY-SOURCE-PULL-HASH-MISMATCH",
            "source",
            "/extract/source",
            format!(
                "The registry gives another SHA-256 for {} than the one product.lock keeps, and a published version never changes. Nothing was written. Use a mirror that has not changed it.",
                taken.key()
            ),
        )]);
    }
    for file in &published.files {
        let path = format!("{}/{}", taken.folder(), file.name);
        if std::fs::read(dir.join(&path)).is_ok_and(|held| held != file.bytes) {
            return Err(vec![Problem::of(&official::edited(taken, &path))]);
        }
    }
    Ok(())
}

/// The newest version of `id` the project holds whole.
fn newest_held(dir: &Path, id: &str) -> Option<String> {
    let folder = dir.join("manifests").join(official::FOLDER).join(id);
    std::fs::read_dir(folder)
        .ok()?
        .flatten()
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter_map(|version| Some((Version::parse(&version)?, version)))
        .filter(|(_, version)| {
            let held = Official {
                id: id.to_owned(),
                version: version.clone(),
            };
            official::held(dir, &held)
        })
        .max_by_key(|(number, _)| *number)
        .map(|(_, version)| version)
}

/// Whether `id` is also a published source: known with no network, taken by the project already,
/// or, when a person waits to answer, listed by the registry.
fn published_too(dir: &Path, id: &str, terminal: bool) -> bool {
    dir.join("manifests")
        .join(official::FOLDER)
        .join(id)
        .is_dir()
        || source::is_published(id, !terminal)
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

fn argument(message: String) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-SOURCE-PULL-ARGUMENT-INVALID",
        "source",
        "/extract/source",
        message,
    )]
}

/// Refuses `--source id@x.y.z` that names no version that could be had: not `x.y.z`, or a source
/// type, which has no versions.
fn check_version(id: &str, version: &str) -> Result<(), Vec<Problem>> {
    if source::source_type(id).is_some() {
        Err(argument(format!(
            "{id} is a source type, which has no versions: write --source {id}."
        )))
    } else if Version::parse(version).is_none() {
        Err(argument(
            "Write --source <id> or --source <id>@<version>, the version as x.y.z.".to_owned(),
        ))
    } else {
        Ok(())
    }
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

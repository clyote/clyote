//! The source `create pipeline` is given by id: the manifest of the project, or a published
//! version, written as `official:<id>@<version>` to `manifests/official/<id>/<version>/`.
use super::{Alone, Problem, refused};
use crate::commands::{
    pipeline::interactive::Prompter,
    source::{self, SourceManifest},
    source_index::{self, Published, Version},
    source_record,
};
use clyote_core::official::{self, Official};
use std::path::{Path, PathBuf};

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
    /// The folder the manifest was read from: the project or the cache; `None` for one that is
    /// no file.
    pub(super) from: Option<PathBuf>,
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
/// `terminal` is the person to ask, when there is one. A source read with no Pipeline (`alone`)
/// has the user's cache after the project, and keeps to `CLYOTE_SOURCES_DOWNLOAD=off`.
pub(super) fn manifests_of(
    dir: &Path,
    asked: &str,
    terminal: Option<&mut dyn Prompter>,
    alone: Option<&Alone>,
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
        takes_published = terminal.is_some_and(|asked| {
            super::guided::confirm(
                asked,
                &question,
                "y downloads the published source and uses it; n reads the file of this project.",
            )
        });
        if !takes_published {
            warning = Some(format!(
                "manifests/{id}/manifest.yaml of this project is used: `--source {}{id}` takes the published one.",
                official::PREFIX
            ));
        }
    }
    let from = manifests
        .iter()
        .any(|manifest| manifest.id == id && manifest.path.is_some())
        .then(|| dir.to_path_buf());
    let named = Named {
        id: id.to_owned(),
        official: None,
        manifests,
        downloaded: None,
        warning,
        from,
    };
    if takes_published {
        published(dir, named, wanted, alone)
    } else {
        Ok(named)
    }
}

/// `named` with the published version of its id in place of what the project has under it: the
/// version `wanted`, else the newest this program supports. A version the project or the cache
/// holds is read there, and nothing is downloaded.
fn published(
    dir: &Path,
    mut named: Named,
    wanted: Option<&str>,
    alone: Option<&Alone>,
) -> Result<Named, Vec<Problem>> {
    let id = named.id.clone();
    let mut fetched = None;
    let cache = alone.and_then(|alone| alone.cache.as_deref());
    let off = alone.is_some() && crate::commands::official::switched_off();
    // The project first, then the cache.
    let newest_held = || {
        source::newest_held(dir, &id)
            .map(|held| (held.version, "this project"))
            .or_else(|| source::newest_held(cache?, &id).map(|held| (held.version, "the cache")))
    };
    let version = match wanted {
        Some(version) => version.to_owned(),
        None if off => newest_held().ok_or_else(|| switched_off(&id))?.0,
        None => match source::published(&id) {
            Ok(published) => {
                let version = published.version.clone();
                fetched = Some(published);
                version
            }
            Err(refusal) => match newest_held() {
                Some((version, holder)) if refusal.unanswered => {
                    named.warning = Some(format!(
                        "The registry of manifests could not be reached: took {}{id}@{version}, which {holder} holds.",
                        official::PREFIX
                    ));
                    version
                }
                _ => return Err(not_published(&id, refusal)),
            },
        },
    };
    let taken = Official {
        id: id.clone(),
        version,
    };
    let holder = [Some(dir), cache]
        .into_iter()
        .flatten()
        .find(|folder| official::held(folder, &taken));
    named.from = holder.map(Path::to_path_buf);
    let manifest = if let Some(folder) = holder {
        official::verify(folder, &taken).map_err(|diagnostic| vec![Problem::of(&diagnostic)])?;
        let bytes = clyote_core::candidate::read(&folder.join(taken.manifest()))
            .map_err(|_| refused("the manifest of the source could not be read"))?;
        let record = source_record::of(Some(&folder.join(taken.folder())), &id);
        SourceManifest::held(&id, bytes, taken.manifest(), record)
    } else if off {
        return Err(switched_off(&id));
    } else {
        let published = match fetched {
            Some(published) => published,
            None => source::published(&format!("{id}@{}", taken.version))
                .map_err(|refusal| not_published(&id, refusal))?,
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

/// The refusal of a source that only a download would give, when downloads are off.
fn switched_off(id: &str) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-SOURCE-PULL-OFFLINE",
        "source",
        "/extract/source",
        format!(
            "{id} is not in this project or in the cache, and {}=off forbids the download.",
            clyote_core::product::env::SOURCES_DOWNLOAD
        ),
    )]
}

/// Refuses a download that the project says is not the published version: another digest than
/// `product.lock` keeps, or another file already under one of its names.
fn check_files(dir: &Path, taken: &Official, published: &Published) -> Result<(), Vec<Problem>> {
    let mut differs = false;
    for file in &published.files {
        differs |= official::differs_from_lock(dir, taken, &file.name, &file.sha256)
            .map_err(|diagnostic| vec![Problem::of(&diagnostic)])?;
    }
    if differs {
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

/// Whether `id` is also a published source: known with no network, taken by the project already,
/// or, when a person waits to answer, listed by the registry.
fn published_too(dir: &Path, id: &str, terminal: bool) -> bool {
    dir.join("manifests")
        .join(official::FOLDER)
        .join(id)
        .is_dir()
        || source::is_published(id, !terminal)
}

/// The refusal of a destination id the catalog does not have, with the one it likely misspells.
pub(super) fn no_such_destination(written: &str) -> Vec<Problem> {
    let near = clyote_core::nearest_name(written, clyote_core::destinations::catalog_ids())
        .map_or_else(String::new, |near| format!(" Did you mean {near}?"));
    vec![Problem::new(
        "CLY-MANIFEST-NOT-FOUND",
        "destination",
        "/extract/destination",
        format!("No destination has this id: run `clyote list destinations` to see the ids.{near}"),
    )]
}

/// The refusal of `written`, typed as a source, which names none; `near` asks about the published
/// ids like it. It points into no file: the id was typed.
pub(super) fn no_such_manifest(written: &str, near: &str) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-MANIFEST-NOT-FOUND",
        "source",
        "",
        source::unknown_source(written, near),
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
fn not_published(id: &str, refusal: source_index::Refusal) -> Vec<Problem> {
    if refusal.code == "CLY-SOURCE-PULL-ID-UNKNOWN" {
        return source::no_such_database(id).map_or_else(
            || no_such_manifest(id, &refusal.near),
            |message| {
                vec![Problem::new(
                    "CLY-MANIFEST-NOT-FOUND",
                    "source",
                    "/extract/source",
                    message,
                )]
            },
        );
    }
    vec![Problem::new(
        refusal.code,
        "source",
        "/extract/source",
        refusal.message,
    )]
}

//! Judges what a call reads that is no committed data of a Pipeline: a manifest or a source read
//! with no Pipeline, and a sample.

use std::path::{Path, PathBuf};

use clyote_runtime::samples::{self, Key, Place};
use serde_json::Value;

use super::{Admitted, NOT_ALLOWED, Pinned, is_file_spelling, not_the_audit_log};
use crate::confine::{
    ARGUMENT_INVALID, PATH_OUTSIDE, Refusal, SOURCE_TYPE_REFUSED, Use, no_link_in,
};
use crate::tools::{Server, pointer};

/// What a `source` that is no id is answered with.
pub(crate) const ID_ONLY: &str = "`source` takes a manifest id. To write a manifest from a URL or a document, call create_manifest, then give its name as `source`.";

/// The source types of databases and files, which a source read alone is named by. This server
/// reads only an API. A test holds the list to the packaged source types.
const NOT_APIS: [&str; 7] = [
    "bigquery", "duckdb", "files", "mssql", "mysql", "postgres", "sheets",
];

/// The manifest a call names without a Pipeline: an id under `manifests/`, or a file. The command
/// is given the file, and no project directory, so it can take the values and secrets of no
/// Pipeline: only those of the call. A server started with `--allow-pipeline` refuses it, since
/// only its listed Pipelines say what may be read.
pub(super) fn manifest_alone(
    server: &Server,
    text: &str,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    if !server.policy.pipelines.is_empty() {
        return Err(Refusal::new(
            NOT_ALLOWED,
            argument,
            "This server allows the Pipelines it was started with: give `pipeline`, not `manifest`.",
        ));
    }
    let file = if is_file_spelling(&server.workdir, text) {
        text.to_owned()
    } else if clyote_core::valid_document_id(text) {
        let below = format!("manifests/{text}/manifest.yaml");
        crate::location::root().map_or(below.clone(), |copy| {
            copy.join(&below).display().to_string()
        })
    } else {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "Give the id of a manifest under manifests/, or its file.",
        ));
    };
    let path = api_manifest(server, &file, argument, admitted)?;
    admitted.paths.push(("manifest", path));
    Ok(())
}

/// The manifest file `file` that a call reads without a Pipeline: inside the working directory,
/// of an `api` source, and pinned.
fn api_manifest(
    server: &Server,
    file: &str,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<PathBuf, Refusal> {
    not_the_audit_log(server, file, argument)?;
    let path = server.workdir.file(file, argument)?;
    let document = clyote_core::read_document_value(&path, "source").ok();
    if let Some(document) = &document {
        let folder = path.parent().unwrap_or(server.workdir.root());
        server
            .workdir
            .no_env_descriptor(document, folder, argument)?;
    }
    let kind = document.and_then(|document| {
        document
            .get("kind")
            .and_then(Value::as_str)
            .map(str::to_owned)
    });
    if kind.is_some_and(|kind| kind != "manifest") {
        return Err(Refusal::new(
            SOURCE_TYPE_REFUSED,
            argument,
            "This server reads only from a source of type `api`.",
        ));
    }
    admitted.pins.push(Pinned::take(path.clone()));
    Ok(path)
}

/// Whether `source` is an address or a file: the agent would choose where the secrets go.
pub(crate) fn names_a_place(source: &str) -> bool {
    source.contains(['/', '\\'])
        || [".json", ".yaml", ".yml"]
            .iter()
            .any(|end| source.to_ascii_lowercase().ends_with(end))
}

/// The `source` of a call that reads with no Pipeline: the id of a manifest of an API. The
/// command reads the project's own manifest for a plain id, else a published one, of which the
/// project may hold versions: each one it could read is judged as the `manifest` of
/// `infer_schema` is. A server started with `--allow-pipeline` refuses it, since only its listed
/// Pipelines say what may be read.
pub(super) fn source_alone(
    server: &Server,
    text: &str,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    if !server.policy.pipelines.is_empty() {
        return Err(Refusal::new(
            NOT_ALLOWED,
            argument,
            "This server allows the Pipelines it was started with: give `pipeline`, not `source`.",
        ));
    }
    if names_a_place(text) {
        return Err(Refusal::new(ARGUMENT_INVALID, argument, ID_ONLY));
    }
    let id = clyote_core::official::id_of(text);
    if !clyote_core::valid_document_id(id) {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "Give the id of a manifest.",
        ));
    }
    if NOT_APIS.contains(&id) {
        return Err(Refusal::new(
            SOURCE_TYPE_REFUSED,
            argument,
            "This server reads only from a source of type `api`.",
        ));
    }
    let root = server.workdir.root();
    let own = format!("manifests/{id}/manifest.yaml");
    if text == id && root.join(&own).symlink_metadata().is_ok() {
        api_manifest(server, &own, argument, admitted)?;
    }
    let held = server
        .workdir
        .inside(root, &format!("manifests/official/{id}"), argument)?;
    for version in held.read_dir().into_iter().flatten().flatten() {
        let file = version.path().join("manifest.yaml");
        if file.symlink_metadata().is_ok() {
            api_manifest(server, &file.display().to_string(), argument, admitted)?;
        }
    }
    Ok(())
}

/// Where the sample of the Pipeline at `path` is kept and what it is of, as the command finds it.
/// Refused when that is outside the working directory and not the user's own folder: an agent can
/// write the `settings.yaml` that says where. `None` where there is nothing to judge here:
/// settings the command refuses.
pub(super) fn sample_place(
    server: &Server,
    path: &Path,
    argument: &str,
) -> Result<Option<(Place, Key)>, Refusal> {
    // A published version keeps its sample in the user's own folder.
    if let Some(location) = crate::location::published_at(path) {
        return Ok(samples::place_of(None)
            .ok()
            .map(|place| (place, Key::of_version(location, path))));
    }
    let Ok(place) = samples::place_of(Some(path)) else {
        return Ok(None);
    };
    let own = clyote_core::home::own_folder().map(|own| own.join("samples"));
    let root = place.root.to_str().unwrap_or_default();
    if own.as_ref() != Some(&place.root)
        && server
            .workdir
            .inside(server.workdir.root(), root, argument)
            .is_err()
    {
        return Err(Refusal::new(
            PATH_OUTSIDE,
            argument,
            "The sample of this Pipeline would be kept outside the working directory the server was started with, by `sample.path` of settings.yaml or by the project above the directory.",
        ));
    }
    let key = Key::Pipeline(clyote_core::candidate::resolved(path));
    Ok(Some((place, key)))
}

/// What the command keeps the sample of the source `asked` under: the project's manifest that a
/// plain id means, else the published id.
fn source_key(server: &Server, asked: &str) -> Key {
    let id = clyote_core::official::id_of(asked);
    let mine = server.workdir.root().join("manifests").join(id);
    if asked == id && mine.join("manifest.yaml").is_file() {
        Key::Manifest(clyote_core::candidate::resolved(&mine))
    } else {
        Key::Official(id.to_owned())
    }
}

/// `query` and `export` with `sample` read files that an agent may have written: the saved
/// Pipeline is judged while it is held, as the file on disk was, and no link may lead out of the
/// rows.
pub(super) fn sample_asked(
    server: &Server,
    source: Option<&str>,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let argument = pointer(if source.is_some() {
        "source"
    } else {
        "pipeline"
    });
    let pipeline = admitted.pipeline().to_path_buf();
    let kept = match source {
        Some(asked) => samples::place_of(None)
            .ok()
            .map(|place| (place, source_key(server, asked))),
        None => sample_place(server, &pipeline, &argument)?,
    };
    let Some((place, key)) = kept else {
        return Ok(());
    };
    let refused =
        |refusal: samples::Refusal| Refusal::new(refusal.code, &argument, refusal.message);
    // That there is no sample, or only an old one, the command says.
    let Some(found) = samples::current(&place, &key)
        .map_err(refused)?
        .filter(|found| !found.expired)
    else {
        return Ok(());
    };
    let at = source.is_none().then_some(pipeline.as_path());
    // Said as the server says a link. Rows that are a link are the command's to refuse.
    // `store` is where a sample of an earlier release keeps them.
    for name in ["data", "store"] {
        let rows = found.folder.join(name);
        if !rows.is_symlink() {
            no_link_in(&rows, &argument)?;
        }
    }
    let held = samples::open(&found.folder, at).map_err(refused)?;
    if source.is_some() {
        server
            .workdir
            .stages_of_a_source_sample(&held.pipeline, &argument)?;
    } else {
        server.workdir.pipeline(&pipeline, &argument, Use::Sample)?;
        // Compared again just before the child starts, where a pin reaches.
        for file in [
            found.folder.join("documents.json"),
            found.folder.with_file_name("current"),
        ] {
            let inside = file.to_str().is_some_and(|text| {
                server
                    .workdir
                    .inside(server.workdir.root(), text, &argument)
                    .is_ok()
            });
            if inside {
                admitted.pins.push(Pinned::take(file));
            }
        }
    }
    drop(held);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sources_that_are_no_api_are_the_packaged_ones() {
        let packaged = Path::new(env!("CARGO_MANIFEST_DIR")).join("../extract/packaged/sources");
        let mut names: Vec<String> = std::fs::read_dir(packaged)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        assert_eq!(names, NOT_APIS);
    }
}

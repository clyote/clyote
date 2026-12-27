//! What a creation puts into the project, after every refusal and every question.
use super::super::yaml;
use super::{Done, Prepared, Problem, Prompter, install, product_lock, project_dir, refused};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// Puts what [`prepare`] holds into the project; with `--plan`, only says what it would put.
pub(super) fn write(prepared: Prepared, prompter: &mut dyn Prompter) -> Result<Done, Vec<Problem>> {
    let Prepared {
        mut done,
        mut files,
        manifest_relative,
        manifest,
        lock_key,
        official,
        downloaded,
        force,
        plan,
    } = prepared;
    let mut written: Vec<String> = files
        .iter()
        .filter(|(relative, bytes)| {
            std::fs::read(done.dir.join(relative)).ok().as_ref() != Some(*bytes)
        })
        .map(|(relative, _)| relative.to_string_lossy().into_owned())
        .collect();
    written.sort();
    done.files = written;
    done.planned = if plan {
        files
            .get(Path::new(&done.pipeline))
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    } else if prompter.abandoned() {
        // Stepped back: this run of the questions writes nothing.
        return Err(Vec::new());
    } else {
        if done.own {
            project_dir::make_own()
                .map_err(|_| refused(format!("{} cannot be made.", done.dir.display())))?;
        }
        // The lock is read again with the project held, so that what another command pinned
        // meanwhile stays.
        let _project = crate::commands::official::lock_project(&done.dir);
        let (lock, _) = product_lock::with_manifest(&done.dir, force, &lock_key, &manifest)?;
        files.insert(
            PathBuf::from("product.lock"),
            crate::commands::official::lock_with_pins(
                lock,
                &done.dir,
                official.as_ref(),
                downloaded.as_ref(),
            ),
        );
        let version = downloaded.as_ref().and(manifest_relative.parent());
        install::publish_with_version(&done.dir, &files, version).map_err(refused)?;
        None
    };
    Ok(done)
}

/// One YAML document a person can edit: the editor modeline for the Pipeline schema, the version
/// line, the kind, the id and, after a blank line, the `extract` block, in block style and in one
/// fixed order so the bytes are reproducible.
pub(in crate::commands::pipeline) fn render_pipeline(id: &str, extract: &Value) -> String {
    let mut yaml = String::from(
        "# yaml-language-server: $schema=../../schemas/clyote-pipeline.schema.json\napi_version: clyote/v1\nkind: pipeline\n",
    );
    yaml::pipeline_lines(&json!({"id": id}), &mut yaml);
    yaml.push('\n');
    yaml::pipeline_lines(&json!({"extract": extract}), &mut yaml);
    yaml
}

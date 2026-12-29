//! Pins what a call writes before the command writes it.

use std::path::{Path, PathBuf};

use serde_json::Value;

use super::{Admitted, Pinned};
use crate::confine::{ARGUMENT_INVALID, PATH_OUTSIDE, Refusal, Workdir};
use crate::tools::{Arguments, Server};

/// Pins the file or folder `relative` of `base` that a call writes: inside the working
/// directory, through no symbolic link and no special file.
pub(super) fn pin_output(
    workdir: &Workdir,
    base: &Path,
    relative: &Path,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let path = base.join(relative);
    let text = path.to_str().ok_or_else(|| {
        Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "A UTF-8 output path is required.",
        )
    })?;
    if workdir.inside(workdir.root(), text, argument)? != path {
        return Err(Refusal::new(
            PATH_OUTSIDE,
            argument,
            "A generated file cannot follow a symbolic link.",
        ));
    }
    if path
        .symlink_metadata()
        .is_ok_and(|metadata| !metadata.is_file() && !metadata.is_dir())
    {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The generated path is occupied by a special file.",
        ));
    }
    admitted.pins.push(Pinned::take(path));
    Ok(())
}

/// Pins what `create stage` writes beside the Pipeline, as the outputs of `create_pipeline` are
/// pinned: the `sql` folder, each SQL file in it and each one the call names.
pub(super) fn stage_outputs(
    server: &Server,
    arguments: &Arguments<'_>,
    pipeline: &Path,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let Some(folder) = pipeline.parent() else {
        return Ok(());
    };
    pin_output(
        &server.workdir,
        folder,
        Path::new("sql"),
        argument,
        admitted,
    )?;
    let sql = folder.join("sql");
    let mut files = Vec::new();
    if sql.is_dir() {
        let unread = || {
            Refusal::new(
                ARGUMENT_INVALID,
                argument,
                "The sql directory could not be read.",
            )
        };
        for entry in sql.read_dir().map_err(|_| unread())? {
            let name = entry.map_err(|_| unread())?.file_name();
            if Path::new(&name).extension().is_some_and(|ext| ext == "sql") {
                files.push(PathBuf::from(name));
            }
        }
    }
    for property in ["transform_table", "transform_sql"] {
        let texts = arguments.value(property).and_then(Value::as_array);
        for text in texts.into_iter().flatten().filter_map(Value::as_str) {
            // A name with a separator is no table: the command refuses it.
            if let Some((table, _)) = text.split_once('=')
                && !table.contains(['/', '\\'])
            {
                files.push(PathBuf::from(format!("{table}.sql")));
            }
        }
    }
    for file in files {
        pin_output(&server.workdir, &sql, &file, argument, admitted)?;
    }
    Ok(())
}

//! What `create pipeline` says of what it did: the files, what it chose by itself and the commands
//! that come next.
use super::{Done, fill::to_fill_lines};
use crate::commands::project_dir;
use clyote_core::product::binary::CLI;
use clyote_core::product::env;
use clyote_runtime::config_location::{self, Location};
use clyote_runtime::view;
use serde_json::{Map, Value};
use std::io::IsTerminal;
use std::path::Path;

/// The database file that will hold the rows of the Pipeline at `pipeline`, in full, for a
/// destination that is one: a relative path is read from the Pipeline's folder, and one from the
/// home directory stays as it is written.
pub(super) fn database_file(
    destination: Option<&str>,
    config: &Map<String, Value>,
    pipeline: &Path,
) -> Option<String> {
    clyote_core::destinations::runtime(destination?).filter(|runtime| runtime.reads_tables())?;
    let path = config.get("path")?.as_str()?;
    if super::super::install::from_home(path) {
        return Some(path.to_owned());
    }
    let folder = pipeline.parent().unwrap_or(Path::new("."));
    Some(
        std::path::absolute(folder.join(path))
            .map_or_else(|_| path.to_owned(), |path| path.display().to_string()),
    )
}

/// The first line of a creation in the folder of one's own, which nobody named.
pub(super) fn own_folder_line(done: &Done) -> String {
    let folder = done.dir.parent().unwrap_or(&done.dir);
    let made = if done.planned.is_some() {
        "Would be created"
    } else {
        "Created"
    };
    format!(
        "{made} in {} (no project here). For a project in this folder, add --dir .",
        project_dir::shown(folder)
    )
}

/// `file`, relative to the project, as a person can open it from where they are: whole when the
/// project is the folder of one's own.
fn openable(done: &Done, file: &str) -> String {
    if done.own {
        project_dir::shown(&done.dir.join(file))
    } else {
        file.to_owned()
    }
}

/// The files `--plan` would write, and the Pipeline among them.
pub(super) fn plan_summary(done: &Done, document: &str) -> String {
    let place = if done.dir == Path::new(".") {
        String::new()
    } else {
        format!(" in {}", done.dir.display())
    };
    let files: String = done
        .files
        .iter()
        .map(|file| format!("  {file}\n"))
        .collect();
    format!(
        "Nothing was written. Without --plan this writes{place}:\n{files}{}\n{}:\n{document}{}",
        chosen_lines(done),
        done.pipeline,
        to_fill_lines(done)
    )
}

/// What the command chose by itself, or was told, that a person should know: how rows are
/// written, and which values were the destination's suggestion.
fn chosen_lines(done: &Done) -> String {
    let mut lines = String::new();
    if let Some((id, version)) = &done.published_manifest {
        let brought = if done.planned.is_some() {
            "Would bring"
        } else {
            "Brought"
        };
        lines.push_str(&format!(
            "{brought} the published manifest {id} {version} into {}/\n",
            openable(
                done,
                done.manifest
                    .rsplit_once('/')
                    .map_or("", |(folder, _)| folder)
            )
        ));
    }
    if let Some(database) = &done.database {
        lines.push_str(&format!("DuckDB file: {database}\n"));
    }
    const ONE_ROW: &str = ": one row for each primary key; a record read again replaces its row";
    let mut others = "";
    if !done.keyed.is_empty() {
        lines.push_str(&format!(
            "Write mode append_deduped for {}{ONE_ROW}\n",
            done.keyed.join(", ")
        ));
        others = " for the other streams";
    }
    if !done.replaced.is_empty() {
        lines.push_str(&format!(
            "Write mode overwrite for {}: read in full, so each run replaces the rows\n",
            done.replaced.join(", ")
        ));
        others = " for the other streams";
    }
    if let Some(mode) = done.write_mode.as_ref().filter(|_| done.rest) {
        let effect = match mode.as_str() {
            "overwrite" => ": each run replaces the rows",
            "append" if done.changes => ": each change is a row",
            "append" if done.by_column => ": each run adds the new and updated rows",
            "append" => ": each run adds rows",
            "append_deduped" => ONE_ROW,
            _ => "",
        };
        lines.push_str(&format!("Write mode {mode}{others}{effect}\n"));
    }
    for warning in &done.warnings {
        lines.push_str(warning);
        lines.push('\n');
    }
    if !done.suggested.is_empty() {
        lines.push_str(&format!(
            "Taken from what the destination suggests: {}\n",
            done.suggested.join(", ")
        ));
    }
    for note in &done.notes {
        lines.push_str(note);
        lines.push('\n');
    }
    if let Some(notice) = &done.experimental {
        lines.push_str(&format!("Notice: {notice}\n"));
    }
    lines
}

/// What the next commands call the new Pipeline, and the line that says why when that is not its
/// name: with the config location `setting`, which is not the project in `dir`, a name is looked
/// up there, where the new file is not yet.
pub(super) fn called<'a>(
    setting: Option<&str>,
    dir: &Path,
    name: &'a str,
    pipeline: &'a str,
) -> (&'a str, Option<String>) {
    let this_project = |folder: &Path| {
        matches!(
            (folder.canonicalize(), dir.canonicalize()),
            (Ok(folder), Ok(dir)) if folder == dir
        )
    };
    match setting.map(Location::parse) {
        None => (name, None),
        Some(Ok(Location::Folder(folder))) if this_project(&folder) => (name, None),
        Some(_) => (
            pipeline,
            Some(format!(
                "{} names another place for pipeline names: until the file is there, name it by its path.",
                env::CONFIG_LOCATION
            )),
        ),
    }
}

/// Said among the next commands of a destination that holds rows only.
fn control_place() -> String {
    format!(
        "Before the first run, name the place of the control records: a `control` block, or {}.",
        env::CONTROL_BUCKET
    )
}

/// ` --dotenv` when the project's `.env` holds a secret of the new Pipeline that its commands
/// leave unread: the next commands then work as they are printed.
fn dotenv_flag(done: &Done) -> &'static str {
    let Ok(text) = std::fs::read_to_string(done.dir.join(&done.pipeline)) else {
        return "";
    };
    let names: Vec<&str> = text
        .split("env:")
        .skip(1)
        .filter_map(|rest| {
            rest.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .next()
        })
        .filter(|name| !name.is_empty())
        .collect();
    let connector = done.destination.as_deref().unwrap_or_default();
    if clyote_core::secrets::dotenv::holds_unread(&done.dir, &names, connector) {
        " --dotenv"
    } else {
        ""
    }
}

/// The files written beside the manifest and the Pipeline, on one grey line: nobody asked for
/// them by name.
fn also_wrote(done: &Done) -> Option<String> {
    let manifest_folder = done.manifest.rsplit_once('/').map(|(folder, _)| folder);
    let mut others: Vec<&str> = done
        .files
        .iter()
        .filter(|file| {
            **file != done.manifest
                && **file != done.pipeline
                && !manifest_folder.is_some_and(|folder| file.starts_with(folder))
        })
        .map(|file| {
            if file.starts_with("schemas/") {
                "schemas/"
            } else {
                file
            }
        })
        .collect();
    others.dedup();
    let others: Vec<String> = others.iter().map(|file| openable(done, file)).collect();
    (!others.is_empty()).then(|| {
        view::painted(
            &format!("Also wrote: {}", others.join(", ")),
            view::Tone::Dim,
            std::io::stdout().is_terminal(),
        )
    })
}

/// Said before the command that gives a Pipeline with no destination one.
const LOAD_IT: &str = "To load it, give it a destination:";

/// Which file is which, and the commands that come next.
pub(super) fn summary(done: &Done) -> String {
    let Done { name, source, .. } = done;
    let manifest = &openable(done, &done.manifest);
    let pipeline = &openable(done, &done.pipeline);
    let width = manifest.len().max(pipeline.len());
    let joins = match &done.destination {
        Some(destination) => format!("connects {source} to {destination}"),
        None => format!("reads {source}; it has no destination yet"),
    };
    let place = if done.dir == Path::new(".") || done.own {
        String::new()
    } else {
        format!(" in {}", done.dir.display())
    };
    let chosen = chosen_lines(done);
    let setting = config_location::setting();
    let (target, why) = called(setting.as_deref(), &done.dir, name, &done.pipeline);
    let flag = dotenv_flag(done);
    let also = also_wrote(done).map_or_else(String::new, |line| format!("{line}\n"));
    // A key that is still to set comes before the commands that need it.
    let mut set = to_fill_lines(done);
    if !set.is_empty() {
        set.push('\n');
    }
    let mut text = format!(
        "{manifest:width$}  the source\n{pipeline:width$}  {joins}\n{also}{chosen}{set}Next{place}:\n  {CLI} sample {target}{flag}\n"
    );
    if done.destination.is_some() {
        text.push_str(&format!("  {CLI} run {target}{flag}\n"));
    }
    if let Some(command) = &done.destination_command {
        text.push_str(&format!("{LOAD_IT}\n  {command}\n"));
    }
    if done.needs_control_place {
        text.push_str(&format!("{}\n", control_place()));
    }
    if let Some(why) = why {
        text.push_str(&format!("{why}\n"));
    }
    text
}

/// [`summary`] as finished steps: each file written, then the commands to run next.
pub(super) fn summary_steps(done: &Done) -> String {
    let Done {
        name,
        source,
        pipeline,
        ..
    } = done;
    let joins = match &done.destination {
        Some(destination) => format!("connects {source} to {destination}"),
        None => format!("reads {source}; it has no destination yet"),
    };
    let manifest = &done.manifest;
    let mut text = format!(
        "{}\n{}\n",
        // A manifest the project already had is read, not written.
        view::step_line_out(
            if done.files.contains(manifest) {
                "Wrote"
            } else {
                "Uses"
            },
            &openable(done, manifest),
            "(the source)"
        ),
        view::step_line_out("Wrote", &openable(done, pipeline), &format!("({joins})"))
    );
    if let Some(line) = also_wrote(done) {
        text.push_str(&format!("    {line}\n"));
    }
    for line in chosen_lines(done).lines() {
        text.push_str(&format!("    {line}\n"));
    }
    let place = if done.dir == Path::new(".") || done.own {
        String::new()
    } else {
        format!(" in {}", done.dir.display())
    };
    let setting = config_location::setting();
    let (target, why) = called(setting.as_deref(), &done.dir, name, pipeline);
    let flag = dotenv_flag(done);
    text.push_str(&to_fill_lines(done));
    text.push_str(&format!(
        "\n  Next{place}:\n    {CLI} sample {target}{flag}\n"
    ));
    if done.destination.is_some() {
        text.push_str(&format!("    {CLI} run {target}{flag}\n"));
    }
    if let Some(command) = &done.destination_command {
        text.push_str(&format!("    {LOAD_IT}\n      {command}\n"));
    }
    if done.needs_control_place {
        text.push_str(&format!("    {}\n", control_place()));
    }
    if let Some(why) = why {
        text.push_str(&format!("    {why}\n"));
    }
    text
}

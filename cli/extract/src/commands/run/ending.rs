//! The end of a run: where its rows are, what it says of them and the command to run next.

use std::collections::BTreeMap;

use clyote_runtime::companion::{self, TRANSFORM};
use clyote_runtime::pipeline_arg::shown;
use clyote_runtime::result::StreamCount;
use clyote_runtime::suggest::Asked;
use clyote_runtime::{table_names, view};

/// The full path of the database file the Pipeline writes, for a destination that is one.
pub(super) fn database_file(loaded: &clyote_core::ValidatedConfiguration) -> Option<String> {
    let runtime = clyote_core::destinations::runtime(&loaded.destination_type)?;
    let path = runtime
        .control_database_path(loaded)
        .filter(|_| runtime.reads_tables())?;
    Some(
        std::path::absolute(&path)
            .unwrap_or(path)
            .display()
            .to_string(),
    )
}

/// The first table a run of `loaded` wrote in a database, by the name SQL reads it under.
pub(super) fn loaded_table(
    manifest: &clyote_core::commit::RunManifest,
    loaded: &clyote_core::ValidatedConfiguration,
) -> Option<String> {
    let runtime = clyote_core::destinations::runtime(&manifest.configuration.destination_type)?;
    manifest
        .external_outputs
        .iter()
        .filter(|_| runtime.reads_tables())
        .find_map(|output| table_names::raw_of(loaded, &output.stream))
}

/// The command that shows the first rows of `table` of the pipeline at `path`.
pub(in crate::commands) fn query_command(path: &std::path::Path, table: &str) -> String {
    asked(&shown(path)).rows_of(table)
}

/// The pipeline `name`, as a command asks of it.
const fn asked(name: &str) -> Asked<'_> {
    Asked::Pipeline {
        name,
        sample: false,
    }
}

/// Whether this installation has the tool `query` is part of.
pub(in crate::commands) fn queries() -> bool {
    companion::installed(&TRANSFORM).is_ok()
}

/// The folder a person finds the tables in, for a local destination without a `path`: its
/// directory is the one of Clyote's own store.
#[cfg(feature = "localfs")]
pub(super) fn tables_folder(loaded: &clyote_core::ValidatedConfiguration) -> Option<String> {
    clyote_runtime::flat_parts::tables_folder(loaded).map(|folder| folder.display().to_string())
}

#[cfg(not(feature = "localfs"))]
pub(super) fn tables_folder(_loaded: &clyote_core::ValidatedConfiguration) -> Option<String> {
    None
}

/// The rows of each stream, and where each incremental one began to read.
type Streams<'a> = (
    &'a BTreeMap<String, StreamCount>,
    &'a BTreeMap<String, String>,
);

/// The end of a run as a person reads it: the rows of each stream, the time, the destination and
/// the next command.
pub(super) fn summary_lines(
    (rows, since): Streams<'_>,
    elapsed: std::time::Duration,
    (kind, place): (&str, &str),
    next: Option<String>,
) -> Vec<String> {
    let mut lines: Vec<String> = rows
        .iter()
        .map(|(stream, count)| {
            let from = since.get(stream).map(String::as_str);
            let stream = clyote_runtime::table::clean(stream);
            format!("  {stream}: {}", count.said_since("row", from))
        })
        .collect();
    // A run into a sample has no destination to name.
    let destination = match (kind, place) {
        ("", _) => String::new(),
        (kind, "") => format!(" Destination: {kind}."),
        (kind, place) => format!(" Destination: {kind} {}.", shown_place(place)),
    };
    lines.push(format!(
        "Finished in {:.1} s.{destination}",
        elapsed.as_secs_f64()
    ));
    if let Some(next) = next {
        lines.push(format!("Next: {next}"));
    }
    lines
}

/// [`summary_lines`] as finished steps at a terminal: one line a stream, the time and the
/// destination, then the command to run next.
pub(super) fn summary_steps((rows, since): Streams<'_>, lines: Vec<String>) -> Vec<String> {
    let mut steps: Vec<String> = rows
        .iter()
        .map(|(stream, count)| {
            let from = since.get(stream).map(String::as_str);
            let stream = clyote_runtime::table::clean(stream);
            view::step_line_out(&stream, &count.said_since("row", from), "")
        })
        .collect();
    for line in lines.into_iter().skip(rows.len()) {
        if let Some(finished) = line.strip_prefix("Finished ") {
            let finished = finished.trim_end_matches('.');
            steps.push(view::step_line_out("Finished", finished, ""));
        } else if let Some(next) = line.strip_prefix("Next: ") {
            steps.push(view::next_block(next));
        } else {
            steps.push(line);
        }
    }
    steps
}

/// `place` as a person reads it: relative below the current folder, from `~` below the home
/// folder, and as it is otherwise.
pub(in crate::commands) fn shown_place(place: &str) -> String {
    let current = std::env::current_dir().ok();
    let near = from_here(place, current.as_deref());
    clyote_core::home::shown(std::path::Path::new(&near))
}

/// `place` as a person standing in `current` would type it: relative when it is a directory
/// inside that one, and as it is otherwise.
pub(super) fn from_here(place: &str, current: Option<&std::path::Path>) -> String {
    current
        .and_then(|current| std::path::Path::new(place).strip_prefix(current).ok())
        .filter(|inside| !inside.as_os_str().is_empty())
        .map_or_else(|| place.to_owned(), |inside| inside.display().to_string())
}

/// What a person does after a run in which nothing failed: see the tables where the rows can be
/// read, by `query` when this installation `queries`, else by `export`; else ask for the status.
pub(in crate::commands) fn next_command(
    path: &std::path::Path,
    readable: bool,
    queries: bool,
) -> String {
    if readable && queries {
        asked(&shown(path)).list()
    } else if readable {
        format!(
            "{} export pipeline {} --limit 10",
            clyote_core::product::command::CLI,
            status_argument(path)
        )
    } else {
        status_command(path)
    }
}

/// The command that shows what the runs of the pipeline at `path` came to.
fn status_command(path: &std::path::Path) -> String {
    format!(
        "{} status pipeline {}",
        clyote_core::product::command::CLI,
        status_argument(path)
    )
}

/// The words that name the pipeline at `path` in the next command: its name when it has one, else
/// its file.
pub(in crate::commands) fn status_argument(path: &std::path::Path) -> String {
    clyote_runtime::suggest::named(&shown(path))
}

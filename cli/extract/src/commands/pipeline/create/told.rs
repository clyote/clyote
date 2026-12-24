//! What `create pipeline` says of what it did: the files, what it chose by itself and the commands
//! that come next.
use super::{Done, fill::to_fill_lines};
use clyote_core::product::binary::CLI;
use clyote_runtime::view;
use std::path::Path;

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
    if let Some(mode) = &done.write_mode {
        let effect = match mode.as_str() {
            "overwrite" => ": each run replaces the rows",
            "append" if done.changes => ": each change is a row",
            "append" if done.by_column => ": each run adds the new and updated rows",
            "append" => ": each run adds rows",
            _ => "",
        };
        lines.push_str(&format!("Write mode {mode}{effect}\n"));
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
    lines
}

/// Which file is which, and the commands that come next.
pub(super) fn summary(done: &Done) -> String {
    let Done {
        name,
        source,
        pipeline,
        ..
    } = done;
    let manifest = format!("manifests/{source}/manifest.yaml");
    let width = manifest.len().max(pipeline.len());
    let joins = match &done.destination {
        Some(destination) => format!("connects {source} to {destination}"),
        None => format!("reads {source}; it has no destination yet"),
    };
    let place = if done.dir == Path::new(".") {
        String::new()
    } else {
        format!(" in {}", done.dir.display())
    };
    let chosen = chosen_lines(done);
    let mut text = format!(
        "{manifest:width$}  the source\n{pipeline:width$}  {joins}\n{chosen}Next{place}, after a look at the values and secret references:\n  {CLI} sample {name}\n"
    );
    if done.destination.is_some() {
        text.push_str(&format!("  {CLI} run {name}\n"));
    }
    text.push_str(&to_fill_lines(done));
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
    let manifest = format!("manifests/{source}/manifest.yaml");
    let mut text = format!(
        "{}\n{}\n",
        // A manifest the project already had is read, not written.
        view::step_line_out(
            if done.files.contains(&manifest) {
                "Wrote"
            } else {
                "Uses"
            },
            &manifest,
            "(the source)"
        ),
        view::step_line_out("Wrote", pipeline, &format!("({joins})"))
    );
    for line in chosen_lines(done).lines() {
        text.push_str(&format!("    {line}\n"));
    }
    let place = if done.dir == Path::new(".") {
        String::new()
    } else {
        format!(" in {}", done.dir.display())
    };
    text.push_str(&format!(
        "\n  Next{place}, after a look at the values and secret references:\n    {CLI} sample {name}\n"
    ));
    if done.destination.is_some() {
        text.push_str(&format!("    {CLI} run {name}\n"));
    }
    text.push_str(&to_fill_lines(done));
    text
}

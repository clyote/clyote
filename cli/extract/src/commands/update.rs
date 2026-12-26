//! `clyote update`: it only looks. The version of this program and the newest release, and each
//! published source the Pipelines of the project name with the newest version this program
//! supports, each with what to run or write. It changes no file of the project and never replaces
//! the program. [`notice`] is the line at the end of another command that sends a person here.
#![cfg_attr(not(feature = "http"), allow(dead_code))]
use super::source_index::Version;
use clyote_core::product::{DISPLAY_NAME, command::CLI, release};
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_SUCCESS};
use clyote_runtime::outln;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

mod installed;
mod look;
pub(crate) mod notice;
mod project;

use installed::Installed;
use look::{Addresses, Cache, Found, Problem};
use project::{Project, Source};

/// The longest a look a person asked for waits for one answer.
const LIMIT: Duration = Duration::from_secs(30);

#[derive(clap::Args)]
pub(crate) struct UpdateArgs {
    /// The project: the directory that holds `pipelines/` and `manifests/`. Without it, the
    /// config location, else the current folder, else the configuration folder.
    #[arg(long)]
    dir: Option<PathBuf>,
}

/// What one `update` says.
struct Report {
    /// The running version.
    version: &'static str,
    running: Version,
    newest: Result<Version, Problem>,
    installed: Installed,
    /// The project as named to the person.
    dir: String,
    project: Project,
    /// Why the published sources could not be read.
    unread: Option<Problem>,
}

impl Report {
    fn new(dir: &Path, found: Found, installed: Installed) -> Self {
        let running = Version::running();
        let (index, unread) = match found.index {
            Ok((index, _)) => (Some(index), None),
            Err(problem) => (None, Some(problem)),
        };
        Self {
            version: env!("CARGO_PKG_VERSION"),
            running,
            newest: found.release,
            installed,
            dir: dir.display().to_string(),
            project: project::read(dir, index.as_ref(), running),
            unread,
        }
    }

    /// The newest release, when it is later than the running version.
    fn newer(&self) -> Option<Version> {
        self.newest.ok().filter(|newest| *newest > self.running)
    }

    /// Why the published sources could not be read, when the answer needed them.
    fn missed_sources(&self) -> Option<Problem> {
        self.unread.filter(|_| !self.project.sources.is_empty())
    }

    fn exit(&self) -> u8 {
        if self.newest.is_err() || self.missed_sources().is_some() {
            EXIT_FAILURE
        } else {
            EXIT_SUCCESS
        }
    }

    fn to_json(&self) -> Value {
        let mut unavailable = Vec::new();
        if let Err(problem) = self.newest {
            unavailable.push(json!({"what": "release", "message": problem.why()}));
        }
        if let Some(problem) = self.unread {
            unavailable.push(json!({"what": "sources", "message": problem.why()}));
        }
        let command = self
            .newer()
            .and_then(|newest| self.installed.command(&newest.to_string()));
        json!({
            "schema_version": 1,
            "changed": false,
            "program": {
                "version": self.version,
                "newest": self.newest.ok().map(|newest| newest.to_string()),
                "newer": self.newer().is_some(),
                "installed_with": self.installed.name(),
                "command": command,
                "guide": release::UPGRADING_URL,
            },
            "project": self.dir,
            "sources": self.project.sources.iter().map(Source::to_json).collect::<Vec<_>>(),
            "unreadable": self.project.unreadable,
            "unavailable": unavailable,
        })
    }

    /// The lines about the program.
    fn program_lines(&self) -> Vec<String> {
        let version = self.version;
        let newest = match self.newest {
            Ok(newest) => newest,
            Err(problem) => {
                return vec![format!(
                    "The newest release could not be read: {}. This is {DISPLAY_NAME} {version}.",
                    problem.why()
                )];
            }
        };
        if newest < self.running {
            return vec![format!(
                "This is {DISPLAY_NAME} {version}, later than the newest release, {newest}."
            )];
        }
        if newest == self.running {
            return vec![format!("{DISPLAY_NAME} {version} is the newest release.")];
        }
        let out = format!("{DISPLAY_NAME} {newest} is out (this is {version}).");
        let newest = newest.to_string();
        let update = match (&self.installed, self.installed.command(&newest)) {
            (Installed::Image, Some(command)) => {
                format!("Update: deploy the image whose digest `{command}` prints.")
            }
            (_, Some(command)) => format!("Update: {command}"),
            (_, None) => format!(
                "Update the way you installed it: {}",
                release::UPGRADING_URL
            ),
        };
        vec![out, update]
    }

    /// The lines about one Pipeline.
    fn source_lines(source: &Source) -> Vec<String> {
        let Source {
            pipeline,
            id,
            path,
            version,
            ..
        } = source;
        let state = match &source.newest {
            Some(newest) if source.newer => format!(", newer: {newest}"),
            // Said only of a version this program knows to be the newest.
            Some(newest) if newest == version => ", the newest".to_owned(),
            _ => String::new(),
        };
        let mut lines = if source.official {
            vec![format!("  {pipeline}: {}{state}", source.manifest)]
        } else {
            vec![format!(
                "  {pipeline}: manifests/{id}/ is the published {id} {version}{state}"
            )]
        };
        if let Some(write) = source.write() {
            lines.push(if source.official {
                format!("    write `{write}` in {path}")
            } else {
                format!("    to follow the published source, write `{write}` in {path}")
            });
        }
        if let Some((later, program)) = &source.needs {
            lines.push(format!(
                "    {id} {later} needs {DISPLAY_NAME} {program} or later"
            ));
        }
        lines
    }

    fn text(&self) -> String {
        let mut lines = self.program_lines();
        lines.push(String::new());
        let dir = &self.dir;
        if let Some(problem) = self.missed_sources() {
            lines.push(format!(
                "The published sources could not be read: {}.",
                problem.why()
            ));
        }
        if self.project.sources.is_empty() {
            lines.push(format!(
                "No Pipeline of the project ({dir}) names a published source."
            ));
        } else {
            lines.push(format!("Published sources of the project ({dir}):"));
            lines.extend(self.project.sources.iter().flat_map(Self::source_lines));
        }
        for path in &self.project.unreadable {
            lines.push(format!("Not read: {path} (`{CLI} validate` says why)."));
        }
        lines.push(String::new());
        lines.push(format!("`{CLI} update` only looks: nothing was changed."));
        lines.join("\n")
    }
}

/// The project `update` reads without `--dir` and a config location: the folder one is in, else the
/// configuration folder when only that has Pipelines.
fn project_folder(here: PathBuf, config: &Path) -> PathBuf {
    if !here.join("pipelines").is_dir() && config.join("pipelines").is_dir() {
        config.to_path_buf()
    } else {
        here
    }
}

/// `clyote update`.
pub(crate) fn run(args: UpdateArgs, json: bool) -> ExitCode {
    if !cfg!(feature = "http") {
        return clyote_runtime::exit::command_not_compiled(
            clyote_core::product::binary::CLI,
            "update",
            "http",
            json,
        );
    }
    let asked = args.dir.is_some();
    let mut dir = match super::bundle_dir(args.dir, json) {
        Ok(dir) => dir,
        Err(code) => return code,
    };
    if !asked && dir == Path::new(".") {
        dir = project_folder(dir, &clyote_core::home::config_root().join("config"));
    }
    let addresses = Addresses::of_process();
    let found = look::look(&addresses, &look::get_within(LIMIT));
    // Kept for the line of other commands, which need not repeat what was just read.
    if let Some(file) = look::cache_of_process() {
        let mut kept = Cache::read(&file);
        kept.looked_at = notice::now();
        kept.said_at = kept.looked_at;
        kept.keep(&found, &addresses.registry);
        kept.write(&file);
    }
    let report = Report::new(&dir, found, installed::of_process());
    if json {
        outln!(
            "{}",
            serde_json::to_string_pretty(&report.to_json()).expect("a report serializes")
        );
    } else {
        outln!("{}", report.text());
    }
    ExitCode::from(report.exit())
}

#[cfg(test)]
#[path = "../../tests/unit/commands/update/tests.rs"]
mod tests;

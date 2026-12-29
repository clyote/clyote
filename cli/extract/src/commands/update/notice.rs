//! The line at the end of a command that says something newer exists. It is for a person alone:
//! standard error is a terminal, and no program reads the command. At most one look and one line a
//! day, no wait beyond [`LIMIT`], and every failure is silent. It never changes standard output, an
//! exit code or a run.
use super::look::{self, Addresses, Cache, Get};
use super::{installed, project};
use crate::commands::source_index::{Index, Version};
use clyote_core::product::{DISPLAY_NAME, command::CLI, env};
use clyote_core::settings::{self, Settings};
use clyote_runtime::companion::forward;
use std::ffi::OsString;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DAY: u64 = 24 * 60 * 60;

/// The longest a command waits for a look, counted from its start: a command that takes longer
/// does not wait at all.
const LIMIT: Duration = Duration::from_secs(1);

/// The words after which no line is said: a service, a server for agents, the command that says it
/// all itself, and the script a shell reads at its start.
const QUIET_COMMANDS: [&str; 4] = ["serve", "mcp", "update", "completions"];

/// The options before a command that take a value.
const VALUE_OPTIONS: [&str; 4] = [
    "--log-level",
    "--log_level",
    "--log-format",
    "--config-location",
];

/// The words of `args`, the program name left out, up to `--`.
fn words(args: &[OsString]) -> Vec<&str> {
    args.iter()
        .skip(1)
        .filter_map(|word| word.to_str())
        .take_while(|word| *word != "--")
        .collect()
}

/// The commands of other surfaces: the word after one of them is a command too.
const SURFACES: [&str; 3] = ["ops", "enrich", "transform"];

/// The words that are commands or arguments, the options before a command and their values left
/// out.
fn command_words<'a>(words: &[&'a str]) -> Vec<&'a str> {
    let mut rest = words.iter();
    let mut found = Vec::new();
    while let Some(word) = rest.next() {
        if VALUE_OPTIONS.contains(word) {
            rest.next();
        } else if !word.starts_with('-') {
            found.push(*word);
        }
    }
    found
}

/// Whether the command of `words` is one no line is said after.
fn quiet_command(words: &[&str]) -> bool {
    let commands = command_words(words);
    let named = |at: usize| {
        commands
            .get(at)
            .is_some_and(|word| QUIET_COMMANDS.contains(word))
    };
    named(0)
        || commands.starts_with(&["list", "updates"])
        || (commands.first().is_some_and(|word| SURFACES.contains(word)) && named(1))
}

/// The value of `option`, as `option=value` or as the word after it.
fn value_of<'a>(words: &[&'a str], option: &str) -> Option<&'a str> {
    words.iter().enumerate().find_map(|(at, word)| {
        if *word == option {
            return words.get(at + 1).copied();
        }
        word.strip_prefix(option)?.strip_prefix('=')
    })
}

/// Whether a person may be told: by the words of the command, the environment, whether standard
/// error is a terminal and whether this is the program of the container image.
pub(super) fn allowed(
    args: &[OsString],
    variable: impl Fn(&str) -> Option<String>,
    terminal: bool,
    image: bool,
) -> bool {
    let set = |name: &str| variable(name).filter(|value| !value.is_empty());
    let quiet = [env::QUIET, env::TRANSFORM_QUIET, env::ENRICH_QUIET]
        .iter()
        .any(|name| set(name).as_deref() == Some("1"));
    let switched_off = set(env::NO_UPDATE_CHECK).is_some_and(|value| value != "0");
    if !terminal || image || quiet || switched_off || set("CI").is_some() {
        return false;
    }
    let words = words(args);
    let for_a_program = words
        .iter()
        .any(|word| matches!(*word, "--json" | "--quiet" | "-q"))
        || value_of(&words, "--log-format") == Some("json");
    !for_a_program && !quiet_command(&words)
}

/// The project whose sources are counted: `--dir`, else the folder of a Pipeline file the command
/// names, else the folder one is in, else the configuration folder. `None` when the config is read
/// from somewhere else, or there is no project.
pub(super) fn project_of(
    args: &[OsString],
    located: bool,
    here: &Path,
    config: &Path,
) -> Option<PathBuf> {
    let words = words(args);
    if located || value_of(&words, "--config-location").is_some() {
        return None;
    }
    if let Some(dir) = value_of(&words, "--dir") {
        return Some(here.join(dir));
    }
    let of_file = words.iter().skip(1).find_map(|word| {
        let file = here.join(word);
        if !file.is_file() {
            return None;
        }
        settings::file_of(&file)?.parent().map(Path::to_path_buf)
    });
    of_file.or_else(|| {
        [here, config]
            .into_iter()
            .find(|folder| folder.join("pipelines").is_dir())
            .map(Path::to_path_buf)
    })
}

/// Whether the `settings.yaml` of a folder asks for silence: it switches the look off, or has
/// every command write for a program.
fn asks_silence(settings: &Settings) -> bool {
    settings.update_check() == Some(false) || settings.log_format() == Some("json")
}

/// [`asks_silence`] of any of `folders`. A file that cannot be read is taken to ask for it.
pub(super) fn silenced(folders: &[&Path]) -> bool {
    folders
        .iter()
        .any(|folder| match settings::of_folder(folder) {
            Ok(found) => found.as_ref().is_some_and(asks_silence),
            Err(_) => true,
        })
}

/// The line, when there is something newer than the running `version`.
pub(super) fn line(version: &str, newest: Option<Version>, sources: usize) -> Option<String> {
    let program =
        newest.map(|newest| format!("{DISPLAY_NAME} {newest} is out (this is {version})"));
    let sources = match sources {
        0 => None,
        1 => Some("1 source of this project has a newer version".to_owned()),
        many => Some(format!(
            "{many} sources of this project have a newer version"
        )),
    };
    let said = match (program, sources) {
        (Some(program), Some(sources)) => format!("{program} and {sources}"),
        (Some(one), None) | (None, Some(one)) => one,
        (None, None) => return None,
    };
    Some(format!("{said}: {CLI} list updates"))
}

/// A command a person may be told something after.
pub(super) struct Watch {
    cache: PathBuf,
    started: Instant,
    looking: Option<mpsc::Receiver<()>>,
}

/// Before a command: starts the look of the day beside it, when the last one is a day old. The time
/// is kept before anything is asked, so a machine with no network asks once a day too; when it
/// cannot be kept, nothing is asked and nothing said.
pub(super) fn begin<G>(cache: PathBuf, addresses: Addresses, now: u64, get: G) -> Option<Watch>
where
    G: Fn(&str, usize, bool) -> Result<Vec<u8>, crate::commands::source_pull::FetchFault>
        + Send
        + Sync
        + 'static,
{
    let started = Instant::now();
    let mut kept = Cache::read(&cache);
    let due = kept.registry != look::without_userinfo(&addresses.registry)
        || kept.looked_at > now
        || now - kept.looked_at >= DAY;
    let mut looking = None;
    if due {
        kept.looked_at = now;
        kept.of_registry(&addresses.registry);
        if !kept.write(&cache) {
            return None;
        }
        let (done, wait) = mpsc::channel();
        let file = cache.clone();
        std::thread::Builder::new()
            .spawn(move || {
                let get: &Get = &get;
                let found = look::look(&addresses, get);
                let mut kept = Cache::read(&file);
                kept.keep(&found, &addresses.registry);
                kept.write(&file);
                let _ = done.send(());
            })
            .ok()?;
        looking = Some(wait);
    }
    Some(Watch {
        cache,
        started,
        looking,
    })
}

impl Watch {
    /// After the command: the line, once a day. `sources` counts the sources of the project that
    /// have a newer version in the index.
    pub(super) fn finish(
        self,
        now: u64,
        limit: Duration,
        version: &str,
        running: Version,
        sources: impl FnOnce(Option<&Index>) -> usize,
    ) -> Option<String> {
        if let Some(looking) = &self.looking {
            // A look that is not done in time ends with the process.
            let _ = looking.recv_timeout(limit.saturating_sub(self.started.elapsed()));
        }
        let mut kept = Cache::read(&self.cache);
        if kept.said_at <= now && now - kept.said_at < DAY {
            return None;
        }
        let newest = kept.release().filter(|newest| *newest > running);
        let index = kept.index();
        let said = line(version, newest, sources(index.as_ref()))?;
        kept.said_at = now;
        kept.write(&self.cache).then_some(said)
    }
}

pub(super) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Whether standard error is a terminal.
fn terminal() -> bool {
    std::io::stderr().is_terminal() || test_terminal()
}

#[cfg(debug_assertions)]
fn test_terminal() -> bool {
    std::env::var(env::TEST_STDERR_TERMINAL).is_ok_and(|value| value == "1")
}

#[cfg(not(debug_assertions))]
fn test_terminal() -> bool {
    false
}

/// What one command does about the line: nothing, or look and say.
pub struct UpdateNotice(Option<(Watch, Option<PathBuf>)>);

impl UpdateNotice {
    /// Before the command of `args`, the program name first, runs. `child` says that another
    /// command of this program started the process.
    #[must_use]
    pub fn start(args: &[OsString], child: bool) -> Self {
        Self(Self::watch(args, child))
    }

    fn watch(args: &[OsString], child: bool) -> Option<(Watch, Option<PathBuf>)> {
        if child || args.get(1).is_some_and(|word| word == forward::CHILD) {
            return None;
        }
        let image = std::env::current_exe()
            .is_ok_and(|exe| installed::is_image(&exe, |path| path.exists()));
        let variable =
            |name: &str| std::env::var_os(name).map(|value| value.to_string_lossy().into_owned());
        if !allowed(args, variable, terminal(), image) {
            return None;
        }
        let here = std::env::current_dir().ok()?;
        let config = clyote_core::home::config_root().join("config");
        let project = project_of(
            args,
            std::env::var_os(env::CONFIG_LOCATION).is_some_and(|value| !value.is_empty()),
            &here,
            &config,
        );
        let mut folders = vec![here.as_path(), config.as_path()];
        folders.extend(project.as_deref());
        if silenced(&folders) {
            return None;
        }
        let watch = begin(
            look::cache_of_process()?,
            Addresses::of_process(),
            now(),
            look::client_within(LIMIT),
        )?;
        Some((watch, project))
    }

    /// After the command: the line on standard error, when there is one.
    pub fn say(self) {
        let Some((watch, project)) = self.0 else {
            return;
        };
        // The Pipeline the command loaded may be of a folder that asks for silence.
        if settings::of_process().as_ref().is_some_and(asks_silence) {
            return;
        }
        let running = Version::running();
        let said = watch.finish(now(), LIMIT, env!("CARGO_PKG_VERSION"), running, |index| {
            project.as_deref().map_or(0, |dir| {
                index.map_or(0, |index| project::read(dir, Some(index), running).newer())
            })
        });
        if let Some(said) = said {
            eprintln!("{said}");
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/update/notice.rs"]
mod tests;

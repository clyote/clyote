//! The grammar of the commands: verb, kind, name. A name has its kind in front of it.
//!
//! Each command's tree takes that form alone, so help and completions teach nothing else. What
//! was written before the kind was part of a command (`run orders`, `sample --source pokeapi`) is
//! rewritten here into the new form before anything parses it. This is the one place that reads
//! "kind name" for every verb, and the old forms go when the rewriting goes.

use std::ffi::OsString;
use std::io::IsTerminal;
use std::process::ExitCode;
use std::sync::OnceLock;

use clap::{Arg, ArgAction, Command};

use crate::exit::{EXIT_SUCCESS, EXIT_USAGE};
use crate::pipeline_arg::{Places, shell_word};
use crate::view;

/// What a name names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Pipeline,
    Source,
    Project,
}

impl Kind {
    /// The word of a command.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Pipeline => "pipeline",
            Self::Source => "source",
            Self::Project => "project",
        }
    }

    /// The kind `word` names. `manifest` is the former word for a source, taken for ever.
    #[must_use]
    pub fn of(word: &str) -> Option<Self> {
        match word {
            "pipeline" => Some(Self::Pipeline),
            "source" | "manifest" => Some(Self::Source),
            "project" => Some(Self::Project),
            _ => None,
        }
    }

    const fn a_thing(self) -> &'static str {
        match self {
            Self::Pipeline => "a pipeline",
            Self::Source => "a source",
            Self::Project => "a serve project",
        }
    }
}

/// A command of `clyote ops` or `clyote enrich`, whose kind comes before the name as everywhere:
/// `$verb` is the command without it, and `$args` what it takes after the word `pipeline`.
#[macro_export]
macro_rules! of_a_pipeline {
    ($(#[$doc:meta])* $visibility:vis $verb:ident, $kind:ident, $args:ty) => {
        #[derive(::clap::Args)]
        #[command(disable_help_subcommand = true, arg_required_else_help = true)]
        $visibility struct $verb {
            #[command(subcommand)]
            kind: $kind,
        }

        #[derive(::clap::Subcommand)]
        enum $kind {
            $(#[$doc])*
            Pipeline($args),
        }

        #[allow(dead_code)]
        impl $verb {
            fn args(&self) -> &$args {
                let $kind::Pipeline(args) = &self.kind;
                args
            }

            fn args_mut(&mut self) -> &mut $args {
                let $kind::Pipeline(args) = &mut self.kind;
                args
            }

            fn into_args(self) -> $args {
                let $kind::Pipeline(args) = self.kind;
                args
            }
        }
    };
}

/// A command whose name has a kind in front of it.
#[derive(Debug)]
pub struct Verb {
    /// Its words, without a kind: `["reset", "state"]`.
    pub words: &'static [&'static str],
    /// The kinds it takes; the first is what a command written without one means.
    pub kinds: &'static [Kind],
    /// `--source ID` was the way to name a source.
    pub source_option: bool,
}

const fn verb(words: &'static [&'static str], kinds: &'static [Kind]) -> Verb {
    Verb {
        words,
        kinds,
        source_option: false,
    }
}

const fn of_source(words: &'static [&'static str], kinds: &'static [Kind]) -> Verb {
    Verb {
        words,
        kinds,
        source_option: true,
    }
}

const PIPELINE: &[Kind] = &[Kind::Pipeline];
const SOURCE: &[Kind] = &[Kind::Source];
const BOTH: &[Kind] = &[Kind::Pipeline, Kind::Source];

/// The commands of `clyote` itself.
pub const CLYOTE: &[Verb] = &[
    of_source(&["remove", "sample"], BOTH),
    verb(&["list", "streams"], BOTH),
    verb(&["list", "runs"], PIPELINE),
    verb(&["list", "repairs"], PIPELINE),
    verb(&["show", "state"], PIPELINE),
    verb(&["detect", "pagination"], SOURCE),
    verb(&["infer", "schema"], SOURCE),
    verb(
        &["validate"],
        &[Kind::Pipeline, Kind::Source, Kind::Project],
    ),
    verb(&["check"], BOTH),
    of_source(&["sample"], BOTH),
    of_source(&["run"], BOTH),
    verb(&["serve"], &[Kind::Pipeline, Kind::Project]),
    verb(&["status"], PIPELINE),
    of_source(&["export"], BOTH),
    of_source(&["query"], BOTH),
    verb(&["repair"], PIPELINE),
    verb(&["reset", "state"], PIPELINE),
];

/// The commands of `clyote ops`.
pub const OPS: &[Verb] = &[
    verb(&["clean"], PIPELINE),
    verb(&["history", "audit"], PIPELINE),
    verb(&["history", "index"], PIPELINE),
    verb(&["iceberg"], PIPELINE),
    verb(&["flat-parts"], PIPELINE),
    verb(&["repartition"], PIPELINE),
    verb(&["attachments", "inventory"], PIPELINE),
    verb(&["attachments", "sync"], PIPELINE),
];

/// The commands of `clyote enrich`.
pub const ENRICH: &[Verb] = &[
    verb(&["eval"], PIPELINE),
    verb(&["taxonomy", "propose"], PIPELINE),
    verb(&["taxonomy", "approve"], PIPELINE),
    verb(&["taxonomy", "drift"], PIPELINE),
];

/// `command`, the words of a command after the program's name, with the kind it takes when none is
/// written: `run` is `run pipeline`. A command that takes no kind stays as it is.
#[must_use]
pub fn written(command: &str) -> String {
    let (verbs, words) = [("ops ", OPS), ("enrich ", ENRICH)]
        .into_iter()
        .find_map(|(surface, verbs)| Some((verbs, command.strip_prefix(surface)?)))
        .unwrap_or((CLYOTE, command));
    verbs
        .iter()
        .find(|verb| verb.words.join(" ") == words)
        .map_or_else(
            || command.to_owned(),
            |verb| format!("{command} {}", verb.kinds[0].word()),
        )
}

/// The arguments in the new form, and whether they were written in an old one.
#[derive(Debug, PartialEq, Eq)]
pub struct Rewritten {
    pub args: Vec<OsString>,
    pub old: bool,
}

/// Rewrites `args`, the program name first, into the form `root`, the command tree of the program
/// `cli`, parses. `is_pipeline` says whether there is a pipeline of a name, for one named like a
/// kind.
///
/// # Errors
/// What to say of words that are no command in either form.
pub fn rewrite(
    args: &[OsString],
    cli: &str,
    root: &Command,
    verbs: &[Verb],
    is_pipeline: &dyn Fn(&str) -> bool,
) -> Result<Rewritten, String> {
    let unchanged = || {
        Ok(Rewritten {
            args: args.to_vec(),
            old: false,
        })
    };
    let Some((verb, command, after)) = find_verb(args, root, verbs) else {
        return unchanged();
    };
    let mut known: Vec<&Arg> = root.get_arguments().collect();
    gather(command, &mut known);
    let words = Words::of(args, after, &known);
    let typed = |at: usize| args[at].to_str().unwrap_or_default();
    let first = words.positionals.first().map(|&at| typed(at));
    // A subcommand that is no kind, such as `serve token-digest`.
    if first.is_some_and(|word| Kind::of(word).is_none() && command.find_subcommand(word).is_some())
    {
        return unchanged();
    }
    let default = verb.kinds[0];
    let named = verb.words.join(" ");
    let mut kind = first.and_then(Kind::of);
    // A pipeline named like a kind, written alone or before its SQL, is still that pipeline.
    let sql_next = named == "query"
        && words.positionals.len() == 2
        && typed(words.positionals[1])
            .trim()
            .contains(char::is_whitespace);
    // Not beside an option that names the pipeline, or asks for every one: the word is the kind
    // then, as a command passes its pipeline to another. Nor where the word was a word already,
    // as `validate manifest`.
    let was_a_word = named == "validate" && first != Some("source");
    if kind.is_some()
        && !was_a_word
        && !words.selects()
        && !words.has("--all")
        && (words.positionals.len() == 1 || sql_next)
        && default == Kind::Pipeline
        && first.is_some_and(is_pipeline)
    {
        kind = None;
    }
    let mut names: Vec<usize> = words.positionals.clone();
    if let Some(found) = kind {
        names.remove(0);
        if !verb.kinds.contains(&found) {
            // `sample` is taught as `run` with `--sample`.
            let (verb_words, flag) = if named == "sample" {
                ("run", " --sample")
            } else {
                (named.as_str(), "")
            };
            let next = names
                .first()
                .map(|&at| typed(at))
                .filter(|name| is_pipeline(name))
                .map_or_else(
                    || format!("See the pipelines: `{cli} list pipelines`."),
                    |name| {
                        format!(
                            "Write `{cli} {verb_words} pipeline {}{flag}`.",
                            shell_word(name)
                        )
                    },
                );
            return Err(format!(
                "`{cli} {verb_words}{flag}` works on {}. {next}",
                default.a_thing()
            ));
        }
    }
    if named == "query" {
        query_words(
            cli,
            kind.unwrap_or(default),
            &names,
            args,
            &words,
            is_pipeline,
        )?;
    }
    let mut rewritten: Vec<OsString> = args.to_vec();
    let mut old = false;
    // Where the kind goes, and the words that go with it.
    let mut head: Vec<OsString> = Vec::new();
    let mut tail: Vec<OsString> = Vec::new();
    let mut gone: Vec<usize> = Vec::new();
    match kind {
        Some(found) => {
            let at = words.positionals[0];
            // `manifest` stays what was typed: the command tree has it as another name.
            head.push(args[at].clone());
            gone.push(at);
            // `run pipeline a b` is `run pipeline -s a b`: one place reads several names.
            if named == "run" && found == Kind::Pipeline && names.len() > 1 && !words.selects() {
                tail.push("-s".into());
                for &at in &names {
                    tail.push(args[at].clone());
                    gone.push(at);
                }
            }
        }
        None => {
            if verb.source_option
                && let Some((from, value)) = words.option_value(args, "--source")
            {
                head.push("source".into());
                head.push(value);
                gone.extend(from);
                old = true;
                if named == "sample" {
                    tail.push("--no-keep".into());
                }
            } else if named == "serve"
                && let Some((from, value)) = words.option_value(args, "--serve-project")
            {
                head.push("project".into());
                head.push(value);
                gone.extend(from);
                old = true;
            } else {
                // `validate` alone checks everything, or the file `--pipeline` names; `remove
                // sample --all` removes every one; and help of a command says which kinds it
                // takes, unless it is asked beside an option of one of them.
                let asks_help = |arg: &OsString| arg == "--help" || arg == "-h";
                let global = |arg: &OsString| {
                    root.get_arguments().any(|known| {
                        known
                            .get_long()
                            .is_some_and(|long| arg.to_str() == Some(&format!("--{long}")))
                    })
                };
                let only_help = args[after..].iter().any(asks_help)
                    && args[after..]
                        .iter()
                        .all(|arg| asks_help(arg) || global(arg));
                let bare = words.positionals.is_empty()
                    && ((named == "validate"
                        && (words.has("--pipeline")
                            || (!words.selects() && !words.has("--stage"))))
                        || (named == "remove sample" && words.has("--all"))
                        || only_help);
                if bare {
                    return unchanged();
                }
                head.push(default.word().into());
                old = true;
                if named == "sample" {
                    tail.push("--no-keep".into());
                }
                if named == "run" && words.positionals.len() > 1 && !words.selects() {
                    tail.push("-s".into());
                    for &at in &names {
                        tail.push(args[at].clone());
                        gone.push(at);
                    }
                }
            }
        }
    }
    gone.sort_unstable();
    for at in gone.into_iter().rev() {
        rewritten.remove(at);
    }
    for (offset, word) in head.into_iter().enumerate() {
        rewritten.insert(after + offset, word);
    }
    let end = rewritten
        .iter()
        .position(|word| word == "--")
        .unwrap_or(rewritten.len());
    for (offset, word) in tail.into_iter().enumerate() {
        rewritten.insert(end + offset, word);
    }
    Ok(Rewritten {
        args: rewritten,
        old,
    })
}

/// What `query` takes after its kind: a name and one SQL.
fn query_words(
    cli: &str,
    kind: Kind,
    names: &[usize],
    args: &[OsString],
    words: &Words,
    is_pipeline: &dyn Fn(&str) -> bool,
) -> Result<(), String> {
    let typed = |at: usize| args[at].to_string_lossy().into_owned();
    // With `-s`, clap reads the SQL where the name is.
    let named = names
        .first()
        .filter(|_| !words.selects())
        .map(|&at| typed(at));
    if names.len() > 2 {
        let listing = match named {
            Some(name) if kind == Kind::Pipeline && is_pipeline(&name) => {
                format!("{cli} query pipeline {}", shell_word(&name))
            }
            _ => format!("{cli} list pipelines"),
        };
        return Err(format!(
            "put the SQL in quotes, so that it is one word. See what there is to ask: `{listing}`."
        ));
    }
    // A Pipeline's file may have a space in its path, and is no SQL.
    let sql_alone = names.len() == 1
        && named.as_deref().is_some_and(|name| {
            let name = name.trim();
            name.contains(char::is_whitespace)
                && ![".yaml", ".yml", ".json"]
                    .iter()
                    .any(|end| name.ends_with(end))
        });
    if sql_alone && kind == Kind::Pipeline && !words.has("--source") {
        return Err(format!(
            "name the pipeline before the SQL. See the pipelines: `{cli} list pipelines`."
        ));
    }
    Ok(())
}

/// The verb of `args`, its command in the tree and the index of the first word after it.
fn find_verb<'tree, 'verbs>(
    args: &[OsString],
    root: &'tree Command,
    verbs: &'verbs [Verb],
) -> Option<(&'verbs Verb, &'tree Command, usize)> {
    let mut command = root;
    let mut path: Vec<&str> = Vec::new();
    let mut at = 1;
    while let Some(word) = args.get(at).and_then(|word| word.to_str()) {
        if word == "--" {
            break;
        }
        if word.len() > 1 && word.starts_with('-') {
            let known: Vec<&Arg> = root
                .get_arguments()
                .chain(command.get_arguments())
                .collect();
            at += 1 + consumed(word, &args[at + 1..], &known);
            continue;
        }
        command = command.find_subcommand(word)?;
        path.push(command.get_name());
        at += 1;
        if let Some(verb) = verbs.iter().find(|verb| verb.words == path) {
            return Some((verb, command, at));
        }
    }
    None
}

/// The arguments of `command` and of every command under it.
fn gather<'tree>(command: &'tree Command, into: &mut Vec<&'tree Arg>) {
    into.extend(command.get_arguments());
    for sub in command.get_subcommands() {
        gather(sub, into);
    }
}

/// How many of the words that follow the option `word` are its values.
fn consumed(word: &str, after: &[OsString], known: &[&Arg]) -> usize {
    let taken = |arg: &Arg| {
        let takes =
            !arg.is_positional() && matches!(arg.get_action(), ArgAction::Set | ArgAction::Append);
        if !takes || after.is_empty() {
            return 0;
        }
        if arg
            .get_num_args()
            .is_some_and(|range| range.max_values() > 1)
        {
            return after
                .iter()
                .take_while(|word| !word.to_string_lossy().starts_with('-'))
                .count();
        }
        1
    };
    if let Some(long) = word.strip_prefix("--") {
        if long.contains('=') {
            return 0;
        }
        let found = known.iter().find(|arg| {
            arg.get_long() == Some(long)
                || arg.get_all_aliases().is_some_and(|all| all.contains(&long))
        });
        return found.map_or(0, |arg| taken(arg));
    }
    let letters: Vec<char> = word.chars().skip(1).collect();
    for (at, letter) in letters.iter().enumerate() {
        let found = known.iter().find(|arg| arg.get_short() == Some(*letter));
        if let Some(arg) = found
            && matches!(arg.get_action(), ArgAction::Set | ArgAction::Append)
        {
            // A value written against its letter takes no word of its own.
            return if at + 1 == letters.len() {
                taken(arg)
            } else {
                0
            };
        }
    }
    0
}

/// The words after a verb.
struct Words {
    /// The indexes of those that are no option and no value of one.
    positionals: Vec<usize>,
    /// The options, each with the index it is at.
    options: Vec<(usize, String)>,
}

impl Words {
    fn of(args: &[OsString], after: usize, known: &[&Arg]) -> Self {
        let mut positionals = Vec::new();
        let mut options = Vec::new();
        let mut at = after;
        while at < args.len() {
            let word = args[at].to_string_lossy();
            if word == "--" {
                positionals.extend(at + 1..args.len());
                break;
            }
            if word.len() > 1 && word.starts_with('-') {
                options.push((at, word.clone().into_owned()));
                at += 1 + consumed(&word, &args[at + 1..], known);
                continue;
            }
            positionals.push(at);
            at += 1;
        }
        Self {
            positionals,
            options,
        }
    }

    /// Whether the option `name` is there, alone or with `=`.
    fn has(&self, name: &str) -> bool {
        self.options.iter().any(|(_, word)| {
            word == name
                || word
                    .strip_prefix(name)
                    .is_some_and(|rest| rest.starts_with('='))
        })
    }

    /// Whether the pipeline is named by an option.
    fn selects(&self) -> bool {
        self.has("--select")
            || self.has("--pipeline")
            || self.options.iter().any(|(_, word)| word.starts_with("-s"))
    }

    /// The indexes the option `name` and its value take, and the value.
    fn option_value(&self, args: &[OsString], name: &str) -> Option<(Vec<usize>, OsString)> {
        for (at, word) in &self.options {
            if word == name {
                let value = args.get(at + 1)?;
                return Some((vec![*at, at + 1], value.clone()));
            }
            if let Some(value) = word
                .strip_prefix(name)
                .and_then(|rest| rest.strip_prefix('='))
            {
                return Some((vec![*at], value.into()));
            }
        }
        None
    }
}

/// Whether there is a pipeline of the name `name` in the folders of this machine.
#[must_use]
pub fn is_local_pipeline(name: &str) -> bool {
    Places::local().pipelines().contains_key(name)
}

/// The words this process runs with, in the new form.
static TYPED: OnceLock<Vec<OsString>> = OnceLock::new();
/// The command in full, owed to a person who wrote an old form.
static OWED: OnceLock<String> = OnceLock::new();
/// Whether the command was written in an old form.
static OLD: OnceLock<bool> = OnceLock::new();

/// Keeps what [`rewrite`] made of the words of the program `cli`. The full form is owed to a
/// person at a terminal alone: a pipe, `--json` and `--quiet` get nothing more than before.
pub fn keep(rewritten: &Rewritten, cli: &str) {
    let _ = TYPED.set(rewritten.args.clone());
    let _ = OLD.set(rewritten.old);
    let quiet = rewritten
        .args
        .iter()
        .any(|word| word == "--json" || word == "--quiet" || word == "-q")
        || std::env::var_os(clyote_core::product::env::QUIET).is_some();
    if rewritten.old && !quiet && std::io::stdout().is_terminal() && std::io::stderr().is_terminal()
    {
        let _ = OWED.set(full_form(cli, &rewritten.args));
    }
}

/// The command of `args`, the program name first, as the full form says it. `sample` is taught as
/// `run` with `--sample`, where `--all` is every Pipeline and not every record.
fn full_form(cli: &str, args: &[OsString]) -> String {
    let mut words: Vec<String> = args
        .iter()
        .skip(1)
        .map(|word| word.to_string_lossy().into_owned())
        .collect();
    let sample = words
        .windows(2)
        .position(|pair| pair[0] == "sample" && Kind::of(&pair[1]).is_some())
        .filter(|&at| !words[..at].iter().any(|word| word == "remove"));
    if let Some(at) = sample {
        "run".clone_into(&mut words[at]);
        for word in &mut words[at..] {
            if word == "--all" {
                "--all-records".clone_into(word);
            }
        }
        let end = words
            .iter()
            .position(|word| word == "--")
            .unwrap_or(words.len());
        words.insert(end, "--sample".to_owned());
    }
    let words: Vec<String> = words.iter().map(|word| shell_word(word)).collect();
    format!("{cli} {}", words.join(" "))
}

/// The words of this process after the program's name, in the new form: what a command that runs
/// itself again passes on.
#[must_use]
pub fn typed() -> Vec<OsString> {
    TYPED.get().map_or_else(
        || std::env::args_os().skip(1).collect(),
        |args| args.iter().skip(1).cloned().collect(),
    )
}

/// Whether the command was written in an old form.
#[must_use]
pub fn was_old() -> bool {
    OLD.get().copied().unwrap_or(false)
}

/// The dim line after the result of a command written in an old form.
pub fn say_full_form() {
    if let Some(command) = OWED.get() {
        eprintln!(
            "{}",
            view::painted(&format!("Full form: {command}"), view::Tone::Dim, true)
        );
    }
}

/// `code`, after the full form of a command written without the kind of its name.
#[must_use]
pub fn said_in_full(code: ExitCode) -> ExitCode {
    if code == ExitCode::SUCCESS {
        say_full_form();
    }
    code
}

/// Hands this process over to `command`. When the full form is owed, it is run and waited for
/// instead, and the line is said after it succeeds.
pub fn hand_over(mut command: std::process::Command) -> ExitCode {
    if OWED.get().is_none() {
        return crate::companion::forward::become_command(command);
    }
    match command.status() {
        Ok(status) => {
            let code = status
                .code()
                .and_then(|code| u8::try_from(code).ok())
                .unwrap_or(crate::exit::EXIT_FAILURE);
            if code == EXIT_SUCCESS {
                say_full_form();
            }
            ExitCode::from(code)
        }
        // The same refusal as a hand-over that fails.
        Err(_) => crate::companion::forward::become_command(command),
    }
}

/// Says why words are no command, and ends the process with the usage code.
#[must_use]
pub fn refuse(message: &str, args: &[OsString]) -> ExitCode {
    if args.iter().any(|word| word == "--json") {
        eprintln!(
            "{}",
            serde_json::json!({"error": "usage", "message": message})
        );
    } else {
        eprintln!("{}", view::refusal(&format!("error: {message}")));
    }
    ExitCode::from(EXIT_USAGE)
}

#[cfg(test)]
#[path = "../tests/unit/grammar.rs"]
mod tests;

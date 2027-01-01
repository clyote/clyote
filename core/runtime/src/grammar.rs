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

use crate::config_location;
use crate::exit::EXIT_USAGE;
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

/// A command that had other words until 0.1.4. They are taken until 1.0, and no help lists them.
struct Former {
    was: &'static [&'static str],
    is: &'static [&'static str],
}

const fn former(was: &'static [&'static str], is: &'static [&'static str]) -> Former {
    Former { was, is }
}

/// An option that had another name until 0.1.4, on the commands that start with these words.
struct FormerOption {
    command: &'static [&'static str],
    was: &'static str,
    is: &'static str,
}

const fn option(
    command: &'static [&'static str],
    was: &'static str,
    is: &'static str,
) -> FormerOption {
    FormerOption { command, was, is }
}

/// The commands of one program: those whose name has a kind in front of it, and what had other
/// words before.
pub struct Grammar {
    pub verbs: &'static [Verb],
    former: &'static [Former],
    options: &'static [FormerOption],
    /// The former words of another program, which `help` of this one is asked about.
    surfaces: &'static [(&'static str, &'static [Former])],
}

impl Grammar {
    /// The words the command `words` names had before these, when it had others.
    pub(crate) fn words_before(&self, words: &[&str]) -> Option<&'static [&'static str]> {
        self.former
            .iter()
            .find(|former| former.is == words)
            .map(|former| former.was)
    }
}

const PIPELINE: &[Kind] = &[Kind::Pipeline];
const SOURCE: &[Kind] = &[Kind::Source];
const BOTH: &[Kind] = &[Kind::Pipeline, Kind::Source];

/// The commands of `clyote` itself.
pub const CLYOTE: Grammar = Grammar {
    verbs: &[
        of_source(&["remove", "sample"], BOTH),
        verb(&["list", "streams"], BOTH),
        verb(&["list", "runs"], PIPELINE),
        verb(&["list", "repairs"], PIPELINE),
        verb(&["show", "state"], PIPELINE),
        verb(&["detect", "pagination"], SOURCE),
        verb(&["detect", "schema"], SOURCE),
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
    ],
    former: &[
        former(&["infer", "schema"], &["detect", "schema"]),
        former(&["update"], &["list", "updates"]),
    ],
    options: &[
        option(&["sample"], "--show", "--limit"),
        option(&["query"], "--show", "--limit"),
        option(&["export"], "--max-records", "--limit"),
        option(&["detect", "schema"], "--max-pages", "--pages"),
        option(&["create", "pipeline"], "--mode", "--sync-mode"),
    ],
    surfaces: &[("ops", OPS_FORMER), ("enrich", ENRICH_FORMER)],
};

const OPS_FORMER: &[Former] = &[
    former(&["history", "audit"], &["audit", "history"]),
    former(&["history", "index"], &["index", "history"]),
    former(&["iceberg"], &["expire", "snapshots"]),
    former(&["flat-parts"], &["publish", "files"]),
    former(&["attachments", "inventory"], &["list", "attachments"]),
    former(&["attachments", "sync"], &["copy", "attachments"]),
];

/// The commands of `clyote ops`.
pub const OPS: Grammar = Grammar {
    verbs: &[
        verb(&["clean"], PIPELINE),
        verb(&["audit", "history"], PIPELINE),
        verb(&["index", "history"], PIPELINE),
        verb(&["expire", "snapshots"], PIPELINE),
        verb(&["publish", "files"], PIPELINE),
        verb(&["repartition"], PIPELINE),
        verb(&["list", "attachments"], PIPELINE),
        verb(&["copy", "attachments"], PIPELINE),
    ],
    former: OPS_FORMER,
    options: &[
        option(&["list", "attachments"], "--max-rows", "--max-records"),
        option(&["copy", "attachments"], "--max-rows", "--max-records"),
    ],
    surfaces: &[],
};

const ENRICH_FORMER: &[Former] = &[
    former(&["eval"], &["evaluate"]),
    former(&["ledger", "release"], &["release", "budget"]),
    former(&["taxonomy", "propose"], &["propose", "taxonomy"]),
    former(&["taxonomy", "approve"], &["approve", "taxonomy"]),
    former(&["taxonomy", "drift"], &["detect", "drift"]),
];

/// The commands of `clyote enrich`.
pub const ENRICH: Grammar = Grammar {
    verbs: &[
        verb(&["evaluate"], PIPELINE),
        verb(&["propose", "taxonomy"], PIPELINE),
        verb(&["approve", "taxonomy"], PIPELINE),
        verb(&["detect", "drift"], PIPELINE),
    ],
    former: ENRICH_FORMER,
    options: &[],
    surfaces: &[],
};

/// `command`, the words of a command after the program's name, with the kind it takes when none is
/// written: `run` is `run pipeline`. A command that takes no kind stays as it is.
#[must_use]
pub fn written(command: &str) -> String {
    let (grammar, words) = [("ops ", &OPS), ("enrich ", &ENRICH)]
        .into_iter()
        .find_map(|(surface, grammar)| Some((grammar, command.strip_prefix(surface)?)))
        .unwrap_or((&CLYOTE, command));
    let verbs = grammar.verbs;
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
    grammar: &Grammar,
    is_pipeline: &dyn Fn(&str) -> bool,
) -> Result<Rewritten, String> {
    let today = todays_words(args, root, grammar);
    let was_former = today.is_some();
    let args = today.as_deref().unwrap_or(args);
    let mut found = kind_before_name(args, cli, root, grammar.verbs, is_pipeline)?;
    found.old |= was_former;
    Ok(found)
}

/// `args` with the words and the option names of 0.1.4 written as today's; `None` when there is
/// none of them.
fn todays_words(args: &[OsString], root: &Command, grammar: &Grammar) -> Option<Vec<OsString>> {
    let globals: Vec<&Arg> = root.get_arguments().collect();
    let words = plain_words(args, &globals);
    let mut today = args.to_vec();
    let mut changed = false;
    let help = words.first().is_some_and(|(_, word)| *word == "help");
    let mut tables = vec![(usize::from(help), grammar.former)];
    if help {
        for &(surface, former) in grammar.surfaces {
            if words.get(1).is_some_and(|(_, word)| *word == surface) {
                tables.push((2, former));
            }
        }
    }
    let found = tables.into_iter().find_map(|(skip, table)| {
        let before = words.get(usize::from(help)..skip)?;
        let (was, is, never) = table.iter().find_map(|former| {
            // Read again, past the values of the options of the command the words are today.
            let mut known = globals.clone();
            if let Some(command) = command_of(root, before, former.is) {
                gather(command, &mut known);
            }
            let words = plain_words(args, &known);
            let said = words.get(skip..)?;
            let matches = said.len() >= former.was.len()
                && former
                    .was
                    .iter()
                    .zip(said)
                    .all(|(was, (_, word))| was == word);
            matches.then(|| {
                // The new words were never written with the old ones: `history audit pipeline
                // NAME` is no command of any release.
                let after = &said[former.was.len()..];
                let never = after.len() > 1 && Kind::of(after[0].1).is_some();
                (said[..former.was.len()].to_vec(), former.is, never)
            })
        })?;
        (!never).then_some((was, is))
    });
    if let Some((was, is)) = found {
        let first = was[0].0;
        for &(at, _) in was.iter().rev() {
            today.remove(at);
        }
        for (offset, word) in is.iter().enumerate() {
            today.insert(first + offset, (*word).into());
        }
        changed = true;
    }
    // The options of the command the words name.
    let mut command = root;
    let mut path: Vec<&str> = Vec::new();
    let mut at = 1;
    while let Some(word) = today.get(at).and_then(|word| word.to_str()) {
        if word == "--" {
            break;
        }
        if word.len() > 1 && word.starts_with('-') {
            let known: Vec<&Arg> = globals
                .iter()
                .copied()
                .chain(command.get_arguments())
                .collect();
            at += 1 + consumed(word, &today[at + 1..], &known);
            continue;
        }
        let Some(next) = command.find_subcommand(word) else {
            break;
        };
        command = next;
        path.push(next.get_name());
        at += 1;
    }
    let renamed: Vec<&FormerOption> = grammar
        .options
        .iter()
        .filter(|option| path.starts_with(option.command))
        .collect();
    for word in today.iter_mut().skip(1) {
        if word == "--" {
            break;
        }
        let Some(typed) = word.to_str() else {
            continue;
        };
        let new = renamed.iter().find_map(|option| {
            let rest = typed.strip_prefix(option.was)?;
            (rest.is_empty() || rest.starts_with('=')).then(|| format!("{}{rest}", option.is))
        });
        if let Some(new) = new {
            *word = new.into();
            changed = true;
        }
    }
    changed.then_some(today)
}

/// The words of `args` that are no option and no value of one of `known`, up to `--`, each with
/// the index it is at.
fn plain_words<'args>(args: &'args [OsString], known: &[&Arg]) -> Vec<(usize, &'args str)> {
    let mut words = Vec::new();
    let mut at = 1;
    while let Some(word) = args.get(at).and_then(|word| word.to_str()) {
        if word == "--" {
            break;
        }
        if word.len() > 1 && word.starts_with('-') {
            at += 1 + consumed(word, &args[at + 1..], known);
            continue;
        }
        words.push((at, word));
        at += 1;
    }
    words
}

/// The deepest command of `root` that `before` and then `is` name; `None` when they name none.
fn command_of<'tree>(
    root: &'tree Command,
    before: &[(usize, &str)],
    is: &[&str],
) -> Option<&'tree Command> {
    let mut command = None;
    for word in before
        .iter()
        .map(|(_, word)| *word)
        .chain(is.iter().copied())
    {
        let Some(next) = command.unwrap_or(root).find_subcommand(word) else {
            break;
        };
        command = Some(next);
    }
    command
}

/// The kind of a name put before it, where it was not written.
fn kind_before_name(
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
    // What follows `--` is a name or a value, never the kind nor a subcommand.
    let first = words
        .positionals
        .first()
        .filter(|&&at| words.before_separator(at))
        .map(|&at| typed(at));
    let asks_help = |word: &str| word == "--help" || word == "-h";
    let helped = words.options.iter().any(|(_, word)| asks_help(word));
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
        && !helped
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
            if named == "run"
                && found == Kind::Pipeline
                && names.len() > 1
                && !words.selects()
                && words.separator.is_none()
            {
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
                if named == "sample" && !words.has("--no-keep") {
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
                let global = |arg: &OsString| {
                    root.get_arguments().any(|known| {
                        known
                            .get_long()
                            .is_some_and(|long| arg.to_str() == Some(&format!("--{long}")))
                    })
                };
                let asked = |arg: &OsString| arg.to_str().is_some_and(asks_help);
                let only_help = args[after..].iter().any(asked)
                    && args[after..].iter().all(|arg| asked(arg) || global(arg));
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
                if named == "sample" && !words.has("--no-keep") {
                    tail.push("--no-keep".into());
                }
                if named == "run"
                    && words.positionals.len() > 1
                    && !words.selects()
                    && words.separator.is_none()
                {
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
    /// The index of `--`, after which every word is a positional.
    separator: Option<usize>,
}

impl Words {
    fn of(args: &[OsString], after: usize, known: &[&Arg]) -> Self {
        let mut positionals = Vec::new();
        let mut options = Vec::new();
        let mut separator = None;
        let mut at = after;
        while at < args.len() {
            let word = args[at].to_string_lossy();
            if word == "--" {
                separator = Some(at);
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
            separator,
        }
    }

    fn before_separator(&self, at: usize) -> bool {
        self.separator.is_none_or(|separator| at < separator)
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

/// `words` of a command line as a line that is printed says them again: a placeholder stands for a
/// value that can be a credential, and its option stays.
#[must_use]
pub fn shown(words: &[String]) -> Vec<String> {
    let mut option = "";
    words
        .iter()
        .map(|word| {
            let (before, name, value) = match word.split_once('=') {
                Some((name, value)) if word.starts_with("--") => (format!("{name}="), name, value),
                // An option is no value of the one before it.
                _ if word.starts_with("--") => (String::new(), "", word.as_str()),
                _ => (String::new(), option, word.as_str()),
            };
            option = if word.starts_with("--") { word } else { "" };
            format!("{before}{}", shown_value(name, value))
        })
        .collect()
}

/// `value` of `option`, which is empty for a word that follows none.
fn shown_value(option: &str, value: &str) -> String {
    /// `NAME=VALUE` with what `keep` does not take replaced by `placeholder`.
    fn pair(value: &str, placeholder: &str, keep: fn(&str) -> bool) -> String {
        let plain = |name: &str| {
            name.chars()
                .all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c))
        };
        match value.split_once('=') {
            Some((_, given)) if keep(given) => value.to_owned(),
            // A value alone can end with `=` too.
            Some((name, given)) if plain(name) && !given.trim_matches('=').is_empty() => {
                format!("{name}={placeholder}")
            }
            _ => format!("NAME={placeholder}"),
        }
    }
    match option {
        "--config-location" => config_location::shown(value).to_owned(),
        // Of `publish config` an address, and of `repair pipeline` an instant.
        "--to" if value.contains(['/', '@', '?', '=']) => config_location::shown(value).to_owned(),
        "--header" | "--param" | "--source-value" | "--destination-value" => {
            pair(value, "VALUE", |_| false)
        }
        "--source-secret" | "--destination-secret" => {
            pair(value, "REFERENCE", config_location::is_reference)
        }
        "--enrich-api-key-secret" if !config_location::is_reference(value) => {
            "REFERENCE".to_owned()
        }
        _ if config_location::names_a_credential(value) => "ADDRESS".to_owned(),
        _ => value.to_owned(),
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
        // Before `--no-keep`, which the old form added and which is said of the sample.
        let end = words
            .iter()
            .position(|word| word == "--" || word == "--no-keep")
            .unwrap_or(words.len());
        words.insert(end, "--sample".to_owned());
    }
    let words: Vec<String> = shown(&words).iter().map(|word| shell_word(word)).collect();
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
/// instead, so that [`said_in_full`] can say the line after it.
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
            // The caller's `said_in_full` says the line: once, after the command.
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

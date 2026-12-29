//! The exit code a command hands back to `main`, plus the documented process exit codes for
//! runs. Commands return it instead of ending the process themselves, so the process ends in one
//! place.
use std::ffi::OsString;
use std::process::ExitCode;

/// Successful command.
pub const EXIT_SUCCESS: u8 = 0;
/// An unsuccessful non-run operation or a negative operator result.
pub const EXIT_FAILURE: u8 = 1;
/// A command refused before it could start.
pub const EXIT_NOT_STARTED: u8 = 2;
/// Exit code for a run that started and then failed.
pub const EXIT_RUN_FAILED: u8 = 3;
/// Exit code for a run that was cancelled.
pub const EXIT_RUN_CANCELLED: u8 = 4;
/// Exit code for a run that was refused because another run holds the pipeline: nothing started,
/// so the caller retries later with the same idempotency key. The value is `EX_TEMPFAIL` of the
/// BSD `sysexits.h` convention.
pub const EXIT_RETRY_LATER: u8 = 75;
/// The failure code of a run refused because another run holds the pipeline.
pub const PIPELINE_ACTIVE: &str = "pipeline_active";

/// Invalid command-line syntax or arguments.
pub const EXIT_USAGE: u8 = 64;

/// Parse `args` using `C` and format usage refusals with `<binary> help <path>`.
///
/// Use this for a command surface that exposes the `help` subcommand wired through
/// `clyote_runtime::help`. The four command line tools parse through [`crate::cli::parse_cli`],
/// which also words a refusal for whoever reads it.
pub fn parse_cli_from_with_help<C: clap::Parser>(args: &[OsString]) -> Result<C, ExitCode> {
    C::try_parse_from(args).map_err(|error| {
        let cmd = C::command();
        let (code, to_stderr, text) = format_cli_error(&cmd, args, &error);
        if to_stderr {
            eprint!("{text}");
        } else {
            crate::out!("{text}");
        }
        ExitCode::from(code)
    })
}

/// Format the help invocation string for `binary` and `path`, e.g. `"clyote help destination check"`.
pub fn format_help_command(binary: &str, path: &[String]) -> String {
    if path.is_empty() {
        format!("{binary} help")
    } else {
        format!("{binary} help {}", path.join(" "))
    }
}

/// Format a Clap error so usage refusals end with `Run '<binary> help <path>' for its arguments.`
/// (or emit a JSON object with `"help": [...]` on stderr when `--json` was requested).
///
/// Returns `(exit_code, write_to_stderr, rendered_text)`.
pub fn format_cli_error(
    cmd: &clap::Command,
    args: &[OsString],
    error: &clap::Error,
) -> (u8, bool, String) {
    let code = cli_diagnostic_code(error);
    if !error.use_stderr() {
        return (code, false, error.to_string());
    }

    let mut built = cmd.clone();
    built.build();
    let binary = built.get_name();
    let (path, saw_json) = inspect_argv(&built, args);
    let help_cmd = format_help_command(binary, &path);
    let hint = format!("Run '{help_cmd}' for its arguments.");

    let raw = error.to_string();
    let with_note = match removed_flag_hint(error).or_else(|| mistyped_hint(&built, &path, error)) {
        Some(note) => insert_removed_flag_note(&raw, &note),
        None => raw,
    };
    let rewritten = rewrite_try_help(&without_unfit_tip(with_note, &built, &path, error), &hint);

    if saw_json && supports_json_flag(&built, &path) {
        let payload = serde_json::json!({
            "error": "usage",
            "message": rewritten.trim_end(),
            "help": path,
            "help_command": help_cmd,
        });
        return (code, true, format!("{payload}\n"));
    }

    (code, true, rewritten)
}

/// A tip never names an option the help does not show, nor the one that records a source unless
/// the word typed was on its way to it: what a tip says is pasted.
fn without_unfit_tip(
    rendered: String,
    root: &clap::Command,
    path: &[String],
    error: &clap::Error,
) -> String {
    use clap::error::{ContextKind, ContextValue};
    let (Some(ContextValue::String(meant)), Some(ContextValue::String(typed))) = (
        error.get(ContextKind::SuggestedArg),
        error.get(ContextKind::InvalidArg),
    ) else {
        return rendered;
    };
    let long = meant
        .split([' ', '='])
        .next()
        .unwrap_or_default()
        .trim_start_matches('-');
    let hidden = path
        .iter()
        .try_fold(root, |command, word| command.find_subcommand(word))
        .is_some_and(|command| {
            command
                .get_arguments()
                .any(|arg| arg.get_long() == Some(long) && arg.is_hide_set())
        });
    let records = long == "record" && !typed.starts_with("--rec");
    if !hidden && !records {
        return rendered;
    }
    let kept: Vec<&str> = rendered
        .lines()
        .filter(|line| !line.trim_start().starts_with("tip: a similar argument"))
        .collect();
    format!("{}\n", kept.join("\n").replace("\n\n\n", "\n\n"))
}

fn rewrite_try_help(rendered: &str, hint: &str) -> String {
    const CLAP_HINT: &str = "For more information, try '--help'.";
    if rendered.contains(CLAP_HINT) {
        rendered.replace(CLAP_HINT, hint)
    } else {
        let trimmed = rendered.trim_end_matches('\n');
        format!("{trimmed}\n\n{hint}\n")
    }
}

/// Words people reach for that name no command: the words before them, the word, and the
/// command of `clyote` they mean. Said in the refusal only; none of them runs.
const ALIASES: &[(&[&str], &str, &str)] = &[
    (&[], "init", "create pipeline"),
    (&[], "load", "run pipeline"),
    (&[], "sources", "list sources"),
];

/// The command a mistyped word most likely meant, when the parser suggests none of its own.
fn mistyped_hint(root: &clap::Command, path: &[String], error: &clap::Error) -> Option<String> {
    use clap::error::{ContextKind, ContextValue, ErrorKind};
    if error.kind() != ErrorKind::InvalidSubcommand {
        return None;
    }
    let ContextValue::String(typed) = error.get(ContextKind::InvalidSubcommand)? else {
        return None;
    };
    let alias = ALIASES.iter().find(|(before, word, _)| {
        word == typed && path.iter().map(String::as_str).eq(before.iter().copied())
    });
    if let Some((_, _, meant)) = alias
        && root.get_name() == clyote_core::product::binary::CLI
    {
        return Some(format!("  tip: that is `{} {meant}`", root.get_name()));
    }
    if error.get(ContextKind::SuggestedSubcommand).is_some() {
        return None;
    }
    let command = path
        .iter()
        .try_fold(root, |command, word| command.find_subcommand(word))?;
    // One slip in a short word, two in a longer one: a swap of neighbours counts once.
    let most = if typed.chars().count() <= 4 { 1 } else { 2 };
    command
        .get_subcommands()
        .filter(|sub| !sub.is_hide_set())
        .map(|sub| (slips(typed, sub.get_name()), sub.get_name()))
        .filter(|(slips, _)| *slips <= most)
        .min()
        .map(|(_, name)| format!("  tip: did you mean `{name}`?"))
}

/// The fewest characters added, dropped, changed or swapped with a neighbour that turn `typed`
/// into `meant`.
fn slips(typed: &str, meant: &str) -> usize {
    let typed: Vec<char> = typed.chars().collect();
    let meant: Vec<char> = meant.chars().collect();
    let mut rows = vec![(0..=meant.len()).collect::<Vec<_>>()];
    for i in 1..=typed.len() {
        let mut row = vec![i; meant.len() + 1];
        for j in 1..=meant.len() {
            let changed = usize::from(typed[i - 1] != meant[j - 1]);
            row[j] = (rows[i - 1][j] + 1)
                .min(row[j - 1] + 1)
                .min(rows[i - 1][j - 1] + changed);
            if i > 1 && j > 1 && typed[i - 1] == meant[j - 2] && typed[i - 2] == meant[j - 1] {
                row[j] = row[j].min(rows[i - 2][j - 2] + 1);
            }
        }
        rows.push(row);
    }
    rows[typed.len()][meant.len()]
}

fn removed_flag_hint(error: &clap::Error) -> Option<String> {
    if error.kind() != clap::error::ErrorKind::UnknownArgument {
        return None;
    }
    let invalid = error.get(clap::error::ContextKind::InvalidArg)?.to_string();
    let flag = invalid.split('=').next().unwrap_or(&invalid);
    let key = crate::limits::REMOVED_LIMIT_FLAGS
        .iter()
        .chain(crate::resources::REMOVED_RESOURCE_FLAGS.iter())
        .find_map(|(removed, key)| (*removed == flag).then_some(*key))?;
    Some(format!("Set '{key}' in the Pipeline document instead."))
}

fn insert_removed_flag_note(rendered: &str, note: &str) -> String {
    const CLAP_HINT: &str = "For more information, try '--help'.";
    if rendered.contains(CLAP_HINT) {
        rendered.replace(CLAP_HINT, &format!("{note}\n\n{CLAP_HINT}"))
    } else {
        let trimmed = rendered.trim_end_matches('\n');
        format!("{trimmed}\n\n{note}\n")
    }
}

fn inspect_argv(root: &clap::Command, args: &[OsString]) -> (Vec<String>, bool) {
    // `sample` of `clyote` is hidden and still taken: the help of its words is that of `run`,
    // which is what is taught for it.
    let of_clyote = root.get_name() == clyote_core::product::binary::CLI;
    let mut current = root;
    let mut path = Vec::new();
    let mut saw_json = false;
    let mut i = 1;
    let mut matching_subcommands = true;

    while i < args.len() {
        let Some(token) = args[i].to_str() else {
            matching_subcommands = false;
            i += 1;
            continue;
        };
        if token == "--" {
            break;
        }
        if token == "--json" {
            saw_json = true;
            i += 1;
            continue;
        }
        if let Some(long_part) = token.strip_prefix("--") {
            if long_part.contains('=') {
                i += 1;
            } else if long_takes_value(root, current, long_part) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if token.starts_with('-') && token.len() > 1 {
            if token.len() == 2
                && let Some(short_ch) = token.chars().nth(1)
                && short_takes_value(root, current, short_ch)
            {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        let sample_next = of_clyote && path.is_empty();
        if matching_subcommands
            && let Some(sub) = current
                .get_subcommands()
                .filter(|sub| !sub.is_hide_set() || (sample_next && sub.get_name() == "sample"))
                .find(|sub| sub.get_name() == token || sub.get_all_aliases().any(|a| a == token))
        {
            path.push(sub.get_name().to_owned());
            current = sub;
        } else {
            matching_subcommands = false;
        }
        i += 1;
    }

    if of_clyote && path.first().is_some_and(|word| word == "sample") {
        "run".clone_into(&mut path[0]);
    }

    (path, saw_json)
}

fn long_takes_value(root: &clap::Command, current: &clap::Command, name: &str) -> bool {
    let matches_long = |arg: &clap::Arg| {
        arg.get_long() == Some(name)
            || arg
                .get_all_aliases()
                .is_some_and(|aliases| aliases.contains(&name))
    };
    current
        .get_arguments()
        .find(|arg| matches_long(arg))
        .or_else(|| {
            root.get_arguments()
                .find(|arg| arg.is_global_set() && matches_long(arg))
        })
        .is_some_and(|arg| arg.get_action().takes_values())
}

fn short_takes_value(root: &clap::Command, current: &clap::Command, ch: char) -> bool {
    let matches_short = |arg: &clap::Arg| arg.get_short() == Some(ch);
    current
        .get_arguments()
        .find(|arg| matches_short(arg))
        .or_else(|| {
            root.get_arguments()
                .find(|arg| arg.is_global_set() && matches_short(arg))
        })
        .is_some_and(|arg| arg.get_action().takes_values())
}

fn supports_json_flag(root: &clap::Command, path: &[String]) -> bool {
    if root
        .get_arguments()
        .any(|arg| arg.is_global_set() && arg.get_long() == Some("json"))
    {
        return true;
    }
    let mut current = root;
    for segment in path {
        let Some(next) = current.find_subcommand(segment) else {
            return false;
        };
        current = next;
    }
    current
        .get_arguments()
        .any(|arg| arg.get_long() == Some("json"))
}

fn cli_diagnostic_code(error: &clap::Error) -> u8 {
    if error.use_stderr() {
        EXIT_USAGE
    } else {
        EXIT_SUCCESS
    }
}

/// Diagnostic code for a command compiled out of this build.
pub const COMMAND_NOT_COMPILED: &str = "CLY-COMMAND-NOT-COMPILED";

/// Refuse a command that exists in the CLI design but was compiled out of this build, naming the
/// required Cargo feature and returning exit code 2 (`EXIT_NOT_STARTED`).
pub fn command_not_compiled(binary: &str, command: &str, feature: &str, json: bool) -> ExitCode {
    let message = format!(
        "{COMMAND_NOT_COMPILED}: `{binary} {command}` is not compiled into this build; rebuild with `--features {feature}`."
    );
    if json {
        eprintln!(
            "{}",
            serde_json::json!({
                "code": COMMAND_NOT_COMPILED,
                "binary": binary,
                "command": command,
                "feature": feature,
                "message": message,
            })
        );
    } else {
        eprintln!("{}", crate::view::refusal(&message));
    }
    ExitCode::from(EXIT_NOT_STARTED)
}

/// Process exit code for a terminal run state, `None` when it did not fail.
pub fn failed_exit_code(terminal_state: &str) -> Option<u8> {
    match terminal_state {
        "failed" => Some(EXIT_RUN_FAILED),
        "cancelled" => Some(EXIT_RUN_CANCELLED),
        _ => None,
    }
}

/// Process exit code of a run that failed before or while it ran: `75` when another run holds the
/// pipeline (`error_code` is `pipeline_active`), otherwise the code of its terminal state, and `3`
/// when that names none.
pub fn run_failure_exit_code(terminal_state: &str, error_code: Option<&str>) -> u8 {
    if error_code == Some(PIPELINE_ACTIVE) {
        return EXIT_RETRY_LATER;
    }
    failed_exit_code(terminal_state).unwrap_or(EXIT_RUN_FAILED)
}

/// Print shell completions for `bin_name` (`bash`, `zsh`, or `fish`) to stdout.
pub fn print_shell_completions(bin_name: &str, shell: &str, subcommands: &[&str]) -> ExitCode {
    let cmds = subcommands.join(" ");
    // `clyote ops` and its like are a word of `clyote`: the shell completes `clyote`, after that
    // word.
    if let Some((program, word)) = bin_name.split_once(' ') {
        return print_word_completions(program, word, shell, &cmds, subcommands);
    }
    match shell {
        "bash" => {
            // The global options of `clyote`; the other surfaces take only the first five.
            crate::outln!(
                "complete -W \"{cmds} --help --version --json --quiet --log-level --log-format --verbose --dotenv --config-location\" {bin_name}"
            );
            ExitCode::from(EXIT_SUCCESS)
        }
        "zsh" => {
            crate::outln!("#compdef {bin_name}\n_arguments '*:command:({cmds})'");
            ExitCode::from(EXIT_SUCCESS)
        }
        "fish" => {
            for cmd in subcommands {
                crate::outln!("complete -c {bin_name} -n '__fish_use_subcommand' -a '{cmd}'");
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        other => {
            eprintln!("unsupported shell '{other}'; expected bash, zsh, or fish");
            ExitCode::from(EXIT_USAGE)
        }
    }
}

/// The completions of the words that follow `<program> <word>`.
fn print_word_completions(
    program: &str,
    word: &str,
    shell: &str,
    cmds: &str,
    subcommands: &[&str],
) -> ExitCode {
    let all = format!("{cmds} --help --version --json --quiet --log-level");
    match shell {
        "bash" => crate::outln!(
            "_{program}_{word}() {{ if [ \"${{COMP_WORDS[1]}}\" = {word} ]; then COMPREPLY=($(compgen -W \"{all}\" -- \"${{COMP_WORDS[COMP_CWORD]}}\")); fi; }}; complete -F _{program}_{word} {program}"
        ),
        "zsh" => crate::outln!(
            "#compdef {program}\n[[ $words[2] == {word} ]] && _arguments '*:command:({cmds})'"
        ),
        "fish" => {
            for cmd in subcommands {
                crate::outln!(
                    "complete -c {program} -n '__fish_seen_subcommand_from {word}' -a '{cmd}'"
                );
            }
        }
        other => {
            eprintln!("unsupported shell '{other}'; expected bash, zsh, or fish");
            return ExitCode::from(EXIT_USAGE);
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// A failed command: the code `main` returns, after the command printed its message.
#[derive(Debug)]
pub struct Exit(pub ExitCode);

impl Exit {
    pub fn code(code: u8) -> Self {
        Self(ExitCode::from(code))
    }
}

/// Project a commit error for an operator command. A compiled-out destination uses the same
/// refusal whether it was named by the Pipeline or found in the stored history.
pub fn operator_commit_error(error: &clyote_core::commit::CommitError) -> &'static str {
    match error {
        clyote_core::commit::CommitError::AdapterNotCompiled(_) => "CLY-TYPE-NOT-COMPILED",
        _ => clyote_core::commit::safe_commit_error(error),
    }
}

#[cfg(test)]
#[path = "../tests/unit/exit/tests.rs"]
mod tests;

//! The kinds `clyote help` groups commands by, and where the help of a command is.

/// The option that named the pipeline before it went by position. A command that takes the position
/// still runs it, so that the schedules of 0.2.0 do not break: help and completions leave it out,
/// and `help --json` marks it as deprecated. It is refused beside the position, and it leaves with
/// 0.4.0. It stays in the help of the commands whose `[NAME]` is something other than the pipeline.
pub const HIDDEN_OPTION: &str = "--pipeline";

/// The options that named a part before `-s PIPELINE[.PART]`. A command that took one still takes
/// it for one release, hidden and marked as deprecated as [`HIDDEN_OPTION`] is, and says the new
/// form on stderr. On a command where the word means something else, the option is visible.
pub const HIDDEN_PART_OPTIONS: &[&str] = &["--stage", "--step", "--stream"];

/// What `ops` called the memory budget before every command said `--memory-limit-bytes`. Hidden
/// and deprecated for one release, as the others are.
pub const HIDDEN_MEMORY_OPTION: &str = "--memory-bytes";

/// The kinds `clyote help <kind>` lists the commands of. `clyote pipeline …` and `clyote manifest …`
/// are answered by that binary, with the command to write.
pub const KINDS: &[&str] = &["pipeline", "manifest", "stage", "destination"];

/// The command that prints the arguments of the command `path`. The text help of another surface's
/// command is that surface's own, so it is asked there.
pub(crate) fn help_of(path: &[&str]) -> String {
    let cli = clyote_core::product::command::CLI;
    let words = path.join(" ");
    if path.len() > 1 && matches!(path[0], "enrich" | "ops" | "mcp") {
        format!("{cli} {words} --help")
    } else {
        format!("{cli} help {words}")
    }
}

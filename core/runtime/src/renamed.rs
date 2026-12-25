//! The kinds `clyote help` groups commands by, and where the help of a command is.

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

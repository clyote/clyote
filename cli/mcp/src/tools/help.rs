//! The `help` tool: the command tree one level at a time, so that an answer stays small. Without
//! `command` it lists the commands of `clyote`; with a command it gives its arguments, and with a
//! group its commands.
use clyote_core::product;

use super::*;

/// The longest `about` of a listed command, in characters.
const MAX_ABOUT: usize = 90;

pub(super) fn help(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut words: Vec<&str> = arguments
        .text("command")
        .unwrap_or_default()
        .split_whitespace()
        .collect();
    if words.first() == Some(&product::binary::CLI) {
        words.remove(0);
    }
    let plain = |word: &&str| {
        !word.starts_with('-')
            && word
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    };
    if !words.iter().all(plain) {
        return Err(Stop::Refused(Refusal::new(
            ARGUMENT_INVALID,
            &pointer("command"),
            "Give the words of a command, such as `pipeline create`.",
        )));
    }
    let companion = match words.first() {
        Some(&"transform") => Some(Companion::Transform),
        Some(&"enrich") => Some(Companion::Enrich),
        Some(&"ops") => Some(Companion::Ops),
        _ => None,
    };
    let rest = &words[usize::from(companion.is_some())..];
    let mut argv = super::words(&["help", "--json"]);
    argv.extend(rest.iter().map(OsString::from));
    let captured = match companion {
        Some(companion) => companion_run(server, id, admitted, companion, argv, None)?,
        None => clyote(server, id, admitted, argv)?,
    };
    let mut reply = command_report(captured);
    if !reply.is_error {
        let prefix = &words[..words.len() - rest.len()];
        reply.body["output"] = compact(&reply.body["output"], prefix, rest);
    }
    Ok(reply)
}

/// The first sentence of `text`, cut at [`MAX_ABOUT`].
fn brief(text: &str) -> String {
    let sentence = text.split_once(". ").map_or(text, |(first, _)| first);
    sentence.chars().take(MAX_ABOUT).collect()
}

/// The part of the command tree `tree` that answers for the command `path` of the surface named by
/// `prefix`: the command itself when it is one, else the commands one level below it.
fn compact(tree: &Value, prefix: &[&str], path: &[&str]) -> Value {
    let commands: Vec<(Vec<&str>, &Value)> = tree["commands"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|command| {
            let words: Vec<&str> = command["path"]
                .as_array()?
                .iter()
                .filter_map(Value::as_str)
                .collect();
            words.starts_with(path).then_some((words, command))
        })
        .collect();
    let named = |words: &[&str]| {
        std::iter::once(product::command::CLI)
            .chain(prefix.iter().copied())
            .chain(words.iter().copied())
            .collect::<Vec<_>>()
            .join(" ")
    };
    if let [(words, command)] = commands.as_slice()
        && words.as_slice() == path
        && !path.is_empty()
    {
        let mut leaf = json!({"command": named(path), "arguments": command["arguments"]});
        for key in [
            "about",
            "effect",
            "effect_flags",
            "conflicts",
            "experimental",
        ] {
            if !command[key].is_null() {
                leaf[key] = command[key].clone();
            }
        }
        return leaf;
    }
    let mut groups: Vec<(&str, Option<String>, Vec<String>)> = Vec::new();
    for (words, command) in &commands {
        let Some(&next) = words.get(path.len()) else {
            continue;
        };
        let index = match groups.iter().position(|(name, _, _)| *name == next) {
            Some(index) => index,
            None => {
                groups.push((next, None, Vec::new()));
                groups.len() - 1
            }
        };
        let below = words[path.len() + 1..].join(" ");
        if below.is_empty() {
            groups[index].1 = command["about"].as_str().map(brief);
        } else {
            groups[index].2.push(below);
        }
    }
    let listed: Vec<Value> = groups
        .into_iter()
        .map(|(name, about, below)| {
            let mut words = path.to_vec();
            words.push(name);
            let mut entry = json!({"command": named(&words)});
            if let Some(about) = about {
                entry["about"] = Value::from(about);
            }
            if !below.is_empty() {
                entry["subcommands"] = json!(below);
            }
            entry
        })
        .collect();
    json!({"commands": listed, "more": "Call help with `command` for one command."})
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(golden: &str) -> Value {
        serde_json::from_str(golden).unwrap()
    }

    #[test]
    fn help_without_a_command_is_at_most_8_kilobytes() {
        let tree = tree(include_str!(
            "../../../extract/tests/fixtures/help/clyote-help.golden.json"
        ));
        let index = compact(&tree, &[], &[]);
        // A result holds its content twice: as structured content and as text.
        let size = 2 * serde_json::to_string(&index).unwrap().len();
        assert!(size <= 8 * 1024 - 512, "{size} bytes: {index}");
        assert!(index["commands"].as_array().unwrap().len() > 5);
    }

    /// The one executable lists the commands of every surface it holds, so the index has to fit
    /// with them.
    #[test]
    fn help_with_every_surface_is_still_at_most_8_kilobytes() {
        let read = |golden: &str| -> clyote_runtime::help::HelpTree {
            serde_json::from_str(golden).unwrap()
        };
        let mut all = read(include_str!(
            "../../../extract/tests/fixtures/help/clyote-help.golden.json"
        ));
        for (word, golden) in [
            (
                "transform",
                include_str!("../../../transform/tests/fixtures/help/transform-help.golden.json"),
            ),
            (
                "enrich",
                include_str!("../../../enrich/tests/fixtures/help/enrich-help.golden.json"),
            ),
            (
                "ops",
                include_str!("../../../ops/tests/fixtures/help/clyote-ops-help.golden.json"),
            ),
            (
                "mcp",
                include_str!("../../tests/fixtures/help/clyote-mcp-help.golden.json"),
            ),
        ] {
            clyote_runtime::help::merge_surface(&mut all, word, read(golden));
        }
        let index = compact(&serde_json::to_value(&all).unwrap(), &[], &[]);
        let size = 2 * serde_json::to_string(&index).unwrap().len();
        assert!(size <= 8 * 1024 - 512, "{size} bytes: {index}");
    }

    #[test]
    fn a_command_has_its_arguments_and_a_group_its_commands() {
        let tree = tree(include_str!(
            "../../../extract/tests/fixtures/help/clyote-help.golden.json"
        ));
        let run = compact(&tree, &[], &["run"]);
        assert_eq!(run["command"], "clyote run");
        assert!(run["arguments"].is_array(), "{run}");
        let group = compact(&tree, &[], &["pipeline"]);
        let listed = group["commands"].as_array().unwrap();
        assert!(
            listed
                .iter()
                .any(|entry| entry["command"] == "clyote pipeline create"),
            "{group}"
        );
    }
}

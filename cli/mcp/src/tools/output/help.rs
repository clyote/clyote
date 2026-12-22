//! What the `help` tool returns, cut from the command tree that `help --json` prints.
use serde_json::json;

use super::{Success, document, object};

pub(super) const NAMES: &[&str] = &["help"];

fn argument() -> serde_json::Value {
    object(
        json!({
            "long": {"type": "string", "description": "The long flag, with its dashes."},
            "short": {"type": "string"},
            "positional": {"type": "string", "description": "The name of a positional argument."},
            "value_name": {"type": "string"},
            "value_type": {"type": "string"},
            "possible_values": {"type": "array", "items": {"type": "string"}},
            "default": {"type": "string"},
            "required": {"type": "boolean"},
            "repeatable": {"type": "boolean"},
            "aliases": {"type": "array", "items": {"type": "string"}},
            "help": {"type": "string"},
            "minimum": {"type": "integer"},
            "maximum": {"type": "integer"}
        }),
        &["value_type", "required", "repeatable"],
    )
}

/// What the `help` tool returns: one command with its arguments, or the commands below a group.
fn tree() -> serde_json::Value {
    let command = object(
        json!({
            "command": {"type": "string"},
            "about": {"type": "string"},
            "subcommands": {"type": "array", "items": {"type": "string"}}
        }),
        &["command"],
    );
    json!({
        "type": "object",
        "description": "One command (`command`, `arguments`, its effect), or `commands`: the commands one level down.",
        "properties": {
            "command": {"type": "string"},
            "about": {"type": "string"},
            "effect": {"type": "string", "description": "What the command does to what is committed: `none`, `writes_files`, `writes_destination`, `changes_state`, `deletes` or `spends`."},
            "effect_flags": {"type": "object", "additionalProperties": {"type": "string"}},
            "conflicts": {"type": "array", "items": {"type": "array", "items": {"type": "string"}}},
            "arguments": {"type": "array", "items": argument()},
            "commands": {"type": "array", "items": command},
            "more": {"type": "string"}
        },
        "anyOf": [{"required": ["commands"]}, {"required": ["command", "arguments"]}]
    })
}

pub(super) fn success(name: &str) -> Option<Success> {
    NAMES.contains(&name).then(|| document(tree()))
}

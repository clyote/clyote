//! Edits of the `[mcp_servers.<name>]` table of a TOML file, line by line, so that every other line
//! is kept as it is. A file that defines the table in a way a line editor cannot follow is refused.
use std::ops::Range;

const ROOT: &str = "mcp_servers";

/// One `key = value` of a table: the lines it covers and its value as written.
struct Entry {
    table: Vec<String>,
    key: Vec<String>,
    lines: Range<usize>,
    value: String,
}

struct Layout {
    lines: Vec<String>,
    /// Each table header: its line and its key path.
    headers: Vec<(usize, Vec<String>)>,
    entries: Vec<Entry>,
}

/// What the server reads of one table.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Table {
    pub(super) command: String,
    pub(super) args: Vec<String>,
    pub(super) env_vars: Vec<String>,
}

/// Where `quote` closes the string that `text` is the rest of. In `"`, a backslash takes the
/// character after it into the string.
fn closing(text: &str, quote: char) -> Option<usize> {
    let mut escaped = false;
    text.char_indices()
        .find(|&(_, character)| {
            let closes = character == quote && !escaped;
            escaped = quote == '"' && character == '\\' && !escaped;
            closes
        })
        .map(|(at, _)| at)
}

/// The dotted key at the start of `text`, quoted parts taken whole, and what follows it.
fn key_path(text: &str) -> (Vec<String>, &str) {
    let mut path = Vec::new();
    let mut rest = text.trim_start();
    loop {
        let (part, after) = match rest.chars().next() {
            Some(quote @ ('"' | '\'')) => match closing(&rest[1..], quote) {
                Some(end) => (rest[1..=end].to_owned(), &rest[end + 2..]),
                None => return (path, rest),
            },
            _ => {
                let end = rest
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
                    .unwrap_or(rest.len());
                if end == 0 {
                    return (path, rest);
                }
                (rest[..end].to_owned(), &rest[end..])
            }
        };
        path.push(part);
        let after = after.trim_start();
        match after.strip_prefix('.') {
            Some(next) => rest = next.trim_start(),
            None => return (path, after),
        }
    }
}

/// The strings and the change of bracket depth of one line of a value; a comment ends it.
fn scan(line: &str, strings: &mut Vec<String>) -> Result<i32, &'static str> {
    let mut depth = 0;
    let mut characters = line.chars();
    while let Some(character) = characters.next() {
        match character {
            '#' => break,
            '[' | '{' => depth += 1,
            ']' | '}' => depth -= 1,
            quote @ ('"' | '\'') => {
                let mut text = String::new();
                loop {
                    match characters.next() {
                        None => return Err("a string is not closed on its line"),
                        Some(c) if c == quote => break,
                        Some('\\') if quote == '"' => match characters.next() {
                            Some('n') => text.push('\n'),
                            Some('t') => text.push('\t'),
                            Some(other) => text.push(other),
                            None => return Err("a string is not closed on its line"),
                        },
                        Some(c) => text.push(c),
                    }
                }
                strings.push(text);
            }
            _ => {}
        }
    }
    Ok(depth)
}

fn layout(text: &str) -> Result<Layout, &'static str> {
    if text.contains("\"\"\"") || text.contains("'''") {
        return Err("it holds a multi-line string");
    }
    let lines: Vec<String> = text.lines().map(str::to_owned).collect();
    let mut headers: Vec<(usize, Vec<String>)> = Vec::new();
    let mut entries = Vec::new();
    let mut table = Vec::new();
    let mut at = 0;
    while at < lines.len() {
        let line = lines[at].trim();
        if let Some(header) = line.strip_prefix('[') {
            let (inner, close) = header
                .strip_prefix('[')
                .map_or((header, "]"), |inner| (inner, "]]"));
            let (path, rest) = key_path(inner);
            let after = rest.strip_prefix(close).map(str::trim_start);
            if path.is_empty()
                || !after.is_some_and(|after| after.is_empty() || after.starts_with('#'))
            {
                return Err("a table header is not closed");
            }
            table.clone_from(&path);
            headers.push((at, path));
            at += 1;
            continue;
        }
        if line.is_empty() || line.starts_with('#') {
            at += 1;
            continue;
        }
        let (key, rest) = key_path(line);
        let Some(value) = rest.strip_prefix('=') else {
            return Err("a line is not a table, a key or a comment");
        };
        let start = at;
        let mut value = value.trim().to_owned();
        if value.is_empty() || value.starts_with('#') {
            return Err("a key has no value");
        }
        let mut depth = scan(&value, &mut Vec::new())?;
        while depth > 0 {
            at += 1;
            let Some(next) = lines.get(at) else {
                return Err("an array or a table is not closed");
            };
            depth += scan(next, &mut Vec::new())?;
            value.push('\n');
            value.push_str(next);
        }
        at += 1;
        entries.push(Entry {
            table: table.clone(),
            key,
            lines: start..at,
            value,
        });
    }
    Ok(Layout {
        lines,
        headers,
        entries,
    })
}

fn under(path: &[String], name: &str) -> bool {
    path.len() >= 2 && path[0] == ROOT && path[1] == name
}

/// The layout of `text`, refused when the table of `name` is defined by a dotted or inline key.
fn checked(text: &str, name: &str) -> Result<Layout, &'static str> {
    let layout = layout(text)?;
    for entry in &layout.entries {
        if under(&entry.table, name) {
            continue;
        }
        let mut full = entry.table.clone();
        full.extend(entry.key.iter().cloned());
        if full == [ROOT] || under(&full, name) {
            return Err("it defines the server with an inline or dotted key");
        }
    }
    Ok(layout)
}

fn strings(value: &str) -> Vec<String> {
    let mut found = Vec::new();
    for line in value.lines() {
        let _ = scan(line, &mut found);
    }
    found
}

pub(super) fn get(text: &str, name: &str) -> Result<Option<Table>, &'static str> {
    let layout = checked(text, name)?;
    if !layout.headers.iter().any(|(_, path)| under(path, name)) {
        return Ok(None);
    }
    let mut table = Table::default();
    for entry in &layout.entries {
        if entry.table.len() != 2 || !under(&entry.table, name) || entry.key.len() != 1 {
            continue;
        }
        match entry.key[0].as_str() {
            "command" => {
                table.command = strings(&entry.value).into_iter().next().unwrap_or_default();
            }
            "args" => table.args = strings(&entry.value),
            "env_vars" => table.env_vars = strings(&entry.value),
            _ => {}
        }
    }
    Ok(Some(table))
}

/// The keys of an inline table, `{ A = "1", B = "2" }`, whose values are strings. `None` when it is
/// not read to its closing brace, so that a key it holds may be missing.
fn inline_keys(value: &str) -> Option<Vec<String>> {
    let mut keys = Vec::new();
    let mut rest = value.trim_start().strip_prefix('{')?;
    loop {
        let (key, after) = key_path(rest);
        let Some(after) = after.strip_prefix('=') else {
            return (key.is_empty() && after.starts_with('}')).then_some(keys);
        };
        keys.push(key.join("."));
        // The pair ends at the first comma or brace that no string holds. A table or a list as a
        // value holds its own, so it is not followed.
        let (mut quote, mut escaped, mut end) = (None, false, None);
        for (at, character) in after.char_indices() {
            match quote {
                Some(_) if escaped => escaped = false,
                Some('"') if character == '\\' => escaped = true,
                Some(open) if character == open => quote = None,
                Some(_) => {}
                None if matches!(character, '"' | '\'') => quote = Some(character),
                None if matches!(character, '{' | '[') => break,
                None if matches!(character, ',' | '}') => {
                    end = Some((at, character));
                    break;
                }
                None => {}
            }
        }
        match end? {
            (at, ',') => rest = &after[at + 1..],
            _ => return Some(keys),
        }
    }
}

/// The path of each key that the table of `name` and its subtables set. A variable of an inline
/// `env` table has a path of its own, as one of the subtable has.
pub(super) fn paths(text: &str, name: &str) -> Result<Vec<Vec<String>>, &'static str> {
    let layout = checked(text, name)?;
    let mut paths = Vec::new();
    for entry in &layout.entries {
        if !under(&entry.table, name) {
            continue;
        }
        let mut path = entry.table[2..].to_vec();
        path.extend(entry.key.iter().cloned());
        // An `env` that is not read to its end is named whole.
        match (path == ["env"])
            .then(|| inline_keys(&entry.value))
            .flatten()
        {
            Some(variables) => paths.extend(
                variables
                    .into_iter()
                    .map(|variable| vec!["env".to_owned(), variable]),
            ),
            None => paths.push(path),
        }
    }
    Ok(paths)
}

fn join(lines: Vec<String>) -> String {
    let mut text = lines.join("\n");
    if !text.is_empty() {
        text.push('\n');
    }
    text
}

/// `text` with each of `values`, a key and its value as TOML, set in the table of `name`.
pub(super) fn set(
    text: &str,
    name: &str,
    values: &[(&str, String)],
) -> Result<String, &'static str> {
    let mut edited = text.to_owned();
    for (key, value) in values {
        let layout = checked(&edited, name)?;
        let line = format!("{key} = {value}");
        let header = layout
            .headers
            .iter()
            .find(|(_, path)| path.len() == 2 && under(path, name))
            .map(|(at, _)| *at);
        let existing = layout.entries.iter().find(|entry| {
            entry.table.len() == 2 && under(&entry.table, name) && entry.key == [*key]
        });
        let mut lines = layout.lines.clone();
        if let Some(entry) = existing {
            lines.splice(entry.lines.clone(), [line]);
        } else if let Some(header) = header {
            let after = layout
                .entries
                .iter()
                .filter(|entry| entry.table.len() == 2 && under(&entry.table, name))
                .map(|entry| entry.lines.end)
                .max()
                .unwrap_or(header + 1);
            lines.insert(after, line);
        } else {
            if lines.last().is_some_and(|last| !last.trim().is_empty()) {
                lines.push(String::new());
            }
            lines.push(format!("[{ROOT}.{name}]"));
            lines.push(line);
        }
        edited = join(lines);
    }
    Ok(edited)
}

/// `text` without the table of `name` and its subtables; `None` when there is none.
pub(super) fn remove(text: &str, name: &str) -> Result<Option<String>, &'static str> {
    let layout = checked(text, name)?;
    let mut lines = layout.lines.clone();
    let mut found = false;
    for (index, (start, path)) in layout.headers.iter().enumerate().rev() {
        if !under(path, name) {
            continue;
        }
        found = true;
        let mut end = layout
            .headers
            .get(index + 1)
            .map_or(layout.lines.len(), |(next, _)| *next);
        // A comment just above the next table belongs to it.
        while end > start + 1 && layout.lines[end - 1].trim_start().starts_with('#') {
            end -= 1;
        }
        let mut start = *start;
        if start > 0 && layout.lines[start - 1].trim().is_empty() {
            start -= 1;
        }
        lines.drain(start..end.min(lines.len()));
    }
    Ok(found.then(|| join(lines)))
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = "# mine\nmodel = \"m\"\n\n[mcp_servers.other]\ncommand = \"x\"\nargs = [\n  \"[a]\", # not a table\n  'b',\n]\n\n# about the next one\n[profiles.p]\nmodel = \"n\"\n";

    #[test]
    fn a_table_is_added_read_and_removed_and_every_other_line_is_kept() {
        let values = [
            ("command", "\"c\"".to_owned()),
            ("args", "[\"mcp\"]".to_owned()),
        ];
        let edited = set(FILE, "n", &values).unwrap();
        assert!(edited.starts_with(FILE), "{edited}");
        assert_eq!(
            get(&edited, "n").unwrap(),
            Some(Table {
                command: "c".to_owned(),
                args: vec!["mcp".to_owned()],
                env_vars: Vec::new(),
            })
        );
        assert_eq!(get(&edited, "other").unwrap().unwrap().args, ["[a]", "b"]);
        assert_eq!(remove(&edited, "n").unwrap().unwrap(), FILE);
        assert_eq!(remove(FILE, "n").unwrap(), None);
        let without = remove(FILE, "other").unwrap().unwrap();
        assert!(
            without.contains("# about the next one\n[profiles.p]"),
            "{without}"
        );
        assert!(!without.contains("mcp_servers"), "{without}");
    }

    #[test]
    fn a_key_is_replaced_and_the_others_of_the_table_stay() {
        let text = "[mcp_servers.\"n\"]\nstartup_timeout_sec = 20\ncommand = \"old\"\n[mcp_servers.n.env]\nA = \"1\"\n";
        let edited = set(text, "n", &[("command", "\"new\"".to_owned())]).unwrap();
        assert_eq!(edited, text.replace("\"old\"", "\"new\""));
        assert_eq!(remove(text, "n").unwrap().unwrap(), "");
    }

    #[test]
    fn every_key_of_a_table_and_of_its_subtables_has_a_path() {
        let text = "[mcp_servers.n]\ncommand = \"c\"\nenv = { A = \"x, y = \\\"z\", \"B\" = 'w,' }\n[mcp_servers.n.tools.run]\nmode = \"m\"\n[mcp_servers.other]\ncwd = \"d\"\n";
        assert_eq!(
            paths(text, "n").unwrap(),
            [
                vec!["command"],
                vec!["env", "A"],
                vec!["env", "B"],
                vec!["tools", "run", "mode"],
            ]
        );
    }

    #[test]
    fn an_inline_env_gives_every_variable_or_the_whole_of_it() {
        let env = |value: &str| {
            let text = format!("[mcp_servers.n]\nenv = {value}\n");
            paths(&text, "n").unwrap()
        };
        let named = |names: &[&str]| -> Vec<Vec<String>> {
            names
                .iter()
                .map(|name| vec!["env".to_owned(), (*name).to_owned()])
                .collect()
        };
        assert_eq!(env("{ }"), named(&[]));
        assert_eq!(
            env(r#"{ "A\"B" = "1", LD_PRELOAD = "/x" }"#),
            named(&[r#"A\"B"#, "LD_PRELOAD"])
        );
        assert_eq!(
            env(r#"{ "A\"=" = "}", LD_PRELOAD = "/x" }"#),
            named(&[r#"A\"="#, "LD_PRELOAD"])
        );
        for unread in [
            r#"{ A = { B = "1" }, LD_PRELOAD = "/x" }"#,
            r#"{ A = ["}"], LD_PRELOAD = "/x" }"#,
            r#"{ A = "1", B, LD_PRELOAD = "/x" }"#,
            r#""LD_PRELOAD""#,
        ] {
            assert_eq!(env(unread), [vec!["env".to_owned()]], "{unread}");
        }
    }

    #[test]
    fn a_definition_a_line_editor_cannot_follow_is_refused() {
        for text in [
            "mcp_servers = { n = { command = \"c\" } }\n",
            "mcp_servers.n.command = \"c\"\n",
            "[mcp_servers]\nn = { command = \"c\" }\n",
            "a = \"\"\"\n[mcp_servers.n]\n\"\"\"\n",
            "a = [\n",
        ] {
            assert!(get(text, "n").is_err(), "{text}");
        }
    }
}

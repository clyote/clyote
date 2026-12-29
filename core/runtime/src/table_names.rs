//! The two-part names the tables of a Pipeline are listed and asked by, `raw.orders`, written here
//! and nowhere else: what `query` lists and what a command tells a person to type are the same.

/// Whether SQL reads a table under `name` with no quotes: a lower-case identifier.
#[must_use]
pub fn is_table_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// What a table is called after its part, among `others`, the own names of the other tables of
/// the part: `full`, its `namespace/name`, where another has the same `name`; the destination's
/// `alias` where `name` needs quotes and the alias does not; else `name`.
#[must_use]
pub fn after_part<'a>(
    name: &'a str,
    full: &'a str,
    alias: Option<&'a str>,
    others: &[&str],
) -> &'a str {
    if others.contains(&name) {
        return full;
    }
    match alias {
        Some(alias) if !is_table_name(name) && is_table_name(alias) && !others.contains(&alias) => {
            alias
        }
        _ => name,
    }
}

/// What SQL calls the raw table of the stream `key`, one of the streams `keys`, which the
/// destination calls `alias`: `raw.orders`. `None` for a key that names no stream.
#[must_use]
pub fn raw<'a>(
    key: &str,
    keys: impl IntoIterator<Item = &'a str>,
    alias: Option<&str>,
) -> Option<String> {
    let name_of = |key: &str| {
        serde_json::from_str::<(Option<String>, String)>(key)
            .ok()
            .map(|(_, name)| name)
    };
    let name = name_of(key)?;
    let others: Vec<String> = keys
        .into_iter()
        .filter(|other| *other != key)
        .filter_map(name_of)
        .collect();
    let others: Vec<&str> = others.iter().map(String::as_str).collect();
    let full = clyote_core::commit::stream_label(key);
    let written = after_part(&name, &full, alias, &others);
    Some(if is_table_name(written) {
        format!("raw.{written}")
    } else {
        format!("raw.\"{}\"", written.replace('"', "\"\""))
    })
}

/// [`raw`] for a stream `loaded` selects, under the name its destination gives the table.
#[must_use]
pub fn raw_of(loaded: &clyote_core::ValidatedConfiguration, key: &str) -> Option<String> {
    let alias = clyote_core::destinations::runtime(&loaded.destination_type)
        .and_then(|runtime| runtime.table_name(loaded, key));
    let selected = loaded.plan.selected_stream_descriptors();
    raw(
        key,
        selected.iter().map(|stream| stream.stream_key.as_str()),
        alias.as_deref(),
    )
}

#[cfg(test)]
#[path = "../tests/unit/table_names.rs"]
mod tests;

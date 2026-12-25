//! The values the selected sign-in of a manifest reads, which its `config_schema` cannot require.
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// The values that the sign-in `config` selects (`auth.type: selective`) reads and that neither
/// `config` nor `secrets` gives. A `config_schema` requires none of them, because another sign-in
/// does not read them. A manifest that does not lower has none: its load says why.
pub fn missing_sign_in_values(
    manifest: &Value,
    config: &Map<String, Value>,
    secrets: &Map<String, Value>,
) -> Vec<String> {
    let Some(source) = crate::native_manifest::lower(manifest)
        .ok()
        .and_then(|graph| crate::manifest::resolve(&graph).ok())
    else {
        return Vec::new();
    };
    let mut read = BTreeSet::new();
    read_by_selected_sign_in(&source, config, false, &mut read, 0);
    read.retain(|key| {
        let referenced = secrets.keys().any(|name| {
            name.strip_prefix(key.as_str())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
        });
        !referenced && crate::secret_paths::lookup(config, key).is_none()
    });
    read.into_iter().collect()
}

/// Collects the config values that the templates of each selected authenticator cannot do without.
fn read_by_selected_sign_in(
    node: &Value,
    config: &Map<String, Value>,
    selected: bool,
    read: &mut BTreeSet<String>,
    depth: usize,
) {
    if depth > 64 {
        return;
    }
    match node {
        Value::String(text) if selected => {
            if let Ok(template) = crate::expression::Template::parse(text) {
                let required = template.required_config_keys();
                match template.sole_config_path() {
                    Some(path) if !required.is_empty() => {
                        read.insert(path);
                    }
                    _ => read.extend(required),
                }
            }
        }
        Value::Object(object) => {
            if object.get("type").and_then(Value::as_str) == Some("SelectiveAuth") {
                if let Ok((_, child)) = crate::execution::selected_authenticator(node, config) {
                    read_by_selected_sign_in(child, config, true, read, depth + 1);
                }
                return;
            }
            for child in object.values() {
                read_by_selected_sign_in(child, config, selected, read, depth + 1);
            }
        }
        Value::Array(items) => {
            for child in items {
                read_by_selected_sign_in(child, config, selected, read, depth + 1);
            }
        }
        _ => {}
    }
}

//! The mask over everything the server sends: the value of each `--secret-env` variable is
//! replaced before a result, an error or a log line leaves the process. `clyote` already prints no
//! credential; this is a second line that does not depend on it.
//!
//! A value is searched as text, as base64 and as the base64 of `Bearer <value>`: the forms the
//! `secrets` battery of the audit regression tests searches for.
use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use clyote_core::secrets::dotenv;
use std::path::{Path, PathBuf};
use std::sync::{PoisonError, RwLock};

/// What a masked value is replaced by.
pub(crate) const MASK: &str = "[REDACTED]";

/// The shortest value that is masked. A shorter one would also match ordinary text, such as a
/// digit inside a count, and destroy the result.
pub(crate) const MIN_SECRET_BYTES: usize = dotenv::MIN_LISTED_BYTES;

#[derive(Default)]
pub(crate) struct Mask {
    /// Longest first, so a value that contains another is replaced whole. A value once added
    /// stays masked for as long as the server runs.
    needles: RwLock<Vec<String>>,
    /// The names of `--secret-env`: the only ones a child takes from a `.env`.
    listed: Vec<String>,
}

impl Mask {
    /// The mask of `values`. Values shorter than [`MIN_SECRET_BYTES`] are returned in `skipped`
    /// order by index, so start-up can name the variables it cannot mask.
    pub(crate) fn new(values: &[String]) -> Self {
        let mask = Self::default();
        mask.add(values);
        mask
    }

    /// Mask `values` too, from now on.
    fn add(&self, values: &[String]) {
        let mut needles = self.needles.write().unwrap_or_else(PoisonError::into_inner);
        for value in values.iter().filter(|v| v.len() >= MIN_SECRET_BYTES) {
            needles.push(value.clone());
            needles.push(STANDARD_NO_PAD.encode(value));
            needles.push(STANDARD_NO_PAD.encode(format!("Bearer {value}")));
        }
        needles.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        needles.dedup();
    }

    /// Take the values of `names` in a project's `.env` as secrets too (see [`Self::add_dotenv`]).
    pub(crate) fn listing(mut self, names: Vec<String>) -> Self {
        self.listed = names;
        self
    }

    /// Mask what the `.env` files of a call's projects hold for the listed names: a command the
    /// server starts reads them, and no answer gives one back. The projects are `root`, the
    /// folders between it and each of `paths`, and the configuration directory. No other name is
    /// looked up, so no answer depends on what else a file holds.
    pub(crate) fn add_dotenv<'a>(&self, root: &Path, paths: impl Iterator<Item = &'a Path>) {
        if self.listed.is_empty() {
            return;
        }
        let names: Vec<&str> = self.listed.iter().map(String::as_str).collect();
        let mut folders: Vec<PathBuf> = vec![root.to_path_buf(), dotenv::config_root()];
        for path in paths {
            folders.extend(
                path.ancestors()
                    .take_while(|folder| folder.starts_with(root))
                    .map(Path::to_path_buf),
            );
        }
        folders.sort();
        folders.dedup();
        for folder in folders {
            self.add(&dotenv::values_of(&folder, &names));
        }
    }

    pub(crate) fn text(&self, text: &str) -> String {
        let mut out = text.to_owned();
        for needle in self
            .needles
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            if out.contains(needle.as_str()) {
                out = out.replace(needle.as_str(), MASK);
            }
        }
        out
    }

    /// Mask every string and every object key of `value`.
    pub(crate) fn value(&self, value: serde_json::Value) -> serde_json::Value {
        use serde_json::Value;
        if self
            .needles
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
        {
            return value;
        }
        match value {
            Value::String(text) => Value::String(self.text(&text)),
            Value::Array(items) => Value::Array(items.into_iter().map(|v| self.value(v)).collect()),
            Value::Object(map) => Value::Object(
                map.into_iter()
                    .map(|(key, v)| (self.text(&key), self.value(v)))
                    .collect(),
            ),
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_the_text_and_the_encoded_forms() {
        let secret = "TOKEN_SINTETICO_FASE1";
        let mask = Mask::new(&[secret.to_owned()]);
        let plain = format!("Authorization: Bearer {secret}");
        let encoded = STANDARD_NO_PAD.encode(secret);
        let bearer = STANDARD_NO_PAD.encode(format!("Bearer {secret}"));
        for text in [plain, encoded, bearer] {
            let masked = mask.text(&format!("before {text} after"));
            assert!(masked.contains(MASK), "{masked}");
            assert!(!masked.contains(&text), "{masked}");
            assert!(!masked.contains(secret), "{masked}");
        }
    }

    #[test]
    fn masks_strings_and_keys_inside_json() {
        let mask = Mask::new(&["s3cr3t-value".to_owned()]);
        let masked = mask.value(serde_json::json!({
            "a": ["x s3cr3t-value y", 7],
            "s3cr3t-value": {"b": "s3cr3t-value"}
        }));
        let text = masked.to_string();
        assert!(!text.contains("s3cr3t-value"), "{text}");
        assert_eq!(masked["a"][1], 7);
    }

    #[test]
    fn the_env_file_of_a_project_is_masked_for_the_listed_names() {
        let root = std::env::temp_dir().join(format!("clyote-mcp-dotenv-{}", std::process::id()));
        let folder = root.join("shop/pipelines/orders");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(
            root.join("shop/.env"),
            "SHOP_KEY=made-up-shop-value\nOTHER=made-up-other\n",
        )
        .unwrap();
        let pipeline = folder.join("pipeline.yaml");
        std::fs::write(&pipeline, "secrets:\n  api_key: env:OTHER\n").unwrap();
        let mask = Mask::default().listing(vec!["SHOP_KEY".to_owned()]);
        mask.add_dotenv(&root, std::iter::once(pipeline.as_path()));
        let text = mask.text("made-up-shop-value made-up-other");
        assert_eq!(text, "[REDACTED] made-up-other");
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_short_value_is_not_a_needle() {
        let mask = Mask::new(&["12345".to_owned(), String::new()]);
        assert_eq!(mask.text("records: 12345"), "records: 12345");
    }
}

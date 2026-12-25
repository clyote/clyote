//! The mask over everything the server sends: the value of each `--secret-env` variable is
//! replaced before a result, an error or a log line leaves the process. `clyote` already prints no
//! credential; this is a second line that does not depend on it.
//!
//! A value is searched as text, as base64, as the base64 of `Bearer <value>`, as percent-encoded
//! and as escaped in JSON. A word that only holds it when decoded is masked whole: a base64 of
//! more than the value, such as the `user:password` of a `Basic` header, and a percent-encoding
//! of some of its characters.
use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use clyote_core::secrets::dotenv;
use serde_json::Map;
use std::fmt::Write as _;
use std::path::{Component, Path, PathBuf};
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
            needles.extend(escaped_forms(value));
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
        let mut folders: Vec<PathBuf> = vec![root.to_path_buf()];
        folders.extend(dotenv::config_env_folders());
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

    /// [`Self::add_dotenv`] for a call the guard has not admitted: the projects are those of
    /// whatever its arguments could name, so that no line of the audit log is written before the
    /// values are masked.
    pub(crate) fn add_dotenv_named(&self, root: &Path, arguments: &Map<String, serde_json::Value>) {
        let named: Vec<PathBuf> = arguments
            .values()
            .flat_map(|value| match value.as_array() {
                Some(items) => items.iter().collect(),
                None => vec![value],
            })
            .filter_map(serde_json::Value::as_str)
            .filter(|text| text.len() <= 4096)
            .map(|text| root.join(text))
            .filter(|path| !path.components().any(|part| part == Component::ParentDir))
            .collect();
        self.add_dotenv(root, named.iter().map(PathBuf::as_path));
    }

    pub(crate) fn text(&self, text: &str) -> String {
        let needles = self.needles.read().unwrap_or_else(PoisonError::into_inner);
        if needles.is_empty() {
            return text.to_owned();
        }
        // Whole words first: replacing a part of one would leave the rest of it unreadable here.
        let mut out = mask_words(
            text,
            |c| !(c.is_ascii_alphanumeric() || c == '+' || c == '/'),
            |word| word.len() >= 8 && base64_holds(word, &needles),
        );
        out = mask_words(
            &out,
            |c| c.is_whitespace() || matches!(c, '"' | '\'' | '&' | '?' | '#'),
            |word| word.contains('%') && percent_holds(word, &needles),
        );
        for needle in needles.iter() {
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

/// The forms of `value` that a URL or a JSON text writes it in, where they differ from it.
fn escaped_forms(value: &str) -> Vec<String> {
    let mut upper = String::new();
    let mut lower = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            upper.push(char::from(byte));
            lower.push(char::from(byte));
        } else {
            // Writing to a string does not fail.
            let _ = write!(upper, "%{byte:02X}");
            let _ = write!(lower, "%{byte:02x}");
        }
    }
    let quoted = serde_json::Value::from(value).to_string();
    let json = quoted[1..quoted.len() - 1].to_owned();
    let solidus = json.replace('/', "\\/");
    let html = json
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('=', "\\u003d")
        .replace('>', "\\u003e");
    let mut forms = vec![upper, lower, json, solidus, html];
    forms.retain(|form| form != value);
    forms
}

/// `text` with every word that `holds` a value masked whole. `ends` says which characters are
/// between words.
fn mask_words(text: &str, ends: impl Fn(char) -> bool, holds: impl Fn(&str) -> bool) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let at = rest.find(&ends).unwrap_or(rest.len());
        let (word, after) = rest.split_at(at);
        out.push_str(if holds(word) { MASK } else { word });
        let Some(end) = after.chars().next() else {
            return out;
        };
        out.push(end);
        rest = &after[end.len_utf8()..];
    }
}

fn holds_any(bytes: &[u8], needles: &[String]) -> bool {
    needles.iter().any(|needle| {
        bytes
            .windows(needle.len())
            .any(|part| part == needle.as_bytes())
    })
}

fn base64_holds(word: &str, needles: &[String]) -> bool {
    STANDARD_NO_PAD
        .decode(word)
        .is_ok_and(|bytes| holds_any(&bytes, needles))
}

/// Whether `word`, percent-decoded, holds a value; `+` is read both as itself and as a space.
fn percent_holds(word: &str, needles: &[String]) -> bool {
    let decoded = |text: &str| {
        let bytes = text.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut at = 0;
        while at < bytes.len() {
            let escaped = (bytes[at] == b'%')
                .then(|| text.get(at + 1..at + 3))
                .flatten()
                .and_then(|hex| u8::from_str_radix(hex, 16).ok());
            out.push(escaped.unwrap_or(bytes[at]));
            at += if escaped.is_some() { 3 } else { 1 };
        }
        out
    };
    holds_any(&decoded(word), needles) || holds_any(&decoded(&word.replace('+', " ")), needles)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_the_text_and_the_encoded_forms() {
        let secret = "SYNTHETIC_TOKEN_PHASE1";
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
    fn masks_a_basic_header_and_the_percent_and_json_forms() {
        let secret = "p@ss/w+rd= made\"up";
        let mask = Mask::new(&[secret.to_owned()]);
        // Whatever the user's name, so whatever the alignment of the password in the base64.
        for user in ["a", "ab", "abc", "orders-reader"] {
            let pair = format!("{user}:{secret}");
            for encoded in [
                base64::engine::general_purpose::STANDARD.encode(&pair),
                STANDARD_NO_PAD.encode(&pair),
            ] {
                let masked = mask.text(&format!("Authorization: Basic {encoded}"));
                assert!(
                    masked.starts_with(&format!("Authorization: Basic {MASK}")),
                    "{masked}"
                );
                assert!(masked.len() <= "Authorization: Basic ".len() + MASK.len() + 2);
            }
        }
        for form in [
            "p%40ss%2Fw%2Brd%3D%20made%22up",
            "p%40ss%2fw%2brd%3d%20made%22up",
            "p@ss%2Fw%2Brd%3D+made%22up",
            "p@ss/w+rd= made\\\"up",
            "p@ss\\/w+rd= made\\\"up",
            "p@ss/w+rd\\u003d made\\\"up",
        ] {
            let masked = mask.text(&format!("https://h.test/x?key={form}&page=2"));
            assert!(masked.contains(MASK), "{form}: {masked}");
            assert!(!masked.contains("made"), "{form}: {masked}");
        }
        let plain = "GET https://h.test/orders?page=2 returned 100% of 12345678 rows";
        assert_eq!(mask.text(plain), plain);
    }

    #[test]
    fn a_short_value_is_not_a_needle() {
        let mask = Mask::new(&["12345".to_owned(), String::new()]);
        assert_eq!(mask.text("records: 12345"), "records: 12345");
    }
}

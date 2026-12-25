//! `protect`: the fields a stream replaces with a keyed hash, or removes, before anything is
//! written. A field is named as the source sends it.
//!
//! Two types hold the rule. A record of an API source reaches a batch only as a [`Cleared`],
//! which only a [`Guard`] makes. A source family writes through a [`SourceSink`], which cannot
//! be built without a [`Protection`].
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde_json::{Map, Number, Value};

use crate::execution::{ExecutionError, ProtectFault, SecretPort};
use crate::hmac_sha2::{Hash, hmac, pbkdf2};
use crate::schema_drift::{DriftDiagnostic, StreamDefinition, note_diagnostic};
use crate::secrets::validate_pin;

mod declared;
mod report;
mod schema;
mod sink;

pub(crate) use declared::Declared;
pub use report::ProtectedStream;
pub(crate) use schema::{declares, hashed as hashed_property};
pub use sink::SourceSink;

/// The stream field of a Pipeline that maps a field path to `hash` or `drop`.
pub const FIELD: &str = "protect";
/// The `output` field of a Pipeline that names the secret holding the hash key.
pub const KEY_FIELD: &str = "protect_key";
/// The name the version of the key is recorded and pinned under. A recorded name takes no dot.
pub const KEY_PIN: &str = "output-protect-key";
/// The fewest bytes the hash key may hold.
pub const MIN_KEY_BYTES: usize = 32;
/// The most fields one stream protects.
pub const MAX_FIELDS: usize = 64;
/// The longest field path.
pub const MAX_PATH_CHARS: usize = 256;

pub const CODE_INVALID: &str = "CLY-PROTECT-INVALID";
pub const CODE_KEY_REQUIRED: &str = "CLY-PROTECT-KEY-REQUIRED";
pub const CODE_KEY_INVALID: &str = "CLY-PROTECT-KEY-INVALID";
pub const CODE_CURSOR: &str = "CLY-PROTECT-CURSOR";
pub const CODE_PRIMARY_KEY: &str = "CLY-PROTECT-PRIMARY-KEY";
pub const CODE_FIELD_UNKNOWN: &str = "CLY-PROTECT-FIELD-UNKNOWN";
pub const CODE_FIELD_IN_USE: &str = "CLY-PROTECT-FIELD-IN-USE";
pub const CODE_SOURCE_UNSUPPORTED: &str = "CLY-PROTECT-SOURCE-UNSUPPORTED";
pub const CODE_FIELD_MISMATCH: &str = "CLY-PROTECT-FIELD-MISMATCH";
pub const CODE_CHANGED: &str = "CLY-PROTECT-CHANGED";
pub const CODE_KEY_CHANGED: &str = "CLY-PROTECT-KEY-CHANGED";
pub const CODE_FIELD_UNSEEN: &str = "CLY-PROTECT-FIELD-UNSEEN";
pub const CODE_FIELD_UNDECLARED: &str = "CLY-PROTECT-FIELD-UNDECLARED";
pub const CODE_FIELD_IN_TEXT: &str = "CLY-PROTECT-FIELD-IN-TEXT";
pub const CODE_RECORDING: &str = "CLY-PROTECT-RECORDING";

const KEY_CHECK_ROUNDS: u32 = 100_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Hash,
    Drop,
}

#[derive(Clone, Debug)]
pub(crate) struct Field {
    /// As the Pipeline writes it.
    pub(crate) path: String,
    pub(crate) source: Vec<String>,
    /// The path after the stream's key renames: the name the schema, the key and the cursor use.
    pub(crate) output: Vec<String>,
    pub(crate) action: Action,
    /// The stream's schema declares nothing at the field's level, so only a run checks its
    /// spelling.
    pub(crate) undeclared: bool,
    /// The path names a field inside an object, and the source gives the object as text.
    pub(crate) in_text: bool,
}

impl Field {
    pub(crate) fn new(path: &str, action: Action) -> Self {
        let source: Vec<String> = path.split('.').map(str::to_owned).collect();
        Self {
            path: path.to_owned(),
            output: source.clone(),
            source,
            action,
            undeclared: false,
            in_text: false,
        }
    }
}

/// The protected fields of one stream.
#[derive(Debug)]
pub(crate) struct Rules {
    pub(crate) stream: String,
    pub(crate) namespace: Option<String>,
    pub(crate) fields: Vec<Field>,
}

impl Rules {
    /// The stream as a message names it: `namespace.name`, or the name alone.
    pub(crate) fn label(&self) -> String {
        match &self.namespace {
            Some(namespace) => format!("{namespace}.{}", self.stream),
            None => self.stream.clone(),
        }
    }
}

/// Note for the tool that started the run that no record of `stream` held `field`.
pub(crate) fn note_unseen(stream: String, field: String) {
    note_diagnostic(DriftDiagnostic {
        code: CODE_FIELD_UNSEEN.to_owned(),
        class: "protect".to_owned(),
        message: format!("Stream {stream}: no record had the protected field {field}."),
        stream,
        field,
        old_type: None,
        new_type: None,
        outcome: "reported".to_owned(),
        action: "Check the spelling. If the source renamed the field, its value is not protected."
            .to_owned(),
    });
}

/// Whether `value` is a map whose values are all `hash` or `drop`.
pub(crate) fn only_actions(value: &Value) -> bool {
    value.as_object().is_some_and(|entries| {
        entries
            .values()
            .all(|action| matches!(action.as_str(), Some("hash" | "drop")))
    })
}

/// The protection of a source that protects nothing.
pub static UNPROTECTED: Protection = Protection::none();

/// What a plan protects, by stream index, and the hash key once a run resolved it.
#[derive(Clone, Default)]
pub struct Protection {
    streams: Option<Arc<BTreeMap<usize, Rules>>>,
    /// Kept only when a field is hashed.
    key_reference: Option<Arc<str>>,
    key: Option<Arc<Vec<u8>>>,
    /// The check of `key`, made when it is first asked for.
    key_check: OnceLock<String>,
    /// What the records of the run showed of each stream's fields, shared by every clone.
    seen: Option<Arc<BTreeMap<usize, Seen>>>,
}

/// Which protected fields the records of one stream held.
#[derive(Default)]
struct Seen {
    records: AtomicBool,
    /// One bit for each field, as in [`Found`].
    fields: AtomicU64,
}

impl Protection {
    #[must_use]
    pub const fn none() -> Self {
        Self {
            streams: None,
            key_reference: None,
            key: None,
            key_check: OnceLock::new(),
            seen: None,
        }
    }

    pub(crate) fn new(streams: BTreeMap<usize, Rules>, key_reference: Option<&str>) -> Self {
        let hashes = streams
            .values()
            .flat_map(|rules| &rules.fields)
            .any(|field| field.action == Action::Hash);
        let seen = streams
            .keys()
            .map(|&index| (index, Seen::default()))
            .collect();
        Self {
            key_reference: key_reference.filter(|_| hashes).map(Arc::from),
            seen: Some(Arc::new(seen)),
            streams: (!streams.is_empty()).then(|| Arc::new(streams)),
            key: None,
            key_check: OnceLock::new(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.streams.is_none()
    }

    #[must_use]
    pub fn protects(&self, stream_index: usize) -> bool {
        self.rules(stream_index).is_some()
    }

    fn rules(&self, stream_index: usize) -> Option<&Rules> {
        self.streams.as_ref()?.get(&stream_index)
    }

    /// The secret to read before the first record: `Some` while a field is hashed and no key is
    /// held.
    pub fn unresolved_key(&self) -> Option<&str> {
        self.key_reference.as_deref().filter(|_| self.key.is_none())
    }

    /// This protection with the key the secret holds.
    pub(crate) fn with_key(&self, value: String) -> Result<Self, ExecutionError> {
        if value.len() < MIN_KEY_BYTES {
            return Err(ExecutionError::Protect(ProtectFault {
                code: CODE_KEY_INVALID,
                stream: None,
                field: None,
            }));
        }
        Ok(Self {
            key: Some(Arc::new(value.into_bytes())),
            key_check: OnceLock::new(),
            ..self.clone()
        })
    }

    /// Read the key from its secret, at the version `pins` holds when the run is a retry.
    /// Returns the protection that holds it and the version to record, or `None` when no key is
    /// needed or it is already held.
    pub(crate) fn resolve(
        &self,
        pins: &BTreeMap<String, String>,
        secrets: &mut dyn SecretPort,
        timeout: Duration,
    ) -> Result<Option<(Self, String)>, ExecutionError> {
        let Some(reference) = self.unresolved_key() else {
            return Ok(None);
        };
        if let Some(pin) = pins.get(KEY_PIN) {
            validate_pin(reference, pin)?;
        }
        let reference = pins.get(KEY_PIN).map_or(reference, String::as_str);
        let secret = secrets
            .access(reference, timeout)
            .map_err(|_| ExecutionError::Secret)?;
        validate_pin(reference, &secret.version)?;
        Ok(Some((self.with_key(secret.value)?, secret.version)))
    }

    /// Write into `definition` what the rows of the stream at `stream_index` are written under:
    /// each protected path with its action and, when one is hashed, the check of the key.
    pub(crate) fn describe(&self, stream_index: usize, definition: &mut StreamDefinition) {
        let fields = self
            .rules(stream_index)
            .map_or(&[][..], |rules| &rules.fields);
        definition.protect = fields
            .iter()
            .map(|field| {
                let action = match field.action {
                    Action::Hash => "hash",
                    Action::Drop => "drop",
                };
                (field.path.clone(), action.to_owned())
            })
            .collect();
        definition.protect_key_check = fields
            .iter()
            .any(|field| field.action == Action::Hash)
            .then(|| self.key_check())
            .flatten();
    }

    /// The digest of what [`Self::describe`] writes, or `None` for a stream with no `protect`.
    pub(crate) fn sha256_of(&self, stream_index: usize) -> Option<String> {
        let mut definition = StreamDefinition::default();
        self.describe(stream_index, &mut definition);
        if definition.protect.is_empty() {
            return None;
        }
        let described = serde_json::json!([definition.protect, definition.protect_key_check]);
        Some(crate::digest::sha256_hex(described.to_string()))
    }

    /// Whether a hashed field of the stream is, holds or is inside one of `paths`.
    pub(crate) fn hashes_any(&self, stream_index: usize, paths: &[Vec<String>]) -> bool {
        self.rules(stream_index).is_some_and(|rules| {
            rules.fields.iter().any(|field| {
                field.action == Action::Hash
                    && paths.iter().any(|path| {
                        path.starts_with(&field.output) || field.output.starts_with(path)
                    })
            })
        })
    }

    fn key_check(&self) -> Option<String> {
        let key = self.key.as_deref()?;
        let check = self.key_check.get_or_init(|| {
            // PBKDF2-HMAC-SHA-256 of a fixed salt under the key, cut to 64 bits: it is made from
            // no value of the data, and trying a key against it costs 100,000 times what trying
            // it against the hash of a known value does.
            let mut check = [0_u8; 8];
            pbkdf2(
                Hash::Sha256,
                key,
                b"protect key check v1",
                KEY_CHECK_ROUNDS,
                &mut check,
            );
            hex::encode(check)
        });
        Some(check.clone())
    }

    pub(crate) fn guard(&self, stream_index: usize) -> Guard<'_> {
        Guard {
            rules: self.rules(stream_index),
            key: self.key.as_deref().map(Vec::as_slice),
            seen: self.seen.as_ref().and_then(|seen| seen.get(&stream_index)),
        }
    }

    /// The protected fields that none of a stream's records held since the last call, by stream
    /// and path. A stream that gave no record has none.
    pub(crate) fn take_unseen(&self) -> Vec<(String, String)> {
        let mut unseen = Vec::new();
        for (index, seen) in self.seen.iter().flat_map(|seen| seen.iter()) {
            let records = seen.records.swap(false, Ordering::Relaxed);
            let found = seen.fields.swap(0, Ordering::Relaxed);
            let Some(rules) = self.rules(*index).filter(|_| records) else {
                continue;
            };
            unseen.extend(
                rules
                    .fields
                    .iter()
                    .enumerate()
                    .filter(|(position, _)| found & (1 << position) == 0)
                    .map(|(_, field)| (rules.label(), field.path.clone())),
            );
        }
        unseen
    }

    /// The declared schema of a protected stream, as its records are written.
    pub(crate) fn rewrite_schema(&self, stream_index: usize, document: &mut Value) {
        if let Some(rules) = self.rules(stream_index) {
            schema::rewrite(document, &rules.fields);
        }
    }
}

/// Which protected fields a record held, one bit for each.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Found(u64);

/// A record the protection of its stream was applied to.
#[derive(Debug)]
pub(crate) struct Cleared(Value);

impl Cleared {
    pub(crate) fn value(&self) -> &Value {
        &self.0
    }

    /// Change a record that no longer holds what was protected.
    pub(crate) fn update(
        &mut self,
        change: impl FnOnce(&mut Value) -> Result<(), ExecutionError>,
    ) -> Result<(), ExecutionError> {
        change(&mut self.0)
    }

    pub(crate) fn into_value(self) -> Value {
        self.0
    }
}

/// The protection of one stream's records.
#[derive(Clone, Copy)]
pub(crate) struct Guard<'a> {
    rules: Option<&'a Rules>,
    key: Option<&'a [u8]>,
    seen: Option<&'a Seen>,
}

impl Guard<'_> {
    /// For records that are held in memory and never written, such as a parent's rows.
    pub(crate) const NONE: Self = Self {
        rules: None,
        key: None,
        seen: None,
    };

    /// Hash and drop the protected fields of `record`, as the source sent it.
    pub(crate) fn clear(&self, mut record: Value) -> Result<(Cleared, Found), ExecutionError> {
        let mut found = Found::default();
        if let Some(rules) = self.rules {
            for (position, field) in rules.fields.iter().enumerate() {
                let walk = Walk {
                    rules,
                    field,
                    key: self.key,
                };
                if walk.apply(&mut record, 0)? {
                    found.0 |= 1 << position;
                }
            }
        }
        if let Some(seen) = self.seen {
            seen.records.store(true, Ordering::Relaxed);
            seen.fields.fetch_or(found.0, Ordering::Relaxed);
        }
        Ok((Cleared(record), found))
    }

    /// Refuse a record that holds a protected name after the transformations although the source
    /// sent none under it: what it holds was not protected.
    pub(crate) fn check_renamed(&self, record: &Value, found: Found) -> Result<(), ExecutionError> {
        let Some(rules) = self.rules else {
            return Ok(());
        };
        match rules.fields.iter().enumerate().find(|(position, field)| {
            found.0 & (1 << position) == 0 && holds(record, &field.output)
        }) {
            Some((_, field)) => Err(mismatch(rules, field)),
            None => Ok(()),
        }
    }
}

fn mismatch(rules: &Rules, field: &Field) -> ExecutionError {
    ExecutionError::Protect(ProtectFault {
        code: CODE_FIELD_MISMATCH,
        stream: Some(rules.label()),
        field: Some(field.path.clone()),
    })
}

/// One field's walk through one record.
struct Walk<'a> {
    rules: &'a Rules,
    field: &'a Field,
    key: Option<&'a [u8]>,
}

impl Walk<'_> {
    /// Protect what `value`, `depth` names down, holds of the field. An array stands for each of
    /// its items.
    fn apply(&self, value: &mut Value, depth: usize) -> Result<bool, ExecutionError> {
        let object = match value {
            Value::Object(object) => object,
            Value::Array(items) => {
                let mut found = false;
                for item in items {
                    found |= self.apply(item, depth)?;
                }
                return Ok(found);
            }
            Value::Null => return Ok(false),
            // A scalar where an object is named: what it holds could be the protected value.
            _ => return Err(mismatch(self.rules, self.field)),
        };
        let rest = &self.field.source[depth..];
        let mut found = false;
        // A source can send one name, or several joined with dots as one key.
        for end in 1..=rest.len() {
            let name = rest[..end].join(".");
            if object.keys().any(|other| {
                *other != name && alike(other, &name) && !self.names_sibling(depth, other)
            }) {
                return Err(mismatch(self.rules, self.field));
            }
            if end == rest.len() {
                found |= self.act(object, &name)?;
            } else if let Some(child) = object.get_mut(&name) {
                found |= self.apply(child, depth + end)?;
            }
        }
        Ok(found)
    }

    /// Whether another protected field of the stream names `other` at this level.
    fn names_sibling(&self, depth: usize, other: &str) -> bool {
        self.rules.fields.iter().any(|field| {
            field.source.len() > depth
                && field.source[..depth] == self.field.source[..depth]
                && (depth + 1..=field.source.len())
                    .any(|end| field.source[depth..end].join(".") == other)
        })
    }

    fn act(&self, object: &mut Map<String, Value>, name: &str) -> Result<bool, ExecutionError> {
        match self.field.action {
            Action::Drop => Ok(object.remove(name).is_some()),
            Action::Hash => match object.get_mut(name) {
                Some(value) => {
                    if !value.is_null() {
                        let key = self.key.ok_or(ExecutionError::Secret)?;
                        *value = Value::String(digest(key, value)?);
                    }
                    Ok(true)
                }
                None => Ok(false),
            },
        }
    }
}

/// Whether two names differ only in case, `_`, `-` or spaces.
fn alike(left: &str, right: &str) -> bool {
    let plain = |name: &str| {
        name.chars()
            .filter(|letter| !matches!(letter, '_' | '-' | ' '))
            .flat_map(char::to_lowercase)
            .collect::<String>()
    };
    plain(left) == plain(right)
}

/// Whether `record` holds a value other than null at `path`.
fn holds(value: &Value, path: &[String]) -> bool {
    match value {
        Value::Array(items) => items.iter().any(|item| holds(item, path)),
        _ => match path.split_first() {
            None => !value.is_null(),
            Some((head, rest)) => value.get(head).is_some_and(|child| holds(child, rest)),
        },
    }
}

/// HMAC-SHA-256 of a value that is not null, as 64 lower-case hex digits. A string is its own
/// bytes, so the same text hashed elsewhere with the same key gives the same digest.
fn digest(key: &[u8], value: &Value) -> Result<String, ExecutionError> {
    let text = match value {
        Value::String(text) => Cow::Borrowed(text.as_str()),
        Value::Number(number) => Cow::Owned(number_text(number)),
        Value::Bool(true) => Cow::Borrowed("true"),
        Value::Bool(false) => Cow::Borrowed("false"),
        other => Cow::Owned(
            crate::mapping::lossless_json(&plain_numbers(other))
                .map_err(|_| ExecutionError::Response)?,
        ),
    };
    Ok(hex::encode(hmac(Hash::Sha256, key, text.as_bytes())))
}

fn number_text(number: &Number) -> String {
    crate::execution::plain_decimal(number).unwrap_or_else(|| number.to_string())
}

/// `value` with each number in its one spelling.
fn plain_numbers(value: &Value) -> Value {
    match value {
        Value::Number(number) => serde_json::from_str(&number_text(number))
            .unwrap_or_else(|_| Value::Number(number.clone())),
        Value::Array(items) => Value::Array(items.iter().map(plain_numbers).collect()),
        Value::Object(object) => Value::Object(
            object
                .iter()
                .map(|(name, value)| (name.clone(), plain_numbers(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

#[cfg(test)]
#[path = "../tests/unit/protect/tests.rs"]
mod tests;

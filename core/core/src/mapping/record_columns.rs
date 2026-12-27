//! What `destination.record_as` asks of the records of a run. The loader rewrites the schemas; a run
//! needs two things of that step: the columns `flat` fills from inside an object, for a destination
//! that takes each column from the record by its name, and the schema as it was before, which still
//! says the form a value arrives in.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::OnceLock,
};

use serde_json::{Map, Value};

use super::{PATH_KEYWORD, lossless_json};

/// One stream written otherwise than with `fields`.
#[derive(Clone, Debug, Default)]
pub(crate) struct StreamColumns {
    name: String,
    /// The columns of the stream's schema as it is written.
    columns: usize,
    /// The stream's destination schema before `record_as` chose its columns.
    authored: Option<Value>,
    /// The columns `flat` takes from inside an object, each with the names that lead to its value.
    opened: Vec<(String, Vec<String>)>,
}

/// The streams of a run written otherwise than with `fields`, by source index. Empty for the rest.
#[derive(Clone, Debug, Default)]
pub(crate) struct RecordColumns {
    /// The word of `record_as`; none with `fields`.
    word: Option<&'static str>,
    streams: BTreeMap<usize, StreamColumns>,
    /// With `json`, the streams whose key or cursor fields have no column.
    without_columns: Vec<(String, Vec<String>)>,
}

impl RecordColumns {
    /// From the destination as it was before `record_as` and as it was written by it. `names` holds
    /// what the settings of each stream of the source are looked up by, by source index.
    pub(crate) fn new(
        word: &'static str,
        names: &[Option<String>],
        authored: &Value,
        written: &Value,
    ) -> Self {
        let streams = names
            .iter()
            .enumerate()
            .filter_map(|(index, name)| {
                let name = name.as_deref()?;
                let schema = schema_of(written, name);
                let columns = StreamColumns {
                    name: crate::commit::stream_label(name),
                    columns: schema
                        .and_then(|schema| schema.get("properties")?.as_object())
                        .map_or(0, Map::len),
                    authored: schema_of(authored, name).cloned(),
                    opened: schema.map(opened).unwrap_or_default(),
                };
                Some((index, columns))
            })
            .collect();
        Self {
            word: Some(word),
            streams,
            without_columns: Vec::new(),
        }
    }

    /// The same, saying which streams have key or cursor fields that got no column.
    pub(crate) fn without_columns(self, without_columns: Vec<(String, Vec<String>)>) -> Self {
        Self {
            without_columns,
            ..self
        }
    }

    pub(crate) fn keys_without_column(&self) -> &[(String, Vec<String>)] {
        &self.without_columns
    }

    pub(crate) fn word(&self) -> &'static str {
        self.word.unwrap_or("fields")
    }

    pub(crate) fn of(&self, index: usize) -> Option<&StreamColumns> {
        self.streams.get(&index)
    }

    /// The streams with a column to open that `keep` takes.
    pub(crate) fn opened_where(&self, keep: impl Fn(usize) -> bool) -> Self {
        Self {
            word: self.word,
            streams: self
                .streams
                .iter()
                .filter(|(index, columns)| !columns.opened.is_empty() && keep(**index))
                .map(|(index, columns)| (*index, columns.clone()))
                .collect(),
            without_columns: Vec::new(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    /// Each stream with the names of the columns `flat` opened in it.
    pub(crate) fn opened_names(&self) -> impl Iterator<Item = (usize, BTreeSet<String>)> + '_ {
        self.streams.iter().map(|(index, columns)| {
            let names = columns
                .opened
                .iter()
                .map(|(name, _)| name.clone())
                .collect();
            (*index, names)
        })
    }
}

impl StreamColumns {
    pub(crate) fn authored(&self) -> Option<&Value> {
        self.authored.as_ref()
    }

    /// The stream's name, the columns of its schema and the objects opened into them.
    pub(crate) fn summary(&self) -> (&str, usize, usize) {
        let objects: BTreeSet<&[String]> = self
            .opened
            .iter()
            .flat_map(|(_, path)| (1..path.len()).map(move |length| &path[..length]))
            .collect();
        (&self.name, self.columns, objects.len())
    }

    /// Add the opened columns to each record, and keep the text it had before them, which
    /// [`record_text`] gives back: the payload does not change. Returns the bytes the records grew
    /// by.
    pub(crate) fn open_all(&self, records: &mut [Value]) -> Result<usize, serde_json::Error> {
        if self.opened.is_empty() {
            return Ok(0);
        }
        let mut grown = 0_usize;
        for record in records {
            grown = grown.saturating_add(self.open(record)?);
        }
        Ok(grown)
    }

    fn open(&self, record: &mut Value) -> Result<usize, serde_json::Error> {
        let text = lossless_json(record)?;
        let Some(object) = record.as_object_mut() else {
            return Ok(0);
        };
        // Every value is read before any column is written: a column may take the name of a field.
        let values: Vec<Option<Value>> = self
            .opened
            .iter()
            .map(|(_, path)| value_at(object, path).cloned())
            .collect();
        let mut grown = text.len();
        for ((name, _), value) in self.opened.iter().zip(values) {
            match value {
                Some(value) => {
                    grown = grown
                        .saturating_add(name.len())
                        .saturating_add(crate::execution::retained_value_bytes(&value));
                    object.insert(name.clone(), value);
                }
                // A field of the source with this name is not the column: the payload keeps it.
                None => {
                    object.remove(name);
                }
            }
        }
        object.insert(text_field().to_owned(), Value::String(text));
        Ok(grown)
    }
}

/// The names that lead to the value of a column `flat` opened, as its schema says them.
pub(crate) fn column_path(column: &Value) -> Option<Vec<String>> {
    let parts = column.get(PATH_KEYWORD)?.as_array()?;
    Some(
        parts
            .iter()
            .filter_map(|part| part.as_str().map(str::to_owned))
            .collect(),
    )
}

/// The value at `path` inside the objects of `record`.
pub(crate) fn value_at<'a>(record: &'a Map<String, Value>, path: &[String]) -> Option<&'a Value> {
    let (first, rest) = path.split_first()?;
    rest.iter()
        .try_fold(record.get(first)?, |value, name| value.get(name.as_str()))
}

/// Take the kept text out of a record that is shown and not written.
pub(crate) fn drop_record_text(record: &mut Value) {
    if let Some(object) = record.as_object_mut() {
        object.remove(text_field());
    }
}

/// The text a record had before its columns were opened, when they were.
pub(crate) fn record_text(record: &Value) -> Option<&str> {
    record.get(text_field())?.as_str()
}

/// The field of an opened record that keeps its text. Its name is drawn when the process starts,
/// so that no source can send it. It holds no NUL: a destination refuses a record that does.
fn text_field() -> &'static str {
    static NAME: OnceLock<String> = OnceLock::new();
    NAME.get_or_init(|| format!("record_text_{}", uuid::Uuid::new_v4().simple()))
}

fn schema_of<'a>(destination: &'a Value, stream: &str) -> Option<&'a Value> {
    destination
        .get("stream_schemas")
        .and_then(Value::as_object)
        .and_then(|schemas| crate::destinations::stream_entry(schemas, stream))
        .map(|(_, schema)| schema)
        .or_else(|| destination.get("schema"))
}

fn opened(schema: &Value) -> Vec<(String, Vec<String>)> {
    schema
        .get("properties")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(name, column)| Some((name.clone(), column_path(column)?)))
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/mapping/record_columns/tests.rs"]
mod tests;

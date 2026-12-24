//! The record, beside a destination's data, of where the control records of a pipeline are when a
//! `control` block names another place: `[<prefix>/]_clyote/location/<pipeline id>/place.json`, in a
//! folder of the pipeline, so that an identity granted per pipeline folder can be granted it.
//!
//! It is written before the first commit pointer goes to that place, and read only when a store of
//! the data finds no pointer where it looks. A removed or changed block is then refused: the
//! pipeline does not start from nothing, and no command takes the absent pointer to mean that the
//! data beside it is unused. It names a place and holds no credential.

use super::ObjectStore;
use crate::client::StorageClient;
use clyote_core::commit::{
    CONTROL_MOVED, CasResult, CommitError, VersionedObject,
    hidden_area::{LOCATION_DIR, control_object_name, hidden_root},
    pointer_path,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

/// The version of the record.
const VERSION: u64 = 1;

/// The pipelines of a store whose record was read, and whether it let each go on.
#[derive(Default)]
pub(super) struct Records {
    read: BTreeMap<String, bool>,
}

/// The pipeline of a commit pointer path; `None` for every other path.
fn pipeline_of(path: &str) -> Option<&str> {
    path.strip_prefix("pipelines/")?
        .strip_suffix("/commit-pointer.json")
        .filter(|id| !id.is_empty() && !id.contains('/'))
}

fn record_name(root: &str, pipeline_id: &str) -> String {
    format!("{root}/{LOCATION_DIR}/{pipeline_id}/place.json")
}

/// The record of `place`, `Null` for the destination itself.
fn record(place: &Value) -> Vec<u8> {
    json!({"version": VERSION, "control": place})
        .to_string()
        .into_bytes()
}

/// The place a record names; `None` for bytes that are no record of this version.
fn place_of(bytes: &[u8]) -> Option<Value> {
    let record: Value = serde_json::from_slice(bytes).ok()?;
    (record.get("version")?.as_u64()? == VERSION)
        .then(|| record.get("control").cloned())
        .flatten()
}

/// A recorded place as a message names it.
fn describe(place: Option<&Value>) -> String {
    let Some(place) = place else {
        return "a place this build cannot read from the record".to_owned();
    };
    if place.is_null() {
        return "the destination itself, with no control block".to_owned();
    }
    let part = |name: &str| place.get(name).and_then(Value::as_str);
    let name = ["bucket", "container", "database"]
        .into_iter()
        .find_map(part)
        .unwrap_or_default();
    let mut text = format!("{}:", part("type").unwrap_or_default());
    if let Some(host) = part("host") {
        text.push_str(&format!("{host}/"));
    }
    text.push_str(name);
    text.push('/');
    text.push_str(part("prefix").unwrap_or_default());
    for (field, label) in [("schema", "schema"), ("account", "account")] {
        if let Some(value) = part(field) {
            text.push_str(&format!(" ({label} {value})"));
        }
    }
    text
}

impl<C: StorageClient> ObjectStore<C> {
    /// The place this store looks in, as a record keeps it.
    fn place_here(&self) -> Value {
        self.elsewhere
            .as_ref()
            .map_or(Value::Null, |elsewhere| elsewhere.declared.place.clone())
    }

    fn address(&self, name: &str) -> String {
        format!("{}{}/{name}", self.client.location_scheme(), self.bucket)
    }

    fn read_record(
        &mut self,
        name: &str,
        pipeline_id: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.client
            .read_control(&self.bucket, name, timeout)
            .inspect_err(|_| {
                clyote_core::errln!(
                    "{} cannot be read. It says where the control records of pipeline \
                     {pipeline_id} are, so nothing was done.",
                    self.address(name)
                );
            })
    }

    /// Refuse a pipeline whose pointer, at `path`, is not where this store looks while its record
    /// names another place. Every other path, and a store of records only, asks nothing.
    pub(super) fn refuse_recorded_elsewhere(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let (Some(pipeline_id), Some(records)) = (pipeline_of(path), self.records_read.as_ref())
        else {
            return Ok(());
        };
        if let Some(passed) = records.read.get(pipeline_id) {
            return if *passed {
                Ok(())
            } else {
                Err(CommitError::ControlMoved)
            };
        }
        let name = record_name(&self.control_root, pipeline_id);
        let here = self.place_here();
        let recorded = self
            .read_record(&name, pipeline_id, timeout)?
            .map(|object| place_of(&object.bytes));
        let passed = recorded
            .as_ref()
            .is_none_or(|place| place.as_ref() == Some(&here));
        if let Some(place) = recorded.as_ref().filter(|_| !passed) {
            let looked = self.elsewhere.as_ref().map_or_else(
                || "this document has no control block".to_owned(),
                |elsewhere| format!("this control block names {}", elsewhere.declared.location),
            );
            clyote_core::errln!(
                "{CONTROL_MOVED}: {} says the control records of pipeline {pipeline_id} are in {}, \
                 and {looked}. Write that control block again (a view takes it in origin.control). \
                 To start the whole Pipeline over where the document points now, run \
                 `reset state` with --start-over; \
                 `ops clean` then removes the data that only the records left behind name.",
                self.address(&name),
                describe(place.as_ref()),
            );
        }
        if let Some(records) = self.records_read.as_mut() {
            records.read.insert(pipeline_id.to_owned(), passed);
        }
        if passed {
            Ok(())
        } else {
            Err(CommitError::ControlMoved)
        }
    }

    /// Before the first pointer of a pipeline, at `path`, goes to a declared place, record that
    /// place beside the data.
    pub(super) fn record_place(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if self.records_read.is_none() || self.elsewhere.is_none() {
            return Ok(());
        }
        let Some(pipeline_id) = pipeline_of(path) else {
            return Ok(());
        };
        let name = record_name(&self.control_root, pipeline_id);
        let here = self.place_here();
        let written = self.client.compare_exchange_control(
            &self.bucket,
            &name,
            None,
            record(&here),
            timeout,
        )?;
        if written == CasResult::Conflict
            && self
                .read_record(&name, pipeline_id, timeout)?
                .and_then(|object| place_of(&object.bytes))
                != Some(here)
        {
            clyote_core::errln!(
                "{CONTROL_MOVED}: {} names another place than this control block.",
                self.address(&name)
            );
            return Err(CommitError::ControlMoved);
        }
        Ok(())
    }

    /// [`clyote_core::commit::CommitControlPort::recorded_elsewhere`].
    pub(super) fn record_elsewhere(
        &mut self,
        pipeline_id: &str,
        prefix: Option<&str>,
        adopt: bool,
        timeout: Duration,
    ) -> Result<Option<String>, CommitError> {
        if self.records_read.is_none() {
            return Ok(None);
        }
        let root = prefix.map_or_else(|| self.control_root.clone(), hidden_root);
        let path = pointer_path(pipeline_id);
        let pointer = match self.records(&path) {
            Some(records) => records.read(&path, timeout)?,
            None => {
                let name = control_object_name(&root, &path);
                self.client.read_control(&self.bucket, &name, timeout)?
            }
        };
        if pointer.is_some() {
            return Ok(None);
        }
        let name = record_name(&root, pipeline_id);
        let Some(object) = self.read_record(&name, pipeline_id, timeout)? else {
            return Ok(None);
        };
        let recorded = place_of(&object.bytes);
        let here = self.place_here();
        if recorded.as_ref() == Some(&here) {
            return Ok(None);
        }
        if adopt {
            let written = self.client.compare_exchange_control(
                &self.bucket,
                &name,
                Some(object.generation),
                record(&here),
                timeout,
            )?;
            if written == CasResult::Conflict {
                return Err(CommitError::ConcurrentModification);
            }
            if let Some(records) = self.records_read.as_mut() {
                records.read.insert(pipeline_id.to_owned(), true);
            }
        }
        Ok(Some(describe(recorded.as_ref())))
    }
}

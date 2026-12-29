//! The record, beside a destination's data, of where the control records of a pipeline are when a
//! `control` block names another place: `[<prefix>/]_clyote/location/<pipeline id>/place.json`, in a
//! folder of the pipeline, so that an identity granted per pipeline folder can be granted it.
//!
//! `{"version": 1, "control": <place>, "committed": true, "left": [<place>, ...]}`: the place the
//! records are in, whether a commit pointer was written there, and the places a `reset state` took
//! the pipeline away from. A place is `null` for the destination itself. It holds no credential.
//!
//! The version is 2 once a tool keeps records of its own for the pipeline in a declared place, as
//! `clyote enrich` does with the model answers it paid for and what it spent. A binary that reads
//! them beside the data only would not see the ones there, pay again and count a limit from less
//! than was spent: it knows version 1 alone and refuses the record.
//!
//! It is written before the first commit pointer goes to a declared place, without `committed`.
//! Every write of the pointer there then makes sure the record says `committed`, so a process that
//! stops between the two is made good by the next run; a reader writes nothing. Else only
//! `reset state` changes it. A store of the data reads it once for each pipeline whose pointer it reads, found
//! or not, so a plain run makes one GET of it (almost always a 404), and each stage and stage
//! output one more. What was read lasts as long as the store, which is one run, one command, one
//! maintenance pass or one readiness probe of `serve`. Every command that deletes reads it again
//! just before it deletes ([`CommitControlPort::confirm_place`]).
//!
//! Four refusals, all `CLY-CONTROL-MOVED`:
//!
//! - a commit pointer is found in a declared place and there is no record beside this data. The
//!   record is written before the first pointer, so the pointer describes other data: another copy
//!   of the project that has the same pipeline id and `control`, or this pipeline under another
//!   `bucket` or `prefix`. Going on from it would move a cursor the other data depends on;
//! - the store looks in a place listed in `left`: the records there, if any, are stale, and a run
//!   would go on from them and `ops clean` would delete files that only the newer records name;
//! - the store finds no pointer and the record names another place: the pipeline does not start
//!   from nothing, and no command takes the absent pointer to mean that the data is unused;
//! - the store finds no pointer in the recorded place and the record says `committed`: the control
//!   records are lost (the store was emptied, replaced or restored without them), and a run would
//!   load everything again. A store that cannot be read is an error, not an absent pointer.
//!
//! A place that holds a pointer and is neither the recorded one nor a left one is taken: it is a
//! database server that has a new name, with its records copied by the database's own tools. The
//! price is that a left place reached under another host name is not noticed. A run that had
//! passed this check before a `reset state` moved the pipeline goes on: the leases of two places
//! do not see each other.
//!
//! `control`, `committed` and `left` change in one conditional write, so no crash leaves one without the
//! other. A record that this build cannot read refuses everything, and is never overwritten.

use super::ObjectStore;
use crate::client::StorageClient;
use clyote_core::commit::{
    CONTROL_MOVED, CasResult, CommitControlPort, CommitError, DESTINATION_PLACE, VersionedObject,
    hidden_area::{LOCATION_DIR, control_object_name, hidden_root},
    pointer_path,
};
use clyote_core::product::command::CLI;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// The version of the record.
const VERSION: u64 = 1;
/// The version of the record of a pipeline whose tool records are in the declared place.
const TOOL_VERSION: u64 = 2;
/// How often the record is read again when another writer changes it first.
const MARK_ATTEMPTS: u32 = 5;

/// The most places a record lists as left. A move that would add one more is refused: dropping
/// the oldest would let a run go on from its stale records.
pub(super) const MAX_LEFT: usize = 32;

/// What a record says.
#[derive(Clone)]
struct Record {
    control: Value,
    /// A commit pointer was written in `control`.
    committed: bool,
    left: Vec<Value>,
    /// A tool keeps records of its own in the declared place.
    tools: bool,
}

/// What was found where a record lies.
#[derive(Clone)]
enum Stored {
    Absent,
    /// Bytes that are no record of this version.
    Unreadable,
    Record(Record),
}

/// The records a store has read, by object name.
#[derive(Default)]
pub(super) struct Records {
    read: BTreeMap<String, Stored>,
    /// The records whose refusal was printed.
    said: BTreeSet<String>,
}

/// Why a place is refused.
#[derive(Clone, Copy)]
enum Refusal {
    /// The record says the pipeline left the place; `true` when a commit pointer is still there.
    Left(bool),
    /// No pointer here, and the record names another place.
    Elsewhere,
    /// A pointer in a declared place, and no record beside this data.
    Unrecorded,
    /// No pointer in the recorded place, where the record says one was written.
    Lost,
    Unreadable,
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

/// The bytes of a record.
fn record_bytes(control: &Value, committed: bool, left: &[Value], tools: bool) -> Vec<u8> {
    let version = if tools { TOOL_VERSION } else { VERSION };
    let mut record = json!({"version": version, "control": control});
    if committed {
        record["committed"] = Value::Bool(true);
    }
    if !left.is_empty() {
        record["left"] = Value::Array(left.to_vec());
    }
    record.to_string().into_bytes()
}

/// The record in `bytes`; `None` for bytes that are no record of this version.
fn parse(bytes: &[u8]) -> Option<Record> {
    let record: Value = serde_json::from_slice(bytes).ok()?;
    let version = record.get("version")?.as_u64()?;
    if version != VERSION && version != TOOL_VERSION {
        return None;
    }
    let left = match record.get("left") {
        None => Vec::new(),
        Some(left) => left.as_array()?.clone(),
    };
    let committed = match record.get("committed") {
        None => false,
        Some(committed) => committed.as_bool()?,
    };
    Some(Record {
        control: record.get("control")?.clone(),
        committed,
        left,
        tools: version == TOOL_VERSION,
    })
}

fn stored(object: Option<&VersionedObject>) -> Stored {
    object.map_or(Stored::Absent, |object| {
        parse(&object.bytes).map_or(Stored::Unreadable, Stored::Record)
    })
}

/// A recorded place as a message names it.
fn describe(place: &Value) -> String {
    if place.is_null() {
        return DESTINATION_PLACE.to_owned();
    }
    let part = |name: &str| place.get(name).and_then(Value::as_str);
    let name = ["bucket", "container", "database"]
        .into_iter()
        .find_map(part)
        .unwrap_or_default();
    let mut text = format!("{}:", part("type").unwrap_or_default());
    if let Some(host) = part("host") {
        match place.get("port").and_then(Value::as_u64) {
            Some(port) => text.push_str(&format!("{host}:{port}/")),
            None => text.push_str(&format!("{host}/")),
        }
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

/// The `control` block of a recorded place, as YAML, with what the record keeps of it: no user
/// name, region, address of an object store or secret.
fn control_block(place: &Value) -> String {
    let mut block = "control:".to_owned();
    for (kept, field) in [
        ("type", "type"),
        ("bucket", "bucket"),
        ("container", "container"),
        ("account", "account"),
        ("host", "host"),
        ("port", "port"),
        ("database", "database"),
        ("schema", "target_schema"),
        ("prefix", "prefix"),
    ] {
        let value = match place.get(kept) {
            Some(Value::String(text)) => yaml_text(text),
            Some(Value::Number(number)) => number.to_string(),
            _ => continue,
        };
        block.push_str(&format!("\n  {field}: {value}"));
    }
    block
}

/// `text` as a YAML value: as it is when YAML reads it as that text, else quoted.
fn yaml_text(text: &str) -> String {
    let word = text.to_ascii_lowercase();
    let plain = text.starts_with(|first: char| first.is_ascii_alphabetic())
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_./".contains(c))
        && !["true", "false", "null", "yes", "no", "on", "off"].contains(&word.as_str());
    if plain {
        text.to_owned()
    } else {
        Value::from(text).to_string()
    }
}

/// What to do with the `control` block of a document to look where `recorded` says, and the block
/// to print after the message.
fn write_block(recorded: Option<&Value>) -> (&'static str, String) {
    match recorded {
        Some(Value::Null) | None => (
            "remove the control block from the pipeline or from settings.yaml (origin.control in a view)",
            String::new(),
        ),
        Some(place) => (
            "write the control block below, in the pipeline or in settings.yaml, with the settings \
             and the `control_secret` it also had (a view takes it in origin.control)",
            format!("\n{}", control_block(place)),
        ),
    }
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

    /// What the record `name` says: what this store read before, or with `again` what the object
    /// holds now.
    fn stored_record(
        &mut self,
        name: &str,
        pipeline_id: &str,
        again: bool,
        timeout: Duration,
    ) -> Result<Stored, CommitError> {
        if !again
            && let Some(found) = self
                .records_read
                .as_ref()
                .and_then(|records| records.read.get(name))
        {
            return Ok(found.clone());
        }
        let object = self.read_record(name, pipeline_id, timeout)?;
        let found = stored(object.as_ref());
        self.remember(name, found.clone());
        Ok(found)
    }

    fn remember(&mut self, name: &str, found: Stored) {
        if let Some(records) = self.records_read.as_mut() {
            records.read.insert(name.to_owned(), found);
        }
    }

    /// Say why the place this store looks in is refused, once for each record.
    fn refused(
        &mut self,
        name: &str,
        pipeline_id: &str,
        record: Option<&Record>,
        refusal: Refusal,
    ) -> CommitError {
        let first = self
            .records_read
            .as_mut()
            .is_none_or(|records| records.said.insert(name.to_owned()));
        if !first {
            return CommitError::ControlMoved;
        }
        let address = self.address(name);
        let control = record
            .map(|record| describe(&record.control))
            .unwrap_or_default();
        let (write, block) = write_block(record.map(|record| &record.control));
        match refusal {
            Refusal::Left(holds) => {
                let here = describe(&self.place_here());
                let way_back = if holds {
                    format!(
                        "To come back to it, delete the records of this pipeline there by hand, \
                         or name a place it has not been (another prefix in the control block); \
                         then run `{CLI} reset state pipeline PIPELINE --start-over`, naming the Pipeline \
                         and no stage of it."
                    )
                } else {
                    format!(
                        "It holds no commit pointer: run `{CLI} reset state pipeline PIPELINE \
                         --start-over`, naming the Pipeline and no stage of it, to start from the \
                         beginning there."
                    )
                };
                clyote_core::errln!(
                    "{CONTROL_MOVED}: {address} says `reset state` moved pipeline {pipeline_id} \
                     from {here} to {control}, so any control records still in the old place are \
                     stale. To go on, {write}. {way_back}{block}"
                );
            }
            Refusal::Elsewhere => {
                let looked = self.elsewhere.as_ref().map_or_else(
                    || "there is no control block in the pipeline or in settings.yaml".to_owned(),
                    |elsewhere| format!("this control block names {}", elsewhere.declared.location),
                );
                clyote_core::errln!(
                    "{CONTROL_MOVED}: {address} says the control records of pipeline \
                     {pipeline_id} are in {control}, and {looked}. To go on, {write}. To start \
                     the whole Pipeline over where the document points now, run `{CLI} reset state pipeline \
                     PIPELINE --start-over`, naming the Pipeline and no stage of it; `ops clean` \
                     then removes the data that only the records left behind name.{block}"
                );
            }
            Refusal::Unrecorded => {
                let here = self
                    .elsewhere
                    .as_ref()
                    .map_or_else(String::new, |elsewhere| elsewhere.declared.location.clone());
                clyote_core::errln!(
                    "{CONTROL_MOVED}: {here} holds a commit pointer of pipeline {pipeline_id}, and \
                     {address}, which every run that writes one puts beside its data first, does \
                     not exist. So the pointer is of other data, and nothing was done. Likely \
                     causes: two copies of a project (such as dev and prod) use the same pipeline \
                     id and `control`; or `bucket` or `prefix` of the Pipeline, or of a view's \
                     `origin`, is not what the records were written with. To go on: write the \
                     bucket and prefix they had, or remove the control block if the records of this \
                     data are beside it. To start from the beginning, give the control block \
                     another `prefix` or the Pipeline another id. `reset state` is refused too: it \
                     would take the records from the data they belong to."
                );
            }
            Refusal::Lost => {
                clyote_core::errln!(
                    "{CONTROL_MOVED}: {address} says the control records of pipeline \
                     {pipeline_id} were in {control}, and they are not there now: the store was \
                     emptied, replaced or restored without them. Nothing was read or changed. To \
                     go on, restore them, or write the former endpoint if the one of the block \
                     changed. To start the whole Pipeline over, which reads everything again, run \
                     `{CLI} reset state pipeline PIPELINE --start-over`, naming the Pipeline and no stage of \
                     it."
                );
            }
            Refusal::Unreadable => {
                // With no control block the records are beside the data: `null`.
                let written =
                    String::from_utf8_lossy(&record_bytes(&self.place_here(), false, &[], false))
                        .into_owned();
                clyote_core::errln!(
                    "{CONTROL_MOVED}: {address} cannot be understood by this build. It says where \
                     the control records of pipeline {pipeline_id} are, so nothing was done. If a \
                     newer version wrote it, use that version. If it is damaged, put back an \
                     earlier version of the object; or, when the place this document points at \
                     has the newest records of this data, replace its content with {written}. Do \
                     not delete it: records in a control place with no such object are refused."
                );
            }
        }
        CommitError::ControlMoved
    }

    /// Refuse the place this store looks in for the pipeline whose pointer is at `path`: a place
    /// its record lists as left, or, when the pointer was not `found`, any other place than the
    /// recorded one. Every other path, and a store of records only, asks nothing.
    pub(super) fn check_record(
        &mut self,
        path: &str,
        found: bool,
        again: bool,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let (Some(pipeline_id), true) = (pipeline_of(path), self.records_read.is_some()) else {
            return Ok(());
        };
        let name = record_name(&self.control_root, pipeline_id);
        let record = match self.stored_record(&name, pipeline_id, again, timeout)? {
            Stored::Absent => return Ok(()),
            Stored::Unreadable => {
                return Err(self.refused(&name, pipeline_id, None, Refusal::Unreadable));
            }
            Stored::Record(record) => record,
        };
        let here = self.place_here();
        let refusal = if record.left.contains(&here) {
            Refusal::Left(found)
        } else if !found && record.control != here {
            Refusal::Elsewhere
        } else if !found && self.lost_here(&record) {
            Refusal::Lost
        } else {
            return Ok(());
        };
        Err(self.refused(&name, pipeline_id, Some(&record), refusal))
    }

    /// Whether `record` says a pointer was written in the declared place this store looks in.
    fn lost_here(&self, record: &Record) -> bool {
        self.elsewhere.is_some() && record.committed && record.control == self.place_here()
    }

    /// Whether the record of the pipeline whose pointer is at `path`, read now, says that a
    /// pointer was written here. A reader that found none asks, and reads the pointer again: a
    /// first run may have written both since.
    pub(super) fn says_committed(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        let (Some(pipeline_id), true) = (pipeline_of(path), self.records_read.is_some()) else {
            return Ok(false);
        };
        let name = record_name(&self.control_root, pipeline_id);
        Ok(matches!(
            self.stored_record(&name, pipeline_id, false, timeout)?,
            Stored::Record(record) if self.lost_here(&record)
        ))
    }

    /// After a pointer was written at `path` in the declared place, make the record beside the data
    /// say so: a pointer that is not there later is then known to be lost. The pointer is written
    /// whatever happens here, so a failure warns, and the next write of the pointer tries again.
    pub(super) fn mark_committed(&mut self, path: &str, timeout: Duration) {
        let (Some(pipeline_id), true) = (pipeline_of(path), self.records_read.is_some()) else {
            return;
        };
        let name = record_name(&self.control_root, pipeline_id);
        // Nothing to read or write once this store has seen the mark.
        if matches!(
            self.records_read.as_ref().and_then(|records| records.read.get(&name)),
            Some(Stored::Record(record)) if record.committed
        ) {
            return;
        }
        if self.write_mark(&name, timeout).is_ok() {
            return;
        }
        let address = self.address(&name);
        if self
            .records_read
            .as_mut()
            .is_some_and(|records| records.said.insert(format!("{name} mark")))
        {
            clyote_core::errln!(
                "warning: {address} could not be updated, so a later loss of the control records \
                 of pipeline {pipeline_id} would not be noticed. Give the run the right to \
                 overwrite that object."
            );
        }
    }

    fn write_mark(&mut self, name: &str, timeout: Duration) -> Result<(), CommitError> {
        let here = self.place_here();
        let Some(object) = self.client.read_control(&self.bucket, name, timeout)? else {
            return Ok(());
        };
        let Some(mut record) = parse(&object.bytes) else {
            return Ok(());
        };
        // A record of another place, as of a server with a new name, is left as it is.
        if !record.committed && record.control == here && !record.left.contains(&here) {
            let written = self.client.compare_exchange_control(
                &self.bucket,
                name,
                Some(object.generation),
                record_bytes(&here, true, &record.left, record.tools),
                timeout,
            )?;
            if written == CasResult::Conflict {
                return Ok(());
            }
            record.committed = true;
        }
        self.remember(name, Stored::Record(record));
        Ok(())
    }

    /// A commit pointer was found at `path` in a declared place: refuse it when there is no record
    /// beside this data. The record is written before the first pointer, so the pointer is then of
    /// other data. A store of records only asks nothing.
    pub(super) fn refuse_unrecorded(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let (Some(pipeline_id), true) = (pipeline_of(path), self.records_read.is_some()) else {
            return Ok(());
        };
        let name = record_name(&self.control_root, pipeline_id);
        if !matches!(
            self.stored_record(&name, pipeline_id, false, timeout)?,
            Stored::Absent
        ) {
            return Ok(());
        }
        // What was read may be from before the pointer was written: read again.
        if !matches!(
            self.stored_record(&name, pipeline_id, true, timeout)?,
            Stored::Absent
        ) {
            return Ok(());
        }
        Err(self.refused(&name, pipeline_id, None, Refusal::Unrecorded))
    }

    /// Whether the record of the pipeline whose pointer is at `path` says that `reset state` took
    /// it away from the destination itself, so a pointer beside the data is one left behind.
    pub(super) fn left_the_destination(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        let (Some(pipeline_id), true) = (pipeline_of(path), self.records_read.is_some()) else {
            return Ok(false);
        };
        let name = record_name(&self.control_root, pipeline_id);
        Ok(matches!(
            self.stored_record(&name, pipeline_id, false, timeout)?,
            Stored::Record(record) if record.left.contains(&Value::Null)
        ))
    }

    /// Before the first pointer of a pipeline, at `path`, goes to a declared place, record that
    /// place beside the data.
    ///
    /// The record is written before the pointer. A process that stops between the two leaves a
    /// record that names a place with no pointer: the next run there goes on, and one anywhere
    /// else is refused until `reset state`.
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
            record_bytes(&here, false, &[], false),
            timeout,
        )?;
        if written == CasResult::Conflict {
            // There is a record already: from an earlier attempt, or from another place.
            return match self.stored_record(&name, pipeline_id, true, timeout)? {
                Stored::Record(record)
                    if record.control == here && !record.left.contains(&here) =>
                {
                    Ok(())
                }
                Stored::Record(record) => {
                    Err(self.refused(&name, pipeline_id, Some(&record), Refusal::Elsewhere))
                }
                Stored::Absent | Stored::Unreadable => {
                    Err(self.refused(&name, pipeline_id, None, Refusal::Unreadable))
                }
            };
        }
        self.remember(
            &name,
            Stored::Record(Record {
                control: here,
                committed: false,
                left: Vec::new(),
                tools: false,
            }),
        );
        Ok(())
    }

    /// Make the record beside the data say that a tool keeps records of the pipeline in the
    /// declared place ([`CommitControlPort::hold_tool_records`]), writing the record when there is
    /// none. The pointer was read just before, so the place is one the pipeline may use.
    pub(super) fn mark_tool_records(
        &mut self,
        pipeline_id: &str,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if self.records_read.is_none() {
            return Ok(());
        }
        let name = record_name(&self.control_root, pipeline_id);
        let here = self.place_here();
        for _ in 0..MARK_ATTEMPTS {
            let object = self.read_record(&name, pipeline_id, timeout)?;
            // What else the record says stays as it is.
            let (generation, record) = match object {
                None => (
                    None,
                    Record {
                        control: here.clone(),
                        committed: false,
                        left: Vec::new(),
                        tools: true,
                    },
                ),
                Some(object) => {
                    let Some(mut record) = parse(&object.bytes) else {
                        return Err(self.refused(&name, pipeline_id, None, Refusal::Unreadable));
                    };
                    if record.left.contains(&here) {
                        let refusal = Refusal::Left(false);
                        return Err(self.refused(&name, pipeline_id, Some(&record), refusal));
                    }
                    if record.tools {
                        self.remember(&name, Stored::Record(record));
                        return Ok(());
                    }
                    record.tools = true;
                    (Some(object.generation), record)
                }
            };
            let written = self.client.compare_exchange_control(
                &self.bucket,
                &name,
                generation,
                record_bytes(&record.control, record.committed, &record.left, true),
                timeout,
            )?;
            if written != CasResult::Conflict {
                self.remember(&name, Stored::Record(record));
                return Ok(());
            }
        }
        Err(CommitError::ConcurrentModification)
    }

    /// [`clyote_core::commit::CommitControlPort::recorded_elsewhere`].
    ///
    /// With `adopt`, the one write is a conditional replacement of the record: the new place, and
    /// the old one added to `left`. A process that stops before it leaves the record as it was,
    /// and one that stops after it, or that never hears the answer, has moved the pipeline: the
    /// next run starts from the beginning in the new place. `reset state` asks once for each
    /// stage and stage output and last for the pipeline itself, so a reset that stops half way
    /// still finds the pipeline to be moved and is run again.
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
        let holds = match self.records(&path) {
            Some(records) => records.read(&path, timeout)?.is_some(),
            None => {
                let name = control_object_name(&root, &path);
                self.client
                    .read_control(&self.bucket, &name, timeout)?
                    .is_some()
            }
        };
        let name = record_name(&root, pipeline_id);
        let Some(object) = self.read_record(&name, pipeline_id, timeout)? else {
            return Ok(None);
        };
        let Some(record) = parse(&object.bytes) else {
            return Err(self.refused(&name, pipeline_id, None, Refusal::Unreadable));
        };
        let here = self.place_here();
        let left_here = record.left.contains(&here);
        if holds {
            return if left_here {
                Err(self.refused(&name, pipeline_id, Some(&record), Refusal::Left(true)))
            } else {
                Ok(None)
            };
        }
        if !left_here && record.control == here {
            return Ok(None);
        }
        let mut left: Vec<Value> = record
            .left
            .iter()
            .filter(|place| **place != here)
            .cloned()
            .collect();
        if record.control != here && !left.contains(&record.control) {
            left.push(record.control.clone());
        }
        if left.len() > MAX_LEFT {
            clyote_core::errln!(
                "{CONTROL_MOVED}: {} already lists {MAX_LEFT} places that pipeline {pipeline_id} \
                 has left, the most it keeps, so it cannot move to another. Go back to {}, or give \
                 the Pipeline a new id.",
                self.address(&name),
                describe(&record.control),
            );
            return Err(CommitError::ControlMoved);
        }
        if adopt {
            let written = self.client.compare_exchange_control(
                &self.bucket,
                &name,
                Some(object.generation),
                record_bytes(&here, false, &left, record.tools),
                timeout,
            )?;
            if written == CasResult::Conflict {
                return Err(CommitError::ConcurrentModification);
            }
            self.remember(
                &name,
                Stored::Record(Record {
                    control: here,
                    committed: false,
                    left,
                    tools: record.tools,
                }),
            );
        }
        Ok(Some(describe(&record.control)))
    }

    /// [`clyote_core::commit::CommitControlPort::refuse_other_data`].
    pub(super) fn refuse_pointer_of_other_data(
        &mut self,
        pipeline_id: &str,
        prefixes: &[Option<String>],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if self.records_read.is_none() {
            return Ok(());
        }
        let path = pointer_path(pipeline_id);
        let Some(records) = self.records(&path) else {
            return Ok(());
        };
        if records.read(&path, timeout)?.is_none() {
            return Ok(());
        }
        let mut first = None;
        for prefix in prefixes {
            let root = prefix
                .as_deref()
                .map_or_else(|| self.control_root.clone(), hidden_root);
            let name = record_name(&root, pipeline_id);
            if self.read_record(&name, pipeline_id, timeout)?.is_some() {
                return Ok(());
            }
            first.get_or_insert(name);
        }
        match first {
            Some(name) => Err(self.refused(&name, pipeline_id, None, Refusal::Unrecorded)),
            None => Ok(()),
        }
    }

    /// [`clyote_core::commit::CommitControlPort::records_lost`].
    ///
    /// With `adopt`, one conditional write takes `committed` from the record, so the next run
    /// starts from the beginning in the same place.
    pub(super) fn lost_records(
        &mut self,
        pipeline_id: &str,
        prefix: Option<&str>,
        adopt: bool,
        timeout: Duration,
    ) -> Result<Option<String>, CommitError> {
        if self.records_read.is_none() {
            return Ok(None);
        }
        let path = pointer_path(pipeline_id);
        let holds = match self.records(&path) {
            Some(records) => records.read(&path, timeout)?.is_some(),
            None => return Ok(None),
        };
        let root = prefix.map_or_else(|| self.control_root.clone(), hidden_root);
        let name = record_name(&root, pipeline_id);
        let Some(object) = self.read_record(&name, pipeline_id, timeout)? else {
            return Ok(None);
        };
        // A record that cannot be read is refused by what reads the pointer.
        let Some(record) = parse(&object.bytes) else {
            return Ok(None);
        };
        let here = self.place_here();
        if holds || record.left.contains(&here) || !self.lost_here(&record) {
            return Ok(None);
        }
        if adopt {
            let written = self.client.compare_exchange_control(
                &self.bucket,
                &name,
                Some(object.generation),
                record_bytes(&here, false, &record.left, record.tools),
                timeout,
            )?;
            if written == CasResult::Conflict {
                return Err(CommitError::ConcurrentModification);
            }
            self.remember(
                &name,
                Stored::Record(Record {
                    control: here,
                    committed: false,
                    left: record.left,
                    tools: record.tools,
                }),
            );
        }
        Ok(Some(describe(&record.control)))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/location/tests.rs"]
mod tests;

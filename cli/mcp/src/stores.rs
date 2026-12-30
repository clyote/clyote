//! What a call of `query`, `export` or the status tools reads: the destination of the Pipeline,
//! those of its stages and the `control` place of each, decided from the documents once the call
//! is admitted; for a sample, the `control` place of a view too. From it come the environment the
//! command is given, and the rule that a secret, or an address of a document's own, is handed only
//! to a place the operator named.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use clyote_core::product::env::{DOTENV_NAMES, SECRET_REFS, TOKEN_LEDGER, TOKEN_LEDGER_SECRET};
use clyote_core::secrets::named_variable;
use clyote_core::transform::{Tool, origin_stage, reads_a_stage, stages};
use clyote_runtime::composition::{reference_listed, register_secret_syntaxes};
use serde_json::{Value, json};

use crate::confine::{Refusal, Workdir};
use crate::guard::{NOT_ALLOWED, names_a_store};
use crate::places::{
    destination_kind, entries_for, read_allowed, records_allowed, records_entry, unlisted_records,
};
use crate::tools::Server;

/// The settings that hold the reference of a secret a store signs in with.
const SECRET_SETTINGS: [&str; 3] = ["password_secret", "secret", "control_secret"];

/// What the stores of a call need. The default reads none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Stores {
    /// A store of Google Cloud, or a secret of its Secret Manager.
    pub(crate) google: bool,
    /// A store of Amazon S3, or a secret of AWS Secrets Manager.
    pub(crate) aws: bool,
    pub(crate) azure: bool,
    /// The variables that the `env:` references of the stores name.
    pub(crate) env_names: BTreeSet<String>,
    /// The references of secret stores that the stores name.
    pub(crate) references: BTreeSet<String>,
    /// Whether the installation's token limit and ledger are read too.
    pub(crate) ledger: bool,
}

impl Stores {
    /// Adds what the status of `stage` reads beside its stores when it is an `enrich` stage of
    /// the Pipeline at `pipeline`: the installation's token limit and its ledger, as the
    /// environment of the server names them, else the `settings.yaml` of the Pipeline.
    pub(crate) fn add_ledger(&mut self, server: &Server, pipeline: &Path, stage: Option<&str>) {
        self.ledger = stage.is_some_and(|stage| {
            clyote_core::read_document_value(pipeline, "pipeline").is_ok_and(|document| {
                stages(&document, Tool::Enrich)
                    .iter()
                    .any(|entry| entry.id == stage)
            })
        });
        if !self.ledger {
            return;
        }
        let given = |wanted: &str| {
            server
                .environment
                .iter()
                .find(|(name, _)| name == wanted)
                .map(|(_, value)| value.to_string_lossy().into_owned())
        };
        // A variable that is set wins over the file, whatever it holds. A file that cannot be
        // used gives nothing: the command says what is wrong with it.
        let ledger = given(TOKEN_LEDGER).or_else(|| {
            clyote_core::settings::of_pipeline(pipeline)
                .ok()
                .flatten()?
                .token_variable(TOKEN_LEDGER)
        });
        self.google |= ledger.is_some_and(|address| address.trim().starts_with("gs://"));
        if let Some(reference) = given(TOKEN_LEDGER_SECRET) {
            self.take(&reference);
        }
    }

    /// Whether a secret reference is read to open the stores.
    pub(crate) fn hands_a_secret(&self) -> bool {
        !self.env_names.is_empty() || !self.references.is_empty()
    }

    fn take(&mut self, reference: &str) {
        if let Some(name) = named_variable(reference) {
            self.env_names.insert(name.to_owned());
        } else if names_a_store(reference) {
            self.google |= reference.starts_with("projects/");
            self.aws |= reference.starts_with("awssm:");
            self.references.insert(reference.to_owned());
        }
    }

    fn kind(&mut self, kind: &str) {
        match kind {
            "gcs" | "bigquery" => self.google = true,
            "s3" => self.aws = true,
            "azure_blob" => self.azure = true,
            _ => {}
        }
    }

    /// The references of secret stores that `--secret-ref` lets the call read. Without the flag
    /// the server holds no list, and each one the stores name may be read. The answer is the
    /// whole list of the command, so none of them means no store secret at all.
    pub(crate) fn allowed_references(&self, server: &Server) -> Vec<String> {
        let listed: Option<Vec<String>> = server
            .environment
            .iter()
            .find(|(name, _)| name == SECRET_REFS)
            .map(|(_, value)| value.to_string_lossy().lines().map(str::to_owned).collect());
        // Which references are versions of a listed one is the store's rule.
        register_secret_syntaxes();
        self.references
            .iter()
            .filter(|reference| {
                listed
                    .as_ref()
                    .is_none_or(|listed| reference_listed(listed, reference))
            })
            .cloned()
            .collect()
    }
}

/// The names the operator gave with `--secret-env`.
pub(crate) fn secret_env(server: &Server) -> BTreeSet<String> {
    server
        .environment
        .iter()
        .find(|(name, _)| name == DOTENV_NAMES)
        .map(|(_, value)| value.to_string_lossy().into_owned())
        .unwrap_or_default()
        .split(',')
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Each string of `value` that is the reference of a secret, as the settings of a secret hold
/// them, under `block`'s `config`, `secrets` and `control`.
fn secret_settings<'a>(value: &'a Value, found: &mut Vec<&'a str>) {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let name = key.rsplit('.').next().unwrap_or(key);
                match child.as_str() {
                    Some(text) if SECRET_SETTINGS.contains(&name) => found.push(text),
                    _ => secret_settings(child, found),
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                secret_settings(item, found);
            }
        }
        _ => {}
    }
}

/// What two references share when they name one secret, whatever the version.
fn secret_of(reference: &str) -> &str {
    if named_variable(reference).is_some() {
        reference.strip_suffix("@1").unwrap_or(reference)
    } else if reference.starts_with("awssm:") {
        reference.split('#').next().unwrap_or(reference)
    } else if reference.starts_with("projects/") {
        reference.split("/versions/").next().unwrap_or(reference)
    } else {
        reference
    }
}

/// Every reference of a secret that the source of `document` names.
fn source_references(document: &Value) -> BTreeSet<&str> {
    fn walk<'a>(value: &'a Value, found: &mut BTreeSet<&'a str>) {
        match value {
            Value::String(text) if text.starts_with("env:") || names_a_store(text) => {
                found.insert(secret_of(text));
            }
            Value::Object(map) => map.values().for_each(|child| walk(child, found)),
            Value::Array(items) => items.iter().for_each(|child| walk(child, found)),
            _ => {}
        }
    }
    let mut found = BTreeSet::new();
    for part in ["source", "secrets"] {
        if let Some(value) = document.get(part) {
            walk(value, &mut found);
        }
    }
    found
}

/// Whether the destination block reaches `s3` or `azure_blob` at an address of its own, for its
/// data or its control records.
fn own_endpoint(block: &Value, kind: &str) -> bool {
    let fields = block.get("config").unwrap_or(block);
    let from_secret = |setting: &str| {
        block
            .get("secrets")
            .is_some_and(|secrets| secrets.get(setting).is_some())
    };
    let store = |kind: &str| matches!(kind, "s3" | "azure_blob");
    let control = fields.get("control");
    (store(kind) && (fields.get("endpoint").is_some() || from_secret("endpoint")))
        || (control
            .and_then(|control| control.get("type"))
            .and_then(Value::as_str)
            .is_some_and(store)
            && control.is_some_and(|control| control.get("endpoint").is_some()))
        || from_secret("control.endpoint")
}

/// Which destinations of a Pipeline a call opens.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Opens<'a> {
    /// The Pipeline's and that of every stage.
    All,
    /// The Pipeline's alone: a run record and the committed state are kept there.
    Pipeline,
    /// The tables of a stage, where the stage writes: the Pipeline's only when the stage names no
    /// destination of its own.
    Table(&'a str),
    /// The Pipeline's and that of a stage, for its status.
    Status(&'a str),
    /// What a stage reads, for its sample, which writes to no destination.
    Sample(&'a str),
}

impl<'a> Opens<'a> {
    /// What the tool `name` opens, with the stage its call names.
    pub(crate) fn of(name: &str, stage: Option<&'a str>) -> Self {
        match (name, stage) {
            ("show_run" | "show_state", _) => Self::Pipeline,
            ("status", Some(stage)) => Self::Status(stage),
            ("sample", Some(stage)) => Self::Sample(stage),
            (_, Some(stage)) => Self::Table(stage),
            (_, None) => Self::All,
        }
    }
}

/// The destination blocks of `document`: that of the Pipeline and that of each stage. `true` for
/// the blocks a call that `opens` them reads. `source_as_it_is` says that the stages of this
/// Pipeline read its source and not rows it committed.
fn blocks<'a>(
    document: &'a Value,
    opens: Opens<'_>,
    source_as_it_is: bool,
) -> Vec<(&'a Value, bool)> {
    let staged: Vec<(&str, &Value)> = Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(document, tool))
        .filter_map(|entry| Some((entry.id, entry.value.get("destination")?)))
        .collect();
    let has_own = |stage: &str| staged.iter().any(|(id, _)| *id == stage);
    let origin = match opens {
        Opens::Sample(stage) => origin_stage(document, stage),
        _ => None,
    };
    let own = document
        .get("destination")
        .filter(|block| block.is_object())
        .map(|block| {
            let read = match opens {
                Opens::All | Opens::Pipeline | Opens::Status(_) => true,
                Opens::Table(stage) => !has_own(stage),
                // The sample of a stage that reads the source as it is opens no destination.
                Opens::Sample(stage) => {
                    origin.is_none() && (!source_as_it_is || reads_a_stage(document, stage))
                }
            };
            (block, read)
        });
    let staged = staged.iter().map(|&(id, block)| {
        let read = match opens {
            Opens::All => true,
            Opens::Pipeline => false,
            Opens::Table(stage) | Opens::Status(stage) => id == stage,
            Opens::Sample(_) => origin == Some(id),
        };
        (block, read)
    });
    own.into_iter().chain(staged).collect()
}

/// The manifest of the source of the Pipeline at `path`.
fn source_manifest(path: &Path, document: &Value) -> Option<Value> {
    clyote_core::resolve_pipeline_blocks(path, document)
        .and_then(|blocks| blocks.source_manifest_path)
        .and_then(|manifest| clyote_core::read_document_value(&manifest, "manifest").ok())
}

/// Whether the stages of the Pipeline read its source as it is: a `files` or `view` source holds
/// data at rest, which no run of the Pipeline commits first.
fn source_read_as_it_is(path: &Path, document: &Value) -> bool {
    source_manifest(path, document).is_some_and(|manifest| {
        matches!(
            manifest["kind"].as_str(),
            Some("files" | "view" | clyote_core::product::document::VIEW_KIND)
        )
    })
}

/// Whether the source of the Pipeline at `path` reads in Cloud Storage: a file or folder at a
/// `gs://` address, or a view over a bucket.
fn source_in_cloud_storage(path: &Path, document: &Value) -> bool {
    fn names_it(value: &Value) -> bool {
        match value {
            Value::String(text) => text.starts_with("gs://"),
            Value::Object(map) => map.values().any(names_it),
            Value::Array(items) => items.iter().any(names_it),
            _ => false,
        }
    }
    document.get("source").is_some_and(names_it)
        || source_manifest(path, document).is_some_and(|manifest| {
            names_it(&manifest) || manifest.pointer("/origin/bucket").is_some()
        })
}

/// The `control` and `control_secret` of the `view` source of the Pipeline at `path`: where its
/// origin keeps its records, and what signs in there. `None` for another source, and for an origin
/// without a `control` block.
fn view_control(path: &Path, document: &Value) -> Option<Value> {
    let manifest = source_manifest(path, document).filter(|manifest| {
        manifest.get("kind").and_then(Value::as_str)
            == Some(clyote_core::product::document::VIEW_KIND)
    })?;
    let origin = manifest.get("origin")?;
    let block: serde_json::Map<_, _> = ["control", "control_secret"]
        .into_iter()
        .filter_map(|name| Some((name.to_owned(), origin.get(name)?.clone())))
        .collect();
    block
        .contains_key("control")
        .then_some(Value::Object(block))
}

/// [`view_control`] when the list is asked about it: always on a server with a list, as for the
/// `control` of a destination, and without one when a secret signs in there, which a call sends
/// only to a place the operator named.
pub(crate) fn view_records(server: &Server, path: &Path, document: &Value) -> Option<Value> {
    view_control(path, document).filter(|block| {
        !server.policy.locations.is_empty() || block.get("control_secret").is_some()
    })
}

/// The refusal of a call whose stores the list of `--allow-destination-location` does not name:
/// it says the entries to add.
fn unlisted(argument: &str, secret: bool, entries: Option<BTreeSet<String>>) -> Refusal {
    let why = if secret {
        "This call reads the destination with a secret, or at an address of its own, so it runs only when --allow-destination-location names the place."
    } else {
        "The destination of this Pipeline is not on a list this server was started with."
    };
    let add = match entries.filter(|entries| !entries.is_empty()) {
        Some(entries) => format!(
            " An operator can start the server with {}.",
            entries
                .iter()
                .map(|entry| format!("--allow-destination-location {entry}"))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        None => " Its place cannot be told from the document, so no entry names it.".to_owned(),
    };
    Refusal::new(NOT_ALLOWED, argument, format!("{why}{add}"))
}

/// What the call reads of the Pipeline at `path`, or why it may not read it. A document that
/// cannot be read gives nothing: the command says what is wrong with it.
pub(crate) fn admit(
    server: &Server,
    path: &Path,
    opens: Opens<'_>,
    argument: &str,
) -> Result<Stores, Refusal> {
    let policy = &server.policy;
    let Ok(document) = clyote_core::read_document_value(path, "pipeline") else {
        return Ok(Stores::default());
    };
    // With the `control` that `settings.yaml` gives it, which the command reads.
    let document =
        clyote_core::settings::control_written_beside(path, document.clone()).unwrap_or(document);
    // The place of a `control` block is read with its secret reference, which only a registered
    // syntax accepts.
    register_secret_syntaxes();
    let workdir: &Workdir = &server.workdir;
    let directory = path.parent().unwrap_or(workdir.root());
    let source = source_references(&document);
    let mut stores = Stores::default();
    let mut endpoint = false;
    // The kind of each block, which the list is asked about whether this call reads it or not.
    let mut written: BTreeMap<String, (&Value, String)> = BTreeMap::new();
    let as_it_is = matches!(opens, Opens::Sample(_)) && source_read_as_it_is(path, &document);
    for (block, read) in blocks(&document, opens, as_it_is) {
        let kind = destination_kind(path, &json!({ "destination": block }));
        written.insert(block.to_string(), (block, kind.clone()));
        if !read {
            continue;
        }
        stores.kind(&kind);
        let fields = block.get("config").unwrap_or(block);
        match fields.pointer("/control/type").and_then(Value::as_str) {
            Some(control) => stores.kind(control),
            // With no `control` block these records are in the bucket of `CLYOTE_CONTROL_BUCKET`.
            None => stores.google |= kind == "databricks",
        }
        endpoint |= own_endpoint(block, &kind);
        let mut references = Vec::new();
        secret_settings(block, &mut references);
        for reference in references {
            if source.contains(secret_of(reference)) {
                return Err(Refusal::new(
                    NOT_ALLOWED,
                    argument,
                    format!(
                        "The destination names {reference}, which the source of this Pipeline also uses, so a call that reads is not given it. Give the destination a secret of its own."
                    ),
                ));
            }
            stores.take(reference);
        }
    }
    // The sample of a stage of a `files` or `view` source reads that source, as the stage does.
    let mut records = None;
    if matches!(opens, Opens::Sample(_)) {
        stores.google |= source_in_cloud_storage(path, &document);
        records = view_records(server, path, &document);
        // The records of a view are opened with the sign-in of their store. An address of the
        // document's own gets that sign-in only with a secret, whose place the list judges.
        if let Some(block) = view_control(path, &document)
            && (block.get("control_secret").is_some()
                || block.pointer("/control/endpoint").is_none())
            && let Some(kind) = block.pointer("/control/type").and_then(Value::as_str)
        {
            stores.kind(kind);
        }
    }
    let secret = stores.hands_a_secret() || endpoint;
    if secret || !policy.locations.is_empty() {
        let refused: Vec<&(&Value, String)> = written
            .values()
            .filter(|(block, kind)| {
                !read_allowed(workdir, &policy.locations, directory, kind, block)
            })
            .collect();
        if !refused.is_empty() {
            let entries = refused
                .iter()
                .map(|(block, kind)| {
                    entries_for(workdir, &policy.locations, directory, kind, block)
                })
                .collect::<Option<Vec<_>>>()
                .map(|entries| entries.into_iter().flatten().collect());
            return Err(unlisted(argument, secret, entries));
        }
    }
    if let Some(records) = &records {
        if !records_allowed(workdir, &policy.locations, directory, records) {
            let entries = records_entry(workdir, directory, records);
            return Err(unlisted_records(argument, records, entries));
        }
        let mut references = Vec::new();
        secret_settings(records, &mut references);
        for reference in references {
            stores.take(reference);
        }
    }
    let given = secret_env(server);
    let missing: Vec<&str> = stores
        .env_names
        .iter()
        .filter(|name| !given.contains(*name))
        .map(String::as_str)
        .collect();
    if let Some(name) = missing.first() {
        return Err(Refusal::new(
            NOT_ALLOWED,
            argument,
            format!(
                "The destination reads the variable {name}, which this server was not given. An operator can start it with --secret-env {}; a line of the project's .env is then read too.",
                missing.join(" --secret-env ")
            ),
        ));
    }
    Ok(stores)
}

#[cfg(test)]
#[path = "../tests/unit/stores.rs"]
mod tests;

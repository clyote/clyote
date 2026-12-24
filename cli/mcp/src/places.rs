//! Where a destination is, as `--allow-destination-location` names places, and whether the list
//! allows it.
use std::path::Path;

use clyote_core::destinations::ControlLocation;
use serde_json::Value;

use crate::confine::{Refusal, Workdir};
use crate::guard::NOT_ALLOWED;

/// The settings by which a destination sends to an address of its own, in place of its provider's.
const ADDRESS_SETTINGS: [&str; 6] = [
    "endpoint",
    "api_root",
    "url",
    "control.endpoint",
    "iceberg.catalog.uri",
    "iceberg.catalog.auth.token_uri",
];

/// The BigLake catalog is its provider's own, and validation lets such a catalog name no other.
const BIGLAKE: (&str, &str) = ("iceberg.catalog.uri", "https://biglake.googleapis.com");

/// `scheme://host[:port]` of an http or https address, as the client that sends to it reads it.
fn origin(address: &str) -> Option<String> {
    let url = url::Url::parse(address).ok()?;
    matches!(url.scheme(), "http" | "https").then(|| url.origin().ascii_serialization())
}

/// A list entry that is an address, its origin written as [`origin`] writes one.
fn address_entry(entry: &str) -> Option<String> {
    let url = url::Url::parse(entry).ok()?;
    let path = url.path().trim_end_matches('/');
    Some(format!("{}{path}", origin(entry)?))
}

/// The first address setting of a destination block whose origin no entry names. A setting filled
/// from `secrets` cannot be compared, so no entry names it.
fn unlisted_address(entries: &[String], block: &Value) -> Option<&'static str> {
    let fields = block.get("config").unwrap_or(block);
    let value_of = |holder: &Value, setting: &str| {
        setting
            .split('.')
            .try_fold(holder, |node, part| node.get(part))
            .cloned()
    };
    ADDRESS_SETTINGS.into_iter().find(|setting| {
        if block
            .get("secrets")
            .is_some_and(|secrets| secrets.get(setting).is_some())
        {
            return true;
        }
        let Some(value) = value_of(fields, setting) else {
            return false;
        };
        let Some(origin) = value.as_str().and_then(origin) else {
            return true;
        };
        (*setting, origin.as_str()) != BIGLAKE
            && !entries
                .iter()
                .filter_map(|entry| address_entry(entry))
                .any(|entry| within(&entry, &origin))
    })
}

/// Whether the list `entries` allow the destination block `block`, of the type `kind`. The refusal
/// names the address setting that no entry names, when that is why.
pub(crate) fn destination_allowed(
    workdir: &Workdir,
    entries: &[String],
    directory: &Path,
    kind: &str,
    block: &Value,
) -> Result<(), Option<&'static str>> {
    if let Some(setting) = unlisted_address(entries, block) {
        return Err(Some(setting));
    }
    let fields = block.get("config").unwrap_or(block);
    location_values(workdir, directory, kind, fields)
        .filter(|places| locations_allowed(workdir, entries, places))
        .ok_or(None)?;
    if control_allowed(workdir, entries, directory, block) {
        Ok(())
    } else {
        Err(Some(CONTROL))
    }
}

/// The block that names another place for the commit pointer, the cursors and the run records.
const CONTROL: &str = "control";

/// The settings that name a store's namespace. The store opens the first one a `control` block
/// has, so a block with two is one whose place cannot be told by its type.
const NAMESPACES: [&str; 4] = ["bucket", "container", "path", "database"];

/// Whether the list allows the place the `control` block of a destination names, where a run of
/// this Pipeline writes. A destination without the block keeps its records with its data. A block
/// taken from a secret, of a type this program does not know, or that names two namespaces cannot
/// be compared, so it is refused. Its own endpoint is held to the list as an address setting.
fn control_allowed(workdir: &Workdir, entries: &[String], directory: &Path, block: &Value) -> bool {
    let from_secret = block
        .get("secrets")
        .and_then(Value::as_object)
        .is_some_and(|secrets| {
            secrets
                .keys()
                .any(|key| key == CONTROL || key.starts_with("control."))
        });
    if from_secret {
        return false;
    }
    let fields = block.get("config").unwrap_or(block);
    let Some(control) = fields.get(CONTROL) else {
        return true;
    };
    let Some(kind) = control.get("type").and_then(Value::as_str) else {
        return false;
    };
    let (namespace, settings): (&str, &[&str]) = match kind {
        "gcs" | "s3" => ("bucket", &["bucket", "endpoint"]),
        "azure_blob" => ("container", &["account", "container", "endpoint"]),
        "postgres" => ("database", &[]),
        "local" => ("path", &["path"]),
        _ => return false,
    };
    let other = NAMESPACES
        .iter()
        .any(|name| *name != namespace && control.get(name).is_some());
    if other || control.get(namespace).is_none() {
        return false;
    }
    if kind == "postgres" {
        return database_places(fields)
            .is_some_and(|places| locations_allowed(workdir, entries, &places));
    }
    let mut place = serde_json::Map::new();
    for name in settings {
        if let Some(value) = control.get(*name) {
            place.insert((*name).to_owned(), value.clone());
        }
    }
    // The prefix inside a bucket or a container is what a destination calls `path`.
    if matches!(kind, "gcs" | "s3" | "azure_blob")
        && let Some(prefix) = control.get("prefix")
    {
        place.insert("path".to_owned(), prefix.clone());
    }
    location_values(workdir, directory, kind, &Value::Object(place))
        .is_some_and(|places| locations_allowed(workdir, entries, &places))
}

/// The places of a `control` block in PostgreSQL: `host/database/schema` and, with a port,
/// `host:port/database/schema`. So the entry `host/database` allows every schema of that database
/// and no other database. `fields` is the destination block that holds `control`.
fn database_places(fields: &Value) -> Option<Vec<String>> {
    let location = ControlLocation::parse(fields).ok()??;
    let control = fields.get(CONTROL)?;
    let part = |value: &str| (!value.is_empty() && !value.contains('/')).then(|| value.to_owned());
    let text = |name: &str| control.get(name).and_then(Value::as_str).and_then(part);
    let (host, database) = (text("host")?, text("database")?);
    let schema = part(location.database_schema())?;
    let mut places = vec![format!("{host}/{database}/{schema}")];
    if let Some(port) = control.get("port").and_then(Value::as_u64) {
        places.push(format!("{host}:{port}/{database}/{schema}"));
    }
    Some(places)
}

/// The places a Destination document names: a bucket, a directory, a database host and schema, a
/// BigQuery dataset or an Azure Blob Storage container.
/// A list entry allows a place when it equals one of these, or names a directory above it. A
/// bucket behind an endpoint of its own is a place of that origin only, not of its provider.
fn location_values(
    workdir: &Workdir,
    directory: &Path,
    kind: &str,
    fields: &Value,
) -> Option<Vec<String>> {
    let text = |name: &str| fields.get(name).and_then(Value::as_str);
    // BigQuery and Azure Blob Storage name their place by two fields of their own. The scheme
    // keeps such an entry apart from a bucket or a directory of the same name.
    let part = |name: &str| text(name).filter(|value| !value.is_empty() && !value.contains('/'));
    match kind {
        "bigquery" => {
            let (project, dataset) = (part("project_id")?, part("dataset_id")?);
            return Some(vec![format!("bigquery://{project}/{dataset}")]);
        }
        "azure_blob" => {
            let place = format!("{}/{}", part("account")?, part("container")?);
            let place = match fields.get("endpoint") {
                Some(endpoint) => format!("{}/{place}", origin(endpoint.as_str()?)?),
                None => format!("azure://{place}"),
            };
            // `path` is a prefix in the container, not a directory of this machine.
            let prefix = text("path")
                .map(|path| path.trim_matches('/'))
                .filter(|prefix| !prefix.is_empty())
                .map(|prefix| format!("{place}/{prefix}"));
            return Some(prefix.into_iter().chain([place]).collect());
        }
        _ => {}
    }
    let mut places = Vec::new();
    // A local destination without a `path` writes in the root of its project.
    if kind == "local" && fields.get("path").is_none() {
        let root = workdir.derived_root(directory, "").ok()?;
        return Some(vec![root.display().to_string()]);
    }
    if let Some(bucket) = text("bucket") {
        let bucket = match fields.get("endpoint") {
            Some(endpoint) => format!("{}/{bucket}", origin(endpoint.as_str()?)?),
            None => {
                match kind {
                    "gcs" => places.push(format!("gs://{bucket}")),
                    "s3" => places.push(format!("s3://{bucket}")),
                    _ => {}
                }
                bucket.to_owned()
            }
        };
        if let Some(prefix) = text("path") {
            places.push(format!("{bucket}/{}", prefix.trim_matches('/')));
        }
        places.push(bucket);
    } else if let Some(path) = text("path") {
        let from_document = workdir.inside(directory, path, "").ok()?;
        let from_root = workdir.inside(workdir.root(), path, "").ok()?;
        // A relative path may be consumed from either directory. The caller must allow both.
        places.push(from_document.display().to_string());
        if from_root != from_document {
            places.push(from_root.display().to_string());
        }
        return Some(places);
    }
    if let Some(host) = text("host") {
        let schema = text("target_schema").or_else(|| text("database"))?;
        places.push(format!("{host}/{schema}"));
        if let Some(port) = fields.get("port").and_then(Value::as_u64) {
            places.push(format!("{host}:{port}/{schema}"));
        }
    }
    (!places.is_empty()).then_some(places)
}

/// The type of the destination of `holder`, a document with a `destination` block.
pub(crate) fn destination_kind(pipeline: &Path, holder: &Value) -> String {
    clyote_core::resolve_pipeline_blocks(pipeline, holder)
        .and_then(|blocks| blocks.destination_type)
        .unwrap_or_default()
}

/// The refusal of a destination that the list does not allow.
pub(crate) fn unlisted_destination(argument: &str, setting: Option<&str>, what: &str) -> Refusal {
    let message = match setting {
        Some(CONTROL) => "The `control` block of the destination, or that of the settings.yaml beside the Pipeline, names a place for the control records that no --allow-destination-location entry names, or takes it from a secret, which cannot be compared. An operator can add it as gs://bucket, s3://bucket, azure://account/container or host/database.".to_owned(),
        Some(setting) => format!(
            "The destination sets `{setting}`, an address that no --allow-destination-location entry names. An operator can add one as https://host[:port], with /bucket after it for a bucket behind its own endpoint."
        ),
        None => what.to_owned(),
    };
    Refusal::new(NOT_ALLOWED, argument, message)
}

pub(crate) fn within(place: &str, entry: &str) -> bool {
    let entry = entry.trim_end_matches('/');
    place == entry
        || place
            .strip_prefix(entry)
            .is_some_and(|rest| rest.starts_with('/'))
}

pub(crate) fn locations_allowed(workdir: &Workdir, entries: &[String], places: &[String]) -> bool {
    let allows = |place: &str| {
        entries.iter().any(|entry| {
            if Path::new(place).is_absolute() {
                workdir
                    .inside(workdir.root(), entry, "")
                    .is_ok_and(|normalized| within(place, normalized.to_str().unwrap_or_default()))
            } else {
                within(place, entry)
                    || address_entry(entry).is_some_and(|entry| within(place, &entry))
            }
        })
    };
    if places.iter().all(|place| Path::new(place).is_absolute()) {
        places.iter().all(|place| allows(place))
    } else {
        places.iter().any(|place| allows(place))
    }
}

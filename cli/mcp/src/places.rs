//! Where a destination is, as `--allow-destination-location` names places, and whether the list
//! allows it.
use std::path::Path;

use clyote_core::destinations::ControlLocation;
use serde_json::Value;

use crate::confine::{Refusal, Workdir};
use crate::guard::NOT_ALLOWED;

/// The settings by which a destination sends to an address of its own, in place of its provider's.
const ADDRESS_SETTINGS: [&str; 5] = [
    "endpoint",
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

/// Each address setting of a destination block whose origin no entry names, with that origin.
/// `None` for a setting that cannot be compared, such as one filled from `secrets`, which no
/// entry names.
fn unlisted_addresses<'a>(
    entries: &'a [String],
    block: &'a Value,
) -> impl Iterator<Item = (&'static str, Option<String>)> + 'a {
    let fields = block.get("config").unwrap_or(block);
    let value_of = move |setting: &str| {
        setting
            .split('.')
            .try_fold(fields, |node, part| node.get(part))
    };
    ADDRESS_SETTINGS.into_iter().filter_map(move |setting| {
        if block
            .get("secrets")
            .is_some_and(|secrets| secrets.get(setting).is_some())
        {
            return Some((setting, None));
        }
        let Some(origin) = value_of(setting)?.as_str().and_then(origin) else {
            return Some((setting, None));
        };
        let listed = (setting, origin.as_str()) == BIGLAKE
            || entries
                .iter()
                .filter_map(|entry| address_entry(entry))
                .any(|entry| within(&entry, &origin));
        (!listed).then_some((setting, Some(origin)))
    })
}

/// The first of [`unlisted_addresses`].
fn unlisted_address(entries: &[String], block: &Value) -> Option<&'static str> {
    unlisted_addresses(entries, block)
        .next()
        .map(|(setting, _)| setting)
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
    if !(kind == "postgres" && named_whole(entries, fields)) {
        location_values(workdir, directory, kind, fields)
            .filter(|places| locations_allowed(workdir, entries, places))
            .ok_or(None)?;
    }
    if control_allowed(workdir, entries, directory, block) {
        Ok(())
    } else {
        Err(Some(CONTROL))
    }
}

/// The port a database of the type `kind` is reached on when its block names none, and the one
/// that an entry without a port names. `None` for a type whose block has no `port`.
fn default_port(kind: &str) -> Option<u64> {
    match kind {
        "postgres" => Some(5432),
        "mysql" => Some(3306),
        "mssql" => Some(1433),
        _ => None,
    }
}

/// How an entry writes `host`: an IPv6 address in brackets, so that its last group is never read
/// as a port.
fn host_entry(host: &str) -> String {
    if host.parse::<std::net::Ipv6Addr>().is_ok() {
        format!("[{host}]")
    } else {
        host.to_owned()
    }
}

/// How an entry writes the server a database block of the type `kind` names: `host:port`, and
/// `host` alone for the [`default_port`] of the type only. The last one is written as the block
/// is, with its port when it names one. `None` for a port that is not a number.
fn server_hosts(kind: &str, host: &str, port: Option<&Value>) -> Option<Vec<String>> {
    let alone = host_entry(host);
    let with = |port: u64| format!("{}:{port}", host_entry(host));
    let default = default_port(kind);
    Some(match port {
        None => default.map(with).into_iter().chain([alone]).collect(),
        Some(port) => {
            let port = port.as_u64()?;
            let alone = (default == Some(port)).then_some(alone);
            alone.into_iter().chain([with(port)]).collect()
        }
    })
}

/// The whole places of a PostgreSQL destination: `host:port/database/schema` and, on its default
/// port, `host/database/schema`.
fn whole_places(fields: &Value) -> Option<Vec<String>> {
    let part = |value: &str| (!value.is_empty() && !value.contains('/')).then(|| value.to_owned());
    let text = |name: &str| fields.get(name).and_then(Value::as_str).and_then(part);
    let (host, database) = (text("host")?, text("database")?);
    let schema = match fields.get("target_schema") {
        None => "public".to_owned(),
        Some(schema) => part(schema.as_str()?)?,
    };
    let hosts = server_hosts("postgres", &host, fields.get("port"))?;
    Some(
        hosts
            .into_iter()
            .map(|host| format!("{host}/{database}/{schema}"))
            .collect(),
    )
}

/// Whether an entry is the whole place of the PostgreSQL destination. It is compared whole: an
/// entry `host/name` names a schema, and never starts to allow the database `name`.
fn named_whole(entries: &[String], fields: &Value) -> bool {
    whole_places(fields).is_some_and(|places| {
        places.iter().any(|place| {
            entries
                .iter()
                .any(|entry| entry.trim_end_matches('/') == place)
        })
    })
}

/// Whether the list `entries` let a call that reads rows use the destination block `block`: as
/// [`destination_allowed`], except that a PostgreSQL destination takes only the entry that is its
/// whole place.
pub(crate) fn read_allowed(
    workdir: &Workdir,
    entries: &[String],
    directory: &Path,
    kind: &str,
    block: &Value,
) -> bool {
    if kind != "postgres" {
        return destination_allowed(workdir, entries, directory, kind, block).is_ok();
    }
    unlisted_address(entries, block).is_none()
        && named_whole(entries, block.get("config").unwrap_or(block))
        && control_allowed(workdir, entries, directory, block)
}

/// Of the places of one thing, the entries that name it: each directory of this machine, else
/// the one that holds the whole of it.
fn entry_of(places: Vec<String>, narrowest_last: bool) -> Vec<String> {
    if places.iter().all(|place| Path::new(place).is_absolute()) {
        return places;
    }
    let chosen = if narrowest_last {
        places.last()
    } else {
        places.first()
    };
    chosen.cloned().into_iter().collect()
}

/// The entries to add so that [`read_allowed`] holds for `block`. `None` when a place cannot be
/// told, so that no entry names it.
pub(crate) fn entries_for(
    workdir: &Workdir,
    entries: &[String],
    directory: &Path,
    kind: &str,
    block: &Value,
) -> Option<Vec<String>> {
    let mut bare = block.clone();
    let holder = if bare.get("config").is_some() {
        bare.get_mut("config")
    } else {
        Some(&mut bare)
    };
    if let Some(fields) = holder.and_then(Value::as_object_mut) {
        fields.remove(CONTROL);
    }
    let mut add = Vec::new();
    if !read_allowed(workdir, entries, directory, kind, &bare) {
        let fields = bare.get("config").unwrap_or(&bare);
        let place_listed = if kind == "postgres" {
            named_whole(entries, fields)
        } else {
            location_values(workdir, directory, kind, fields)
                .is_some_and(|places| locations_allowed(workdir, entries, &places))
        };
        if !place_listed {
            add.extend(if kind == "postgres" {
                whole_places(fields)?.pop().into_iter().collect()
            } else {
                // An address of its own, and a container, come with their prefix first. The place
                // of a database that is written as its block is comes last.
                let narrowest_last = kind == "azure_blob"
                    || default_port(kind).is_some()
                    || fields.get("endpoint").is_some();
                entry_of(
                    location_values(workdir, directory, kind, fields)?,
                    narrowest_last,
                )
            });
        }
        // An address of its own that neither the list nor the entry of the place names.
        let named = [entries, add.as_slice()].concat();
        for (_, origin) in unlisted_addresses(&named, &bare) {
            add.push(origin?);
        }
    }
    if !control_allowed(workdir, entries, directory, block) {
        add.extend(records_entry(workdir, directory, block)?);
    }
    Some(add)
}

/// Whether the list lets a call open `records`, the `control` and `control_secret` of a view: the
/// place of its records is judged, and an address of its own. The rows of the view are not: they
/// are a source, in Cloud Storage or in the working directory, as those of a `files` source are.
pub(crate) fn records_allowed(
    workdir: &Workdir,
    entries: &[String],
    directory: &Path,
    records: &Value,
) -> bool {
    unlisted_address(entries, records).is_none()
        && control_allowed(workdir, entries, directory, records)
}

/// The entry that names the place of the `control` block of `block`. `None` when it cannot be
/// told.
pub(crate) fn records_entry(
    workdir: &Workdir,
    directory: &Path,
    block: &Value,
) -> Option<Vec<String>> {
    let fields = block.get("config").unwrap_or(block);
    let control = fields.get(CONTROL)?;
    let kind = control.get("type").and_then(Value::as_str)?;
    let narrowest_last =
        matches!(kind, "azure_blob" | "postgres") || control.get("endpoint").is_some();
    Some(entry_of(
        control_places(workdir, directory, block)??,
        narrowest_last,
    ))
}

/// The refusal of a call that would open the `records` of a view at a place the list does not
/// name.
pub(crate) fn unlisted_records(
    argument: &str,
    records: &Value,
    entries: Option<Vec<String>>,
) -> Refusal {
    let why = if records.get("control_secret").is_some() {
        "The view this Pipeline reads signs in with a secret to where it keeps its control records, and no --allow-destination-location entry names that place."
    } else {
        "The `control` block of the view this Pipeline reads names a place for its control records that no --allow-destination-location entry names."
    };
    let add = match entries.filter(|entries| !entries.is_empty()) {
        Some(entries) => format!(
            " An operator can start the server with --allow-destination-location {}.",
            entries.join(" --allow-destination-location ")
        ),
        None => " Its place cannot be told from the document, so no entry names it.".to_owned(),
    };
    Refusal::new(NOT_ALLOWED, argument, format!("{why}{add}"))
}

/// The block that names another place for the commit pointer, the cursors and the run records.
const CONTROL: &str = "control";

/// The settings that name a store's namespace. The store opens the first one a `control` block
/// has, so a block with two is one whose place cannot be told by its type.
const NAMESPACES: [&str; 4] = ["bucket", "container", "path", "database"];

/// Whether the list allows the place the `control` block of a destination names, where a run of
/// this Pipeline writes. A destination without the block keeps its records with its data.
fn control_allowed(workdir: &Workdir, entries: &[String], directory: &Path, block: &Value) -> bool {
    match control_places(workdir, directory, block) {
        Some(None) => true,
        Some(Some(places)) => locations_allowed(workdir, entries, &places),
        None => false,
    }
}

/// The places of the `control` block of a destination; `Some(None)` without the block. A block
/// taken from a secret, of a type this program does not know, or that names two namespaces cannot
/// be compared, and gives `None`. Its own endpoint is held to the list as an address setting.
fn control_places(
    workdir: &Workdir,
    directory: &Path,
    block: &Value,
) -> Option<Option<Vec<String>>> {
    let from_secret = block
        .get("secrets")
        .and_then(Value::as_object)
        .is_some_and(|secrets| {
            secrets
                .keys()
                .any(|key| key == CONTROL || key.starts_with("control."))
        });
    if from_secret {
        return None;
    }
    let fields = block.get("config").unwrap_or(block);
    let Some(control) = fields.get(CONTROL) else {
        return Some(None);
    };
    let kind = control.get("type").and_then(Value::as_str)?;
    let (namespace, settings): (&str, &[&str]) = match kind {
        "gcs" | "s3" => ("bucket", &["bucket", "endpoint"]),
        "azure_blob" => ("container", &["account", "container", "endpoint"]),
        "postgres" => ("database", &[]),
        "local" => ("path", &["path"]),
        _ => return None,
    };
    let other = NAMESPACES
        .iter()
        .any(|name| *name != namespace && control.get(name).is_some());
    if other || control.get(namespace).is_none() {
        return None;
    }
    if kind == "postgres" {
        return database_places(fields).map(Some);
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
    location_values(workdir, directory, kind, &Value::Object(place)).map(Some)
}

/// The places of a `control` block in PostgreSQL: `host:port/database/schema` and, on its default
/// port, `host/database/schema`. So the entry `host/database` allows every schema of that database
/// and no other database. `fields` is the destination block that holds `control`.
fn database_places(fields: &Value) -> Option<Vec<String>> {
    let location = ControlLocation::parse(fields).ok()??;
    let control = fields.get(CONTROL)?;
    let part = |value: &str| (!value.is_empty() && !value.contains('/')).then(|| value.to_owned());
    let text = |name: &str| control.get(name).and_then(Value::as_str).and_then(part);
    let (host, database) = (text("host")?, text("database")?);
    let schema = part(location.database_schema())?;
    let hosts = server_hosts("postgres", &host, control.get("port"))?;
    Some(
        hosts
            .into_iter()
            .map(|host| format!("{host}/{database}/{schema}"))
            .collect(),
    )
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
            let (project, dataset) = (part("project")?, part("dataset")?);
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
    // The same place with the scheme of its provider and its prefix.
    let mut prefixed = None;
    // A local destination without a `path` writes in the root of its project.
    if kind == "local" && fields.get("path").is_none() {
        let root = workdir.derived_root(directory, "").ok()?;
        return Some(vec![root.display().to_string()]);
    }
    if let Some(bucket) = text("bucket") {
        let bucket = match fields.get("endpoint") {
            Some(endpoint) => format!("{}/{bucket}", origin(endpoint.as_str()?)?),
            None => {
                let scheme = match kind {
                    "gcs" => Some("gs"),
                    "s3" => Some("s3"),
                    _ => None,
                };
                if let Some(scheme) = scheme {
                    places.push(format!("{scheme}://{bucket}"));
                    prefixed = text("path")
                        .map(|path| format!("{scheme}://{bucket}/{}", path.trim_matches('/')));
                }
                bucket.to_owned()
            }
        };
        if let Some(prefix) = text("path") {
            places.push(format!("{bucket}/{}", prefix.trim_matches('/')));
        }
        places.push(bucket);
        places.extend(prefixed);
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
        let hosts = server_hosts(kind, host, fields.get("port"))?;
        places.extend(hosts.into_iter().map(|host| format!("{host}/{schema}")));
    }
    (!places.is_empty()).then_some(places)
}

/// The type of the destination of `holder`, a document with a `destination` block.
pub(crate) fn destination_kind(pipeline: &Path, holder: &Value) -> String {
    clyote_core::resolve_pipeline_blocks(pipeline, holder)
        .and_then(|blocks| blocks.destination_type)
        .unwrap_or_default()
}

/// The entry that names the database server of the part of `block` that was refused for
/// `setting`, as [`destination_allowed`] gives it: the control records, else the destination.
/// `None` where that part reaches no server with a port, or its place cannot be told.
pub(crate) fn server_entry(
    workdir: &Workdir,
    directory: &Path,
    kind: &str,
    block: &Value,
    setting: Option<&str>,
) -> Option<String> {
    let fields = block.get("config").unwrap_or(block);
    match setting {
        Some(CONTROL) => {
            let control = fields.get(CONTROL)?.get("type")?.as_str()?;
            if control != "postgres" {
                return None;
            }
            control_places(workdir, directory, block)??.pop()
        }
        None if kind == "postgres" => whole_places(fields)?.pop(),
        None if default_port(kind).is_some() => {
            location_values(workdir, directory, kind, fields)?.pop()
        }
        _ => None,
    }
}

/// The refusal of a destination that the list does not allow, with the `entry` that would
/// allow it where one is known.
pub(crate) fn unlisted_destination(
    argument: &str,
    setting: Option<&str>,
    what: &str,
    entry: Option<String>,
) -> Refusal {
    let message = match setting {
        Some(CONTROL) => "The `control` block of the destination, or that of the settings.yaml beside the Pipeline, names a place for the control records that no --allow-destination-location entry names, or takes it from a secret, which cannot be compared. An operator can add it as gs://bucket, s3://bucket, azure://account/container or host/database.".to_owned(),
        Some(setting) => format!(
            "The destination sets `{setting}`, an address that no --allow-destination-location entry names. An operator can add one as https://host[:port], with /bucket after it for a bucket behind its own endpoint."
        ),
        None => what.to_owned(),
    };
    let message = match entry {
        Some(entry) => format!(
            "{message} An operator can start the server with --allow-destination-location {entry}."
        ),
        None => message,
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

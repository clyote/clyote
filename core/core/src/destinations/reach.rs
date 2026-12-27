//! Why a destination cannot be reached, said with the folder or the `host:port` and the reason of
//! the system. It is asked after a failure and by `check`, never on the way of a run. A message
//! holds only what the destination document names (a path, a host, a port, a user, a database and
//! the reference of a secret), never a secret value and never the text of a driver.
use crate::commit::hidden_area::HIDDEN_AREA;
use std::io::{self, ErrorKind};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

use serde_json::Value;

/// The longest one address is waited for.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The reason of the system behind `error`, in plain words.
#[must_use]
pub fn system_words(error: &io::Error) -> String {
    match error.kind() {
        ErrorKind::PermissionDenied => "no permission".to_owned(),
        ErrorKind::NotFound => "it does not exist".to_owned(),
        ErrorKind::ReadOnlyFilesystem => "the disk is read only".to_owned(),
        ErrorKind::StorageFull => "the disk is full".to_owned(),
        ErrorKind::ConnectionRefused => "the connection was refused".to_owned(),
        ErrorKind::TimedOut => "there was no answer in time".to_owned(),
        _ => error.to_string(),
    }
}

/// Why files cannot be written in `folder`, which need not exist yet: a part of the path is a
/// file, or the nearest folder that exists cannot be written. `None` when it can. A probe file is
/// made and removed at once.
#[must_use]
pub fn folder_reason(folder: &Path) -> Option<String> {
    let here = Path::new(".");
    let mut at = if folder.as_os_str().is_empty() {
        here
    } else {
        folder
    };
    loop {
        match std::fs::metadata(at) {
            Ok(found) if found.is_dir() => break,
            Ok(_) => {
                return Some(format!(
                    "{} is a file, not a folder, so {} cannot be made.",
                    at.display(),
                    folder.display()
                ));
            }
            Err(error)
                if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) =>
            {
                at = match at.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => parent,
                    _ if at != here => here,
                    _ => return Some(format!("The folder {} does not exist.", folder.display())),
                };
            }
            Err(error) => {
                return Some(format!(
                    "Cannot read {}: {}.",
                    at.display(),
                    system_words(&error)
                ));
            }
        }
    }
    let probe = at.join(format!(
        ".{}-probe-{}",
        crate::product::NAME,
        std::process::id()
    ));
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
    {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
            None
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => None,
        Err(error) => Some(format!(
            "Cannot write in the folder {}: {}.",
            at.display(),
            system_words(&error)
        )),
    }
}

/// Why nothing answers at `host:port`; `None` when something does.
#[must_use]
pub fn address_reason(host: &str, port: u16) -> Option<String> {
    let said = |why: String| {
        Some(format!(
            "Nothing answers at {host}:{port}: {why}. Check that the server runs and that the host and port are right."
        ))
    };
    let Ok(addresses) = (host, port).to_socket_addrs() else {
        return said("the host name was not found".to_owned());
    };
    let mut last = "the host name has no address".to_owned();
    for address in addresses {
        match TcpStream::connect_timeout(&address, CONNECT_TIMEOUT) {
            Ok(_) => return None,
            Err(error) => last = system_words(&error),
        }
    }
    said(last)
}

/// The server a destination of `destination_type` connects to: what to call it, its host and its
/// port. `None` for a type with no server of its own, and for one whose requests go through a
/// proxy of the environment, which a direct connection would say nothing about.
fn server_of(destination_type: &str, document: &Value) -> Option<(&'static str, String, u16)> {
    let text = |field: &str| document.get(field).and_then(Value::as_str);
    let port = |default: u16| {
        document
            .get("port")
            .and_then(Value::as_u64)
            .and_then(|port| u16::try_from(port).ok())
            .unwrap_or(default)
    };
    let proxied = ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
    Some(match destination_type {
        "postgres" => ("PostgreSQL", text("host")?.to_owned(), port(5432)),
        "mysql" => ("MySQL", text("host")?.to_owned(), port(3306)),
        "mssql" => ("SQL Server", text("host")?.to_owned(), port(1433)),
        "clickhouse" => {
            let url = url::Url::parse(text("url")?).ok()?;
            let host = url.host_str()?.trim_matches(['[', ']']).to_owned();
            ("ClickHouse", host, url.port_or_known_default()?)
        }
        "snowflake" if !proxied => (
            "Snowflake",
            format!("{}.snowflakecomputing.com", text("account")?),
            443,
        ),
        "databricks" if !proxied => {
            let host = text("host")?;
            let host = host.strip_prefix("https://").unwrap_or(host);
            ("Databricks", host.trim_end_matches('/').to_owned(), 443)
        }
        _ => return None,
    })
}

/// What a server that answers, and did not let the run in, is asked to be checked for.
fn refused_words(name: &str, host: &str, port: u16, document: &Value) -> String {
    let text = |field: &str| document.get(field).and_then(Value::as_str);
    let user = text("username").map_or_else(
        || "the user".to_owned(),
        |user| format!("the user `{user}`"),
    );
    // A reference names where the value is, never the value.
    let password = text("password_secret")
        .filter(|reference| reference.starts_with("env:") || reference.starts_with("projects/"))
        .map_or_else(
            || "the password or token".to_owned(),
            |reference| format!("the password in `{reference}`"),
        );
    let database = text("database").map_or_else(
        || "the database name".to_owned(),
        |database| format!("the database `{database}`"),
    );
    format!(
        "{name} at {host}:{port} answers and did not let {program} in: check {user}, {password} and {database}.",
        program = crate::product::DISPLAY_NAME
    )
}

/// Why a folder the local destination `document` writes in cannot be written: its store and the
/// folders in it, then, for one without a `path`, those of the tables of its Pipeline.
fn local_reason(document: &Value) -> Option<String> {
    let text = |field: &str| document.get(field).and_then(Value::as_str);
    let store = Path::new(text("path")?);
    let in_store = || {
        ["data", "raw", "control", "objects", HIDDEN_AREA]
            .into_iter()
            .map(|name| store.join(name))
            .filter(|folder| folder.is_dir())
            .find_map(|folder| folder_reason(&folder))
    };
    folder_reason(store)
        .or_else(in_store)
        .or_else(|| tables_reason(document, store))
}

/// The same for the tables of a Pipeline whose destination says no `path`: they lie in
/// `<data_root>/[<prefix>/]data/<folder>/<table>/`, where `<folder>` is the source's name, or the
/// Pipeline's id for one published before. The store is in a folder named as the Pipeline.
fn tables_reason(document: &Value, store: &Path) -> Option<String> {
    let text = |field: &str| document.get(field).and_then(Value::as_str);
    let data = Path::new(text("data_root")?)
        .join(text("prefix").unwrap_or_default())
        .join("data");
    let tables = data.join(store.file_name()?);
    let below = |folder: &Path| {
        std::fs::read_dir(folder)
            .into_iter()
            .flatten()
            .filter_map(|entry| Some(entry.ok()?.path()))
            // The landed files of a Pipeline are no table.
            .filter(|path| path.is_dir() && !path.ends_with("_files"))
            .collect::<Vec<_>>()
    };
    let mut folders = below(&tables);
    if folders.is_empty() {
        let id = store.file_name()?.to_str()?;
        // The tables of this Pipeline in the folder of a source: their marker names it.
        // `data/<step>/<source>/[<stage>/]<table>/`, and `data/<source>/<table>/` from before.
        let mut found = below(&data);
        for _ in 0..3 {
            found = found
                .iter()
                .flat_map(|folder| {
                    let mut deeper = below(folder);
                    deeper.push(folder.clone());
                    deeper
                })
                .collect();
        }
        found.sort();
        found.dedup();
        folders = found
            .into_iter()
            .filter(|table| {
                std::fs::read(table.join(".owner.json"))
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .is_some_and(|owner| owner["pipeline_id"] == id)
            })
            .collect();
    }
    // Before the first run the folder itself, or the nearest one above it, takes the tables.
    if folders.is_empty() {
        folders.push(tables);
    }
    folders.sort();
    folders.iter().find_map(|folder| folder_reason(folder))
}

/// Why the destination of `destination_type` that `document` names cannot be used now. `refused`
/// says that the connection itself failed, so a server that answers is one that did not let the
/// run in. `None` when nothing is seen to be wrong with reaching it.
#[must_use]
pub fn destination_reason(
    destination_type: &str,
    document: &Value,
    refused: bool,
) -> Option<String> {
    if let Some(reason) =
        super::runtime(destination_type).and_then(|runtime| runtime.unreachable_reason(document))
    {
        return Some(reason);
    }
    if destination_type == "local" {
        return local_reason(document);
    }
    let (name, host, port) = server_of(destination_type, document)?;
    address_reason(&host, port)
        .or_else(|| refused.then(|| refused_words(name, &host, port, document)))
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/reach/tests.rs"]
mod tests;

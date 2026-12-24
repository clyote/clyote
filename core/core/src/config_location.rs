//! Where the configuration is read from when it is not the folder one is in
//! (`CLYOTE_CONFIG_LOCATION`, `--config-location`): the address, the files of one published
//! version and what a store of versions does.
//!
//! An address never holds a secret. One with a password, or with a parameter that carries one, is
//! refused here, before anything connects, and no refusal repeats a text of the address.
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

/// The files of one version, by their path below the project: `pipelines/…`, `manifests/…` and
/// [`SETTINGS_FILE`].
pub type Files = BTreeMap<String, Vec<u8>>;

/// The settings file beside `pipelines/`, published with them when the project has one.
pub const SETTINGS_FILE: &str = "settings.yaml";
/// The largest file of a version.
pub const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;
/// The largest version, all its files together.
pub const MAX_TOTAL_BYTES: usize = 16 * 1024 * 1024;
/// The most files a version holds.
pub const MAX_FILES: usize = 1000;
/// The longest path of a file of a version, in bytes.
const MAX_PATH_BYTES: usize = 512;
/// The schema of a PostgreSQL location that names none.
pub const DEFAULT_SCHEMA: &str = "clyote";

/// The parameters a `postgres://` address takes: the fields of a `control` block of type
/// `postgres`, and the reference of the password.
pub const POSTGRES_PARAMETERS: [&str; 6] = [
    "username",
    "password_secret",
    "target_schema",
    "ssl_mode",
    "connect_timeout_seconds",
    "statement_timeout_seconds",
];

const EMPTY: &str = "the config location is empty";
const PASSWORD: &str = "the config location carries a password: an address never holds one. \
    For postgres:// give `?username=NAME&password_secret=env:VARIABLE`";
const BUCKET_CREDENTIAL: &str = "a bucket address names a bucket and a folder only, with no user, \
    password or parameter: credentials come from the environment";
const BUCKET_NAME: &str = "the bucket of the config location is not a bucket name";
const BUCKET_FOLDER: &str = "the folder of a bucket location is plain names separated by `/`";
const BUCKET_HIDDEN: &str = "give the bucket and its folder without `_clyote`: Clyote adds \
    `_clyote/config/` itself";
const SCHEME: &str = "a config location is a folder, gs://, s3://, az:// or postgres://";
const POSTGRES_SPELLING: &str = "a PostgreSQL config location starts with postgres://";
const POSTGRES_HOST: &str = "a postgres:// location names a host, as postgres://HOST:PORT/DATABASE";
const POSTGRES_DATABASE: &str =
    "a postgres:// location names one database, as postgres://HOST:PORT/DATABASE";
const POSTGRES_PARAMETER: &str = "a postgres:// location takes username, password_secret, \
    target_schema, ssl_mode, connect_timeout_seconds and statement_timeout_seconds, each once";

/// Where the configuration is read from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    /// A project folder: it holds `pipelines/` and `manifests/`.
    Folder(PathBuf),
    Bucket(BucketLocation),
    Postgres(PostgresLocation),
}

/// `gs://`, `s3://` or `az://` with a bucket and, when the address names one, a folder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketLocation {
    pub scheme: &'static str,
    pub bucket: String,
    /// Without slashes at its ends; empty at the root of the bucket.
    pub prefix: String,
}

/// `postgres://HOST[:PORT]/DATABASE` with its parameters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresLocation {
    pub host: String,
    pub port: u16,
    pub database: String,
    /// Parameters of [`POSTGRES_PARAMETERS`], decoded.
    pub parameters: BTreeMap<&'static str, String>,
}

impl PostgresLocation {
    /// The schema the two tables are in.
    #[must_use]
    pub fn schema(&self) -> &str {
        self.parameters
            .get("target_schema")
            .map_or(DEFAULT_SCHEMA, String::as_str)
    }
}

/// An address as a message names it: nothing of who connects, and no parameter but the schema.
impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Folder(path) => write!(f, "{}", path.display()),
            Self::Bucket(bucket) if bucket.prefix.is_empty() => {
                write!(f, "{}://{}", bucket.scheme, bucket.bucket)
            }
            Self::Bucket(bucket) => {
                write!(f, "{}://{}/{}", bucket.scheme, bucket.bucket, bucket.prefix)
            }
            Self::Postgres(server) => {
                if server.host.contains(':') {
                    write!(f, "postgres://[{}]", server.host)?;
                } else {
                    write!(f, "postgres://{}", server.host)?;
                }
                write!(f, ":{}/{}", server.port, server.database)?;
                if server.schema() != DEFAULT_SCHEMA {
                    write!(f, "?target_schema={}", server.schema())?;
                }
                Ok(())
            }
        }
    }
}

impl Location {
    /// Reads an address. A text without `://` is a folder.
    ///
    /// # Errors
    /// A stable message that holds no text of the address.
    pub fn parse(text: &str) -> Result<Self, &'static str> {
        if text.trim().is_empty() {
            return Err(EMPTY);
        }
        let lower = text.to_ascii_lowercase();
        let Some((scheme, rest)) = text.split_once("://") else {
            // A connection string written another way is no folder, and is not repeated.
            if lower.contains("password=") || lower.contains("pwd=") {
                return Err(PASSWORD);
            }
            if lower.starts_with("postgres:") || lower.starts_with("postgresql:") {
                return Err(POSTGRES_SPELLING);
            }
            return Ok(Self::Folder(PathBuf::from(text)));
        };
        match scheme {
            "gs" => bucket("gs", rest),
            "s3" => bucket("s3", rest),
            "az" => bucket("az", rest),
            "postgres" => postgres(rest),
            _ if scheme.eq_ignore_ascii_case("postgres")
                || scheme.eq_ignore_ascii_case("postgresql") =>
            {
                // The password of such an address is still said to be there.
                match postgres(rest) {
                    Err(message) if message == PASSWORD => Err(PASSWORD),
                    _ => Err(POSTGRES_SPELLING),
                }
            }
            _ => Err(SCHEME),
        }
    }
}

fn bucket(scheme: &'static str, rest: &str) -> Result<Location, &'static str> {
    // A query or a fragment is how a signature or a token travels in a URL.
    if rest.contains(['@', '?', '#']) {
        return Err(BUCKET_CREDENTIAL);
    }
    let (name, folder) = rest.split_once('/').unwrap_or((rest, ""));
    if name.is_empty()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(BUCKET_NAME);
    }
    let prefix = folder.trim_matches('/');
    if !prefix.is_empty() {
        for part in prefix.split('/') {
            if part.is_empty()
                || part == "."
                || part == ".."
                || part.contains('\\')
                || part.chars().any(char::is_control)
            {
                return Err(BUCKET_FOLDER);
            }
            if part == crate::commit::hidden_area::HIDDEN_AREA {
                return Err(BUCKET_HIDDEN);
            }
        }
    }
    Ok(Location::Bucket(BucketLocation {
        scheme,
        bucket: name.to_owned(),
        prefix: prefix.to_owned(),
    }))
}

/// `%XX` as the byte it stands for; `None` for a broken escape or bytes that are not UTF-8.
fn decode(text: &str) -> Option<String> {
    let mut bytes = text.bytes();
    let mut decoded = Vec::with_capacity(text.len());
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let digit = |byte: u8| char::from(byte).to_digit(16);
            let high = digit(bytes.next()?)?;
            let low = digit(bytes.next()?)?;
            decoded.push(u8::try_from(high * 16 + low).ok()?);
        } else {
            decoded.push(byte);
        }
    }
    String::from_utf8(decoded).ok()
}

/// Whether a parameter is one that would carry a password.
fn carries_a_password(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name != "password_secret"
        && ["pass", "pwd", "secret", "token", "credential"]
            .iter()
            .any(|word| name.contains(word))
}

fn postgres(rest: &str) -> Result<Location, &'static str> {
    let (address, query) = rest.split_once('?').unwrap_or((rest, ""));
    let (authority, database) = address.split_once('/').unwrap_or((address, ""));
    // Anything before an `@` is a user and may be a password: neither is written here.
    if authority.contains('@') {
        return Err(PASSWORD);
    }
    let mut parameters = BTreeMap::new();
    let mut unknown = false;
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let name = decode(name).ok_or(POSTGRES_PARAMETER)?;
        if carries_a_password(&name) {
            return Err(PASSWORD);
        }
        let Some(known) = POSTGRES_PARAMETERS.into_iter().find(|known| *known == name) else {
            unknown = true;
            continue;
        };
        let value = decode(value).ok_or(POSTGRES_PARAMETER)?;
        unknown |= parameters.insert(known, value).is_some() || pair.contains('#');
    }
    // Every password is looked for before anything else is said of the address.
    if unknown {
        return Err(POSTGRES_PARAMETER);
    }
    if database.contains('@') {
        return Err(PASSWORD);
    }
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let (host, after) = rest.split_once(']').ok_or(POSTGRES_HOST)?;
        match after.strip_prefix(':') {
            Some(port) => (host, Some(port)),
            None if after.is_empty() => (host, None),
            None => return Err(POSTGRES_HOST),
        }
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    if host.is_empty() {
        return Err(POSTGRES_HOST);
    }
    let port = match port {
        None => 5432,
        Some(port) => port
            .parse::<u16>()
            .ok()
            .filter(|port| *port != 0)
            .ok_or(POSTGRES_HOST)?,
    };
    let database = decode(database).ok_or(POSTGRES_DATABASE)?;
    if database.is_empty() || database.contains(['/', '#']) {
        return Err(POSTGRES_DATABASE);
    }
    Ok(Location::Postgres(PostgresLocation {
        host: host.to_owned(),
        port,
        database,
        parameters,
    }))
}

/// Whether a version may hold a file at `path`: [`SETTINGS_FILE`], or a file below `pipelines/` or
/// `manifests/` with no hidden part. A reader writes no other path, whatever a store holds.
#[must_use]
pub fn is_version_path(path: &str) -> bool {
    if path == SETTINGS_FILE {
        return true;
    }
    if path.len() > MAX_PATH_BYTES || path.contains(['\\', ':']) {
        return false;
    }
    let mut parts = path.split('/');
    let top = parts.next().unwrap_or_default();
    let mut below = 0_usize;
    for part in parts {
        if part.is_empty() || part.starts_with('.') || part.chars().any(char::is_control) {
            return false;
        }
        below += 1;
    }
    (top == "pipelines" || top == "manifests") && below > 0
}

/// The digest of a version: the SHA-256 over every path and the SHA-256 of its content, in the
/// order of the paths.
#[must_use]
pub fn digest(files: &Files) -> String {
    let mut text = String::new();
    for (path, content) in files {
        text.push_str(path);
        text.push('\0');
        text.push_str(&crate::digest::sha256_hex(content));
        text.push('\n');
    }
    crate::digest::sha256_hex(text)
}

/// Whether the files are within the bounds of a version and have paths one may hold.
#[must_use]
pub fn within_bounds(files: &Files) -> bool {
    files.len() <= MAX_FILES
        && files
            .iter()
            .all(|(path, content)| is_version_path(path) && content.len() <= MAX_FILE_BYTES)
        && files.values().map(Vec::len).sum::<usize>() <= MAX_TOTAL_BYTES
}

/// One published version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub number: u64,
    /// The time it was published, as `2026-12-24T10:00:00Z`.
    pub published_at: String,
    /// [`digest`] of its files.
    pub digest: String,
    /// Whether it is the one a run reads.
    pub current: bool,
}

/// A version with its files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub version: Version,
    pub files: Files,
}

/// What a publication did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The version is now the current one.
    Current(Version),
    /// It already was: nothing was written.
    Unchanged(Version),
}

/// Why a store of versions did not do what was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    /// Nothing was ever published there.
    NotPublished,
    NoSuchVersion(u64),
    /// Another publication got in between; the current version is now this one.
    Moved {
        current: u64,
    },
    /// The store was not reached, or refused. Nothing was changed.
    Unavailable(String),
    /// A publication was sent and no answer says whether it was made.
    Unknown(String),
    /// What the store holds is not what was published.
    Damaged(&'static str),
}

/// A store that keeps versions of the configuration. A version is whole or absent and never
/// changes.
pub trait ConfigStore {
    /// Every version, in the order of their numbers; empty when nothing was published.
    ///
    /// # Errors
    /// The store was not read.
    fn versions(&mut self) -> Result<Vec<Version>, StoreError>;

    /// The files of version `number`, or of the current one, all of one version.
    ///
    /// # Errors
    /// Nothing is published, there is no such version, or the store was not read.
    fn read(&mut self, number: Option<u64>) -> Result<Publication, StoreError>;

    /// Makes `files` a new version and the current one. `expected` is the current version the
    /// publisher saw, `None` when there was none: another one since refuses the publication.
    /// Files that are already the current version are not written again.
    ///
    /// # Errors
    /// Another publication got in between, or the store was not written.
    fn publish(&mut self, expected: Option<u64>, files: &Files) -> Result<Outcome, StoreError>;

    /// Makes an older version the current one again, with the rule of
    /// [`publish`](Self::publish).
    ///
    /// # Errors
    /// There is no such version, another publication got in between, or the store was not
    /// written.
    fn make_current(&mut self, expected: Option<u64>, number: u64) -> Result<Outcome, StoreError>;

    /// The objects outside the published versions that hold a Pipeline of `files` and that a run
    /// still reads when it names one by its full address.
    fn also_named(&mut self, _files: &Files) -> Vec<String> {
        Vec::new()
    }
}

#[cfg(test)]
#[path = "../tests/unit/config_location/tests.rs"]
mod tests;

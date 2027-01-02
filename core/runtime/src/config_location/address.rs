//! The address of a config location: a folder, a bucket or a PostgreSQL database.
//!
//! An address never holds a secret. One with a password, or with a parameter that carries one, is
//! refused here, before anything connects, and no refusal repeats a text of the address.
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

/// The schema of a PostgreSQL location that names none.
pub const DEFAULT_SCHEMA: &str = clyote_core::product::NAME;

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
const BUCKET_HIDDEN: &str = "give the bucket and its folder without the hidden area or `config` \
    below it: the versions are put there for you";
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
            Self::Folder(path) if can_be_a_folder(path) => write!(f, "{}", path.display()),
            Self::Folder(_) => f.write_str("the config location"),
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

impl Location {
    /// Whether the address, as it was written, can be printed in a command: nothing in it can be a
    /// credential. It asks for what a part of an address is made of, and not for the forms of a
    /// credential, so that one in a form nobody thought of is not printed either. An unusual name
    /// is then not repeated, which costs a person the option and nothing else.
    #[must_use]
    pub fn can_be_repeated(&self) -> bool {
        match self {
            // Any text without `://` reads as a folder: an address typed without its scheme, and
            // the connection string of a storage account.
            Self::Folder(path) => path.is_dir(),
            // No bucket has an upper-case letter in its name, and every access key has one.
            Self::Bucket(bucket) => {
                !bucket.bucket.bytes().any(|byte| byte.is_ascii_uppercase())
                    && bucket.prefix.split('/').all(|part| {
                        let (name, value) = part.split_once('=').unwrap_or(("", part));
                        is_plain(name) && is_plain(value) && !signs(name)
                    })
            }
            Self::Postgres(server) => {
                server
                    .host
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b".-_:".contains(&byte))
                    && is_plain(&server.database)
                    && server.parameters.iter().all(|(name, value)| match *name {
                        "password_secret" => is_reference(value),
                        "username" => is_plain(&value.replace('@', "")) || is_reference(value),
                        _ => is_plain(value),
                    })
            }
        }
    }
}

/// Whether `text` is made of what a name is made of: none of the characters that set a password
/// or a parameter apart, and no escape of one.
fn is_plain(text: &str) -> bool {
    text.chars()
        .all(|character| character.is_alphanumeric() || " _-.+,".contains(character))
}

/// Whether a parameter of a signed address, or one that carries a password, is called `name`.
fn signs(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    carries_a_password(name)
        || ["sig", "key", "auth"]
            .iter()
            .any(|word| lower.contains(word))
}

/// Whether `text` names a secret and is none. The form is asked for here too: a process that has
/// registered no syntax takes any text for a reference.
pub(crate) fn is_reference(text: &str) -> bool {
    has_the_form_of_a_reference(text)
        && is_plain(&text.replace(['/', ':', '@', '#'], ""))
        && clyote_core::secrets::reference_is_valid(text)
}

/// Whether `text` begins as a reference of a store does, or names a variable.
fn has_the_form_of_a_reference(text: &str) -> bool {
    use clyote_core::secrets::{EnvSyntax, SecretSyntax};
    EnvSyntax.parses(text) || text.starts_with("projects/") || text.starts_with("awssm:")
}

/// Whether `path` is a folder, or is written as the path of one can be: a wrong path is what a
/// person has to see, and an address without its scheme reads as one.
#[must_use]
pub fn can_be_a_folder(path: &Path) -> bool {
    let text = path.to_string_lossy();
    // The drive of a path of Windows.
    let text = match text.split_once(':') {
        Some((drive, rest)) if drive.len() == 1 => rest,
        _ => &text,
    };
    path.is_dir()
        || text
            .split(['/', '\\', '~', '$', '{', '}', '(', ')', '\''])
            .all(is_plain)
}

/// Whether `word` of a command line can hold a credential: an address with a user part, with its
/// scheme or without one, or a parameter that signs it or carries a password. Like
/// [`Location::can_be_repeated`] it asks for the place of a credential and not for its form, so an
/// address with a port and an `@` in its path is not repeated either. A version of a published
/// source has both characters and is no address.
pub(crate) fn names_a_credential(word: &str) -> bool {
    use clyote_core::official::{SourceName, source_name};
    if matches!(source_name(word), SourceName::Official(_)) {
        return false;
    }
    if sets_a_password(word) {
        return true;
    }
    let mut text = word.to_ascii_lowercase();
    // An escape can be escaped again.
    while text.contains("%25") {
        text = text.replace("%25", "%");
    }
    let text = text.replace("%40", "@").replace("%3a", ":");
    // A `://` further on, in a password or a parameter, is not the one of a scheme.
    let (rest, scheme) = match text.split_once("://").filter(|(name, _)| is_scheme(name)) {
        Some((_, rest)) => (rest, true),
        None => (without_drive(&text), false),
    };
    if rest.split(['?', '#']).skip(1).any(|query| {
        query
            .split('&')
            .any(|pair| signs(pair.split('=').next().unwrap_or_default()))
    }) {
        return true;
    }
    // A password can hold a `/`, a `?` or a `#` that nobody escaped, so the `@` after it is looked
    // for in the whole text.
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let named = if scheme { authority } else { rest };
    named
        .find(':')
        .is_some_and(|colon| rest[colon..].contains('@'))
        || (authority.contains('@') && (scheme || authority.len() < rest.len()))
}

/// Whether `text` is what an address has before its `://`.
fn is_scheme(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte))
}

/// Whether `word` has a `NAME=VALUE` whose name is one of a password, as a connection string has,
/// and whose value is no reference.
fn sets_a_password(word: &str) -> bool {
    word.match_indices('=').any(|(at, _)| {
        let name = word[..at]
            .trim_end()
            .rsplit([' ', ';', ',', '&', '?', '#', '/'])
            .next()
            .unwrap_or_default();
        let value = word[at + 1..].trim_start();
        let lower = name.to_ascii_lowercase();
        (carries_a_password(name)
            || lower == "pw"
            || lower.contains("accountkey")
            || lower.contains("sharedaccess"))
            && !value.is_empty()
            && !is_reference(value)
    })
}

/// `text` without the drive of a path of Windows: a letter and `:\`, or `:/` where no `@` follows,
/// as it does after a user of one letter.
fn without_drive(text: &str) -> &str {
    match text.split_once(':') {
        Some((drive, rest))
            if drive.len() == 1
                && drive.bytes().all(|byte| byte.is_ascii_alphabetic())
                && (rest.starts_with('\\') || rest.starts_with('/') && !rest.contains('@')) =>
        {
            rest
        }
        _ => text,
    }
}

fn bucket(scheme: &'static str, rest: &str) -> Result<Location, &'static str> {
    // A query or a fragment is how a signature or a token travels in a URL. The query is one with
    // its `?` escaped too.
    let lower = rest.to_ascii_lowercase();
    if rest.contains(['@', '?', '#']) || lower.contains("%3f") || lower.contains("%253f") {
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
            if part == clyote_core::commit::hidden_area::HIDDEN_AREA {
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
        // The password in the place of its reference.
        if known == "password_secret" && !value.is_empty() && !has_the_form_of_a_reference(&value) {
            return Err(PASSWORD);
        }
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

#[cfg(test)]
#[path = "../../tests/unit/config_location/address.rs"]
mod tests;

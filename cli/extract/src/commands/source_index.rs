//! The index of the published versions of the official source manifests: `index.json` of the
//! repository `clyote/clyote-sources`. No manifest of an API is part of the program; a command that
//! needs one downloads the index and checks every file against it. Reading the index is pure:
//! nothing here touches the network or the disk.
#![cfg_attr(not(feature = "http"), allow(dead_code))]
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// A release number, `x.y.z`. A pre-release suffix of the running binary (`0.1.0-rc.1`) is dropped
/// before the comparison: a release candidate supports what its release supports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Version(u64, u64, u64);

impl Version {
    /// Parses `x.y.z`: three numbers with no sign, no leading zero and no suffix.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let mut numbers = text.split('.');
        let mut next = || -> Option<u64> {
            let part = numbers.next()?;
            let plain = !part.is_empty()
                && part.bytes().all(|byte| byte.is_ascii_digit())
                && (part == "0" || !part.starts_with('0'));
            if plain { part.parse().ok() } else { None }
        };
        let version = Self(next()?, next()?, next()?);
        numbers.next().is_none().then_some(version)
    }

    /// The version of the running binary.
    pub(crate) fn running() -> Self {
        let text = env!("CARGO_PKG_VERSION");
        let release = text.split(['-', '+']).next().unwrap_or(text);
        Self::parse(release).expect("the package version is x.y.z")
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.0, self.1, self.2)
    }
}

/// One published version of one manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) version: String,
    pub(crate) min_clyote: String,
    pub(crate) date: String,
    /// Every file of the version, `manifest.yaml` among them, in the order of the index.
    pub(crate) files: Vec<IndexedFile>,
    number: Version,
    minimum: Version,
}

/// One file of a version: its path relative to the `sources` folder (`<id>/<version>/<name>`), the
/// name it has in a bundle and the SHA-256 of its bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexedFile {
    pub(crate) path: String,
    pub(crate) name: String,
    pub(crate) sha256: String,
}

/// The name of the file every version holds, the manifest itself.
pub(crate) const MANIFEST_FILE: &str = "manifest.yaml";

/// The file beside a downloaded manifest that keeps what the index said of its id
/// (see [`record`]). No version may publish a file of this name.
pub(crate) const RECORD_FILE: &str = "registry.json";

/// One published version, downloaded and verified, held in memory: nothing is on disk.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Published {
    pub(crate) id: String,
    pub(crate) version: String,
    /// Every file of the version, the manifest first.
    pub(crate) files: Vec<PublishedFile>,
    /// The bytes of the [`RECORD_FILE`] that goes beside them.
    pub(crate) record: Vec<u8>,
}

/// One downloaded file of a version, its bytes matching the digest of the index.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PublishedFile {
    pub(crate) name: String,
    pub(crate) bytes: Vec<u8>,
    pub(crate) sha256: String,
}

impl Published {
    /// The bytes of the manifest itself.
    pub(crate) fn manifest(&self) -> &[u8] {
        self.files.first().map_or(&[], |file| file.bytes.as_slice())
    }
}

/// Why a published manifest could not be had: the diagnostic code and the sentence that carries its
/// hint.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: &'static str,
    pub(crate) message: String,
    /// The registry gave no answer to act on: it was not reached, or it is busy (429) or down
    /// (503). A version the project holds can be taken in its place.
    pub(crate) unanswered: bool,
    /// For an id the index does not list, [`Index::did_you_mean`]; empty otherwise.
    pub(crate) near: String,
}

impl Refusal {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            unanswered: false,
            near: String::new(),
        }
    }

    /// The closed class of the `clyote.start_failures` counter: `arguments` for a request the index
    /// cannot serve, `environment` for the network and the mirror, `resources` for the bundle.
    pub(crate) fn class(&self) -> &'static str {
        match self.code {
            "CLY-SOURCE-PULL-ARGUMENT-INVALID"
            | "CLY-SOURCE-PULL-ID-UNKNOWN"
            | "CLY-SOURCE-PULL-VERSION-UNKNOWN"
            | "CLY-SOURCE-PULL-VERSION-UNSUPPORTED"
            | "CLY-SOURCE-PULL-REPLACE-REQUIRED" => "arguments",
            "CLY-SOURCE-PULL-WRITE-FAILED" => "resources",
            "CLY-SOURCE-PULL-OFFLINE"
            | "CLY-SOURCE-PULL-HTTP-STATUS"
            | "CLY-SOURCE-PULL-RESPONSE-TOO-LARGE"
            | "CLY-SOURCE-PULL-INDEX-INVALID"
            | "CLY-SOURCE-PULL-MANIFEST-INVALID"
            | "CLY-SOURCE-PULL-HASH-MISMATCH" => "environment",
            _ => "other",
        }
    }

    pub(crate) fn line(&self) -> String {
        clyote_core::diagnostic_text_line(self.code, "source", &self.message, "")
    }
}

/// The [`RECORD_FILE`] of `id`: the index document cut down to that one id, with what it says of it
/// kept as written. `None` when `document` does not list the id.
pub(crate) fn record(document: &[u8], id: &str) -> Option<Vec<u8>> {
    let document: Value = serde_json::from_slice(document).ok()?;
    let source = document.get("sources")?.get(id)?;
    let record = serde_json::json!({"schema_version": 1, "sources": {id: source}});
    let mut bytes = serde_json::to_vec_pretty(&record).ok()?;
    bytes.push(b'\n');
    Some(bytes)
}

/// A file name of a version: letters, digits, `.`, `-` and `_`, from a letter or a digit.
fn is_file_name(text: &str) -> bool {
    text.len() <= 64
        && text
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_alphanumeric())
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
}

impl Entry {
    /// Whether a binary of release `running` can use this version.
    pub(crate) fn supported_by(&self, running: Version) -> bool {
        self.minimum <= running
    }
}

/// Every published version of every official manifest, oldest first within an id.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Index {
    sources: BTreeMap<String, Vec<Entry>>,
    /// The ids declared `stability: experimental`, each with what is not proven of it.
    experimental: BTreeMap<String, String>,
    /// The ids of a record whose manifest is a copy a person made, to edit it.
    copies: BTreeSet<String>,
}

/// What is not proven of an experimental id that gives no `experimental_reason` of its own.
const NOT_PROVEN: &str =
    "written from the public documentation, never run against the live service.";

/// Why a document is not an index. The text names the first fault and never repeats a value of
/// the document.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct IndexFault(pub(crate) &'static str);

/// A manifest id: lower-case letters, digits, `-` and `_`, from a letter or a digit.
pub(crate) fn is_id(text: &str) -> bool {
    let mut bytes = text.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && text.len() <= 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-_".contains(&byte))
}

fn is_sha256(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn is_date(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 10
        && bytes
            .iter()
            .enumerate()
            .all(|(position, byte)| match position {
                4 | 7 => *byte == b'-',
                _ => byte.is_ascii_digit(),
            })
}

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

/// The `files` of one version: each a `path` of `<id>/<version>/<name>` and a `sha256`, with the
/// manifest among them.
fn indexed_files(version: &Value, id: &str, name: &str) -> Result<Vec<IndexedFile>, IndexFault> {
    let listed = version
        .get("files")
        .and_then(Value::as_array)
        .ok_or(IndexFault("a version has no files list"))?;
    let mut files: Vec<IndexedFile> = Vec::new();
    for file in listed {
        let path = text(file, "path").unwrap_or_default();
        let file_name = path
            .strip_prefix(&format!("{id}/{name}/"))
            .filter(|file_name| is_file_name(file_name))
            .ok_or(IndexFault("a file path is not <id>/<version>/<name>"))?;
        let sha256 = text(file, "sha256")
            .filter(|digest| is_sha256(digest))
            .ok_or(IndexFault(
                "a sha256 is not 64 lower-case hexadecimal digits",
            ))?;
        if file_name == RECORD_FILE {
            return Err(IndexFault("a version lists a file named registry.json"));
        }
        if files.iter().any(|known| known.name == file_name) {
            return Err(IndexFault("a version lists one file twice"));
        }
        files.push(IndexedFile {
            path: path.to_owned(),
            name: file_name.to_owned(),
            sha256: sha256.to_owned(),
        });
    }
    if files.iter().all(|file| file.name != MANIFEST_FILE) {
        return Err(IndexFault("a version lists no manifest.yaml"));
    }
    Ok(files)
}

impl Index {
    /// Reads an index document. Every version is `x.y.z`, no id lists a version twice, a version
    /// lists its files (each `<id>/<version>/<name>` once, `manifest.yaml` among them) and every
    /// digest is 64 lower-case hexadecimal digits.
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self, IndexFault> {
        let document: Value =
            serde_json::from_slice(bytes).map_err(|_| IndexFault("it is not a JSON document"))?;
        if document.get("schema_version").and_then(Value::as_u64) != Some(1) {
            return Err(IndexFault("its schema_version is not 1"));
        }
        let sources = document
            .get("sources")
            .and_then(Value::as_object)
            .ok_or(IndexFault("it has no sources object"))?;
        let mut parsed = BTreeMap::new();
        let mut experimental = BTreeMap::new();
        let mut copies = BTreeSet::new();
        for (id, source) in sources {
            if !is_id(id) {
                return Err(IndexFault("an id is not a manifest id"));
            }
            let versions = source
                .get("versions")
                .and_then(Value::as_array)
                .ok_or(IndexFault("an id has no versions list"))?;
            let mut entries: Vec<Entry> = Vec::new();
            for version in versions {
                let number = text(version, "version")
                    .and_then(Version::parse)
                    .ok_or(IndexFault("a version is not x.y.z"))?;
                let minimum = text(version, "min_clyote")
                    .and_then(Version::parse)
                    .ok_or(IndexFault("a min_clyote is not x.y.z"))?;
                let date = text(version, "date")
                    .filter(|date| is_date(date))
                    .ok_or(IndexFault("a date is not YYYY-MM-DD"))?;
                let name = text(version, "version").unwrap_or_default();
                let files = indexed_files(version, id, name)?;
                if entries.iter().any(|entry| entry.number == number) {
                    return Err(IndexFault("an id lists one version twice"));
                }
                entries.push(Entry {
                    version: name.to_owned(),
                    min_clyote: text(version, "min_clyote").unwrap_or_default().to_owned(),
                    date: date.to_owned(),
                    files,
                    number,
                    minimum,
                });
            }
            entries.sort_by_key(|entry| entry.number);
            parsed.insert(id.clone(), entries);
            if text(source, "stability") == Some("experimental") {
                let reason = text(source, "experimental_reason").unwrap_or(NOT_PROVEN);
                experimental.insert(id.clone(), reason.to_owned());
            }
            if text(source, "copied_from").is_some() {
                copies.insert(id.clone());
            }
        }
        Ok(Self {
            sources: parsed,
            experimental,
            copies,
        })
    }

    /// Every id the index lists, in order.
    pub(crate) fn ids(&self) -> impl Iterator<Item = &str> {
        self.sources.keys().map(String::as_str)
    }

    /// Whether the index knows `id`.
    pub(crate) fn knows(&self, id: &str) -> bool {
        self.sources.contains_key(id)
    }

    /// ` Did you mean ...?` for the unknown id `written`, or nothing: the listed id one or two
    /// letters away, `_` and `-` alike, else those of which it is a part, three at most.
    pub(crate) fn did_you_mean(&self, written: &str) -> String {
        let plain = |id: &str| id.to_ascii_lowercase().replace('_', "-");
        let written = plain(written);
        let ids: Vec<(String, &str)> = self.ids().map(|id| (plain(id), id)).collect();
        let nearest = clyote_core::nearest_name(&written, ids.iter().map(|(plain, _)| &**plain));
        // Fewer than four letters are a part of too many names.
        let shares = |id: &str| {
            written.len() >= 4 && id.contains(&written) || id.len() >= 4 && written.contains(id)
        };
        let near: Vec<String> = ids
            .iter()
            .filter(|(plain, _)| nearest.map_or_else(|| shares(plain), |found| found == plain))
            .map(|(_, id)| format!("`{id}`"))
            .take(3)
            .collect();
        match near.split_last() {
            None => String::new(),
            Some((last, [])) => format!(" Did you mean {last}?"),
            Some((last, others)) => format!(" Did you mean {} or {last}?", others.join(", ")),
        }
    }

    /// `experimental` or `stable` for an id the index lists; `None` for any other.
    pub(crate) fn stability(&self, id: &str) -> Option<&'static str> {
        self.knows(id).then(|| {
            if self.experimental.contains_key(id) {
                "experimental"
            } else {
                "stable"
            }
        })
    }

    /// Whether the record is of a manifest of `id` a person copied from a published one.
    pub(crate) fn is_copy(&self, id: &str) -> bool {
        self.copies.contains(id)
    }

    /// Whether `version` is later than every version of `id` listed here.
    pub(crate) fn is_newer(&self, id: &str, version: Version) -> bool {
        self.versions(id)
            .last()
            .is_some_and(|newest| newest.number < version)
    }

    /// What is not proven of `id`, when it is experimental.
    pub(crate) fn experimental_reason(&self, id: &str) -> Option<&str> {
        self.experimental.get(id).map(String::as_str)
    }

    /// The versions of `id`, oldest first; none for an id the index does not list.
    pub(crate) fn versions(&self, id: &str) -> &[Entry] {
        self.sources.get(id).map_or(&[], Vec::as_slice)
    }

    /// The exact version `version` of `id`.
    pub(crate) fn find(&self, id: &str, version: Version) -> Option<&Entry> {
        self.versions(id)
            .iter()
            .find(|entry| entry.number == version)
    }

    /// The newest version of `id` that a binary of release `running` supports.
    pub(crate) fn newest_supported(&self, id: &str, running: Version) -> Option<&Entry> {
        self.versions(id)
            .iter()
            .rev()
            .find(|entry| entry.supported_by(running))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/source_index/tests.rs"]
mod tests;

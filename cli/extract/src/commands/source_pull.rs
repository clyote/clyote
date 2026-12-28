//! The download of a published source manifest: `clyote create manifest <id>[@<version>]`, and
//! every command that needs a manifest the project does not hold.
//!
//! The index and the files of a version come from the public repository `clyote/clyote-sources` (or
//! from `CLYOTE_SOURCES_URL`). Every file is checked against the SHA-256 of the index before any is
//! used, and the manifest must then lower in this binary (the step the loader takes first), so
//! a version this Clyote cannot read never replaces one it can. Then each file goes to a temporary
//! file beside its target and is renamed into place, the manifest last, to
//! `manifests/<id>/<name>`, with `registry.json` beside them. A file that did not verify, or a manifest that does not lower, is
//! never written and the bundle is left as it was. Stored cursors live in the Pipeline's state,
//! not in the manifest, so replacing a manifest keeps them.
pub(crate) use super::source_index::Refusal;
use super::source_index::{
    Entry, Index, IndexFault, MANIFEST_FILE, Published, PublishedFile, RECORD_FILE, Version, is_id,
    record,
};
use clyote_core::digest::sha256_hex;
use clyote_core::official::Official;
use clyote_core::product::command::CLI;
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

/// The environment variable that points the command at a mirror of the manifests repository: a base
/// URL under which `index.json` and `<id>/<version>/manifest.yaml` are served.
pub(crate) const SOURCES_URL: &str = clyote_core::product::env::SOURCES_URL;

/// The most bytes read of the index and of a manifest.
const MAX_INDEX_BYTES: usize = 1024 * 1024;
const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;

/// One file a pull put in the bundle.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PulledFile {
    /// Relative to the project: `manifests/<id>/<name>`.
    pub(crate) path: String,
    pub(crate) sha256: String,
}

/// What a pull did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Pulled {
    pub(crate) id: String,
    pub(crate) version: String,
    /// Every file of the version, the manifest first.
    pub(crate) files: Vec<PulledFile>,
    /// The version the replaced manifest declared, when a manifest was replaced.
    pub(crate) previous_version: Option<String>,
    pub(crate) replaced: bool,
    /// The project already held these bytes: no file of the version was written.
    pub(crate) unchanged: bool,
    /// `registry.json` alone was written, the files being there already.
    pub(crate) recorded: bool,
}

impl Pulled {
    fn manifest_path(&self) -> &str {
        self.files.first().map_or("", |file| file.path.as_str())
    }

    /// The files beside the manifest, as ` with <name>, <name>`, or nothing for a lone manifest.
    fn sidecars(&self) -> String {
        let names: Vec<&str> = self
            .files
            .iter()
            .skip(1)
            .filter_map(|file| file.path.rsplit('/').next())
            .collect();
        if names.is_empty() {
            String::new()
        } else {
            format!(" with {}", names.join(", "))
        }
    }

    pub(crate) fn to_json(&self) -> Value {
        let files: Vec<Value> = self
            .files
            .iter()
            .map(|file| json!({"path": file.path, "sha256": file.sha256}))
            .collect();
        json!({
            "schema_version": 1,
            "id": self.id,
            "version": self.version,
            "files": files,
            "replaced": self.replaced,
            "previous_version": self.previous_version,
            "unchanged": self.unchanged,
        })
    }

    /// What `--plan` says: the same files and versions, with nothing written.
    pub(crate) fn plan_text(&self) -> String {
        if self.unchanged {
            return self.text();
        }
        let verb = if self.replaced { "replace" } else { "write" };
        format!(
            "Would {verb} {} {} in {}{}; nothing was written",
            self.id,
            self.version,
            self.manifest_path(),
            self.sidecars()
        )
    }

    pub(crate) fn text(&self) -> String {
        let path = self.manifest_path();
        let sidecars = self.sidecars();
        if self.unchanged {
            let written = if self.recorded {
                "only registry.json was written beside it"
            } else {
                "nothing was written"
            };
            return format!(
                "{} {} is already in {path}{sidecars}; {written}",
                self.id, self.version
            );
        }
        match &self.previous_version {
            Some(previous) if self.replaced => format!(
                "replaced {} {previous} with {} in {path}{sidecars}",
                self.id, self.version
            ),
            _ if self.replaced => format!(
                "replaced {} with version {} in {path}{sidecars}",
                self.id, self.version
            ),
            _ => format!("pulled {} {} into {path}{sidecars}", self.id, self.version),
        }
    }
}

/// What a fetch can fail on, before any text of the server is read.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FetchFault {
    /// No connection, a timeout, a refused destination or a body that is not readable.
    Unreachable,
    /// The server answered with a status other than 200.
    Status(u16),
    /// The body is larger than the command reads.
    TooLarge,
}

/// The two ways a request names a manifest: `<id>` for the newest supported version, and
/// `<id>@<version>` for one version.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) id: String,
    pub(crate) version: Option<Version>,
    /// Everything is read and checked, and nothing reaches the bundle.
    pub(crate) plan: bool,
    /// The manifest the copy is written as, when it is not the id of the source.
    pub(crate) name: Option<String>,
}

impl Request {
    /// The name of the manifest this request writes into a project.
    pub(crate) fn written_as(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.id)
    }

    pub(crate) fn parse(text: &str) -> Result<Self, Refusal> {
        let invalid = || {
            Refusal::new(
                "CLY-SOURCE-PULL-ARGUMENT-INVALID",
                "The argument is not <id> or <id>@<version>: write a manifest id of https://github.com/clyote/clyote-sources, optionally followed by @ and a version as x.y.z.",
            )
        };
        let (id, version) = match text.split_once('@') {
            Some((id, version)) => (id, Some(Version::parse(version).ok_or_else(invalid)?)),
            None => (text, None),
        };
        if !is_id(id) {
            return Err(invalid());
        }
        Ok(Self {
            id: id.to_owned(),
            version,
            plan: false,
            name: None,
        })
    }
}

/// The base URL of the published manifests: `CLYOTE_SOURCES_URL`, else the `main` branch of the
/// public repository `clyote/clyote-sources`, which holds `index.json` at its root. A version of a
/// manifest moves independently of the Clyote releases, so the index is read from `main`; a published entry never changes and every file is checked
/// against its SHA-256, so reading the branch is safe.
pub(crate) fn base_url(environment: Option<&str>) -> String {
    match environment {
        Some(url) if !url.trim().is_empty() => url.trim().trim_end_matches('/').to_owned(),
        _ => "https://raw.githubusercontent.com/clyote/clyote-sources/main".to_owned(),
    }
}

fn offline(what: &str, fault: &FetchFault) -> Refusal {
    let (code, reason) = match fault {
        FetchFault::Unreachable => (
            "CLY-SOURCE-PULL-OFFLINE",
            "the server could not be reached".to_owned(),
        ),
        FetchFault::Status(status) => (
            "CLY-SOURCE-PULL-HTTP-STATUS",
            format!("the server answered {status}"),
        ),
        FetchFault::TooLarge => (
            "CLY-SOURCE-PULL-RESPONSE-TOO-LARGE",
            "the answer is larger than this command reads".to_owned(),
        ),
    };
    let mut refusal = Refusal::new(
        code,
        format!(
            "The {what} could not be downloaded: {reason}. Nothing was written. Check the network and retry, set {SOURCES_URL} to a mirror of the manifests repository, or draft your own with `create manifest <id> --url` or `--from-openapi`."
        ),
    );
    refusal.unanswered = matches!(
        fault,
        FetchFault::Unreachable | FetchFault::Status(429 | 503)
    );
    refusal
}

fn index_invalid(fault: &IndexFault) -> Refusal {
    Refusal::new(
        "CLY-SOURCE-PULL-INDEX-INVALID",
        format!(
            "The downloaded index is not usable: {}. Nothing was written. Use a mirror of the manifests repository, or leave {SOURCES_URL} unset.",
            fault.0
        ),
    )
}

/// The version a manifest declares, when it is a readable document that declares one.
fn declared_version(bytes: &[u8]) -> Option<String> {
    clyote_core::parse_config_yaml(bytes)
        .ok()?
        .get("version")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// The characters of a document location that are safe to print: a downloaded file is the text of
/// a server, so nothing but plain name characters reaches the terminal.
fn printable(text: &str) -> String {
    text.chars()
        .filter(|character| character.is_ascii_alphanumeric() || "/_-.~".contains(*character))
        .take(100)
        .collect()
}

/// Refuses a downloaded manifest that this binary cannot lower: the document is read and lowered
/// as the loader reads a manifest before any pipeline, so a manifest that passes here loads, and
/// one that does not would have broken every pipeline that names it. Only the code and the
/// location of the first finding are said, never a value of the file.
fn check_lowers(id: &str, version: &str, bytes: &[u8]) -> Result<(), Refusal> {
    let refuse = |finding: String| {
        Refusal::new(
            "CLY-SOURCE-PULL-MANIFEST-INVALID",
            format!(
                "Version {version} of {id} does not load in this Clyote ({finding}). Nothing was written and the manifest in the project is unchanged. Upgrade Clyote, or pull an older version of {id}."
            ),
        )
    };
    let document = clyote_core::parse_config_yaml(bytes)
        .map_err(|error| refuse(format!("{} in the document", error.code)))?;
    clyote_core::native_manifest::lower(&document).map_err(|failure| {
        let finding = failure.0.first().map_or_else(
            || "the manifest is refused".to_owned(),
            |first| {
                let path = printable(&first.path);
                if path.is_empty() {
                    first.code.to_owned()
                } else {
                    format!("{} at {path}", first.code)
                }
            },
        );
        refuse(finding)
    })?;
    Ok(())
}

/// Picks the entry a request names, or refuses with the reason.
pub(crate) fn choose<'a>(
    index: &'a Index,
    request: &Request,
    running: Version,
) -> Result<&'a Entry, Refusal> {
    if !index.knows(&request.id) {
        let near = index.did_you_mean(&request.id);
        let mut refusal = Refusal::new(
            "CLY-SOURCE-PULL-ID-UNKNOWN",
            format!(
                "The index has no manifest with the id {}.{near} `{CLI} list manifests` lists the ids; draft your own with `create manifest <id> --url` or `--from-openapi`.",
                request.id
            ),
        );
        refusal.near = near;
        return Err(refusal);
    }
    match request.version {
        Some(version) => {
            let entry = index.find(&request.id, version).ok_or_else(|| {
                let known: Vec<&str> = index
                    .versions(&request.id)
                    .iter()
                    .map(|entry| entry.version.as_str())
                    .collect();
                Refusal::new(
                    "CLY-SOURCE-PULL-VERSION-UNKNOWN",
                    format!(
                        "The index has no version {} of {}. The published versions are: {}.",
                        version,
                        request.id,
                        known.join(", ")
                    ),
                )
            })?;
            if !entry.supported_by(running) {
                return Err(unsupported(&request.id, entry));
            }
            Ok(entry)
        }
        None => match index.newest_supported(&request.id, running) {
            Some(entry) => Ok(entry),
            None => match index.versions(&request.id).last() {
                Some(newest) => Err(unsupported(&request.id, newest)),
                None => Err(Refusal::new(
                    "CLY-SOURCE-PULL-VERSION-UNKNOWN",
                    format!("The index lists no version of {}.", request.id),
                )),
            },
        },
    }
}

fn unsupported(id: &str, entry: &Entry) -> Refusal {
    Refusal::new(
        "CLY-SOURCE-PULL-VERSION-UNSUPPORTED",
        format!(
            "Version {} of {id} needs Clyote {} or later, and this binary is {}. Upgrade Clyote, or pull a version of the manifest that this binary supports.",
            entry.version,
            entry.min_clyote,
            env!("CARGO_PKG_VERSION")
        ),
    )
}

/// Refuses a path with a link or a non-directory in it, so a pull cannot write outside the bundle.
pub(super) fn check_target(bundle: &Path, parts: &[&str]) -> Result<(), Refusal> {
    let unusable = || {
        Refusal::new(
            "CLY-SOURCE-PULL-WRITE-FAILED",
            "The manifest path of the project holds a link or a file where a folder belongs. Nothing was written. Remove it or choose another --dir.",
        )
    };
    let mut path = bundle.to_path_buf();
    for part in parts {
        path.push(part);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                return Err(unusable());
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(unusable());
            }
            _ => {}
        }
    }
    Ok(())
}

/// Reads one URL with a byte ceiling.
pub(crate) type Fetch<'a> = dyn Fn(&str, usize) -> Result<Vec<u8>, FetchFault> + 'a;

/// The published index, as parsed and as downloaded.
pub(crate) fn index(base: &str, fetch: &Fetch<'_>) -> Result<(Index, Vec<u8>), Refusal> {
    let bytes = fetch(&format!("{base}/index.json"), MAX_INDEX_BYTES)
        .map_err(|fault| offline("index", &fault))?;
    let index = Index::parse(&bytes).map_err(|fault| index_invalid(&fault))?;
    Ok((index, bytes))
}

/// Downloads the version `request` names into memory: every file verified against the index, and
/// the manifest lowered.
pub(crate) fn version(
    request: &Request,
    base: &str,
    running: Version,
    fetch: &Fetch<'_>,
) -> Result<Published, Refusal> {
    let (index, document) = index(base, fetch)?;
    let entry = choose(&index, request, running)?;
    let mut files: Vec<PublishedFile> = Vec::new();
    for file in &entry.files {
        let bytes = fetch(&format!("{base}/{}", file.path), MAX_FILE_BYTES)
            .map_err(|fault| offline("file", &fault))?;
        let digest = sha256_hex(&bytes);
        if digest != file.sha256 {
            return Err(Refusal::new(
                "CLY-SOURCE-PULL-HASH-MISMATCH",
                format!(
                    "The downloaded file {} of {} {} does not match the SHA-256 of the index. Nothing was written. Retry, or use another mirror: a file that does not verify is never installed.",
                    file.name, request.id, entry.version
                ),
            ));
        }
        let downloaded = PublishedFile {
            name: file.name.clone(),
            bytes,
            sha256: digest,
        };
        // The manifest goes first in the report and last into place.
        if file.name == MANIFEST_FILE {
            files.insert(0, downloaded);
        } else {
            files.push(downloaded);
        }
    }
    // The manifest must lower in this binary before anything of the version is used: with or
    // without --force, and when the bundle already holds the same bytes.
    if let Some(manifest) = files.first() {
        check_lowers(&request.id, &entry.version, &manifest.bytes)?;
    }
    let record = record(&document, &request.id).expect("the index lists the id it chose");
    Ok(Published {
        id: request.id.clone(),
        version: entry.version.clone(),
        files,
        record,
    })
}

/// Pulls one manifest into `bundle`. `replace` allows replacing a manifest that differs.
pub(crate) fn pull(
    request: &Request,
    bundle: &Path,
    replace: bool,
    base: &str,
    running: Version,
    fetch: &Fetch<'_>,
) -> Result<Pulled, Refusal> {
    check_target(bundle, &["manifests", request.written_as()])?;
    let published = version(request, base, running, fetch)?;
    place(published, request, bundle, replace)
}

/// Writes `published` into `manifests/` of `bundle`, as a manifest of the person's own.
pub(super) fn place(
    published: Published,
    request: &Request,
    bundle: &Path,
    replace: bool,
) -> Result<Pulled, Refusal> {
    check_target(bundle, &["manifests", request.written_as()])?;
    let published = as_copy(published, request.written_as())?;
    let files = &published.files;
    let folder = format!("manifests/{}", published.id);
    let mut pulled = Pulled {
        id: published.id.clone(),
        version: published.version.clone(),
        files: files
            .iter()
            .map(|file| PulledFile {
                path: format!("{folder}/{}", file.name),
                sha256: file.sha256.clone(),
            })
            .collect(),
        previous_version: None,
        replaced: false,
        unchanged: false,
        recorded: false,
    };
    // What the bundle holds of these files: identical, different or missing.
    let (mut differs, mut missing) = (false, false);
    for file in files {
        match fs::read(bundle.join(&folder).join(&file.name)) {
            Ok(existing) if existing == file.bytes => {}
            Ok(existing) => {
                differs = true;
                if file.name == MANIFEST_FILE {
                    pulled.previous_version = declared_version(&existing);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => missing = true,
            Err(_) => {
                return Err(Refusal::new(
                    "CLY-SOURCE-PULL-WRITE-FAILED",
                    "A file of the project could not be read. Nothing was written. Check its permissions or choose another --dir.",
                ));
            }
        }
    }
    let record: (&str, &[u8]) = (RECORD_FILE, &published.record);
    if !differs && !missing {
        pulled.unchanged = true;
        let kept = fs::read(bundle.join(&folder).join(RECORD_FILE));
        if !request.plan && kept.ok().as_deref() != Some(record.1) {
            install(&bundle.join(&folder), &[record])?;
            pulled.recorded = true;
        }
        return Ok(pulled);
    }
    if differs {
        if !replace {
            return Err(Refusal::new(
                "CLY-SOURCE-PULL-REPLACE-REQUIRED",
                format!(
                    "{} already holds {} of {}; pulling {} would replace it. Nothing was written. Run again with --force to replace it: stored cursors are kept. Or keep it and choose another name: `{CLI} create manifest my-{} --from {}`.",
                    pulled.manifest_path(),
                    pulled
                        .previous_version
                        .as_deref()
                        .map_or("a manifest with no version".to_owned(), |version| {
                            format!("version {version}")
                        }),
                    published.id,
                    pulled.version,
                    request.id,
                    Official {
                        id: request.id.clone(),
                        version: pulled.version.clone(),
                    }
                    .key()
                ),
            ));
        }
        pulled.replaced = true;
    }
    if request.plan {
        return Ok(pulled);
    }
    let ordered: Vec<(&str, &[u8])> = std::iter::once(record)
        .chain(
            files
                .iter()
                .rev()
                .map(|file| (file.name.as_str(), file.bytes.as_slice())),
        )
        .collect();
    install(&bundle.join(&folder), &ordered)?;
    Ok(pulled)
}

/// The manifest of the project in `folder`, with its record and what is beside them, written as
/// the manifest `name` of `bundle`. Only regular files are copied.
pub(super) fn copy_held(
    folder: &Path,
    from: &str,
    name: &str,
    bundle: &Path,
    replace: bool,
    plan: bool,
) -> Result<Pulled, Refusal> {
    check_target(bundle, &["manifests", name])?;
    let unreadable = || {
        Refusal::new(
            "CLY-SOURCE-PULL-WRITE-FAILED",
            format!("A file of manifests/{from}/ could not be read. Nothing was written."),
        )
    };
    let unusable = || {
        Refusal::new(
            "CLY-SOURCE-PULL-MANIFEST-INVALID",
            format!(
                "manifests/{from}/manifest.yaml is not a file with an `id:` line. Nothing was written."
            ),
        )
    };
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();
    let mut record = None;
    for entry in fs::read_dir(folder).map_err(|_| unreadable())? {
        let entry = entry.map_err(|_| unreadable())?;
        let regular = entry.file_type().map_err(|_| unreadable())?.is_file();
        let Ok(file) = entry.file_name().into_string() else {
            continue;
        };
        if !regular || file.starts_with('.') {
            continue;
        }
        let bytes = fs::read(entry.path()).map_err(|_| unreadable())?;
        if file == RECORD_FILE {
            record = Some(bytes);
        } else {
            files.push((file, bytes));
        }
    }
    // The manifest goes first in the report and last into place.
    files.sort_by_key(|(file, _)| (file != MANIFEST_FILE, file.clone()));
    let manifest = files
        .first_mut()
        .filter(|(file, _)| file == MANIFEST_FILE)
        .ok_or_else(unusable)?;
    manifest.1 = with_id(&manifest.1, name).ok_or_else(unusable)?;
    let version = declared_version(&manifest.1).unwrap_or_default();
    let record = record.and_then(|bytes| record_of_copy(&bytes, from, name, &files));
    let target = bundle.join("manifests").join(name);
    let mut pulled = Pulled {
        id: name.to_owned(),
        version,
        files: files
            .iter()
            .map(|(file, bytes)| PulledFile {
                path: format!("manifests/{name}/{file}"),
                sha256: sha256_hex(bytes),
            })
            .collect(),
        previous_version: None,
        replaced: false,
        unchanged: false,
        recorded: false,
    };
    let (mut differs, mut missing) = (false, false);
    for (file, bytes) in &files {
        match fs::read(target.join(file)) {
            Ok(existing) if existing == *bytes => {}
            Ok(existing) => {
                differs = true;
                if file == MANIFEST_FILE {
                    pulled.previous_version = declared_version(&existing);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => missing = true,
            Err(_) => return Err(write_failed()),
        }
    }
    if differs && !replace {
        return Err(Refusal::new(
            "CLY-SOURCE-PULL-REPLACE-REQUIRED",
            format!(
                "manifests/{name}/ already holds other files. Nothing was written. Run again with --force to replace them: stored cursors are kept. Or choose another name."
            ),
        ));
    }
    pulled.replaced = differs;
    pulled.unchanged = !differs && !missing;
    if plan || pulled.unchanged {
        return Ok(pulled);
    }
    let ordered: Vec<(&str, &[u8])> = record
        .iter()
        .map(|record| (RECORD_FILE, record.as_slice()))
        .chain(
            files
                .iter()
                .rev()
                .map(|(file, bytes)| (file.as_str(), bytes.as_slice())),
        )
        .collect();
    install(&target, &ordered)?;
    Ok(pulled)
}

/// What the record of `from` says of it, said of a copy named `name`: it has no published
/// versions, and the names of its files are kept for `remove manifest`. `None` when the record
/// says nothing of `from`.
fn record_of_copy(
    record: &[u8],
    from: &str,
    name: &str,
    files: &[(String, Vec<u8>)],
) -> Option<Vec<u8>> {
    let mut record: Value = serde_json::from_slice(record).ok()?;
    let mut entry = record["sources"][from].take();
    if !entry.is_object() {
        return None;
    }
    entry["versions"] = json!([]);
    let names: Vec<&str> = files.iter().map(|(file, _)| file.as_str()).collect();
    entry["copied_files"] = json!(names);
    let record = json!({"schema_version": 1, "sources": {name: entry}});
    let text = serde_json::to_string_pretty(&record).ok()?;
    Some(format!("{text}\n").into_bytes())
}

/// The version as a manifest of the project named `name`: its `id` line says `name`, and the
/// record says what it was copied from and under which licence, so that a copy of an
/// experimental source keeps the word after a change.
fn as_copy(mut published: Published, name: &str) -> Result<Published, Refusal> {
    let origin = Official {
        id: published.id.clone(),
        version: published.version.clone(),
    }
    .key();
    let unusable = || {
        Refusal::new(
            "CLY-SOURCE-PULL-MANIFEST-INVALID",
            format!("{origin} has no `id:` line or no record to copy. Nothing was written."),
        )
    };
    let renamed = name != published.id;
    if renamed {
        let manifest = published.files.first_mut().ok_or_else(unusable)?;
        manifest.bytes = with_id(&manifest.bytes, name).ok_or_else(unusable)?;
        manifest.sha256 = sha256_hex(&manifest.bytes);
    }
    let mut record: Value = serde_json::from_slice(&published.record).map_err(|_| unusable())?;
    let mut entry = record["sources"][published.id.as_str()].take();
    if !entry.is_object() {
        return Err(unusable());
    }
    entry["copied_from"] = json!(origin);
    entry["license"] = json!("Apache-2.0");
    // Under another name the copy is no published id, and has no published versions. The names
    // of its files are kept for `remove manifest`.
    if renamed {
        entry["versions"] = json!([]);
        let names: Vec<&str> = published
            .files
            .iter()
            .map(|file| file.name.as_str())
            .collect();
        entry["copied_files"] = json!(names);
    }
    let record = json!({"schema_version": 1, "sources": {name: entry}});
    published.record = format!(
        "{}\n",
        serde_json::to_string_pretty(&record).expect("a record serializes")
    )
    .into_bytes();
    name.clone_into(&mut published.id);
    Ok(published)
}

/// The manifest with its top-level `id` line naming `name`.
fn with_id(manifest: &[u8], name: &str) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(manifest).ok()?;
    let mut found = false;
    let lines: String = text
        .split_inclusive('\n')
        .map(|line| {
            if found || !line.starts_with("id:") {
                return line.to_owned();
            }
            found = true;
            let end = &line[line.trim_end_matches(['\r', '\n']).len()..];
            format!("id: {name}{end}")
        })
        .collect();
    found.then(|| lines.into_bytes())
}

/// Puts the files of a published version in `folder`. When there is no such folder, it is made
/// beside it, synced and renamed into place, so that it is there whole or not at all. A folder that
/// is there already gets each file by itself.
pub(super) fn install_version(folder: &Path, files: &[(&str, &[u8])]) -> Result<(), Refusal> {
    let Some(parent) = folder
        .parent()
        .filter(|_| matches!(folder.try_exists(), Ok(false)))
    else {
        return install(folder, files);
    };
    fs::create_dir_all(parent).map_err(|_| write_failed())?;
    let beside = parent.join(format!(".pull-{}", uuid::Uuid::new_v4()));
    let placed = install(&beside, files).and_then(|()| {
        if fs::rename(&beside, folder).is_ok() {
            sync_folder(parent);
            Ok(())
        } else {
            // Another command made it in the meantime.
            install(folder, files)
        }
    });
    let _ = fs::remove_dir_all(&beside);
    placed
}

fn write_failed() -> Refusal {
    Refusal::new(
        "CLY-SOURCE-PULL-WRITE-FAILED",
        "The manifest could not be written to the project. Check that the project folder is writable and has room.",
    )
}

/// Makes the renames of `folder` last through a stop of the machine, where the system can.
fn sync_folder(folder: &Path) {
    #[cfg(unix)]
    if let Ok(folder) = fs::File::open(folder) {
        let _ = folder.sync_all();
    }
    #[cfg(not(unix))]
    let _ = folder;
}

/// Writes every file to a temporary file in `folder`, and only when all are written and synced
/// renames each into place, in the order given (the manifest is last). An interrupted pull leaves
/// no truncated file; a failure removes the temporary files that remain.
pub(super) fn install(folder: &Path, files: &[(&str, &[u8])]) -> Result<(), Refusal> {
    fs::create_dir_all(folder).map_err(|_| write_failed())?;
    let token = uuid::Uuid::new_v4();
    let temporary = |name: &str| -> PathBuf { folder.join(format!(".clyote-pull-{token}-{name}")) };
    let cleanup = || {
        for (name, _) in files {
            let _ = fs::remove_file(temporary(name));
        }
    };
    for (name, bytes) in files {
        let written = fs::File::create(temporary(name)).and_then(|mut file| {
            file.write_all(bytes)?;
            file.sync_all()
        });
        if written.is_err() {
            cleanup();
            return Err(write_failed());
        }
    }
    for (name, _) in files {
        if fs::rename(temporary(name), folder.join(name)).is_err() {
            cleanup();
            return Err(write_failed());
        }
    }
    sync_folder(folder);
    Ok(())
}

/// Downloads `url` with the hardened client: HTTPS only (plain HTTP only for a loopback mirror
/// named by `CLYOTE_SOURCES_URL`), no redirect, no proxy, at most `limit` bytes.
#[cfg(feature = "http")]
pub(crate) fn download(
    url: &str,
    limit: usize,
    custom_mirror: bool,
) -> Result<Vec<u8>, FetchFault> {
    download_within(
        url,
        limit,
        custom_mirror,
        std::time::Duration::from_secs(30),
    )
}

/// [`download`] that gives up after `time`, the connection included.
#[cfg(feature = "http")]
pub(crate) fn download_within(
    url: &str,
    limit: usize,
    custom_mirror: bool,
    time: std::time::Duration,
) -> Result<Vec<u8>, FetchFault> {
    use std::io::Read;
    use std::time::Duration;
    let plain = url.starts_with("http://");
    if plain && !(custom_mirror && is_loopback(url)) {
        return Err(FetchFault::Unreachable);
    }
    let mut options = clyote_http::HardenedOptions::https();
    options.https_only = !plain;
    options.connect_timeout = Some(Duration::from_secs(10).min(time));
    options.never_retry = true;
    options.egress = Some(if custom_mirror {
        clyote_http::EgressPolicy::permissive()
    } else {
        clyote_http::EgressPolicy::strict(Vec::<String>::new())
    });
    let client =
        clyote_http::hardened_blocking_client(&options).map_err(|_| FetchFault::Unreachable)?;
    let response = client
        .get(url)
        .header("User-Agent", clyote_core::product::USER_AGENT)
        .timeout(time)
        .send()
        .map_err(|_| FetchFault::Unreachable)?;
    let status = response.status().as_u16();
    if status != 200 {
        return Err(FetchFault::Status(status));
    }
    let mut body = Vec::new();
    response
        .take(limit as u64 + 1)
        .read_to_end(&mut body)
        .map_err(|_| FetchFault::Unreachable)?;
    if body.len() > limit {
        return Err(FetchFault::TooLarge);
    }
    Ok(body)
}

/// Whether the host of a plain `http://` URL is this machine.
#[cfg(feature = "http")]
fn is_loopback(url: &str) -> bool {
    let rest = url.strip_prefix("http://").unwrap_or(url);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = match authority.rsplit_once(':') {
        Some((host, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => host,
        _ => authority,
    };
    matches!(host, "localhost" | "127.0.0.1" | "[::1]")
}

/// Runs `use_registry` with the address of the registry of this process and the client that reads
/// it: `CLYOTE_SOURCES_URL`, else the public repository.
pub(crate) fn with_registry<T>(use_registry: impl FnOnce(&str, &Fetch<'_>) -> T) -> T {
    let environment = std::env::var(SOURCES_URL).ok();
    let base = base_url(environment.as_deref());
    let custom = environment
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty());
    let fetch = move |url: &str, limit: usize| download(url, limit, custom);
    use_registry(&base, &fetch)
}

/// The event a failed pull writes to the log: the code, the id and the version asked for, and
/// never a URL, a path or a server's text.
pub(crate) fn failure_event(request: Option<&Request>, refusal: &Refusal) -> Value {
    json!({
        "severity": "ERROR",
        "message": "clyote_source_pull_failed",
        "code": refusal.code,
        "source_id": request.map(|request| request.id.as_str()),
        "source_version": request.and_then(|request| request.version).map(|version| version.to_string()),
    })
}

#[cfg(test)]
#[path = "../../tests/unit/commands/source_pull/tests.rs"]
mod tests;

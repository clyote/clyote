//! What writes and completes a source manifest: `create manifest`, `detect pagination` and
//! `infer schema`.
pub(crate) mod create;
pub(crate) mod detect_pagination;
pub(crate) mod edit;
pub(crate) mod import;
pub(crate) mod infer_schema;
pub(crate) mod look;
pub(crate) mod openapi;
pub(crate) mod records;
pub(crate) mod subject;

use crate::commands::pipeline::Problem;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use clyote_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits};
use serde_json::Value;

/// The exit of a manifest command: what it refused is printed, and nothing was written.
pub(super) fn finish(result: Result<(), String>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(message) => {
            eprintln!("{}", clyote_runtime::view::refusal(&message));
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The source side of the Pipeline a manifest command was given: the manifest file it names
/// (`manifests/<id>/manifest.yaml` of its bundle) and the merged pipeline the source loader takes.
/// The Pipeline is read as `validate` reads it, so a value a `config_schema` refuses stops the
/// command before anything is contacted.
pub(super) fn pipeline_manifest(pipeline: &Path) -> Result<(std::path::PathBuf, Value), String> {
    crate::register_for_validation().map_err(|failure| failure.to_string())?;
    clyote_core::read_pipeline_source(pipeline).map_err(|failure| failure.to_string())
}

/// Validate a serialized source manifest offline against the merged pipeline before writing or
/// printing. The text is held at the path of the manifest it came from, so that the files it names
/// are found beside it, and nothing is written.
pub(super) fn validate_manifest_offline(
    source_path: &Path,
    yaml_text: &str,
    pipeline: &Value,
) -> Result<(), String> {
    let _held =
        clyote_core::candidate::hold([(source_path.to_path_buf(), yaml_text.as_bytes().to_vec())]);
    let mut http = OfflineHttpPort;
    let mut secrets = OfflineSecretPort;
    let mut clock = clyote_core::execution::SystemClock::default();
    let limits = Limits::default();
    clyote_core::load_source_read_with_ports(
        source_path,
        pipeline.clone(),
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map(|_| ())
    .map_err(|failure| format!("CLY-MANIFEST-INVALID: {failure}"))
}

/// A published manifest stays as published: a change goes into one of your own. A command that
/// would write there says so before it reads the API.
pub(super) fn refuse_published(target: &Path) -> Result<(), String> {
    let absolute = std::path::absolute(target).unwrap_or_else(|_| target.to_owned());
    let Some(published) = clyote_core::official::of_file(&absolute) else {
        return Ok(());
    };
    Err(format!(
        "{}: {} is a published manifest and is not changed: run `{} create manifest my-{} --from {}`, then use that one.",
        clyote_core::official::EDITED,
        target.display(),
        clyote_core::product::command::CLI,
        published.id,
        published.key()
    ))
}

/// Write the updated manifest atomically in place (`write_in_place`), to `output`, or to stdout.
pub(super) fn write_or_print_manifest(
    source_path: &Path,
    output: Option<&Path>,
    write_in_place: bool,
    yaml_text: &str,
) -> Result<(), String> {
    let target = if write_in_place {
        Some(source_path)
    } else {
        output
    };
    let Some(target_path) = target else {
        clyote_runtime::out!("{yaml_text}");
        return Ok(());
    };
    refuse_published(target_path)?;
    let temp_path = stage_manifest(target_path, yaml_text)?;
    if std::fs::rename(&temp_path, target_path).is_err() {
        let _ = std::fs::remove_file(&temp_path);
        return Err("CLY-MANIFEST-WRITE-FAILED: unable to replace target manifest.".to_owned());
    }
    Ok(())
}

/// What `detect` or `infer` made of a manifest.
pub(super) struct Completed<'a> {
    /// What the file said.
    pub(super) before: &'a Value,
    /// What it says now.
    pub(super) after: &'a Value,
    /// Comment lines for a copy of the manifest; the file itself is not annotated.
    pub(super) header: &'a str,
    /// Sentences kept as comments at the top of the manifest, the file itself included.
    pub(super) notes: &'a [String],
    /// Whether `--plan` prints a manifest that has nothing added to it.
    pub(super) print_unchanged: bool,
}

/// What `detect` and `infer` keep of their work for the document of `--json`, which holds the
/// manifest instead of printing it.
#[derive(Default)]
pub(crate) struct Said {
    pub(super) manifest: std::path::PathBuf,
    pub(super) before: Value,
    pub(super) after: Value,
    /// The manifest as written, or as it would be.
    pub(super) content: String,
    /// The streams that failed while others were completed.
    pub(super) errors: Vec<String>,
}

/// Where `detect` and `infer` put the completed manifest: into the file it was read from, in the
/// file `out` names, or with `plan` on standard output. The file read is not touched when nothing
/// changed. The manifest is checked against `selected` first. `Ok` names the file written.
pub(super) fn write_completed(
    source_path: &Path,
    out: Option<std::path::PathBuf>,
    plan: bool,
    completed: Completed<'_>,
    selected: &Value,
    mut said: Option<&mut Said>,
) -> Result<Option<std::path::PathBuf>, String> {
    let Completed {
        before,
        after,
        header,
        notes,
        print_unchanged,
    } = completed;
    if let Some(said) = said.as_deref_mut() {
        said.manifest = source_path.to_path_buf();
        said.before = before.clone();
        said.after = after.clone();
    }
    let in_place = !plan && out.is_none();
    // A plan with nothing to add shows no manifest: the file says it already.
    let nothing = before == after && header.is_empty() && notes.is_empty();
    let unchanged = (in_place && before == after) || (plan && !print_unchanged && nothing);
    if unchanged && said.is_none() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(source_path)
        .map_err(|_| format!("{} could not be read again.", source_path.display()))?;
    if let Some(said) = said.as_deref_mut().filter(|_| unchanged) {
        said.content = text;
        return Ok(None);
    }
    let written = edit::rewrite(source_path, &text, before, after, in_place)?;
    if before != after {
        validate_manifest_offline(source_path, &written, selected)?;
    }
    let json = serde_json::from_str::<Value>(&written).is_ok();
    let written = if json {
        written
    } else if in_place {
        annotate(&written, notes)
    } else {
        format!("{header}{}", annotate(&written, notes))
    };
    if let Some(said) = said.as_deref_mut() {
        said.content.clone_from(&written);
    }
    // With `--json` a plan prints nothing of its own: the document holds the manifest.
    if !(plan && said.is_some()) {
        write_or_print_manifest(source_path, out.as_deref(), in_place, &written)?;
    }
    Ok((!plan).then(|| out.unwrap_or_else(|| source_path.to_path_buf())))
}

/// `text`, a YAML manifest, with each of `notes` as a comment line after the comments it starts
/// with, unless the file says it already.
fn annotate(text: &str, notes: &[String]) -> String {
    let at: usize = text
        .split_inclusive('\n')
        .take_while(|line| line.starts_with('#'))
        .map(str::len)
        .sum();
    let (head, rest) = text.split_at(at);
    let mut out = head.to_owned();
    for note in notes {
        let line = format!("# {note}\n");
        if !text.contains(&line) {
            out.push_str(&line);
        }
    }
    out.push_str(rest);
    out
}

/// The refusal of `--stream` on a stream that declares `what` already.
pub(super) fn already_declared(stream: &str, what: &str) -> String {
    Problem::new(
        "CLY-MANIFEST-STREAM-DECLARED",
        "source",
        "/streams",
        format!(
            "Stream `{stream}` already declares {what}; nothing was written. Give --force to replace it."
        ),
    )
    .text()
}

/// The last line of `detect` and `infer`: the file written, or that nothing was.
pub(super) fn say_written(written: Option<std::path::PathBuf>) {
    match written {
        Some(path) => {
            let shown = clyote_core::home::shown(&path);
            clyote_runtime::view::step("Wrote", &shown, "", &format!("Wrote {shown}"));
        }
        None => eprintln!("Nothing was written."),
    }
}

/// The end of `detect` and `infer` with `--json`: one document on standard output, or the refusal
/// as JSON on standard error. `found` says of one stream what the manifest holds of it now and
/// whether the command added it.
pub(super) fn finish_json(
    result: Result<Option<std::path::PathBuf>, String>,
    said: &Said,
    stream: Option<&str>,
    plan: bool,
    found: impl Fn(&Value, &Value) -> Value,
) -> ExitCode {
    let written = match result {
        Ok(written) => written,
        Err(message) => {
            eprintln!("{}", refusal_as_json(&message));
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let declared = stream
        .and_then(|stream| locate_streams(&said.after, stream).ok())
        .unwrap_or_else(|| every_declared_stream(&said.after));
    let streams: Vec<Value> = declared
        .into_iter()
        .map(|(namespace, name, position)| {
            let mut entry = found(
                stream_at(&said.before, position),
                stream_at(&said.after, position),
            );
            entry["name"] = Value::from(name);
            if let Some(namespace) = namespace {
                entry["namespace"] = Value::from(namespace);
            }
            entry
        })
        .collect();
    let mut document = serde_json::json!({
        "schema_version": 1,
        "status": "ok",
        "manifest": said.manifest.display().to_string(),
        "written": written.map(|path| path.display().to_string()),
        "streams": streams,
        "content": said.content,
    });
    if plan {
        document["plan"] = Value::from(true);
    }
    if !said.errors.is_empty() {
        document["errors"] = Value::from(said.errors.clone());
    }
    clyote_runtime::outln!(
        "{}",
        serde_json::to_string_pretty(&document).expect("a report serializes")
    );
    ExitCode::from(EXIT_SUCCESS)
}

/// A refusal of a manifest command as `--json` writes it: the list of diagnostics other commands
/// write for a text that begins with a code, and a `status` of `error` for a sentence alone. A text
/// that is JSON already is left as it is.
pub(super) fn refusal_as_json(message: &str) -> String {
    if serde_json::from_str::<Value>(message).is_ok() {
        return message.to_owned();
    }
    let code = message.split([' ', ':']).next().filter(|code| {
        clyote_core::product::diagnostic::has_prefix(code)
            && code
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '-')
    });
    let Some(code) = code else {
        return serde_json::json!({"status": "error", "message": message}).to_string();
    };
    let mut rest = message[code.len()..].trim_start_matches(':').trim();
    let mut found = serde_json::json!({"code": code});
    if let Some((document, after)) = rest
        .strip_prefix('[')
        .and_then(|after| after.split_once(']'))
    {
        found["document"] = Value::from(document);
        rest = after.trim();
    }
    if let Some((before, path)) = rest.rsplit_once(" at /")
        && !path.contains(char::is_whitespace)
    {
        found["path"] = Value::from(format!("/{path}"));
        rest = before;
    }
    found["message"] = Value::from(rest);
    Value::Array(vec![found]).to_string()
}

/// Why a manifest was not published to a path that must not be replaced.
pub(super) enum PublishFailure {
    /// Something already holds the path; nothing was written.
    Exists,
    /// The write failed, with its diagnostic.
    Failed(String),
}

/// Publish `yaml_text` at `target_path` unless something holds the path, in one step that fails
/// when the path is taken: a caller that races another, or an editor that created the file in the
/// meantime, is refused and never replaced. The content is complete before it appears.
pub(super) fn publish_manifest_without_replacing(
    target_path: &Path,
    yaml_text: &str,
) -> Result<(), PublishFailure> {
    let temp_path = stage_manifest(target_path, yaml_text).map_err(PublishFailure::Failed)?;
    // A hard link is created only when the path is free, and the content is whole at once.
    let linked = std::fs::hard_link(&temp_path, target_path);
    let _ = std::fs::remove_file(&temp_path);
    match linked {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(PublishFailure::Exists)
        }
        // A file system without hard links: create the file exclusively and write it.
        Err(_) => {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(target_path)
                .map_err(|error| {
                    if error.kind() == std::io::ErrorKind::AlreadyExists {
                        PublishFailure::Exists
                    } else {
                        PublishFailure::Failed(
                            "CLY-MANIFEST-WRITE-FAILED: unable to create the manifest.".to_owned(),
                        )
                    }
                })?;
            if file.write_all(yaml_text.as_bytes()).is_err() {
                drop(file);
                let _ = std::fs::remove_file(target_path);
                return Err(PublishFailure::Failed(
                    "CLY-MANIFEST-WRITE-FAILED: unable to write the manifest.".to_owned(),
                ));
            }
            Ok(())
        }
    }
}

/// The directory of `target_path` created, and the manifest written beside it as a temporary file.
fn stage_manifest(target_path: &Path, yaml_text: &str) -> Result<std::path::PathBuf, String> {
    let parent = target_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|_| "CLY-MANIFEST-WRITE-FAILED: unable to create output directory.".to_owned())?;
    let temp_path = parent.join(format!(".clyote-manifest-{}.tmp", uuid::Uuid::new_v4()));
    std::fs::write(&temp_path, yaml_text.as_bytes())
        .map_err(|_| "CLY-MANIFEST-WRITE-FAILED: unable to write temporary manifest.".to_owned())?;
    Ok(temp_path)
}

/// A declared stream: its namespace, its name and its position in `streams`.
pub(super) type DeclaredStream = (Option<String>, String, usize);

/// Every declared stream that has a name.
pub(super) fn every_declared_stream(manifest: &Value) -> Vec<DeclaredStream> {
    manifest["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(position, stream)| {
            let stream = resolve_local_ref(manifest, stream);
            let namespace = stream["namespace"].as_str().map(str::to_owned);
            Some((namespace, stream["name"].as_str()?.to_owned(), position))
        })
        .collect()
}

/// The declared streams `target` names: `NAME`, or `NAMESPACE/NAME` as `clyote sample --all --stream`
/// writes it. Each is its namespace, its name and its position in `streams`. A name that streams
/// of several namespaces share names all of them.
pub(super) fn locate_streams(
    manifest: &Value,
    target: &str,
) -> Result<Vec<DeclaredStream>, String> {
    let streams = manifest
        .get("streams")
        .and_then(Value::as_array)
        .ok_or_else(|| "CLY-MANIFEST-INVALID: manifest must contain a streams array.".to_owned())?;
    let declared = |namespace: Option<&str>, name: &str| {
        streams
            .iter()
            .enumerate()
            .filter_map(|(position, stream)| {
                let stream = resolve_local_ref(manifest, stream);
                let own = stream.get("namespace").and_then(Value::as_str);
                (stream.get("name").and_then(Value::as_str) == Some(name)
                    && namespace.is_none_or(|wanted| own == Some(wanted)))
                .then(|| (own.map(str::to_owned), name.to_owned(), position))
            })
            .collect::<Vec<_>>()
    };
    let mut found = declared(None, target);
    if found.is_empty()
        && let Some((namespace, name)) = target.split_once('/')
    {
        found = declared(Some(namespace), name);
    }
    if found.is_empty() {
        return Err(format!(
            "CLY-MANIFEST-STREAM-NOT-FOUND: stream '{target}' is not declared in the manifest."
        ));
    }
    Ok(found)
}

/// The one declared stream `target` names, or why it is none or several.
pub(super) fn locate_stream(manifest: &Value, target: &str) -> Result<DeclaredStream, String> {
    let mut found = locate_streams(manifest, target)?;
    if found.len() > 1 {
        let several = found
            .iter()
            .map(|(namespace, name, _)| match namespace {
                Some(namespace) => format!("{namespace}/{name}"),
                None => name.clone(),
            })
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "CLY-MANIFEST-STREAM-AMBIGUOUS: stream '{target}' is declared in several namespaces; name one of: {several}."
        ));
    }
    Ok(found.remove(0))
}

/// Resolve a local `#/definitions/<name>` reference inside a manifest JSON value.
pub(super) fn resolve_local_ref<'a>(root: &'a Value, node: &'a Value) -> &'a Value {
    let mut current = node;
    for _ in 0..16 {
        let Some(ref_str) = current.get("$ref").and_then(Value::as_str) else {
            return current;
        };
        let Some(pointer) = ref_str.strip_prefix('#') else {
            return current;
        };
        let Some(target) = root.pointer(pointer) else {
            return current;
        };
        current = target;
    }
    current
}

/// The declared stream at `position`, its `$ref` followed.
pub(super) fn stream_at(manifest: &Value, position: usize) -> &Value {
    resolve_local_ref(manifest, &manifest["streams"][position])
}

struct OfflineHttpPort;

impl HttpPort for OfflineHttpPort {
    fn send(
        &mut self,
        _request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

struct OfflineSecretPort;

impl clyote_core::execution::SecretPort for OfflineSecretPort {
    fn access(
        &mut self,
        _reference: &str,
        _timeout: Duration,
    ) -> Result<clyote_core::execution::SecretValue, ExecutionError> {
        Err(ExecutionError::Configuration)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/manifest/tests.rs"]
mod tests;

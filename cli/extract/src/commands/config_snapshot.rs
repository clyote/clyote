//! Bounded, private snapshots of bucket-hosted pipeline documents: `gs://`, `s3://` and `az://`.
use clyote_core::official::{self, SourceName};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use serde_json::Value;

const MAX_BYTES: usize = 16 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(30);

/// Why a bucket-hosted configuration was refused: a reason in text, or a destination type that no
/// command can run from a bucket.
#[derive(Debug)]
pub(super) enum Refusal {
    Reason(&'static str),
    DestinationType(String),
}

impl From<&'static str> for Refusal {
    fn from(reason: &'static str) -> Self {
        Self::Reason(reason)
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reason(reason) => f.write_str(reason),
            Self::DestinationType(destination_type) => {
                let mut refusal = super::destination_type_refusal(destination_type);
                if clyote_core::destinations::keeps_control_on_this_machine(destination_type) {
                    refusal["reason"] = "a Pipeline read from a bucket cannot name a destination that writes to this machine's disk".into();
                }
                f.write_str(&clyote_core::diagnostic_registry::with_hint(refusal).to_string())
            }
        }
    }
}

/// A private directory retained for as long as the service or run uses its files.
pub(super) struct Snapshot {
    root: PathBuf,
    pub(super) pipeline: PathBuf,
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn digest_matches(bytes: &[u8], pin: Option<&str>) -> bool {
    let actual = clyote_core::digest::sha256_hex(bytes);
    super::pipeline_digest_matches(&actual, pin)
}

/// Check the manifest a local Pipeline names too, after offline loading and before dynamic
/// discovery: `CLYOTE_MANIFEST_SHA256`, when set, is the digest of the manifest bytes.
pub(super) fn local_manifest_pin_matches(manifest: &[u8]) -> bool {
    local_manifest_pin_matches_with(
        manifest,
        std::env::var(clyote_core::product::env::MANIFEST_SHA256)
            .ok()
            .as_deref(),
    )
}

fn local_manifest_pin_matches_with(manifest: &[u8], pin: Option<&str>) -> bool {
    pin.is_none_or(|pin| digest_matches(manifest, Some(pin)))
}

fn parse(bytes: &[u8]) -> Result<Value, &'static str> {
    if bytes.len() > MAX_BYTES {
        return Err("configuration object exceeds 16 MiB");
    }
    let mut document =
        clyote_core::parse_config_yaml(bytes).map_err(|_| "invalid configuration document")?;
    // The checks below read the Pipeline's keys, which it may write under `extract`.
    clyote_core::documents::lift_extract(&mut document)
        .map_err(|_| "the pipeline's extract block is not valid; validate the file to see why")?;
    Ok(document)
}

/// The object of a Pipeline under `_clyote/config/pipelines/`, with `.` and `..` resolved; a
/// name that leaves that folder, or is the folder itself, is refused.
fn normalize(object: &str) -> Result<PathBuf, &'static str> {
    if object.contains('\\') || object.contains(':') {
        return Err("invalid configuration object link");
    }
    let mut result = PathBuf::new();
    for component in Path::new(object).components() {
        match component {
            Component::Normal(name) => result.push(name),
            Component::ParentDir if result.pop() => (),
            _ => return Err("invalid configuration object link"),
        }
    }
    let config_root = clyote_core::commit::hidden_area::config_root("");
    let root = Path::new(&config_root).join(super::config_dir::PIPELINES);
    if !result
        .strip_prefix(&root)
        .is_ok_and(|relative| !relative.as_os_str().is_empty())
    {
        return Err("configuration object link is outside its permitted prefix");
    }
    Ok(result)
}

/// The schemes of a Pipeline kept in a bucket.
const SCHEMES: [&str; 3] = ["gs", "s3", "az"];

/// The address of a Pipeline in a bucket.
struct Address {
    scheme: &'static str,
    bucket: String,
    object: PathBuf,
}

/// Reads a bucket address; `None` is a local path. An address names a bucket and an object and
/// nothing else, so no credential is ever written in one.
fn uri(path: &Path) -> Result<Option<Address>, &'static str> {
    let text = path.to_str().ok_or("invalid pipeline URI")?;
    let Some((scheme, rest)) = SCHEMES.into_iter().find_map(|scheme| {
        let rest = text.strip_prefix(scheme)?.strip_prefix("://")?;
        Some((scheme, rest))
    }) else {
        return Ok(None);
    };
    // A query or a fragment is how a signature or a token travels in a URL.
    if scheme != "gs" && rest.contains(['?', '#']) {
        return Err(
            "a configuration address names a bucket and an object only; credentials come from the environment",
        );
    }
    let (bucket, object) = rest.split_once('/').ok_or("invalid pipeline URI")?;
    if bucket.is_empty()
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err("invalid pipeline bucket");
    }
    Ok(Some(Address {
        scheme,
        bucket: bucket.to_owned(),
        object: normalize(object)?,
    }))
}

fn build<F>(
    path: &Path,
    pipeline_pin: Option<&str>,
    manifest_pin: Option<&str>,
    mut read: F,
) -> Result<Option<Snapshot>, Refusal>
where
    F: FnMut(&str, &str) -> Result<Vec<u8>, &'static str>,
{
    let Some(Address {
        scheme,
        bucket,
        object: pipeline_path,
    }) = uri(path)?
    else {
        return Ok(None);
    };
    let fetch = |read: &mut F, object: &Path| -> Result<Vec<u8>, &'static str> {
        let name = object.to_str().ok_or("invalid configuration object link")?;
        let bytes = read(&bucket, name)?;
        if bytes.len() > MAX_BYTES {
            return Err("configuration object exceeds 16 MiB");
        }
        Ok(bytes)
    };
    let pipeline_bytes = fetch(&mut read, &pipeline_path)?;
    if !digest_matches(&pipeline_bytes, pipeline_pin) {
        return Err("CLYOTE_PIPELINE_CONFIG_SHA256 does not match the pipeline bytes".into());
    }
    let pipeline = parse(&pipeline_bytes)?;
    local_files_are_here(&pipeline)?;
    let mut documents = vec![(pipeline_path.clone(), pipeline_bytes)];
    documents.extend(blocks_documents(
        &pipeline,
        &pipeline_path,
        manifest_pin,
        |object| fetch(&mut read, object),
    )?);
    for object in stage_files(&pipeline, &pipeline_path)? {
        let bytes = fetch(&mut read, &object)?;
        documents.push((object, bytes));
    }
    // A token limit that only the file may hold, for a Pipeline that calls a model.
    let needs_limit =
        !clyote_core::transform::stages(&pipeline, clyote_core::transform::Tool::Enrich).is_empty()
            && std::env::var_os(clyote_core::product::env::TOKEN_LIMIT)
                .is_none_or(|limit| limit.is_empty());
    documents.extend(shared_settings(
        scheme,
        &bucket,
        &pipeline_path,
        needs_limit,
        &mut read,
    )?);
    documents.extend(published_lock(
        scheme,
        &bucket,
        &pipeline,
        &pipeline_path,
        &mut read,
    )?);
    write_snapshot(documents, pipeline_path).map(Some)
}

/// The folder of the bundle that holds the Pipeline object: the parent of the nearest `pipelines`
/// folder above it.
fn bundle_of(pipeline_path: &Path) -> Result<&Path, &'static str> {
    pipeline_path
        .parent()
        .and_then(|directory| {
            directory.ancestors().find(|directory| {
                directory
                    .file_name()
                    .is_some_and(|name| name == "pipelines")
            })
        })
        .and_then(Path::parent)
        .ok_or("pipeline must be stored in a pipelines folder of its bundle")
}

/// The refusal of a run that would lose the token limit of a file it may not read.
const LIMIT_UNREADABLE: &str = "access to the bundle's settings.yaml was denied, and a token \
    limit of the file would be lost. A role without s3:ListBucket gets this for a file that is not \
    there: give it s3:ListBucket on the bucket and s3:GetObject on the bundle.";

/// The `settings.yaml` of the bundle, when it has one. With `needs_limit`, the run goes on only
/// when the file is read or known to be absent.
fn shared_settings(
    scheme: &str,
    bucket: &str,
    pipeline_path: &Path,
    needs_limit: bool,
    read: &mut impl FnMut(&str, &str) -> Result<Vec<u8>, &'static str>,
) -> Result<Option<(PathBuf, Vec<u8>)>, &'static str> {
    let object = bundle_of(pipeline_path)?.join(clyote_core::settings::FILE);
    let name = object.to_str().ok_or("invalid configuration object link")?;
    match read(bucket, name) {
        Ok(bytes) if bytes.len() > MAX_BYTES => Err("configuration object exceeds 16 MiB"),
        Ok(bytes) => Ok(Some((object, bytes))),
        Err(clyote_destinations::CONFIG_NOT_FOUND) => Ok(None),
        // Amazon S3 answers "access denied", not "not found", to a role without s3:ListBucket.
        // A Pipeline whose records would move without the file is still refused.
        Err(clyote_destinations::CONFIG_ACCESS_DENIED) if scheme == "s3" => {
            if needs_limit {
                eprintln!(
                    "{}: the Pipeline has an enrich stage and {} is not set. Set it to go on \
                     without the file.",
                    clyote_core::product::command::CLI,
                    clyote_core::product::env::TOKEN_LIMIT
                );
                return Err(LIMIT_UNREADABLE);
            }
            eprintln!(
                "{}: access to s3://{bucket}/{name} was denied, so it is not applied. A role without s3:ListBucket gets this for a file that is not there.",
                clyote_core::product::command::CLI
            );
            Ok(None)
        }
        Err(reason) => Err(reason),
    }
}

/// The `product.lock` of the bundle of a Pipeline that names a published source, when the bucket
/// holds one: the digests the version is held to beside those of its own record.
fn published_lock(
    scheme: &str,
    bucket: &str,
    pipeline: &Value,
    pipeline_path: &Path,
    read: &mut impl FnMut(&str, &str) -> Result<Vec<u8>, &'static str>,
) -> Result<Option<(PathBuf, Vec<u8>)>, &'static str> {
    let named = pipeline["source"]["manifest"]
        .as_str()
        .map(official::source_name);
    if !matches!(named, Some(SourceName::Official(_))) {
        return Ok(None);
    }
    let object = bundle_of(pipeline_path)?.join(official::LOCK_FILE);
    let name = object.to_str().ok_or("invalid configuration object link")?;
    match read(bucket, name) {
        Ok(bytes) if bytes.len() > MAX_BYTES => Err("configuration object exceeds 16 MiB"),
        Ok(bytes) => Ok(Some((object, bytes))),
        Err(clyote_destinations::CONFIG_NOT_FOUND) => Ok(None),
        // What S3 answers for a file that is not there to a role without s3:ListBucket.
        Err(clyote_destinations::CONFIG_ACCESS_DENIED) if scheme == "s3" => Ok(None),
        Err(reason) => Err(reason),
    }
}

/// The one path of this machine a bucket Pipeline may name is the source's `network.extra_ca_file`,
/// as an image or a mounted volume holds it. It is never fetched from the bucket, so a file that is
/// not here is refused now, with that said, rather than as a source that cannot be configured.
fn local_files_are_here(pipeline: &Value) -> Result<(), &'static str> {
    let settings = clyote_core::TransportSettings::from_pipeline(&pipeline["source"]);
    if settings.extra_ca_file.is_some_and(|file| !file.is_file()) {
        return Err(
            "the source's network.extra_ca_file is read from this machine, not from the bucket, and no file is there",
        );
    }
    Ok(())
}

/// The SQL files of the Pipeline's transform stages, beside the Pipeline object: `run` and
/// `serve` run those stages, so their files come with the Pipeline.
fn stage_files(pipeline: &Value, pipeline_path: &Path) -> Result<Vec<PathBuf>, &'static str> {
    let folder = pipeline_path
        .parent()
        .ok_or("invalid configuration object link")?;
    let mut files = Vec::new();
    for stage in clyote_core::transform::stages(pipeline, clyote_core::transform::Tool::Transform) {
        let outputs = stage.value.get("outputs").and_then(Value::as_object);
        for output in outputs.into_iter().flat_map(|outputs| outputs.values()) {
            let Some(sql) = output.get("sql").and_then(Value::as_str) else {
                continue;
            };
            let relative = Path::new(sql);
            if sql.contains('\\')
                || !relative
                    .components()
                    .all(|part| matches!(part, Component::Normal(_)))
            {
                return Err("a stage's sql is a relative path beside the Pipeline, without ..");
            }
            let object = folder.join(relative);
            if !files.contains(&object) {
                files.push(object);
            }
        }
    }
    Ok(files)
}

/// Whether a Pipeline read from a bucket can run into this destination: its control store opens
/// for `run`, `serve` and the readiness check, and nothing it writes is a file of this machine. The
/// control store is the destination's own, or the one the `control` block of its `config` names. A
/// type this build does not hold passes here: loading the Pipeline refuses it and names the feature.
fn destination_is_served(connector: &str, block: &Value) -> Result<(), Refusal> {
    use clyote_core::destinations as registry;
    crate::register_destinations()?;
    if registry::registered(connector).is_none() {
        return Ok(());
    }
    let refused = || Refusal::DestinationType(connector.to_owned());
    if registry::keeps_control_on_this_machine(connector) {
        return Err(refused());
    }
    if registry::supports_control_store(connector) {
        return Ok(());
    }
    let control = block["config"][registry::CONTROL_FIELD]["type"]
        .as_str()
        .ok_or_else(refused)?;
    if registry::keeps_control_on_this_machine(control) {
        return Err(Refusal::Reason(
            "a Pipeline read from a bucket cannot keep its control records on this machine's disk: control.type names a local store",
        ));
    }
    Ok(())
}

/// The objects a Pipeline with `source` and `destination` blocks needs besides itself: its source
/// manifest, at `<bundle>/manifests/<id>/manifest.yaml`, where the bundle is the parent of the
/// nearest `pipelines` folder above the Pipeline object; of a published source, the record of the
/// version and every file it lists. The destination manifest is compiled into the binary, so
/// nothing is fetched for it; [`destination_is_served`] says which are accepted.
fn blocks_documents(
    pipeline: &Value,
    pipeline_path: &Path,
    manifest_pin: Option<&str>,
    mut fetch: impl FnMut(&Path) -> Result<Vec<u8>, &'static str>,
) -> Result<Vec<(PathBuf, Vec<u8>)>, Refusal> {
    let block_id = |block: &str| {
        pipeline
            .get(block)
            .and_then(|value| value.get("manifest"))
            .and_then(Value::as_str)
            .filter(|id| {
                clyote_core::valid_document_id(id)
                    || block == "source"
                        && matches!(official::source_name(id), SourceName::Official(_))
            })
            .ok_or(match block {
                "source" => "pipeline source must name a manifest by id",
                _ => "pipeline destination must name a manifest by id",
            })
    };
    let destination_id = block_id("destination")?;
    let connector = clyote_core::destinations::catalog_entry(destination_id)
        .ok_or("pipeline destination names no destination manifest of this binary")?
        .connector;
    // Refused before anything else is fetched.
    destination_is_served(&connector, &pipeline["destination"])?;
    let source_id = block_id("source")?;
    let bundle = bundle_of(pipeline_path)?;
    let published = match official::source_name(source_id) {
        SourceName::Official(published) => Some(published),
        _ => None,
    };
    let object = published.as_ref().map_or_else(
        || {
            bundle
                .join("manifests")
                .join(source_id)
                .join("manifest.yaml")
        },
        |published| bundle.join(published.manifest()),
    );
    let bytes = fetch(&object)?;
    if !digest_matches(&bytes, manifest_pin) {
        return Err("CLYOTE_MANIFEST_SHA256 does not match the manifest bytes".into());
    }
    let mut documents = vec![(object.clone(), bytes)];
    // A published version is checked against the record beside it, and is every file the record
    // lists.
    if let Some(published) = &published {
        let record = object.with_file_name(official::RECORD_FILE);
        let bytes = fetch(&record)?;
        let listed = official::record_files(&bytes, published)
            .ok_or("the registry.json of the published manifest does not list its version")?;
        documents.push((record, bytes));
        for (name, _) in listed.iter().filter(|(name, _)| name != "manifest.yaml") {
            let file = object.with_file_name(name);
            let bytes = fetch(&file)?;
            documents.push((file, bytes));
        }
    }
    Ok(documents)
}

/// Writes the fetched objects under a private directory, read-only, and returns it.
fn write_snapshot(
    documents: Vec<(PathBuf, Vec<u8>)>,
    pipeline_path: PathBuf,
) -> Result<Snapshot, Refusal> {
    let root = std::env::temp_dir().join(format!("clyote-config-{}", uuid::Uuid::new_v4()));
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(&root)
        .map_err(|_| "cannot create private configuration snapshot")?;
    let snapshot = Snapshot {
        pipeline: root.join(pipeline_path),
        root,
    };
    for (object, bytes) in documents {
        let file = snapshot.root.join(object);
        std::fs::create_dir_all(file.parent().ok_or("invalid configuration object")?)
            .map_err(|_| "cannot create configuration snapshot")?;
        std::fs::write(&file, bytes).map_err(|_| "cannot write configuration snapshot")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o400))
                .map_err(|_| "cannot protect configuration snapshot")?;
        }
    }
    Ok(snapshot)
}

pub(super) fn load(path: &Path) -> Result<Option<Snapshot>, Refusal> {
    let Some(address) = uri(path)? else {
        return Ok(None);
    };
    // What a bucket holds is what was published: nothing is added to it from a registry, by this
    // process or by a child it starts.
    official::never_download();
    let mut read = clyote_destinations::open_config_bucket(
        address.scheme,
        &address.bucket,
        MAX_BYTES,
        TIMEOUT,
    )?;
    build(
        path,
        std::env::var(clyote_core::product::env::PIPELINE_CONFIG_SHA256)
            .ok()
            .as_deref(),
        std::env::var(clyote_core::product::env::MANIFEST_SHA256)
            .ok()
            .as_deref(),
        |_, object| read(object),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const PIPELINE_KEY: &str = "_clyote/config/pipelines/pokeapi.yaml";
    const MANIFEST_KEY: &str = "_clyote/config/manifests/pokeapi/manifest.yaml";

    /// A Pipeline with blocks: its source manifest is fetched by id from `manifests/<id>/`, and the
    /// destination manifest, compiled into the binary, is not fetched at all.
    fn blocks_fixture(destination: &str) -> BTreeMap<String, Vec<u8>> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let pipeline = serde_json::json!({
            "api_version": "clyote/v1",
            "kind": "pipeline",
            "id": "pokeapi-example",
            "source": {"manifest": "pokeapi", "config": {"page_size": 200}},
            "destination": {
                "manifest": destination,
                "config": {"bucket": "example", "format": "parquet"},
            },
            "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}],
            "output": {"prefix": "pokeapi/", "write_mode": "overwrite"},
        });
        BTreeMap::from([
            (
                "_clyote/config/pipelines/pokeapi.yaml".into(),
                serde_json::to_vec(&pipeline).unwrap(),
            ),
            (
                "_clyote/config/manifests/pokeapi/manifest.yaml".into(),
                std::fs::read(
                    root.join("core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"),
                )
                .unwrap(),
            ),
        ])
    }

    fn snapshot(
        objects: &BTreeMap<String, Vec<u8>>,
        pipeline_pin: Option<&str>,
        manifest_pin: Option<&str>,
    ) -> Result<Snapshot, Refusal> {
        build(
            Path::new("gs://example/_clyote/config/pipelines/pokeapi.yaml"),
            pipeline_pin,
            manifest_pin,
            |bucket, object| {
                assert_eq!(bucket, "example");
                objects
                    .get(object)
                    .cloned()
                    .ok_or(clyote_destinations::CONFIG_NOT_FOUND)
            },
        )?
        .ok_or(Refusal::Reason("missing snapshot"))
    }

    /// A published source comes with every file its record lists and with `product.lock`, so
    /// that the version in the snapshot is whole and nothing is left to download.
    #[test]
    fn a_published_source_is_fetched_whole_with_the_lock() {
        let published = official::Official {
            id: "pokeapi".into(),
            version: "0.1.0".into(),
        };
        let mut objects = blocks_fixture("gcs");
        let manifest = objects.remove(MANIFEST_KEY).unwrap();
        let mut pipeline: Value = serde_json::from_slice(&objects[PIPELINE_KEY]).unwrap();
        pipeline["source"]["manifest"] = published.key().into();
        objects.insert(PIPELINE_KEY.into(), serde_json::to_vec(&pipeline).unwrap());
        let file = |name: &str, bytes: &[u8]| {
            serde_json::json!({
                "path": format!("pokeapi/0.1.0/{name}"),
                "sha256": clyote_core::digest::sha256_hex(bytes),
            })
        };
        let record = serde_json::json!({"schema_version": 1, "sources": {"pokeapi": {
            "versions": [{"version": "0.1.0", "files": [
                file("manifest.yaml", &manifest),
                file("pokeapi.pb", b"descriptor"),
            ]}],
        }}});
        let lock = serde_json::json!({"manifests": {
            published.key(): clyote_core::digest::sha256_hex(&manifest),
        }});
        let folder = format!("_clyote/config/{}", published.folder());
        objects.insert(format!("{folder}/manifest.yaml"), manifest);
        objects.insert(format!("{folder}/pokeapi.pb"), b"descriptor".to_vec());
        objects.insert(
            format!("{folder}/registry.json"),
            serde_json::to_vec(&record).unwrap(),
        );
        objects.insert(
            "_clyote/config/product.lock".into(),
            serde_json::to_vec(&lock).unwrap(),
        );

        let taken = snapshot(&objects, None, None).unwrap();
        let bundle = taken.root.join("_clyote/config");
        assert!(official::held(&bundle, &published));
        official::verify(&bundle, &published).unwrap();
        assert_eq!(
            official::locked(&bundle, &published),
            lock["manifests"][published.key()]
                .as_str()
                .map(str::to_owned)
        );

        // A file the record lists and the bucket lacks refuses the run before anything starts.
        objects.remove(&format!("{folder}/pokeapi.pb"));
        assert!(snapshot(&objects, None, None).is_err());
    }

    /// The same Pipeline with the extraction's keys under `extract`.
    fn extract_fixture(destination: &str) -> BTreeMap<String, Vec<u8>> {
        let mut objects = blocks_fixture(destination);
        let mut pipeline: Value = serde_json::from_slice(&objects[PIPELINE_KEY]).unwrap();
        let map = pipeline.as_object_mut().unwrap();
        let mut extract = serde_json::Map::new();
        for key in ["source", "destination", "streams", "output"] {
            extract.insert(key.to_owned(), map.remove(key).unwrap());
        }
        map.insert("extract".to_owned(), Value::Object(extract));
        objects.insert(PIPELINE_KEY.into(), serde_json::to_vec(&pipeline).unwrap());
        objects
    }

    #[test]
    fn a_pipeline_with_an_extract_block_is_checked_as_the_older_form_is() {
        let Err(refusal) = snapshot(&extract_fixture("devnull"), None, None) else {
            panic!("a devnull destination under extract was accepted");
        };
        assert!(matches!(&refusal, Refusal::DestinationType(t) if t == "devnull"));
        let objects = extract_fixture("gcs");
        let manifest_pin = clyote_core::digest::sha256_hex(&objects[MANIFEST_KEY]);
        assert!(snapshot(&objects, None, Some("bad")).is_err());
        let saved = snapshot(&objects, None, Some(&manifest_pin)).unwrap();
        assert_eq!(
            std::fs::read(&saved.pipeline).unwrap(),
            objects[PIPELINE_KEY]
        );
    }

    #[test]
    fn a_destination_type_without_a_control_store_is_refused() {
        let objects = blocks_fixture("devnull");
        let Err(refusal) = snapshot(&objects, None, None) else {
            panic!("a devnull destination was accepted from a bucket");
        };
        assert!(matches!(&refusal, Refusal::DestinationType(t) if t == "devnull"));
        let text = refusal.to_string();
        assert!(
            text.contains("CLY-DESTINATION-OPERATION-UNSUPPORTED"),
            "{text}"
        );
        assert!(text.contains("\"destination_type\":\"devnull\""), "{text}");
    }

    #[test]
    fn pins_are_checked_and_snapshot_survives_bucket_mutation() {
        let mut objects = blocks_fixture("gcs");
        let pipeline_pin = clyote_core::digest::sha256_hex(&objects[PIPELINE_KEY]);
        let manifest_pin = clyote_core::digest::sha256_hex(&objects[MANIFEST_KEY]);
        let mut reads = Vec::new();
        let error = build(
            Path::new("gs://example/_clyote/config/pipelines/pokeapi.yaml"),
            Some("bad"),
            None,
            |_, object| {
                reads.push(object.to_owned());
                objects
                    .get(object)
                    .cloned()
                    .ok_or(clyote_destinations::CONFIG_NOT_FOUND)
            },
        );
        assert!(error.is_err());
        assert_eq!(reads, [PIPELINE_KEY]);
        assert!(snapshot(&objects, Some(&pipeline_pin), Some("bad")).is_err());
        let saved = snapshot(&objects, Some(&pipeline_pin), Some(&manifest_pin)).unwrap();
        let before = std::fs::read(&saved.pipeline).unwrap();
        objects.insert(PIPELINE_KEY.into(), b"changed".to_vec());
        assert_eq!(std::fs::read(&saved.pipeline).unwrap(), before);
        let root = saved.root.clone();
        drop(saved);
        assert!(!root.exists());
    }

    #[cfg(all(feature = "gcs", feature = "http"))]
    #[test]
    fn local_and_bucket_manifest_bytes_have_identical_identity() {
        crate::register_destinations().unwrap();
        let objects = blocks_fixture("gcs");
        let bucket_snapshot = snapshot(&objects, None, None).unwrap();
        let local = snapshot(&objects, None, None).unwrap();
        let from_bucket = clyote_core::load_pipeline(
            &bucket_snapshot.pipeline,
            clyote_core::LoadScope::All,
            None,
        )
        .unwrap();
        let from_local =
            clyote_core::load_pipeline(&local.pipeline, clyote_core::LoadScope::All, None).unwrap();
        let image_source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml");
        assert_eq!(
            from_bucket.source_bytes,
            std::fs::read(image_source).unwrap()
        );
        assert_eq!(
            from_bucket.report.source_sha256,
            from_local.report.source_sha256
        );
        assert_eq!(
            from_bucket.plan.cursor_identity(),
            from_local.plan.cursor_identity()
        );
        assert_eq!(from_bucket.output_identity, from_local.output_identity);
    }

    #[test]
    fn the_local_pin_checks_the_manifest_bytes() {
        let bytes = b"manifest bytes";
        let matching = clyote_core::digest::sha256_hex(bytes);
        assert!(local_manifest_pin_matches_with(bytes, None));
        assert!(local_manifest_pin_matches_with(bytes, Some(&matching)));
        assert!(!local_manifest_pin_matches_with(bytes, Some("bad")));
    }

    #[test]
    fn snapshot_yaml_preserves_literal_keys_and_rejects_duplicate_keys() {
        let document = b"config: {\"$serde_json::private::Number\": \"1\"}\n";
        assert_eq!(
            parse(document).unwrap()["config"],
            serde_json::json!({"$serde_json::private::Number": "1"})
        );
        assert!(parse(b"source: a\nsource: a\n").is_err());
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn a_snapshot_loads_as_the_bundle_it_copies() {
        let objects = blocks_fixture("gcs");
        let snapshot = snapshot(&objects, None, None).unwrap();
        crate::register_destinations().unwrap();
        let loaded =
            clyote_core::load_pipeline(&snapshot.pipeline, clyote_core::LoadScope::All, None);
        if cfg!(feature = "http") {
            assert!(loaded.is_ok());
        } else {
            let errors = loaded.err().expect("the HTTP adapter is absent").0;
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].code, "CLY-TYPE-NOT-COMPILED");
        }
    }

    #[test]
    fn a_pipeline_object_is_scoped_to_the_pipelines_folder() {
        assert_eq!(
            normalize("_clyote/config/pipelines/pokeapi/pipeline.yaml").unwrap(),
            Path::new("_clyote/config/pipelines/pokeapi/pipeline.yaml")
        );
        // Only `_clyote/config/pipelines/` holds a Pipeline.
        assert!(normalize("_clyote/pipeline/pokeapi.yaml").is_err());
        assert!(normalize("_clyote/config/pipelines").is_err());
        assert!(normalize("_clyote/config/manifests/pokeapi/manifest.yaml").is_err());
        assert!(normalize("_clyote/control/run-manifests/run.json").is_err());
        assert!(
            uri(Path::new(
                "gs://example/_clyote/config/pipelines/../../other.yaml"
            ))
            .is_err()
        );
    }

    #[test]
    fn the_sql_files_of_the_transform_stages_come_with_the_pipeline() {
        let mut objects = blocks_fixture("gcs");
        let mut pipeline: Value = serde_json::from_slice(&objects[PIPELINE_KEY]).unwrap();
        pipeline["transform"] = serde_json::json!({"species": {
            "inputs": [{"stream": "pokemon"}],
            "outputs": {"species": {"sql": "sql/species.sql"}},
        }});
        objects.insert(PIPELINE_KEY.into(), serde_json::to_vec(&pipeline).unwrap());
        objects.insert(
            "_clyote/config/pipelines/sql/species.sql".into(),
            b"SELECT 1".to_vec(),
        );
        let saved = snapshot(&objects, None, None).unwrap();
        let sql = saved.pipeline.parent().unwrap().join("sql/species.sql");
        assert_eq!(std::fs::read(sql).unwrap(), b"SELECT 1");
        pipeline["transform"]["species"]["outputs"]["species"]["sql"] =
            Value::String("../outside.sql".into());
        objects.insert(PIPELINE_KEY.into(), serde_json::to_vec(&pipeline).unwrap());
        assert!(matches!(
            snapshot(&objects, None, None),
            Err(Refusal::Reason(_))
        ));
    }

    #[test]
    fn a_manifest_id_cannot_leave_the_manifests_folder() {
        let mut objects = blocks_fixture("gcs");
        let mut pipeline: Value = serde_json::from_slice(&objects[PIPELINE_KEY]).unwrap();
        pipeline["source"]["manifest"] = Value::String("../../outside".into());
        objects.insert(PIPELINE_KEY.into(), serde_json::to_vec(&pipeline).unwrap());
        assert!(matches!(
            snapshot(&objects, None, None),
            Err(Refusal::Reason(_))
        ));
    }

    #[test]
    fn a_snapshot_of_a_pipeline_with_blocks_fetches_the_manifest_by_id() {
        let objects = blocks_fixture("gcs");
        let mut fetched = Vec::new();
        let snapshot = build(
            Path::new("gs://example/_clyote/config/pipelines/pokeapi.yaml"),
            None,
            None,
            |bucket, object| {
                assert_eq!(bucket, "example");
                fetched.push(object.to_owned());
                objects
                    .get(object)
                    .cloned()
                    .ok_or(clyote_destinations::CONFIG_NOT_FOUND)
            },
        )
        .unwrap()
        .expect("a gs:// pipeline is snapshotted");
        assert_eq!(
            fetched,
            [
                "_clyote/config/pipelines/pokeapi.yaml",
                "_clyote/config/manifests/pokeapi/manifest.yaml",
                "_clyote/config/settings.yaml"
            ],
            "the pipeline, then the one manifest and the shared settings; no destination document"
        );
        let manifest = snapshot
            .pipeline
            .parent()
            .and_then(Path::parent)
            .unwrap()
            .join("manifests/pokeapi/manifest.yaml");
        assert_eq!(
            std::fs::read(manifest).unwrap(),
            objects["_clyote/config/manifests/pokeapi/manifest.yaml"],
            "the manifest lands where the loader resolves the id"
        );
    }

    #[test]
    fn a_snapshot_of_a_pipeline_with_blocks_keeps_its_refusals() {
        // The manifest pin applies to the manifest bytes.
        let objects = blocks_fixture("gcs");
        let wrong = "0".repeat(64);
        let refused = build(
            Path::new("gs://example/_clyote/config/pipelines/pokeapi.yaml"),
            None,
            Some(&wrong),
            |_, object| {
                objects
                    .get(object)
                    .cloned()
                    .ok_or(clyote_destinations::CONFIG_NOT_FOUND)
            },
        );
        assert!(
            matches!(refused, Err(Refusal::Reason(reason)) if reason.contains("MANIFEST_SHA256"))
        );
        // A destination a bucket Pipeline cannot name is refused before the manifest is read.
        let destination = if cfg!(feature = "duckdb") {
            "duckdb"
        } else {
            "devnull"
        };
        let objects = blocks_fixture(destination);
        let refused = build(
            Path::new("gs://example/_clyote/config/pipelines/pokeapi.yaml"),
            None,
            None,
            |_, object| match object {
                "_clyote/config/pipelines/pokeapi.yaml" => objects
                    .get(object)
                    .cloned()
                    .ok_or(clyote_destinations::CONFIG_NOT_FOUND),
                other => panic!("{other} was read"),
            },
        );
        assert!(matches!(refused, Err(Refusal::DestinationType(kind)) if kind == destination));
        // A destination manifest the binary does not compile in is refused by id.
        let objects = blocks_fixture("no-such-destination");
        let refused = build(
            Path::new("gs://example/_clyote/config/pipelines/pokeapi.yaml"),
            None,
            None,
            |_, object| {
                objects
                    .get(object)
                    .cloned()
                    .ok_or(clyote_destinations::CONFIG_NOT_FOUND)
            },
        );
        assert!(matches!(refused, Err(Refusal::Reason(_))));
    }

    /// The snapshot of the bundle at `address`, checking that the bucket of the address is read.
    #[cfg(any(feature = "gcs", feature = "localfs"))]
    fn snapshot_at(
        address: &str,
        objects: &BTreeMap<String, Vec<u8>>,
    ) -> Result<Snapshot, Refusal> {
        build(Path::new(address), None, None, |bucket, object| {
            assert_eq!(bucket, "example");
            objects
                .get(object)
                .cloned()
                .ok_or(clyote_destinations::CONFIG_NOT_FOUND)
        })?
        .ok_or(Refusal::Reason("missing snapshot"))
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn every_bucket_scheme_reads_the_same_bundle() {
        let objects = blocks_fixture("gcs");
        for scheme in SCHEMES {
            let address = format!("{scheme}://example/{PIPELINE_KEY}");
            let saved = snapshot_at(&address, &objects).unwrap();
            assert_eq!(
                std::fs::read(&saved.pipeline).unwrap(),
                objects[PIPELINE_KEY]
            );
        }
        // A local path is not an address.
        assert!(uri(Path::new("pipelines/pokeapi.yaml")).unwrap().is_none());
        assert!(uri(Path::new("s3:pokeapi.yaml")).unwrap().is_none());
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn the_shared_settings_of_a_bundle_come_with_it() {
        let mut objects = blocks_fixture("gcs");
        let settings = b"api_version: clyote/v1\nkind: settings\n".to_vec();
        objects.insert("_clyote/config/settings.yaml".into(), settings.clone());
        let saved = snapshot(&objects, None, None).unwrap();
        // Beside the `pipelines` folder of the snapshot, where the load looks for it.
        let file = clyote_core::settings::file_of(&saved.pipeline).unwrap();
        assert_eq!(std::fs::read(file).unwrap(), settings);
        // A bucket that refuses the read is not a bundle without the file, except on Amazon S3,
        // which answers both alike to a role without s3:ListBucket. Any other failure, such as a
        // timeout, stops the run there too.
        let denied = clyote_destinations::CONFIG_ACCESS_DENIED;
        let failed = "cannot read configuration object from bucket";
        for (scheme, answer, expected) in [
            ("gs", denied, false),
            ("az", denied, false),
            ("s3", denied, true),
            ("s3", failed, false),
        ] {
            let address = format!("{scheme}://example/{PIPELINE_KEY}");
            let built = build(Path::new(&address), None, None, |_, object| {
                if object.ends_with("settings.yaml") {
                    Err(answer)
                } else {
                    objects
                        .get(object)
                        .cloned()
                        .ok_or(clyote_destinations::CONFIG_NOT_FOUND)
                }
            });
            assert_eq!(built.is_ok(), expected, "{scheme} {answer}");
        }
    }

    #[test]
    fn a_denied_read_stops_a_run_that_would_lose_a_token_limit() {
        let path = Path::new("_clyote/config/pipelines/pokeapi.yaml");
        let read = |needs_limit, answer: Result<Vec<u8>, &'static str>| {
            shared_settings("s3", "example", path, needs_limit, &mut |_, _| {
                answer.clone()
            })
            .map(|file| file.is_some())
        };
        let denied = Err(clyote_destinations::CONFIG_ACCESS_DENIED);
        assert_eq!(read(false, denied.clone()), Ok(false));
        let refused = read(true, denied).unwrap_err();
        assert!(refused.contains("s3:ListBucket"), "{refused}");
        // A file known to be absent holds no limit.
        assert_eq!(
            read(true, Err(clyote_destinations::CONFIG_NOT_FOUND)),
            Ok(false)
        );
        assert_eq!(read(true, Ok(Vec::new())), Ok(true));
    }

    #[test]
    fn an_address_names_a_bucket_and_an_object_under_the_pipelines_folder_only() {
        for scheme in SCHEMES {
            for refused in [
                "example",
                "/_clyote/config/pipelines/a.yaml",
                "user@example/_clyote/config/pipelines/a.yaml",
                "example/pipelines/a.yaml",
                "example/_clyote/config/pipelines/../../other.yaml",
                "example/_clyote/config/pipelines/https://elsewhere/a.yaml",
            ] {
                let address = format!("{scheme}://{refused}");
                assert!(uri(Path::new(&address)).is_err(), "{address}");
            }
        }
        // A signature or a token would be written in a query.
        for scheme in ["s3", "az"] {
            for tail in ["?sig=abc", "#token"] {
                let address = format!("{scheme}://example/{PIPELINE_KEY}{tail}");
                let Err(reason) = uri(Path::new(&address)) else {
                    panic!("{address} was accepted");
                };
                assert!(reason.contains("environment"), "{reason}");
                assert!(!reason.contains("abc"), "{reason}");
            }
        }
    }

    #[cfg(all(feature = "s3", feature = "azure", feature = "localfs"))]
    #[test]
    fn a_bucket_pipeline_names_a_destination_whose_state_is_not_on_this_machine() {
        for destination in ["s3", "azure_blob"] {
            let address = format!("s3://example/{PIPELINE_KEY}");
            assert!(
                snapshot_at(&address, &blocks_fixture(destination)).is_ok(),
                "{destination}"
            );
        }
        // This local destination names no `path`: the refusal is by type, so nothing of it is
        // written under the home folder of the machine either.
        let address = format!("az://example/{PIPELINE_KEY}");
        let Err(refusal) = snapshot_at(&address, &blocks_fixture("local")) else {
            panic!("a local destination was accepted from a bucket");
        };
        assert!(matches!(&refusal, Refusal::DestinationType(t) if t == "local"));
        let text = refusal.to_string();
        assert!(text.contains("this machine's disk"), "{text}");
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn an_extra_ca_file_is_a_file_of_this_machine() {
        let folder = std::env::temp_dir().join(format!("clyote-ca-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&folder).unwrap();
        let file = folder.join("ca.pem");
        let with_ca = |path: &Path| {
            let mut objects = blocks_fixture("gcs");
            let mut pipeline: Value = serde_json::from_slice(&objects[PIPELINE_KEY]).unwrap();
            pipeline["source"]["network"] = serde_json::json!({"extra_ca_file": path});
            objects.insert(PIPELINE_KEY.into(), serde_json::to_vec(&pipeline).unwrap());
            objects
        };
        let address = format!("gs://example/{PIPELINE_KEY}");
        let Err(Refusal::Reason(reason)) = snapshot_at(&address, &with_ca(&file)) else {
            panic!("a CA file that is not here was accepted");
        };
        assert!(reason.contains("read from this machine"), "{reason}");
        // The bytes are never fetched from the bucket: the file of this machine is what counts.
        std::fs::write(&file, b"certificates").unwrap();
        assert!(snapshot_at(&address, &with_ca(&file)).is_ok());
        std::fs::remove_dir_all(folder).unwrap();
    }

    /// A type that keeps no control store of its own is accepted for the `control` location its
    /// config names. `devnull` stands for the message and sheet destinations here: loading is what
    /// says which types take the block.
    #[cfg(feature = "localfs")]
    #[test]
    fn a_destination_is_accepted_for_the_control_location_it_declares() {
        let address = format!("gs://example/{PIPELINE_KEY}");
        let with_control = |control: Option<Value>| {
            let mut objects = blocks_fixture("devnull");
            let mut pipeline: Value = serde_json::from_slice(&objects[PIPELINE_KEY]).unwrap();
            let mut config = serde_json::json!({});
            if let Some(control) = control {
                config["control"] = control;
            }
            pipeline["destination"]["config"] = config;
            objects.insert(PIPELINE_KEY.into(), serde_json::to_vec(&pipeline).unwrap());
            objects
        };
        let bucket = serde_json::json!({"type": "gcs", "bucket": "state"});
        assert!(snapshot_at(&address, &with_control(Some(bucket))).is_ok());
        assert!(matches!(
            snapshot_at(&address, &with_control(None)),
            Err(Refusal::DestinationType(kind)) if kind == "devnull"
        ));
        let directory = serde_json::json!({"type": "local", "path": "/tmp/state"});
        assert!(matches!(
            snapshot_at(&address, &with_control(Some(directory))),
            Err(Refusal::Reason(reason)) if reason.contains("this machine")
        ));
    }
}

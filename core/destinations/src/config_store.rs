//! The stores of published versions of the configuration: a bucket, here, and PostgreSQL, whose
//! tables are in the adapter.
//!
//! In a bucket, below `[<folder>/]_clyote/config/published/`:
//! - `versions/<digest>/<path>` holds the files of a version and `versions/<digest>/files.json`
//!   their digests. They are written once and never replaced.
//! - `current.json` names every version and the current one. It is the only object that changes,
//!   and only by a write whose precondition is the generation the publisher read, so that a
//!   version is whole or absent and the second of two publishers is refused.
//!
//! A reader reads `current.json` once and then objects that never change, so all it reads is of
//! one version.
use clyote_core::config_versions::ConfigStore;
#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
use clyote_core::config_versions::{
    Files, MAX_FILE_BYTES, MAX_FILES, MAX_TOTAL_BYTES, Outcome, Publication, StoreError, Version,
    digest, is_version_path,
};
#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
use clyote_runtime::config_location::BucketLocation;
use clyote_runtime::config_location::{
    Hooks, LOCATION_INVALID, Location, Refusal, STORE_UNAVAILABLE, install,
};
#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
use serde_json::{Value, json};
#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
use std::time::Duration;

/// Gives this executable the stores of published configuration. Idempotent.
pub fn install_config_stores() {
    install(Hooks {
        open: open_config_store,
        register: crate::register,
    });
}

/// The store of a bucket or PostgreSQL location.
///
/// # Errors
/// A folder keeps no versions, the build lacks the store, or it cannot be opened.
pub fn open_config_store(location: &Location) -> Result<Box<dyn ConfigStore>, Refusal> {
    // The syntaxes of secret references, which a PostgreSQL location needs.
    crate::register().map_err(|message| Refusal::new(STORE_UNAVAILABLE, message))?;
    match location {
        Location::Folder(_) => Err(Refusal::new(
            LOCATION_INVALID,
            format!(
                "{location} is a folder, which keeps no versions: versions are in gs://, s3://, \
                 az:// or postgres://."
            ),
        )),
        Location::Bucket(bucket) => open_bucket(bucket),
        Location::Postgres(server) => open_postgres(server),
    }
}

#[cfg(feature = "postgres-destination")]
fn open_postgres(
    server: &clyote_runtime::config_location::PostgresLocation,
) -> Result<Box<dyn ConfigStore>, Refusal> {
    use clyote_core::execution::resolve_destination_secret;
    use clyote_runtime::composition::secrets_with;
    use std::time::Duration;

    let invalid = |message: &str| Refusal::new(LOCATION_INVALID, message.to_owned());
    let parameter = |name: &str| server.parameters.get(name);
    let (Some(username), Some(password_secret)) =
        (parameter("username"), parameter("password_secret"))
    else {
        return Err(invalid(
            "a postgres:// location needs ?username=NAME&password_secret=env:VARIABLE",
        ));
    };
    let unread = || {
        Refusal::new(
            STORE_UNAVAILABLE,
            "a secret the config location names was not read: set the variable its `env:` \
             reference names",
        )
    };
    // The address is the operator's, never a document's, so `--secret-ref` need not list this.
    let mut secrets = secrets_with(password_secret).map_err(|_| unread())?;
    let mut read = |reference: &str| {
        resolve_destination_secret(&mut secrets, reference, None, Duration::from_secs(10))
            .map(|secret| secret.value)
            .map_err(|_| unread())
    };
    // The user may be a reference too, as a password always is.
    let username = if username.starts_with("env:") {
        read(username)?
    } else {
        username.clone()
    };
    let mut document = serde_json::json!({
        "type": "postgres",
        "host": server.host,
        "port": server.port,
        "database": server.database,
        "username": username,
        "password_secret": password_secret,
        "target_schema": server.schema(),
        "statement_timeout_seconds": 30,
        "write_mode": "append",
        "schema": {"type": "object"},
    });
    if let Some(mode) = parameter("ssl_mode") {
        document["ssl_mode"] = mode.as_str().into();
    }
    for name in ["connect_timeout_seconds", "statement_timeout_seconds"] {
        if let Some(value) = parameter(name) {
            document[name] = value
                .parse::<u64>()
                .map_or_else(|_| value.as_str().into(), serde_json::Value::from);
        }
    }
    let config =
        clyote_postgres::destination::DestinationConfig::parse(&document).map_err(|pointer| {
            invalid(match pointer.as_str() {
                "/host" => "the host of the postgres:// location is not a host name or address",
                "/database" => "the database of the postgres:// location is not usable",
                "/username" => "the username of the postgres:// location is not usable",
                "/password_secret" => {
                    "password_secret takes a secret such as env:VARIABLE, never the \
                     password itself"
                }
                "/target_schema" => "target_schema is letters, digits and `_`",
                "/ssl_mode" => {
                    "ssl_mode is verify-full, and disable only for a server on this machine"
                }
                _ => "a timeout of the postgres:// location is out of its range",
            })
        })?;
    let password = read(&config.password_secret)?;
    let at = Location::Postgres(server.clone());
    clyote_postgres::destination::PgConfigStore::connect(&config, &password)
        .map(|store| Box::new(store) as Box<dyn ConfigStore>)
        .map_err(|error| clyote_runtime::config_location::refusal_of(&error, &at))
}

#[cfg(not(feature = "postgres-destination"))]
fn open_postgres(
    _server: &clyote_runtime::config_location::PostgresLocation,
) -> Result<Box<dyn ConfigStore>, Refusal> {
    Err(Refusal::new(
        STORE_UNAVAILABLE,
        "a postgres:// config location needs a build with the postgres-destination feature",
    ))
}

#[cfg(not(any(feature = "cloud-control", feature = "s3", feature = "azure")))]
fn open_bucket(
    _bucket: &clyote_runtime::config_location::BucketLocation,
) -> Result<Box<dyn ConfigStore>, Refusal> {
    Err(Refusal::new(
        STORE_UNAVAILABLE,
        "a bucket config location needs a build with the gcp, s3 or azure feature",
    ))
}

#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
fn open_bucket(at: &BucketLocation) -> Result<Box<dyn ConfigStore>, Refusal> {
    match at.scheme {
        #[cfg(feature = "cloud-control")]
        "gs" => Ok(Box::new(BucketStore::new(
            // As a run's client: the loopback endpoint of the tests, else Cloud Storage.
            clyote_gcs_client::GoogleStorageClient::from_environment()
                .map_err(|message| Refusal::new(STORE_UNAVAILABLE, message))?,
            at,
        ))),
        #[cfg(feature = "s3")]
        "s3" => Ok(Box::new(BucketStore::new(
            crate::config_objects::s3_client(
                &at.bucket,
                &crate::config_objects::process_environment,
            )
            .map_err(|message| Refusal::new(STORE_UNAVAILABLE, message))?,
            at,
        ))),
        #[cfg(feature = "azure")]
        "az" => Ok(Box::new(BucketStore::new(
            crate::config_objects::azure_client(
                &at.bucket,
                &crate::config_objects::process_environment,
            )
            .map_err(|message| Refusal::new(STORE_UNAVAILABLE, message))?,
            at,
        ))),
        _ => Err(Refusal::new(
            STORE_UNAVAILABLE,
            format!("this build has no {}:// store", at.scheme),
        )),
    }
}

#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
const TIMEOUT: Duration = Duration::from_secs(30);
/// The largest `current.json` and `files.json`: the size a conditional write takes.
#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
const MAX_INDEX_BYTES: usize = 1 << 20;
/// The layout of `current.json` and `files.json`.
#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
const FORMAT: u64 = 1;

/// `current.json` as it was read.
#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
struct Index {
    /// The generation of the object, which a change names.
    generation: u64,
    current: u64,
    versions: Vec<Version>,
}

#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
impl Index {
    fn parse(bytes: &[u8], generation: u64) -> Option<Self> {
        let document: Value = serde_json::from_slice(bytes).ok()?;
        if document["format"].as_u64() != Some(FORMAT) {
            return None;
        }
        let current = document["current"].as_u64()?;
        let versions = document["versions"]
            .as_array()?
            .iter()
            .map(|entry| {
                // The digest names a folder of the bucket.
                let digest = entry["digest"]
                    .as_str()
                    .filter(|digest| clyote_core::digest::is_lowercase_sha256_hex(digest))?;
                let number = entry["version"].as_u64()?;
                Some(Version {
                    number,
                    published_at: entry["published_at"].as_str()?.to_owned(),
                    digest: digest.to_owned(),
                    current: number == current,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        versions
            .iter()
            .any(|version| version.current)
            .then_some(Self {
                generation,
                current,
                versions,
            })
    }

    fn current(&self) -> Option<&Version> {
        self.versions.iter().find(|version| version.current)
    }

    fn bytes(current: u64, versions: &[Version]) -> Vec<u8> {
        let versions: Vec<Value> = versions
            .iter()
            .map(|version| {
                json!({
                    "version": version.number,
                    "published_at": version.published_at,
                    "digest": version.digest,
                })
            })
            .collect();
        json!({"format": FORMAT, "current": current, "versions": versions})
            .to_string()
            .into_bytes()
    }
}

/// The published versions in one bucket, through the client of its destination.
#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
struct BucketStore<C> {
    client: C,
    bucket: String,
    /// `[<folder>/]_clyote/config`.
    config: String,
    /// Whether the location is the root of the bucket, where a run may also name one object.
    at_root: bool,
}

#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
impl<C: clyote_object_store::StorageClient> BucketStore<C> {
    fn new(client: C, at: &BucketLocation) -> Self {
        Self {
            client,
            bucket: at.bucket.clone(),
            config: clyote_core::commit::hidden_area::config_root(&at.prefix),
            at_root: at.prefix.is_empty(),
        }
    }

    fn name(&self, tail: &str) -> String {
        format!("{}/published/{tail}", self.config)
    }

    fn get(&mut self, object: &str, max: usize) -> Result<Option<(Vec<u8>, u64)>, StoreError> {
        self.client
            .read_latest_bounded(&self.bucket, object, max, TIMEOUT)
            .map(|found| found.map(|found| (found.bytes, found.generation)))
            .map_err(|_| {
                StoreError::Unavailable(
                    "cannot read from the bucket: check the bucket name, the credentials and the \
                     right to read its objects"
                        .to_owned(),
                )
            })
    }

    fn index(&mut self) -> Result<Option<Index>, StoreError> {
        let object = self.name("current.json");
        let Some((bytes, generation)) = self.get(&object, MAX_INDEX_BYTES)? else {
            return Ok(None);
        };
        Index::parse(&bytes, generation)
            .map(Some)
            .ok_or(StoreError::Damaged(
                "current.json is not one this release wrote",
            ))
    }

    /// Writes one object of a version, which is never replaced. One that is there already, from
    /// an earlier try or an earlier version of the same files, is the same or is refused.
    fn create(&mut self, object: &str, bytes: &[u8]) -> Result<(), StoreError> {
        if self
            .client
            .put(&self.bucket, object, bytes.to_vec(), TIMEOUT)
            .is_ok()
        {
            return Ok(());
        }
        match self.get(object, MAX_FILE_BYTES.max(MAX_INDEX_BYTES))? {
            Some((held, _)) if held == bytes => Ok(()),
            Some(_) => Err(StoreError::Damaged(
                "an object of a version holds other bytes than the version's",
            )),
            None => Err(StoreError::Unavailable(
                "cannot write to the bucket: check the right to create its objects".to_owned(),
            )),
        }
    }

    /// Replaces `current.json`, only if it is still the one that was read. `made` is the version
    /// that becomes current.
    fn swap(
        &mut self,
        read: Option<u64>,
        bytes: Vec<u8>,
        made: Version,
    ) -> Result<Outcome, StoreError> {
        use clyote_core::commit::CasResult;
        let object = self.name("current.json");
        if bytes.len() > MAX_INDEX_BYTES {
            return Err(StoreError::Unavailable(
                "current.json holds as many versions as it can".to_owned(),
            ));
        }
        let written = self.client.compare_exchange_control(
            &self.bucket,
            &object,
            read,
            bytes.clone(),
            TIMEOUT,
        );
        match written {
            Ok(CasResult::Written { .. }) => Ok(Outcome::Current(made)),
            Ok(CasResult::Conflict) => Err(StoreError::Moved {
                current: self.index()?.map_or(0, |index| index.current),
            }),
            // No answer: what the bucket holds now says which it was.
            Err(_) => {
                let unknown = StoreError::Unknown(format!(
                    "the write of current.json got no answer and it cannot be read: `{} list \
                     config-versions` shows whether version {} is current",
                    clyote_core::product::command::CLI,
                    made.number
                ));
                let Ok(index) = self.index() else {
                    return Err(unknown);
                };
                let landed = index.as_ref().is_some_and(|index| {
                    index.versions.iter().any(|version| {
                        version.number == made.number
                            && version.digest == made.digest
                            && version.published_at == made.published_at
                    })
                });
                // A version that was there before it was made current is current or is not.
                let current = index
                    .as_ref()
                    .is_some_and(|index| index.current == made.number);
                if landed && current {
                    return Ok(Outcome::Current(made));
                }
                if index.map(|index| index.generation) == read {
                    return Err(StoreError::Unavailable(format!(
                        "the write of current.json got no answer; the bucket was read again and \
                         holds what it held: version {} was not made current",
                        made.number
                    )));
                }
                Err(unknown)
            }
        }
    }
}

#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
impl<C: clyote_object_store::StorageClient> ConfigStore for BucketStore<C> {
    fn versions(&mut self) -> Result<Vec<Version>, StoreError> {
        Ok(self.index()?.map_or_else(Vec::new, |index| index.versions))
    }

    fn read(&mut self, wanted: Option<u64>) -> Result<Publication, StoreError> {
        let missing = || wanted.map_or(StoreError::NotPublished, StoreError::NoSuchVersion);
        let index = self.index()?.ok_or_else(missing)?;
        let number = wanted.unwrap_or(index.current);
        let version = index
            .versions
            .into_iter()
            .find(|version| version.number == number)
            .ok_or_else(missing)?;
        let folder = format!("versions/{}", version.digest);
        let listing = self.name(&format!("{folder}/files.json"));
        let listing: Value = self
            .get(&listing, MAX_INDEX_BYTES)?
            .and_then(|(bytes, _)| serde_json::from_slice(&bytes).ok())
            .ok_or(StoreError::Damaged(
                "the list of files of the version is missing",
            ))?;
        let entries = listing["files"]
            .as_object()
            .filter(|files| listing["format"].as_u64() == Some(FORMAT) && files.len() <= MAX_FILES)
            .ok_or(StoreError::Damaged(
                "the list of files of the version is not one this release wrote",
            ))?;
        let mut files = Files::new();
        let mut total = 0_usize;
        for (path, expected) in entries {
            if !is_version_path(path) {
                return Err(StoreError::Damaged(
                    "the version names a file it may not hold",
                ));
            }
            let object = self.name(&format!("{folder}/{path}"));
            let (content, _) = self
                .get(&object, MAX_FILE_BYTES)?
                .ok_or(StoreError::Damaged("a file of the version is missing"))?;
            total += content.len();
            if total > MAX_TOTAL_BYTES
                || Some(clyote_core::digest::sha256_hex(&content).as_str()) != expected.as_str()
            {
                return Err(StoreError::Damaged(
                    "a file is not the one that was published",
                ));
            }
            files.insert(path.clone(), content);
        }
        if digest(&files) != version.digest {
            return Err(StoreError::Damaged(
                "the files are not the ones of the version's digest",
            ));
        }
        Ok(Publication { version, files })
    }

    fn publish(&mut self, expected: Option<u64>, files: &Files) -> Result<Outcome, StoreError> {
        let content_digest = digest(files);
        let index = self.index()?;
        let current = index.as_ref().and_then(Index::current);
        if let Some(current) = current
            && current.digest == content_digest
        {
            return Ok(Outcome::Unchanged(current.clone()));
        }
        let held = current.map(|version| version.number);
        if held != expected {
            return Err(StoreError::Moved {
                current: held.unwrap_or_default(),
            });
        }
        let folder = format!("versions/{content_digest}");
        let mut listed = serde_json::Map::new();
        for (path, content) in files {
            let object = self.name(&format!("{folder}/{path}"));
            self.create(&object, content)?;
            listed.insert(
                path.clone(),
                clyote_core::digest::sha256_hex(content).into(),
            );
        }
        let listing = self.name(&format!("{folder}/files.json"));
        self.create(
            &listing,
            json!({"format": FORMAT, "files": listed})
                .to_string()
                .as_bytes(),
        )?;
        let (generation, mut versions) = index.map_or((None, Vec::new()), |index| {
            (Some(index.generation), index.versions)
        });
        let made = Version {
            number: versions
                .iter()
                .map(|version| version.number)
                .max()
                .unwrap_or(0)
                + 1,
            published_at: chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            digest: content_digest,
            current: true,
        };
        versions.push(made.clone());
        let bytes = Index::bytes(made.number, &versions);
        self.swap(generation, bytes, made)
    }

    fn make_current(&mut self, expected: Option<u64>, wanted: u64) -> Result<Outcome, StoreError> {
        let index = self.index()?.ok_or(StoreError::NoSuchVersion(wanted))?;
        let version = index
            .versions
            .iter()
            .find(|version| version.number == wanted)
            .cloned()
            .ok_or(StoreError::NoSuchVersion(wanted))?;
        if version.current {
            return Ok(Outcome::Unchanged(version));
        }
        if Some(index.current) != expected {
            return Err(StoreError::Moved {
                current: index.current,
            });
        }
        let bytes = Index::bytes(wanted, &index.versions);
        self.swap(
            Some(index.generation),
            bytes,
            Version {
                current: true,
                ..version
            },
        )
    }

    fn also_named(&mut self, files: &Files) -> Vec<String> {
        if !self.at_root {
            return Vec::new();
        }
        // The name of `pipelines/<name>/...`, or of a file directly under `pipelines/`.
        let names: std::collections::BTreeSet<&str> = files
            .keys()
            .filter_map(|path| {
                let below = path.strip_prefix("pipelines/")?;
                below.split_once('/').map(|(name, _)| name).or_else(|| {
                    [".yaml", ".yml", ".json"]
                        .iter()
                        .find_map(|extension| below.strip_suffix(*extension))
                })
            })
            .collect();
        let mut found = Vec::new();
        for name in names {
            for object in [
                format!("{}/pipelines/{name}.yaml", self.config),
                format!("{}/pipelines/{name}/pipeline.yaml", self.config),
            ] {
                // A store that answers a missing object with a refusal says nothing here.
                if matches!(self.get(&object, MAX_FILE_BYTES), Ok(Some(_))) {
                    found.push(object);
                }
            }
        }
        found
    }
}

#[cfg(all(
    test,
    any(feature = "cloud-control", feature = "s3", feature = "azure")
))]
#[path = "../tests/unit/config_store.rs"]
mod tests;

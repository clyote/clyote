//! The configuration kept in PostgreSQL: the versions of a project's `pipelines/`, `manifests/`
//! and `settings.yaml`, in two tables of one schema.
//!
//! A version is written in one transaction, so it is whole or absent, and is never changed: the
//! publisher's role needs `INSERT`, and `UPDATE` of `is_current` alone. A reader reads one version
//! in one read-only transaction and needs `SELECT` alone. Publishers take one advisory lock, so
//! that the second of two learns which version got in between.
use super::config::DestinationConfig;
use super::control::{Connector, connection_lost};
use super::sql::{qualified, quote_ident};
use clyote_core::config_versions::{
    ConfigStore, Files, MAX_FILE_BYTES, MAX_FILES, MAX_TOTAL_BYTES, Outcome, Publication,
    StoreError, Version, digest, is_version_path,
};
use clyote_core::digest::sha256_hex;
use postgres::error::SqlState;
use postgres::{Client, GenericClient, IsolationLevel};

const VERSIONS_TABLE: &str = "config_versions";
const FILES_TABLE: &str = "config_files";
/// UTC whatever the `TimeZone` of the session: `to_char` of a `timestamptz` alone prints its time.
const TIME: &str = r#"to_char(published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')"#;

const CONNECT: &str = "cannot connect to the database: check the host, the port, the database, the \
    user, the password and the certificate of the server";

/// The versions of the configuration in one schema of a PostgreSQL database.
pub struct PgConfigStore {
    connector: Connector,
    client: Client,
    schema: String,
    versions: String,
    files: String,
}

/// What a statement that failed says, with nothing of a value.
fn refused(error: &postgres::Error) -> StoreError {
    if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) {
        return StoreError::Unavailable(
            "the database role has no right for this on the config tables: see the GRANT lists \
             in the documentation"
                .to_owned(),
        );
    }
    StoreError::Unavailable(match error.code() {
        Some(code) => format!(
            "the database refused a statement (SQLSTATE {})",
            code.code()
        ),
        None => "the connection to the database was lost".to_owned(),
    })
}

fn number(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::Damaged("a version number is negative"))
}

fn signed(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

impl PgConfigStore {
    /// Connects with the settings of a `postgres://` location and the password its
    /// `password_secret` names.
    ///
    /// # Errors
    /// The server was not reached, or refused the user.
    pub fn connect(config: &DestinationConfig, password: &str) -> Result<Self, StoreError> {
        let connector = Connector::new(config, password);
        let client = connector
            .connect()
            .map_err(|()| StoreError::Unavailable(CONNECT.to_owned()))?;
        Ok(Self {
            connector,
            client,
            schema: config.target_schema.clone(),
            versions: qualified(&config.target_schema, VERSIONS_TABLE),
            files: qualified(&config.target_schema, FILES_TABLE),
        })
    }

    fn exists(client: &mut impl GenericClient, table: &str) -> Result<bool, StoreError> {
        client
            .query_one("SELECT to_regclass($1::text) IS NOT NULL", &[&table])
            .map(|row| row.get(0))
            .map_err(|error| refused(&error))
    }

    /// Takes the advisory lock `name` of the schema, until the transaction ends.
    fn lock(
        client: &mut impl GenericClient,
        name: &str,
        schema: &str,
    ) -> Result<(), postgres::Error> {
        client
            .query_one(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                &[&format!("{}:{name}:{schema}", clyote_core::product::NAME)],
            )
            .map(|_| ())
    }

    /// Creates the schema and the two tables when they are not there. Each is looked up first:
    /// `IF NOT EXISTS` asks for the right to create even when there is nothing to create.
    fn ensure_tables(&mut self) -> Result<(), StoreError> {
        let mut transaction = self.client.transaction().map_err(|error| refused(&error))?;
        // The lock a destination's own tables are created under, so the schema is made once.
        Self::lock(&mut transaction, "ddl", &self.schema).map_err(|error| refused(&error))?;
        let schema_exists = transaction
            .query_opt(
                "SELECT 1 FROM pg_namespace WHERE nspname = $1",
                &[&self.schema],
            )
            .map_err(|error| refused(&error))?
            .is_some();
        if !schema_exists {
            transaction
                .batch_execute(&format!("CREATE SCHEMA {}", quote_ident(&self.schema)))
                .map_err(|error| refused(&error))?;
        }
        if !Self::exists(&mut transaction, &self.versions)? {
            let versions = &self.versions;
            transaction
                .batch_execute(&format!(
                    "CREATE TABLE {versions} (version bigint PRIMARY KEY, \
                     published_at timestamptz NOT NULL DEFAULT now(), digest text NOT NULL, \
                     is_current boolean NOT NULL); \
                     CREATE UNIQUE INDEX config_versions_current ON {versions} (is_current) \
                     WHERE is_current"
                ))
                .map_err(|error| refused(&error))?;
        }
        if !Self::exists(&mut transaction, &self.files)? {
            transaction
                .batch_execute(&format!(
                    "CREATE TABLE {} (version bigint NOT NULL REFERENCES {} (version), \
                     path text NOT NULL, digest text NOT NULL, content bytea NOT NULL, \
                     PRIMARY KEY (version, path))",
                    self.files, self.versions
                ))
                .map_err(|error| refused(&error))?;
        }
        transaction.commit().map_err(|error| refused(&error))
    }

    /// The version numbered `wanted`, or the current one.
    fn version_row(
        client: &mut impl GenericClient,
        table: &str,
        wanted: Option<u64>,
    ) -> Result<Option<Version>, StoreError> {
        let select = format!("SELECT version, {TIME}, digest, is_current FROM {table}");
        let row = match wanted {
            Some(wanted) => {
                client.query_opt(&format!("{select} WHERE version = $1"), &[&signed(wanted)])
            }
            None => client.query_opt(&format!("{select} WHERE is_current"), &[]),
        }
        .map_err(|error| refused(&error))?;
        row.map(|row| {
            Ok(Version {
                number: number(row.get(0))?,
                published_at: row.get(1),
                digest: row.get(2),
                current: row.get(3),
            })
        })
        .transpose()
    }

    /// What became of a commit that got no answer: asked on a new connection, after the lock the
    /// publication holds, so that the publication has ended when the answer is read.
    fn after_lost_commit(
        &mut self,
        version: u64,
        landed: impl Fn(&Version) -> bool,
    ) -> Result<Outcome, StoreError> {
        let unknown = || {
            StoreError::Unknown(format!(
                "the connection broke after the commit was sent, and the database does not \
                 answer: `{} list config-versions` shows whether version {version} is current",
                clyote_core::product::command::CLI
            ))
        };
        self.client = self.connector.connect().map_err(|()| unknown())?;
        let mut transaction = self.client.transaction().map_err(|_| unknown())?;
        Self::lock(&mut transaction, "config", &self.schema).map_err(|_| unknown())?;
        let found = Self::version_row(&mut transaction, &self.versions, Some(version))
            .map_err(|_| unknown())?;
        match found {
            Some(found) if landed(&found) => Ok(Outcome::Current(found)),
            _ => Err(StoreError::Unavailable(format!(
                "the connection broke after the commit was sent; the database was read again \
                 and version {version} was not published: nothing changed"
            ))),
        }
    }
}

impl ConfigStore for PgConfigStore {
    fn versions(&mut self) -> Result<Vec<Version>, StoreError> {
        if !Self::exists(&mut self.client, &self.versions)? {
            return Ok(Vec::new());
        }
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT version, {TIME}, digest, is_current FROM {} ORDER BY version",
                    self.versions
                ),
                &[],
            )
            .map_err(|error| refused(&error))?;
        rows.into_iter()
            .map(|row| {
                Ok(Version {
                    number: number(row.get(0))?,
                    published_at: row.get(1),
                    digest: row.get(2),
                    current: row.get(3),
                })
            })
            .collect()
    }

    fn read(&mut self, wanted: Option<u64>) -> Result<Publication, StoreError> {
        let missing = || wanted.map_or(StoreError::NotPublished, StoreError::NoSuchVersion);
        let mut transaction = self
            .client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(|error| refused(&error))?;
        if !Self::exists(&mut transaction, &self.versions)? {
            return Err(missing());
        }
        let version =
            Self::version_row(&mut transaction, &self.versions, wanted)?.ok_or_else(missing)?;
        let id = signed(version.number);
        // Bounded before the content is asked for.
        let sizes = transaction
            .query_one(
                &format!(
                    "SELECT count(*), coalesce(sum(octet_length(content)), 0)::bigint, \
                     coalesce(max(octet_length(content)), 0)::bigint FROM {} WHERE version = $1",
                    self.files
                ),
                &[&id],
            )
            .map_err(|error| refused(&error))?;
        let (count, total, largest): (i64, i64, i64) = (sizes.get(0), sizes.get(1), sizes.get(2));
        if count > signed(MAX_FILES as u64)
            || total > signed(MAX_TOTAL_BYTES as u64)
            || largest > signed(MAX_FILE_BYTES as u64)
        {
            return Err(StoreError::Damaged(
                "the version is larger than a version is",
            ));
        }
        let rows = transaction
            .query(
                &format!(
                    "SELECT path, digest, content FROM {} WHERE version = $1",
                    self.files
                ),
                &[&id],
            )
            .map_err(|error| refused(&error))?;
        let mut files = Files::new();
        for row in rows {
            let (path, expected, content): (String, String, Vec<u8>) =
                (row.get(0), row.get(1), row.get(2));
            if !is_version_path(&path) || sha256_hex(&content) != expected {
                return Err(StoreError::Damaged(
                    "a file is not the one that was published",
                ));
            }
            files.insert(path, content);
        }
        transaction.commit().map_err(|error| refused(&error))?;
        if digest(&files) != version.digest {
            return Err(StoreError::Damaged(
                "the files are not the ones of the version's digest",
            ));
        }
        Ok(Publication { version, files })
    }

    fn publish(&mut self, expected: Option<u64>, files: &Files) -> Result<Outcome, StoreError> {
        let content_digest = digest(files);
        // Before anything is created: a publisher of what is current writes nothing.
        if let Some(current) = self.versions()?.into_iter().find(|version| version.current)
            && current.digest == content_digest
        {
            return Ok(Outcome::Unchanged(current));
        }
        self.ensure_tables()?;
        let mut transaction = self.client.transaction().map_err(|error| refused(&error))?;
        Self::lock(&mut transaction, "config", &self.schema).map_err(|error| refused(&error))?;
        let current = Self::version_row(&mut transaction, &self.versions, None)?;
        if let Some(current) = &current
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
        let next: i64 = transaction
            .query_one(
                &format!(
                    "SELECT coalesce(max(version), 0) + 1 FROM {}",
                    self.versions
                ),
                &[],
            )
            .map_err(|error| refused(&error))?
            .get(0);
        transaction
            .execute(
                &format!(
                    "UPDATE {} SET is_current = false WHERE is_current",
                    self.versions
                ),
                &[],
            )
            .map_err(|error| refused(&error))?;
        let published_at: String = transaction
            .query_one(
                &format!(
                    "INSERT INTO {} (version, digest, is_current) VALUES ($1, $2, true) \
                     RETURNING {TIME}",
                    self.versions
                ),
                &[&next, &content_digest],
            )
            .map_err(|error| refused(&error))?
            .get(0);
        let insert = transaction
            .prepare(&format!(
                "INSERT INTO {} (version, path, digest, content) VALUES ($1, $2, $3, $4)",
                self.files
            ))
            .map_err(|error| refused(&error))?;
        for (path, content) in files {
            transaction
                .execute(
                    &insert,
                    &[&next, path, &sha256_hex(content), &content.as_slice()],
                )
                .map_err(|error| refused(&error))?;
        }
        let version = Version {
            number: number(next)?,
            published_at,
            digest: content_digest.clone(),
            current: true,
        };
        match transaction.commit() {
            Ok(()) => Ok(Outcome::Current(version)),
            Err(error) if connection_lost(&error) => {
                self.after_lost_commit(version.number, |found| found.digest == content_digest)
            }
            Err(error) => Err(refused(&error)),
        }
    }

    fn make_current(&mut self, expected: Option<u64>, wanted: u64) -> Result<Outcome, StoreError> {
        if !Self::exists(&mut self.client, &self.versions)? {
            return Err(StoreError::NoSuchVersion(wanted));
        }
        let mut transaction = self.client.transaction().map_err(|error| refused(&error))?;
        Self::lock(&mut transaction, "config", &self.schema).map_err(|error| refused(&error))?;
        let version = Self::version_row(&mut transaction, &self.versions, Some(wanted))?
            .ok_or(StoreError::NoSuchVersion(wanted))?;
        if version.current {
            return Ok(Outcome::Unchanged(version));
        }
        let held = Self::version_row(&mut transaction, &self.versions, None)?
            .map(|current| current.number);
        if held != expected {
            return Err(StoreError::Moved {
                current: held.unwrap_or_default(),
            });
        }
        // Two statements: the index allows one current version at any instant.
        transaction
            .execute(
                &format!(
                    "UPDATE {} SET is_current = false WHERE is_current",
                    self.versions
                ),
                &[],
            )
            .map_err(|error| refused(&error))?;
        transaction
            .execute(
                &format!(
                    "UPDATE {} SET is_current = true WHERE version = $1",
                    self.versions
                ),
                &[&signed(wanted)],
            )
            .map_err(|error| refused(&error))?;
        match transaction.commit() {
            Ok(()) => Ok(Outcome::Current(Version {
                current: true,
                ..version
            })),
            Err(error) if connection_lost(&error) => {
                self.after_lost_commit(wanted, |found| found.current)
            }
            Err(error) => Err(refused(&error)),
        }
    }
}

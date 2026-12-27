use crate::{DESTINATION_TYPE, sql};
use clyote_core::commit::{SourceSyncMode, WriteMode};
use clyote_core::destinations::{
    self, DestinationContract, LoadedDestination, StreamSchemas, StreamSelection,
};
use clyote_core::mapping::OutputIdentity;
use clyote_core::{Diagnostic, ValidatedConfiguration};
use serde_json::{Value, json};
use std::{any::Any, borrow::Cow, net::IpAddr, sync::Arc};

pub(crate) const FIELDS: &[&str] = &[
    "type",
    "host",
    "port",
    "database",
    "username",
    "password_secret",
    "ssl_mode",
    "table_prefix",
    "write_mode",
    "schema",
    "reject_empty_overwrite",
    "stream_schemas",
];

#[derive(Clone)]
pub(crate) struct Config {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password_secret: String,
    pub plain: bool,
    pub prefix: String,
    pub mode: WriteMode,
    pub schema: Value,
    pub reject_empty: bool,
    /// The schema of each stream that has columns of its own.
    pub stream_schemas: StreamSchemas,
}

impl Config {
    pub(crate) fn parse(value: &Value) -> Result<Self, &'static str> {
        let object = value.as_object().ok_or("/")?;
        if object.keys().any(|key| !FIELDS.contains(&key.as_str())) {
            return Err("/");
        }
        let string = |key| {
            value
                .get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        };
        let host = string("host")
            .filter(|s| {
                !s.chars()
                    .any(|c| c.is_control() || c.is_whitespace() || "/@".contains(c))
            })
            .ok_or("/host")?;
        let port = match value.get("port") {
            None => 3306,
            Some(port) => port
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .filter(|n| *n != 0)
                .ok_or("/port")?,
        };
        let database = string("database")
            .filter(|name| sql::valid_identifier(name))
            .ok_or("/database")?;
        let user = string("username")
            .filter(|user| !user.contains('\0'))
            .ok_or("/username")?;
        let password_secret = string("password_secret")
            .filter(|s| s.len() <= 512 && clyote_core::secrets::reference_is_valid(s))
            .ok_or("/password_secret")?;
        // The words of the source. An open connection goes to a numeric loopback address only.
        let plain = match value.get("ssl_mode").map(Value::as_str) {
            None | Some(Some("verify-full")) => false,
            Some(Some("disable")) if host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) => {
                true
            }
            Some(_) => return Err("/ssl_mode"),
        };
        let prefix = match value.get("table_prefix") {
            None => "clyote",
            Some(_) => string("table_prefix")
                .filter(|s| {
                    sql::valid_identifier(s)
                        && !s
                            .to_ascii_lowercase()
                            .starts_with(clyote_core::mapping::CLYOTE_COLUMN_PREFIX)
                })
                .ok_or("/table_prefix")?,
        };
        let mode = match value.get("write_mode") {
            None => WriteMode::Overwrite,
            Some(mode) => mode
                .as_str()
                .and_then(destinations::parse_write_mode)
                .ok_or("/write_mode")?,
        };
        let schema = value
            .get("schema")
            .filter(|s| s.get("type").and_then(Value::as_str) == Some("object"))
            .ok_or("/schema")?;
        sql::columns(schema).map_err(|_| "/schema")?;
        jsonschema::validator_for(schema).map_err(|_| "/schema")?;
        let stream_schemas = StreamSchemas::parse(object, |schema| {
            sql::columns(schema).is_ok() && jsonschema::validator_for(schema).is_ok()
        })
        .map_err(|_| "/stream_schemas")?;
        Ok(Self {
            host: host.into(),
            port,
            database: database.into(),
            user: user.into(),
            password_secret: password_secret.into(),
            plain,
            prefix: prefix.into(),
            mode,
            schema: schema.clone(),
            reject_empty: value
                .get("reject_empty_overwrite")
                .map_or(Some(true), Value::as_bool)
                .ok_or("/reject_empty_overwrite")?,
            stream_schemas,
        })
    }

    /// The settings as they stand for one stream: its own schema when it has one.
    pub(crate) fn for_stream(&self, stream: &str) -> Cow<'_, Self> {
        match self.stream_schemas.of(stream) {
            Some(schema) => Cow::Owned(Self {
                schema: schema.clone(),
                ..self.clone()
            }),
            None => Cow::Borrowed(self),
        }
    }

    pub fn from_loaded(loaded: &ValidatedConfiguration) -> Option<&Self> {
        loaded
            .external_destination
            .as_ref()?
            .as_any()
            .downcast_ref::<Loaded>()
            .map(|loaded| &loaded.config)
    }

    pub fn identity(&self) -> Result<OutputIdentity, clyote_core::commit::CommitError> {
        Ok(OutputIdentity {
            schema: clyote_core::mapping::schema_document_identity(&self.schema)
                .ok_or(clyote_core::commit::CommitError::InvalidPreparedOutput)?,
            format: crate::digest(format!(
                "mysql-innodb-columns-v1:output-contract-v{}",
                clyote_core::output_contract::CONTRACT_VERSION
            )),
        })
    }

    pub fn mode_for(&self, source: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        if capabilities().supports_pair(source, self.mode) {
            Ok(self.mode)
        } else {
            Err(diagnostic(
                "CLY-SYNC-DESTINATION-INCOMPATIBLE",
                "/write_mode",
                "MySQL supports full refresh with append, overwrite or overwrite_deduped, and incremental with append or append_deduped.",
            ))
        }
    }

    /// Whether a repair can write into this destination: it replaces or adds rows of a table, so
    /// the write mode must be `append`, or `append_deduped`, where each window is merged by the
    /// stream's key and cursor as a live run merges its rows. The refusal is a registered code.
    pub fn repair_write_mode_supported(&self) -> Result<(), &'static str> {
        if matches!(self.mode, WriteMode::Append | WriteMode::AppendDeduped) {
            Ok(())
        } else {
            Err("CLY-REPAIR-WRITE-MODE-UNSUPPORTED")
        }
    }

    /// The cursor column as a repair's window bounds meet it, `None` when it is not a date or a
    /// timestamp.
    pub fn repair_cursor_column(
        &self,
        cursor_field: &str,
    ) -> Option<clyote_core::destinations::RepairCursorColumn> {
        use clyote_core::destinations::RepairCursorColumn;
        let columns = sql::columns(&self.schema).ok()?;
        match columns
            .iter()
            .find(|column| column.name == cursor_field)?
            .kind
        {
            sql::Kind::Date => Some(RepairCursorColumn::new("date", 86_400_000_000)),
            sql::Kind::Timestamp | sql::Kind::LocalTimestamp => {
                Some(RepairCursorColumn::new("datetime(6)", 1))
            }
            _ => None,
        }
    }

    /// Whether the table's columns can carry a repair of `dedup`: `replace` replaces rows by the
    /// cursor column, which must hold a date or a timestamp, and the other modes compare the
    /// primary key, whose paths must each be a declared scalar column. The refusal is a registered
    /// code.
    pub fn repair_columns_supported(
        &self,
        dedup: clyote_core::commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        // An `append_deduped` stream merges each window by its key and its cursor, so what its
        // repair needs of the table is what `skip_existing` needs: the key as plain columns.
        let dedup = if self.mode == WriteMode::AppendDeduped {
            clyote_core::commit::RepairDedup::SkipExisting
        } else {
            dedup
        };
        let columns = sql::columns(&self.schema).map_err(|_| "destination_invalid")?;
        if dedup == clyote_core::commit::RepairDedup::Replace {
            return match columns.iter().find(|column| column.name == cursor_field) {
                Some(column)
                    if matches!(
                        column.kind,
                        sql::Kind::Date | sql::Kind::Timestamp | sql::Kind::LocalTimestamp
                    ) =>
                {
                    Ok(())
                }
                _ => Err("CLY-REPAIR-CURSOR-COLUMN-TYPE"),
            };
        }
        let scalar = |path: &Vec<String>| {
            matches!(path.as_slice(), [name] if columns.iter().any(|column| {
                &column.name == name && !matches!(column.kind, sql::Kind::Json | sql::Kind::Null)
            }))
        };
        if !primary_key.is_empty() && primary_key.iter().all(scalar) {
            Ok(())
        } else {
            Err("CLY-REPAIR-KEY-COLUMN")
        }
    }

    pub fn options(&self, password: String) -> mysql_async::Opts {
        mysql_async::OptsBuilder::default()
            .ip_or_hostname(&self.host)
            .tcp_port(self.port)
            .db_name(Some(&self.database))
            .user(Some(&self.user))
            .pass(Some(password))
            .prefer_socket(false)
            .stmt_cache_size(0)
            .ssl_opts((!self.plain).then(tls_options))
            .into()
    }
}

/// The TLS options of a connection that uses TLS. `mysql_async` builds its rustls configuration
/// with the process-level crypto provider, and rustls cannot choose one itself in a build where
/// another crate has switched on a second provider (the Kafka client does), so the aws-lc-rs
/// provider of the workspace is installed first. An install that loses to an earlier one is fine.
pub(crate) fn tls_options() -> mysql_async::SslOpts {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    mysql_async::SslOpts::default()
}

fn capabilities() -> destinations::OperationCapabilities {
    destinations::OperationCapabilities {
        mode_pairs: destinations::STANDARD_MODE_PAIRS,
        default_write_mode: Some(WriteMode::Overwrite),
        control_columns: true,
        // `commit_granularity: window` commits each datetime window in one transaction, its rows,
        // the cursor and the pointer, while the run goes; `run` is one transaction at the end.
        checkpoint: destinations::CheckpointBehavior::Independent,
        checkpoint_write_modes: &[WriteMode::Append, WriteMode::AppendDeduped],
        unsupported_config_fields: &[],
    }
}

struct Contract;

impl DestinationContract for Contract {
    fn control_block_refusal(&self) -> Option<&'static str> {
        Some(clyote_core::destinations::ROWS_AND_POINTER_TOGETHER)
    }

    fn checks_keep_one_commit(&self) -> bool {
        true
    }

    fn storage_requirements(&self) -> destinations::StorageRequirements {
        destinations::StorageRequirements {
            data: destinations::DataStorage::AdapterManaged,
            control: destinations::ControlStorage::AdapterManaged,
        }
    }

    fn capabilities(
        &self,
        _: destinations::DestinationOperation,
    ) -> Option<destinations::OperationCapabilities> {
        Some(capabilities())
    }

    fn specification(&self) -> Option<Value> {
        Some(capabilities().constrain_specification(json!({
            "connection_specification": {
                "type": "object", "additionalProperties": false,
                "required": ["type", "host", "database", "username", "password_secret", "schema"],
                "properties": {
                    "type": {"const": "mysql"},
                    "host": {"type": "string"},
                    "port": {"type": "integer", "minimum": 1, "maximum": 65535, "default": 3306},
                    "database": {"type": "string"},
                    "username": {"type": "string"},
                    "password_secret": {"type": "string", "secret": true, "maxLength": 512},
                    "ssl_mode": {"type": "string", "enum": ["verify-full", "disable"], "default": "verify-full", "description": "verify-full requires TLS and checks the server certificate and host name. disable is accepted only for a numeric loopback address."},
                    "table_prefix": {"type": "string", "default": "clyote"},
                    "write_mode": {"type": "string"},
                    "schema": {"type": "object"},
                    "stream_schemas": {"type": "object", "additionalProperties": {"type": "object"}},
                    "reject_empty_overwrite": {"type": "boolean", "default": true}
                }
            }
        })))
    }

    fn supports_control_store(&self) -> bool {
        true
    }

    fn open_control(
        &self,
        request: destinations::ControlRequest<'_>,
    ) -> Result<Option<destinations::ControlHandle>, destinations::ControlOpenError> {
        crate::run::open_control(request)
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        FIELDS
    }

    fn validate(&self, value: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let config = match Config::parse(value) {
            Ok(config) => config,
            Err(path) => return vec![invalid(path)],
        };
        let mut errors = Vec::new();
        for stream in streams {
            let mode = match stream.sync_mode.as_deref() {
                Some("full_refresh") => SourceSyncMode::FullRefresh,
                Some("incremental") => SourceSyncMode::Incremental,
                _ => continue,
            };
            if let Err(error) = config.mode_for(mode) {
                errors.push(error);
            }
            if destinations::is_deduplicated(config.mode) {
                let of_stream = stream
                    .name
                    .as_deref()
                    .map_or(Cow::Borrowed(&config), |name| config.for_stream(name));
                match &stream.primary_key {
                    Ok(Some(paths)) if !paths.is_empty() => {
                        if !clyote_core::mapping::primary_key_paths_exist(&of_stream.schema, paths)
                        {
                            errors.push(diagnostic(
                                "CLY-PRIMARY-KEY-SCHEMA-MISMATCH",
                                "/schema",
                                "Each MySQL primary key path must resolve to the output schema.",
                            ));
                        }
                    }
                    _ => errors.push(diagnostic(
                        "CLY-PRIMARY-KEY-REQUIRED",
                        "/write_mode",
                        "MySQL deduplicated modes require a primary key.",
                    )),
                }
                if let Some(cursor) = &stream.cursor
                    && let Some(error) = cursor.typing_diagnostic(
                        clyote_core::dedup::declared_cursor(&of_stream.schema, &cursor.field),
                    )
                {
                    errors.push(error);
                }
            }
        }
        errors
    }

    fn load(&self, value: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let config = Config::parse(value).map_err(invalid)?;
        let identity = config.identity().map_err(|_| invalid("/schema"))?;
        Ok(Arc::new(Loaded { config, identity }))
    }
}

struct Loaded {
    config: Config,
    identity: OutputIdentity,
}

impl LoadedDestination for Loaded {
    fn output_identity(&self) -> OutputIdentity {
        self.identity.clone()
    }
    fn stream_output_identity(&self, stream: &str) -> Option<OutputIdentity> {
        self.config.for_stream(stream).identity().ok()
    }
    fn write_mode(&self, mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        self.config.mode_for(mode)
    }
    fn contract_mismatch(&self) -> Diagnostic {
        invalid("/schema")
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn invalid(path: &'static str) -> Diagnostic {
    diagnostic(
        "CLY-MYSQL-DESTINATION-INVALID",
        path,
        "MySQL destination configuration or schema is invalid.",
    )
}

fn diagnostic(code: &'static str, path: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        path: path.into(),
        document: "destination",
        message,
        http_error: None,
    }
}

pub fn register() -> Result<(), destinations::RegistrationError> {
    destinations::register(destinations::DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(Contract),
        flags: destinations::DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(crate::receipt::TerminalRecords)),
    })
    .map(|_| {
        destinations::register_runtime(DESTINATION_TYPE, Arc::new(crate::run::MysqlRuntime));
    })
}

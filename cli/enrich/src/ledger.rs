//! The installation's token ledger: one total of input plus output tokens for every Pipeline that
//! one person or machine hosts, set by environment variables of the deployment contract.
//!
//! - `CLYOTE_TOKEN_LIMIT`: the total. Without it there is no installation total.
//! - `CLYOTE_TOKEN_LIMIT_PERIOD`: `day` or `month` (UTC), optional. Without it the total never restarts.
//! - `CLYOTE_TOKEN_LEDGER`: where the running total lives, an absolute directory,
//!   `gs://<bucket>[/<prefix>]`, `s3://<bucket>[/<prefix>]`, `az://<container>[/<prefix>]` or
//!   `postgres://<host>[:<port>]/<database>`. Required when the limit is set.
//! - For a `postgres://` ledger: `CLYOTE_TOKEN_LEDGER_USERNAME`, `CLYOTE_TOKEN_LEDGER_SECRET` (a
//!   reference to the password, such as `env:LEDGER_PASSWORD`), and optionally
//!   `CLYOTE_TOKEN_LEDGER_SCHEMA` and `CLYOTE_TOKEN_LEDGER_SSL_MODE`.
//!
//! A `gs://`, `s3://` or `az://` address takes everything else from the provider's standard
//! variables, as a configuration address of the same scheme does. A `postgres://` ledger is opened
//! as a `control` block of `type: postgres` with the same settings is: the same TLS rules, the same
//! secret references, the same table.
//!
//! One record per invocation, `enrich/shared/tokens/<period key>/<invocation id>.json` under the ledger's
//! control area (`<ledger>/[<prefix>/]_clyote/control/`), holds `{reserved, used}`. Only the
//! invocation that owns a record writes it, with compare-and-swap, except `clyote enrich ledger release`.
//!
//! **Reservation.** Before a call the invocation adds the call's estimate to `reserved` and writes
//! it, then lists the period's records and sums `used + reserved` over all of them. When the sum
//! passes the limit it takes its reservation back and refuses. After the call it moves the estimate
//! from `reserved` to the actual usage in `used`. Because every invocation writes its reservation
//! before it lists, two invocations that race each see the other's reservation, and neither
//! proceeds on a total that omits it. This rests on a store that lists what was just written, as
//! every one above does.
//!
//! **A write whose answer is lost** may have been taken by the store, so its tokens count as spent:
//! the call is not made, the invocation goes on counting them, and its next write carries them.
//!
//! **The bound on overshoot** is the estimation error only, for the calls that report their usage.
//! Output never exceeds the reserved `max_output_tokens_per_item`, so the total can be passed by at
//! most the sum, over the calls in flight at once, of what each call's actual input exceeds its
//! estimate. (Each call reserves on its own: one write per call, not one per batch of
//! `rate.max_concurrency`; the bound is the same.) A call that ends with no usage, after a timeout for
//! example, settles at zero, although the provider may bill it: the bound does not cover that.
//! A batch job holds its own entry, `job-<job id>.json` in the same folder: before the job is sent its
//! upper bound (the input it carries and the most output it may return) is written as `reserved`,
//! the period's total is read, and the hold is taken back when the total would pass the limit. Two
//! jobs submitted at the same moment therefore see one another's hold. Whichever invocation collects
//! the job (or sees it fail) settles the entry: `reserved` becomes zero and `used` the tokens the job
//! reported. The entry is keyed by the job, so the invocation that submitted it may be long gone.
//! A job that failed leaves no readable usage and settles at zero; a charge the provider made for it
//! is not visible to `clyote enrich`. `clyote enrich ledger release --entry job-<id>` takes back a hold
//! that nobody settled.
//!
//! **A crash** leaves its reservation counted at its estimate: the ledger over-counts a crashed call
//! rather than losing it. `clyote enrich ledger release --entry ID` takes a dead invocation's
//! reservations back.
//!
//! **Unreachable.** When the limit is set and the ledger cannot be read or written, no call is made
//! (`ENR-TOKEN-LEDGER-UNREACHABLE`).

use clyote_core::destinations::{ControlLocation, DestinationStore, StoreAccess};
use clyote_core::execution::SecretBackend;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Datelike, Utc};
use clyote_core::commit::CommitControlPort;
use clyote_enrich::{GlobalError, GlobalTokens, Level, LimitReached, Period};
use clyote_runtime::composition;
use clyote_runtime::consent;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_FAILED, EXIT_SUCCESS};
use clyote_runtime::result::{Console, Process};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::documents::{GCS, LOCAL};
use crate::notice;
use crate::store::{ProcessStores, ResultStore};

pub const ENV_LIMIT: &str = clyote_core::product::env::TOKEN_LIMIT;
pub const ENV_PERIOD: &str = clyote_core::product::env::TOKEN_LIMIT_PERIOD;
pub const ENV_LEDGER: &str = clyote_core::product::env::TOKEN_LEDGER;
pub const ENV_USERNAME: &str = clyote_core::product::env::TOKEN_LEDGER_USERNAME;
pub const ENV_SECRET: &str = clyote_core::product::env::TOKEN_LEDGER_SECRET;
pub const ENV_SCHEMA: &str = clyote_core::product::env::TOKEN_LEDGER_SCHEMA;
pub const ENV_SSL_MODE: &str = clyote_core::product::env::TOKEN_LEDGER_SSL_MODE;

/// The destination types of the stores an address names.
const S3: &str = "s3";
const AZURE_BLOB: &str = "azure_blob";
const POSTGRES: &str = "postgres";

/// What `CLYOTE_TOKEN_LEDGER` takes. The value itself is never printed: an address written with a
/// password in it is refused.
const EXPECTED_LEDGER: &str = "an absolute directory, or an address gs://<bucket>[/<prefix>], \
    s3://<bucket>[/<prefix>], az://<container>[/<prefix>] or \
    postgres://<host>[:<port>]/<database> with no user, password, `?` or `#`";

/// The name a batch job's entry starts with: `job-<job id>`.
pub const JOB_ENTRY_PREFIX: &str = "job-";

/// How many times a reservation re-reads its own record when the write finds it changed. Only an
/// operator command changes a record its invocation owns.
const SWAPS: usize = 4;

/// Where the ledger lives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    Directory(PathBuf),
    Gcs {
        bucket: String,
        prefix: String,
    },
    /// A bucket or a container, with the destination document that opens it.
    S3 {
        bucket: String,
        prefix: String,
        document: Value,
    },
    AzureBlob {
        container: String,
        prefix: String,
        document: Value,
    },
    /// A database, as the `control` block that opens it.
    Postgres {
        address: String,
        control: Box<ControlLocation>,
    },
}

/// The bucket and the prefix of what follows the scheme of an address.
fn bucket_and_prefix(rest: &str) -> Option<(String, String)> {
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    (!bucket.is_empty()).then(|| (bucket.to_owned(), prefix.trim_matches('/').to_owned()))
}

/// The host and port of `<host>[:<port>]`; an IPv6 address is written in brackets.
fn host_and_port(server: &str) -> Option<(&str, Option<u16>)> {
    let (host, port) = if let Some(bracketed) = server.strip_prefix('[') {
        let (host, rest) = bracketed.split_once(']')?;
        match rest {
            "" => (host, None),
            _ => (host, Some(rest.strip_prefix(':')?)),
        }
    } else {
        match server.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (server, None),
        }
    };
    let port = match port {
        Some(port) => Some(port.parse::<u16>().ok().filter(|port| *port != 0)?),
        None => None,
    };
    (!host.is_empty()).then_some((host, port))
}

fn invalid(name: &str, expected: &str) -> Refusal {
    Refusal {
        code: "ENR-TOKEN-LEDGER-INVALID",
        message: format!("{name} must be {expected}."),
    }
}

/// Refuses a store of `destination_type` that this build does not have.
fn require_store(destination_type: &str) -> Result<(), Refusal> {
    crate::documents::register();
    if clyote_core::destinations::runtime(destination_type).is_some() {
        return Ok(());
    }
    Err(Refusal {
        code: "ENR-TOKEN-LEDGER-INVALID",
        message: format!(
            "{ENV_LEDGER} names a store that this build cannot open: {}",
            clyote_core::destinations::not_compiled(destination_type)
                .unwrap_or("it has no destination of this type.")
        ),
    })
}

impl Location {
    /// Reads the address `text`, and through `get` the variables its scheme takes. Offline: it
    /// opens nothing.
    fn parse(text: &str, get: &dyn Fn(&str) -> Option<String>) -> Result<Self, Refusal> {
        let not_an_address = || invalid(ENV_LEDGER, EXPECTED_LEDGER);
        if let Some(rest) = text.strip_prefix("gs://") {
            let (bucket, prefix) = bucket_and_prefix(rest).ok_or_else(not_an_address)?;
            return Ok(Self::Gcs { bucket, prefix });
        }
        for scheme in ["s3", "az"] {
            let Some(rest) = text
                .strip_prefix(scheme)
                .and_then(|rest| rest.strip_prefix("://"))
            else {
                continue;
            };
            // No signature or token is written in an address.
            if rest.contains(['?', '#', '@']) {
                return Err(not_an_address());
            }
            let (bucket, prefix) = bucket_and_prefix(rest).ok_or_else(not_an_address)?;
            require_store(if scheme == "s3" { S3 } else { AZURE_BLOB })?;
            let document = clyote_destinations::bucket_address_document(scheme, &bucket, &|name| {
                get(name).filter(|value| !value.is_empty())
            })
            .map_err(|message| Refusal {
                code: "ENR-TOKEN-LEDGER-INVALID",
                message: format!("{ENV_LEDGER}: {message}"),
            })?;
            return Ok(if scheme == "s3" {
                Self::S3 {
                    bucket,
                    prefix,
                    document,
                }
            } else {
                Self::AzureBlob {
                    container: bucket,
                    prefix,
                    document,
                }
            });
        }
        if let Some(rest) = text.strip_prefix("postgres://") {
            return Self::postgres(rest, get);
        }
        let path = PathBuf::from(text);
        if path.is_absolute() {
            Ok(Self::Directory(path))
        } else {
            Err(not_an_address())
        }
    }

    fn postgres(rest: &str, get: &dyn Fn(&str) -> Option<String>) -> Result<Self, Refusal> {
        let not_an_address = || invalid(ENV_LEDGER, EXPECTED_LEDGER);
        // A password is never part of the address, in any of the places one can be written.
        if rest.contains(['?', '#', '@']) {
            return Err(not_an_address());
        }
        let (server, database) = rest
            .trim_end_matches('/')
            .split_once('/')
            .filter(|(_, database)| !database.is_empty() && !database.contains('/'))
            .ok_or_else(not_an_address)?;
        let (host, port) = host_and_port(server).ok_or_else(not_an_address)?;
        let setting = |name: &str| {
            get(name)
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let username = setting(ENV_USERNAME).ok_or_else(|| {
            invalid(
                ENV_USERNAME,
                "set to the user of a postgres:// token ledger",
            )
        })?;
        let secret_expected = "a secret reference to the password of the postgres:// token \
            ledger, such as env:LEDGER_PASSWORD, never the password itself";
        let secret = setting(ENV_SECRET).ok_or_else(|| invalid(ENV_SECRET, secret_expected))?;
        let mut control = json!({
            "type": POSTGRES,
            "host": host,
            "database": database,
            "username": username,
        });
        if let Some(port) = port {
            control["port"] = port.into();
        }
        if let Some(schema) = setting(ENV_SCHEMA) {
            control["target_schema"] = schema.into();
        }
        if let Some(mode) = setting(ENV_SSL_MODE) {
            control["ssl_mode"] = mode.into();
        }
        require_store(POSTGRES)?;
        let document = json!({"control": control, "control_secret": secret});
        let refused = |path: &str, message: &str| match path {
            "/control/username" => invalid(ENV_USERNAME, "the name of a database user"),
            "/control_secret" => invalid(ENV_SECRET, secret_expected),
            "/control/target_schema" => invalid(ENV_SCHEMA, "the name of a PostgreSQL schema"),
            "/control/ssl_mode" => invalid(
                ENV_SSL_MODE,
                "`verify-full`, or `disable` for a server on this machine only",
            ),
            "/control/host" | "/control/port" | "/control/database" | "/control" => {
                not_an_address()
            }
            _ => Refusal {
                code: "ENR-TOKEN-LEDGER-INVALID",
                message: format!("{ENV_LEDGER}: {message}"),
            },
        };
        let control = ControlLocation::parse(&document)
            .map_err(|path| refused(path, "the location is not usable."))?
            .ok_or_else(not_an_address)?;
        control
            .check()
            .map_err(|(path, message)| refused(path, message))?;
        Ok(Self::Postgres {
            address: format!("postgres://{server}/{database}"),
            control: Box::new(control),
        })
    }

    /// The location as the person wrote it.
    pub fn text(&self) -> String {
        let bucket_text = |scheme: &str, bucket: &str, prefix: &str| {
            if prefix.is_empty() {
                format!("{scheme}://{bucket}")
            } else {
                format!("{scheme}://{bucket}/{prefix}")
            }
        };
        match self {
            Self::Directory(path) => path.display().to_string(),
            Self::Gcs { bucket, prefix } => bucket_text("gs", bucket, prefix),
            Self::S3 { bucket, prefix, .. } => bucket_text("s3", bucket, prefix),
            Self::AzureBlob {
                container, prefix, ..
            } => bucket_text("az", container, prefix),
            Self::Postgres { address, .. } => address.clone(),
        }
    }

    /// The store of the ledger, created where the store has something to create. It is a control
    /// store of its own: no local paid-result directory beside it.
    fn open(&self) -> Result<ResultStore<DestinationStore>, String> {
        let (kind, document, bucket, prefix) = match self {
            Self::Directory(path) => (LOCAL, None, path.to_string_lossy().into_owned(), ""),
            Self::Gcs { bucket, prefix } => (GCS, None, bucket.clone(), prefix.as_str()),
            Self::S3 {
                bucket,
                prefix,
                document,
            } => (S3, Some(document), bucket.clone(), prefix.as_str()),
            Self::AzureBlob {
                container,
                prefix,
                document,
            } => (
                AZURE_BLOB,
                Some(document),
                container.clone(),
                prefix.as_str(),
            ),
            Self::Postgres { control, .. } => {
                let store = Self::database(control, StoreAccess::Create)?
                    .ok_or("destination_control_unavailable")?;
                return Ok(ResultStore::new(store, ""));
            }
        };
        let document = match document {
            Some(document) => serde_json::to_vec(document).map_err(|error| error.to_string())?,
            None => b"{}".to_vec(),
        };
        let store = ProcessStores::open_document(kind, &document, &bucket, prefix)?;
        Ok(ResultStore::new(store, prefix))
    }

    /// As [`Self::open`], for a command that only reads: `None` for a database that has no control
    /// table yet, which holds nothing and is left as it is.
    fn open_to_read(&self) -> Result<Option<ResultStore<DestinationStore>>, String> {
        match self {
            Self::Postgres { control, .. } => {
                Ok(Self::database(control, StoreAccess::ExistingOnly)?
                    .map(|store| ResultStore::new(store, "")))
            }
            _ => self.open().map(Some),
        }
    }

    fn database(
        control: &ControlLocation,
        access: StoreAccess,
    ) -> Result<Option<DestinationStore>, String> {
        crate::documents::register();
        let environment = |name: &str| std::env::var(name).ok();
        let mut secrets: Box<dyn SecretBackend> =
            match of_the_operator(control.secret_reference(), environment) {
                Some(reference) => Box::new(
                    composition::secrets_with(reference).map_err(|_| "secret_unavailable")?,
                ),
                None => crate::store::secret_backend()?,
            };
        Ok(control.find(&mut *secrets, access)?)
    }
}

/// The reference of the ledger's password that the list of `--secret-ref` need not hold: the one
/// the environment gives, for a ledger the environment names. A ledger that `settings.yaml` names
/// stays on the list, because a project can write that file.
fn of_the_operator(
    reference: Option<&str>,
    environment: impl Fn(&str) -> Option<String>,
) -> Option<&str> {
    reference.filter(|reference| {
        environment(ENV_LEDGER).is_some()
            && environment(ENV_SECRET).is_some_and(|value| value.trim() == *reference)
    })
}

/// The installation's total, as the environment states it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GlobalConfig {
    pub limit: u64,
    pub period: Option<Period>,
    pub location: Location,
}

/// A refusal to start: a registered code and what to change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
}

impl GlobalConfig {
    /// Reads the three variables through `get`. `None` when `CLYOTE_TOKEN_LIMIT` is not set.
    ///
    /// # Errors
    /// A variable that cannot be read (`ENR-TOKEN-LEDGER-INVALID`), or a limit with no ledger
    /// (`ENR-TOKEN-LEDGER-REQUIRED`).
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, Refusal> {
        let Some(limit) = get(ENV_LIMIT) else {
            return Ok(None);
        };
        let limit = limit
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|limit| (1..=(1 << 50)).contains(limit))
            .ok_or_else(|| invalid(ENV_LIMIT, "an integer of tokens, at least 1"))?;
        let period = match get(ENV_PERIOD).as_deref().map(str::trim) {
            None | Some("") => None,
            Some("day") => Some(Period::Day),
            Some("month") => Some(Period::Month),
            Some(_) => return Err(invalid(ENV_PERIOD, "`day` or `month`")),
        };
        let Some(ledger) = get(ENV_LEDGER).filter(|text| !text.trim().is_empty()) else {
            return Err(Refusal {
                code: "ENR-TOKEN-LEDGER-REQUIRED",
                message: format!(
                    "{ENV_LIMIT} is set but {ENV_LEDGER} is not: set it to a directory or a gs://, s3://, az:// or postgres:// address, the same one for every Pipeline that shares the limit."
                ),
            });
        };
        let location = Location::parse(ledger.trim(), &get)?;
        Ok(Some(Self {
            limit,
            period,
            location,
        }))
    }

    /// Reads the process environment, and `settings.yaml` for what it does not set.
    ///
    /// # Errors
    /// As [`Self::from_env`].
    pub fn from_process_env() -> Result<Option<Self>, Refusal> {
        Self::from_env(process_variable)
    }
}

/// A variable of the installation's token limit: the environment's, else what the `settings.yaml`
/// of the Pipeline this process loaded says.
fn process_variable(name: &str) -> Option<String> {
    layered(
        name,
        |name| std::env::var(name).ok(),
        clyote_core::settings::noted().as_ref(),
    )
}

/// A variable that is set wins over the file, whatever it holds.
fn layered(
    name: &str,
    environment: impl Fn(&str) -> Option<String>,
    settings: Option<&clyote_core::settings::Settings>,
) -> Option<String> {
    environment(name).or_else(|| settings.and_then(|settings| settings.token_variable(name)))
}

/// The key of the period `at` belongs to: the name of the folder that holds its records.
pub fn period_key(period: Option<Period>, at: DateTime<Utc>) -> String {
    match period {
        Some(Period::Day) => format!("dt={}", at.date_naive()),
        Some(Period::Month) => format!("mo={:04}-{:02}", at.year(), at.month()),
        None => "total".to_owned(),
    }
}

fn folder(key: &str) -> String {
    format!("enrich/shared/tokens/{key}/")
}

/// What one invocation holds in the ledger.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    reserved: u64,
    used: u64,
}

impl Record {
    fn total(self) -> u64 {
        self.reserved.saturating_add(self.used)
    }
}

/// One invocation's view of the ledger.
pub struct Ledger<C> {
    store: Arc<ResultStore<C>>,
    config: GlobalConfig,
    key: String,
    path: String,
    /// What this invocation has written, and the generation it wrote it at.
    own: Mutex<(Record, Option<u64>)>,
}

impl<C> std::fmt::Debug for Ledger<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// The ledger of this process, opened at the location the environment names. A location that
/// cannot be opened is a ledger that cannot be reached: the first call is refused with
/// `ENR-TOKEN-LEDGER-UNREACHABLE`, so a run that needs no call still ends, and one that needs a call
/// stops before it.
pub fn open(config: &GlobalConfig, invocation: &str, now: DateTime<Utc>) -> Arc<dyn GlobalTokens> {
    match config.location.open() {
        Ok(store) => Arc::new(Ledger::new(Arc::new(store), config, invocation, now)),
        Err(code) => Arc::new(Unopened(format!(
            "the ledger {} cannot be opened ({code})",
            config.location.text()
        ))),
    }
}

/// Opens the installation's ledger when `CLYOTE_TOKEN_LIMIT` is set, and prints the entry's id, which
/// `clyote enrich ledger release` takes.
///
/// # Errors
/// A variable that cannot be read, or a limit with no ledger.
pub fn open_from_env() -> Result<Option<Arc<dyn GlobalTokens>>, Refusal> {
    let Some(config) = GlobalConfig::from_process_env()? else {
        return Ok(None);
    };
    let entry = uuid::Uuid::new_v4().simple().to_string();
    let global = open(&config, &entry, Utc::now());
    notice::ledger_entry(&entry);
    Ok(Some(global))
}

/// A ledger whose location could not be opened.
#[derive(Debug)]
struct Unopened(String);

impl GlobalTokens for Unopened {
    fn reserve(&self, _: u64) -> Result<(), GlobalError> {
        Err(GlobalError::Unreachable(self.0.clone()))
    }

    fn settle(&self, _: u64, _: u64) -> Result<(), String> {
        Err(self.0.clone())
    }

    fn check(&self, _: u64) -> Result<(), GlobalError> {
        Err(GlobalError::Unreachable(self.0.clone()))
    }

    fn record(&self, _: u64) -> Result<(), String> {
        Err(self.0.clone())
    }
}

impl<C: CommitControlPort + Send> Ledger<C> {
    pub fn new(
        store: Arc<ResultStore<C>>,
        config: &GlobalConfig,
        invocation: &str,
        now: DateTime<Utc>,
    ) -> Self {
        let key = period_key(config.period, now);
        Self {
            store,
            config: config.clone(),
            path: format!("{}{invocation}.json", folder(&key)),
            key,
            own: Mutex::new((Record::default(), None)),
        }
    }

    fn reached(&self, used: u64, needed: u64) -> LimitReached {
        LimitReached {
            level: Level::Global,
            key: ENV_LIMIT.to_owned(),
            pointer: String::new(),
            used,
            limit: self.config.limit,
            needed,
            period: self.config.period,
            ledger: self.config.location.text(),
        }
    }

    /// Writes `next` as this invocation's record. A record an operator changed is read again, and
    /// so is one an earlier write reached although its answer was lost.
    ///
    /// `next` is what the invocation holds from here on, whether the write succeeds or not: the
    /// store may have taken a write whose answer did not arrive, so its tokens count as spent, and
    /// the next write carries them.
    fn write(&self, own: &mut (Record, Option<u64>), next: Record) -> Result<(), String> {
        own.0 = next;
        let text = serde_json::to_string(&next).map_err(|error| error.to_string())?;
        for _ in 0..SWAPS {
            match self.store.swap_object(&self.path, own.1, &text)? {
                Some(generation) => {
                    own.1 = Some(generation);
                    return Ok(());
                }
                None => {
                    // Another writer got there first: `clyote enrich ledger release`, or a write of
                    // this invocation whose answer was lost. This invocation's own figures are the
                    // ones it holds.
                    own.1 = self.store.read_versioned(&self.path)?.map(|(_, g)| g);
                }
            }
        }
        Err(format!("{} kept changing under this invocation", self.path))
    }

    /// The sum of `used + reserved` over every record of the period.
    fn total(&self) -> Result<u64, String> {
        let mut total = 0u64;
        for path in self.store.list_objects(&folder(&self.key))? {
            let Some((text, _)) = self.store.read_versioned(&path)? else {
                continue;
            };
            let record: Record = serde_json::from_str(&text)
                .map_err(|_| format!("{path} is not a ledger record"))?;
            total = total.saturating_add(record.total());
        }
        Ok(total)
    }

    /// The installation's tokens used and reserved in the current period, for display.
    ///
    /// # Errors
    /// The store's failure.
    pub fn used(&self) -> Result<u64, String> {
        self.total()
    }
}

impl<C: CommitControlPort + Send> GlobalTokens for Ledger<C> {
    fn reserve(&self, tokens: u64) -> Result<(), GlobalError> {
        let unreachable = GlobalError::Unreachable;
        let mut own = self.own.lock().unwrap_or_else(PoisonError::into_inner);
        let before = own.0;
        let mut next = before;
        next.reserved = next.reserved.saturating_add(tokens);
        self.write(&mut own, next).map_err(unreachable)?;
        let total = match self.total() {
            Ok(total) => total,
            Err(message) => {
                // The reservation stays counted: it is the safe side of a ledger that cannot be read.
                return Err(GlobalError::Unreachable(message));
            }
        };
        if total > self.config.limit {
            self.write(&mut own, before)
                .map_err(GlobalError::Unreachable)?;
            return Err(GlobalError::Over(
                self.reached(total.saturating_sub(tokens), tokens),
            ));
        }
        Ok(())
    }

    fn settle(&self, reserved: u64, used: u64) -> Result<(), String> {
        let mut own = self.own.lock().unwrap_or_else(PoisonError::into_inner);
        let mut next = own.0;
        next.reserved = next.reserved.saturating_sub(reserved);
        next.used = next.used.saturating_add(used);
        self.write(&mut own, next)
    }

    fn check(&self, tokens: u64) -> Result<(), GlobalError> {
        let total = self.total().map_err(GlobalError::Unreachable)?;
        if total.saturating_add(tokens) > self.config.limit {
            return Err(GlobalError::Over(self.reached(total, tokens)));
        }
        Ok(())
    }

    fn record(&self, used: u64) -> Result<(), String> {
        self.settle(0, used)
    }

    fn reserve_job(&self, job: &str, tokens: u64) -> Result<String, GlobalError> {
        let path = job_path(&self.key, job);
        let held = serde_json::to_string(&Record {
            reserved: tokens,
            used: 0,
        })
        .map_err(|error| GlobalError::Unreachable(error.to_string()))?;
        // Create-only: a hold that is already there is this job's own, from a submission that was
        // retried, and it counts once.
        let generation = match self
            .store
            .swap_object(&path, None, &held)
            .map_err(GlobalError::Unreachable)?
        {
            Some(generation) => generation,
            // The store's client may send one write twice and be told the second time that the
            // object is there: a hold equal to this one is checked against the limit like a new one.
            None => match self
                .store
                .read_versioned(&path)
                .map_err(GlobalError::Unreachable)?
            {
                Some((text, generation)) if text == held => generation,
                _ => return Ok(self.key.clone()),
            },
        };
        // The hold stays counted when the ledger cannot be read: the safe side.
        let total = self.total().map_err(GlobalError::Unreachable)?;
        if total > self.config.limit {
            let released = serde_json::to_string(&Record::default())
                .map_err(|error| GlobalError::Unreachable(error.to_string()))?;
            self.store
                .swap_object(&path, Some(generation), &released)
                .map_err(GlobalError::Unreachable)?;
            return Err(GlobalError::Over(
                self.reached(total.saturating_sub(tokens), tokens),
            ));
        }
        Ok(self.key.clone())
    }

    fn settle_job(&self, job: &str, handle: &str, used: u64) -> Result<(), String> {
        let key = if handle.is_empty() {
            self.key.as_str()
        } else {
            handle
        };
        let path = job_path(key, job);
        for _ in 0..SWAPS {
            let Some((text, generation)) = self.store.read_versioned(&path)? else {
                // No hold was made for this job (it was submitted before holds existed): its
                // usage is counted on this invocation's entry.
                return self.record(used);
            };
            let mut record: Record = serde_json::from_str(&text)
                .map_err(|_| format!("{path} is not a ledger record"))?;
            record.reserved = 0;
            // The job's whole figure: settling twice leaves the same record.
            record.used = used;
            let next = serde_json::to_string(&record).map_err(|error| error.to_string())?;
            if self
                .store
                .swap_object(&path, Some(generation), &next)?
                .is_some()
            {
                return Ok(());
            }
        }
        Err(format!("{path} kept changing under this invocation"))
    }
}

/// The entry of the batch job `job` in the period folder `key`.
fn job_path(key: &str, job: &str) -> String {
    format!("{}{JOB_ENTRY_PREFIX}{job}.json", folder(key))
}

/// What an entry of the ledger holds, for display.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryView {
    /// The name of the record without `.json`: the invocation's id, or `job-<id>` for a batch job.
    pub entry: String,
    pub reserved: u64,
    pub used: u64,
}

impl EntryView {
    /// The entry holds a batch job's reservation.
    pub fn is_job(&self) -> bool {
        self.entry.starts_with(JOB_ENTRY_PREFIX)
    }
}

/// Every entry of the period `now` belongs to, in name order, read without writing.
///
/// # Errors
/// The ledger cannot be opened or read, or a record is not a ledger record.
pub fn entries(config: &GlobalConfig, now: DateTime<Utc>) -> Result<Vec<EntryView>, String> {
    let store = config
        .location
        .open_to_read()
        .map_err(|code| format!("the ledger cannot be opened ({code})"))?;
    match store {
        Some(store) => entries_in(&store, &period_key(config.period, now)),
        None => Ok(Vec::new()),
    }
}

/// [`entries`] over an open store, for the period folder `key`.
///
/// # Errors
/// The ledger cannot be read, or a record is not a ledger record.
pub fn entries_in<C: CommitControlPort + Send>(
    store: &ResultStore<C>,
    key: &str,
) -> Result<Vec<EntryView>, String> {
    let prefix = folder(key);
    let mut found = Vec::new();
    for path in store.list_objects(&prefix)? {
        let Some((text, _)) = store.read_versioned(&path)? else {
            continue;
        };
        let record: Record =
            serde_json::from_str(&text).map_err(|_| format!("{path} is not a ledger record"))?;
        let entry = path
            .strip_prefix(&prefix)
            .and_then(|name| name.strip_suffix(".json"))
            .unwrap_or(&path)
            .to_owned();
        found.push(EntryView {
            entry,
            reserved: record.reserved,
            used: record.used,
        });
    }
    found.sort_by(|a, b| a.entry.cmp(&b.entry));
    Ok(found)
}

/// The ledger's figures for display: the installation's use in the current period, and what is left.
pub struct Usage {
    pub config: GlobalConfig,
    pub used: u64,
}

impl Usage {
    pub fn remaining(&self) -> u64 {
        self.config.limit.saturating_sub(self.used)
    }
}

/// Reads the installation's use in the period `now` belongs to.
///
/// # Errors
/// The ledger cannot be opened or read.
pub fn usage(config: &GlobalConfig, now: DateTime<Utc>) -> Result<Usage, String> {
    let store = config
        .location
        .open_to_read()
        .map_err(|code| format!("the ledger cannot be opened ({code})"))?;
    let used = match store {
        Some(store) => Ledger::new(Arc::new(store), config, "display", now).used()?,
        None => 0,
    };
    Ok(Usage {
        config: config.clone(),
        used,
    })
}

#[derive(clap::Subcommand)]
pub enum LedgerCommand {
    /// Take back the reservations of a run that died, so they stop counting against the installation
    /// total. Tokens it really used stay counted.
    Release(ReleaseArgs),
}

/// The process entry of `clyote enrich ledger`.
pub fn ledger(command: &LedgerCommand) -> ExitCode {
    match command {
        LedgerCommand::Release(args) => release(args),
    }
}

/// The flags of `clyote enrich ledger release`.
#[derive(clap::Args, Clone)]
pub struct ReleaseArgs {
    /// The ledger entry whose reservations are taken back: the name of its record, without `.json`,
    /// as `clyote run --with-enrich` prints it on standard error when it starts.
    #[arg(long, value_name = "ID")]
    pub entry: String,
    /// Say how many tokens would be released, and write nothing.
    #[arg(long, conflicts_with = "yes")]
    pub plan: bool,
    /// Release without asking. Needed without a terminal.
    #[arg(long)]
    pub yes: bool,
    /// Print the result as JSON.
    #[arg(long)]
    pub json: bool,
}

/// Takes back the reservations of an invocation that died: its `reserved` becomes zero in every
/// period it wrote, and its `used` stays. Nothing else is written. Effect: `changes_state`.
pub fn release(args: &ReleaseArgs) -> ExitCode {
    let location = match clyote_runtime::config_location::root() {
        Ok(location) => location,
        Err(refusal) => return refusal.exit(args.json),
    };
    let folder = settings_folder(location, Path::new("."), clyote_core::home::config_root);
    clyote_core::settings::note_folder(&folder);
    release_with(args, &mut Process, process_variable)
}

/// The folder whose `settings.yaml` a release reads, so that it finds the ledger a run wrote. No
/// Pipeline is named, so it is the folder of the Pipelines a run would take by name: the config
/// location, else `here` when it is a project, else the configuration folder.
fn settings_folder(
    location: Option<PathBuf>,
    here: &Path,
    config_root: impl FnOnce() -> PathBuf,
) -> PathBuf {
    location.unwrap_or_else(|| {
        if here.join("pipelines").is_dir() || here.join("manifests").is_dir() {
            here.to_path_buf()
        } else {
            config_root().join(clyote_core::commit::hidden_area::CONFIG_DIR)
        }
    })
}

fn release_with(
    args: &ReleaseArgs,
    console: &mut dyn Console,
    get: impl Fn(&str) -> Option<String>,
) -> ExitCode {
    let refuse = |console: &mut dyn Console, code: &str, message: &str| {
        if args.json {
            console.err(&json!({"code": code, "message": message}).to_string());
        } else {
            console.err(&clyote_runtime::view::failure_lines(
                code,
                format!("enrich: {code}: {message}"),
            ));
        }
    };
    let config = match GlobalConfig::from_env(&get) {
        Ok(Some(config)) => config,
        Ok(None) => {
            // Releasing needs only the ledger's location.
            let Some(text) = get(ENV_LEDGER).filter(|text| !text.trim().is_empty()) else {
                refuse(
                    console,
                    "ENR-TOKEN-LEDGER-REQUIRED",
                    "Set CLYOTE_TOKEN_LEDGER to the ledger to release from.",
                );
                return ExitCode::from(EXIT_NOT_STARTED);
            };
            let location = match Location::parse(text.trim(), &get) {
                Ok(location) => location,
                Err(refusal) => {
                    refuse(console, refusal.code, &refusal.message);
                    return ExitCode::from(EXIT_NOT_STARTED);
                }
            };
            GlobalConfig {
                limit: 1,
                period: None,
                location,
            }
        }
        Err(refusal) => {
            refuse(console, refusal.code, &refusal.message);
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    // A plan writes nothing, so it creates nothing either.
    let opened = if args.plan {
        config.location.open_to_read()
    } else {
        config.location.open().map(Some)
    };
    let store = match opened {
        Ok(store) => store,
        Err(code) => {
            refuse(
                console,
                "ENR-TOKEN-LEDGER-UNREACHABLE",
                &format!("The ledger cannot be opened ({code})."),
            );
            return ExitCode::from(EXIT_RUN_FAILED);
        }
    };
    if args.plan {
        let reserved = match &store {
            Some(store) => reserved_in(store, &args.entry),
            None => Ok(0),
        };
        return match reserved {
            Ok(reserved) => {
                if args.json {
                    console.out(
                        &json!({"entry": args.entry, "would_release_tokens": reserved}).to_string(),
                    );
                } else {
                    console.out(&format!(
                        "Plan: {reserved} reserved token(s) of ledger entry {} would be released. Nothing was written.",
                        args.entry
                    ));
                }
                ExitCode::from(EXIT_SUCCESS)
            }
            Err(message) => {
                refuse(console, "ENR-TOKEN-LEDGER-UNREACHABLE", &message);
                ExitCode::from(EXIT_RUN_FAILED)
            }
        };
    }
    let question = format!(
        "This takes back the tokens ledger entry {} still reserves; do it only when its run has \
         stopped. --plan says how many. Continue?",
        args.entry
    );
    if let Err(exit) = consent::require(args.yes, &question, "enrich ledger release", args.json) {
        return exit.0;
    }
    // Without `--plan` the store was opened for writing.
    let released = match &store {
        Some(store) => release_in(store, &args.entry),
        None => Ok(0),
    };
    match released {
        Ok(released) => {
            if args.json {
                console.out(&json!({"entry": args.entry, "released_tokens": released}).to_string());
            } else {
                console.out(&format!(
                    "Released {released} reserved token(s) of ledger entry {}.",
                    args.entry
                ));
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(message) => {
            refuse(console, "ENR-TOKEN-LEDGER-UNREACHABLE", &message);
            ExitCode::from(EXIT_RUN_FAILED)
        }
    }
}

/// The records of `invocation`, one for each period it wrote.
fn records_of<C: CommitControlPort + Send>(
    store: &ResultStore<C>,
    invocation: &str,
) -> Result<Vec<String>, String> {
    let suffix = format!("/{invocation}.json");
    let mut paths = store.list_objects("enrich/shared/tokens/")?;
    paths.retain(|path| path.ends_with(&suffix));
    Ok(paths)
}

/// The tokens the records of `invocation` still reserve, which [`release_in`] would take back.
pub fn reserved_in<C: CommitControlPort + Send>(
    store: &ResultStore<C>,
    invocation: &str,
) -> Result<u64, String> {
    let mut reserved = 0u64;
    for path in records_of(store, invocation)? {
        let Some((text, _)) = store.read_versioned(&path)? else {
            continue;
        };
        let record: Record =
            serde_json::from_str(&text).map_err(|_| format!("{path} is not a ledger record"))?;
        reserved = reserved.saturating_add(record.reserved);
    }
    Ok(reserved)
}

/// Sets `reserved` to zero in every record of `invocation`, and returns the tokens released.
pub fn release_in<C: CommitControlPort + Send>(
    store: &ResultStore<C>,
    invocation: &str,
) -> Result<u64, String> {
    let mut released = 0u64;
    for path in records_of(store, invocation)? {
        for _ in 0..SWAPS {
            let Some((text, generation)) = store.read_versioned(&path)? else {
                break;
            };
            let mut record: Record = serde_json::from_str(&text)
                .map_err(|_| format!("{path} is not a ledger record"))?;
            let was = record.reserved;
            record.reserved = 0;
            let next = serde_json::to_string(&record).map_err(|error| error.to_string())?;
            if store.swap_object(&path, Some(generation), &next)?.is_some() {
                released = released.saturating_add(was);
                break;
            }
        }
    }
    Ok(released)
}

#[cfg(test)]
#[path = "../tests/unit/ledger/tests.rs"]
mod tests;

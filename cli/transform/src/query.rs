//! `clyote query`: one `SELECT` over the committed tables of a Pipeline, which are its selected
//! streams and the tables its transform and enrich stages write. Each table the SQL names is read
//! from the destination it was committed to, object by object, with the engine and the limits of a
//! transform stage. A destination that keeps its rows in database tables hands them to the same
//! engine page by page, so the SQL is one dialect everywhere and the database never sees it.
//!
//! It only reads: no lease is taken, no cursor moves, nothing is written, no model is called and
//! nothing is sent to the source. A limit that is passed refuses the query, so a result is never
//! made from part of the rows.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, PoisonError, TryLockError};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use clyote_core::commit::{
    CommitControlPort, CommitError, CommitPointer, ExternalTableRef, MAX_OBJECT_BYTES,
    MAX_OBJECT_DECODE_MEMORY_BYTES, MAX_OBJECT_RECORDS, ObjectRef,
};
use clyote_core::destinations::{
    CancelReading, CommittedTable as TableAsked, CommittedTables, DestinationStore,
    RoundedIntegers, StoreAccess, StoreRefusal, StoreRequest,
};
use clyote_core::execution::{DestinationFormat, ExecutionError};
use clyote_core::mapping::{CLYOTE_COLUMN_PREFIX, OutputIdentity};
use clyote_core::transform::Tool;
use clyote_core::{Diagnostic, ValidatedConfiguration, ValidationFailure};
use clyote_runtime::derived::convert::{
    batches_to_rows, committed_batches, empty_batch, rows_batch,
};
use clyote_runtime::exit::{EXIT_RUN_FAILED, EXIT_SUCCESS, operator_commit_error};
use clyote_runtime::result::{Console, Process, print_run_error, start_failed};
use clyote_runtime::suggest::Asked;
use clyote_runtime::{limits, load, pipeline_arg, resources, samples, table};
use clyote_transform::{LimitKind, PlanError, Relation, TableName, TransformError};
use serde_json::{Value, json};

use crate::command::register;
use crate::transform::LIMITS;

mod list;
mod names;
use names::chosen;

/// The rows printed when `--limit` does not say. Every row is still read and counted.
const SHOWN_ROWS: usize = 50;
/// The most bytes of a `--file`.
const MAX_SQL_BYTES: u64 = 1 << 20;
/// The wait for one read of a destination.
const READ_TIMEOUT: Duration = Duration::from_secs(60);
/// Rows in one batch handed to the engine.
const BATCH_ROWS: usize = 2_048;
/// The name the engine gives the one output of a query.
const OUTPUT: &str = "query";

#[derive(clap::Args, Clone, Default)]
pub struct QueryArgs {
    /// Pipeline document whose committed tables are read.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// One SELECT over the committed tables.
    #[arg(
        long,
        value_name = "SQL",
        required_unless_present_any = ["file", "list"],
        conflicts_with = "file"
    )]
    pub sql: Option<String>,
    /// Read the SELECT from this file.
    #[arg(long, value_name = "FILE")]
    pub file: Option<PathBuf>,
    /// The most rows to print [default 50]. Every row is still read and counted.
    #[arg(long = "limit", alias = "show", value_name = "N")]
    pub show: Option<usize>,
    /// Print the result, or the failure, as JSON.
    #[arg(long)]
    pub json: bool,
    /// The folder of the sample the command works in, made by its parent: see
    /// `clyote_runtime::samples`.
    #[arg(long, hide = true, value_name = "PATH")]
    pub sample_folder: Option<PathBuf>,
    /// List the tables, with no SELECT: what the parent does when it is given none.
    #[arg(long, hide = true, conflicts_with_all = ["sql", "file"])]
    pub list: bool,
    /// The Pipeline as the parent was given it, which a hint names it by.
    #[arg(long, hide = true, value_name = "NAME")]
    pub asked: Option<String>,
    /// The source whose sample is asked, which no Pipeline names.
    #[arg(long, hide = true, value_name = "SOURCE")]
    pub of_source: Option<String>,
}

/// Why a query gave no result.
#[derive(Debug)]
struct Refusal {
    code: &'static str,
    /// `true` when the SQL or the read failed, which exits with `3`; `false` for what is refused
    /// before any table is read, which exits with `2`.
    ran: bool,
    message: String,
}

impl Refusal {
    /// Refused before any row was read.
    fn before(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            ran: false,
            message: message.into(),
        }
    }

    /// The SQL was refused, or reading for it failed.
    fn during(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            ran: true,
            message: message.into(),
        }
    }
}

/// Where a table of the Pipeline was committed.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Place {
    /// A stream of the extraction, by its stream key.
    Stream { key: String },
    /// A table that a stage writes.
    Stage { tool: Tool, id: String },
}

/// A table a query may name.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Table {
    name: String,
    place: Place,
    /// The name the destination gives the table, when that is another one.
    alias: Option<String>,
}

impl Table {
    /// What a refusal calls the table.
    fn label(&self) -> String {
        match &self.place {
            Place::Stream { key } => {
                format!("the stream {}", clyote_core::commit::stream_label(key))
            }
            Place::Stage { tool, id } => {
                format!("the table {} of the {} stage {id}", self.name, tool.key())
            }
        }
    }

    /// The command that commits the table, of what `asked` names.
    fn command(&self, asked: Asked<'_>) -> String {
        match &self.place {
            Place::Stream { .. } => format!("`{}`", asked.run(None, false)),
            Place::Stage {
                tool: Tool::Transform,
                id,
            } => format!("`{}`", asked.run(Some(id), false)),
            Place::Stage {
                tool: Tool::Enrich,
                id,
            } => format!(
                "`{}`, which calls a model and costs money,",
                asked.run(Some(id), true)
            ),
        }
    }
}

/// The rows of one committed table, read from its destination while a query asks for them.
#[derive(Clone)]
struct CommittedTable {
    store: Arc<Mutex<DestinationStore>>,
    objects: Arc<[ObjectRef]>,
    document: Arc<Value>,
    identity: OutputIdentity,
    format: DestinationFormat,
    schema: SchemaRef,
    memory_bytes: usize,
}

impl CommittedTable {
    /// The batches of one object, whose rows are the count the commit records.
    fn batches(&self, object: &ObjectRef) -> Result<Vec<RecordBatch>, String> {
        if object.bytes > MAX_OBJECT_BYTES as u64 || object.records > MAX_OBJECT_RECORDS as u64 {
            return Err(format!(
                "a committed object is past what one object may hold ({MAX_OBJECT_BYTES} bytes, {MAX_OBJECT_RECORDS} records)"
            ));
        }
        let bytes = self
            .store
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .read_output(object, MAX_OBJECT_BYTES, READ_TIMEOUT)
            .map_err(|error| {
                format!(
                    "a committed object could not be read ({})",
                    operator_commit_error(&error)
                )
            })?;
        let mut batches = Vec::new();
        let rows = committed_batches(
            &self.document,
            &self.identity,
            self.format,
            bytes,
            self.memory_bytes,
            BATCH_ROWS,
            |batch| {
                batches.push(batch.clone());
                Ok(())
            },
        )
        .map_err(|error| match error.primary_error() {
            ExecutionError::Budget => {
                "a committed object could not be decoded within its memory".to_owned()
            }
            _ => format!("a committed object could not be decoded ({})", error.code()),
        })?;
        if rows != object.records {
            return Err("a committed object does not hold the rows its commit records".to_owned());
        }
        Ok(batches)
    }
}

impl Relation for CommittedTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn scan(&self) -> clyote_transform::Batches {
        let table = self.clone();
        let mut next = 0;
        let mut pending = VecDeque::new();
        let mut failed = false;
        Box::new(std::iter::from_fn(
            move || -> Option<Result<RecordBatch, String>> {
                loop {
                    if let Some(batch) = pending.pop_front() {
                        return Some(Ok(batch));
                    }
                    if failed {
                        return None;
                    }
                    let object = table.objects.get(next)?;
                    next += 1;
                    match table.batches(object) {
                        Ok(batches) => pending.extend(batches),
                        Err(message) => {
                            failed = true;
                            return Some(Err(message));
                        }
                    }
                }
            },
        ))
    }
}

/// The tables of one database, opened once for all the tables a query reads from it.
type Database = Arc<Mutex<Box<dyn CommittedTables>>>;

/// The rows of one committed table of a database, read while a query asks for them.
#[derive(Clone)]
struct DatabaseTable {
    database: Database,
    pipeline_id: Arc<str>,
    target: Arc<ExternalTableRef>,
    columns: Arc<Value>,
    schema: SchemaRef,
}

impl DatabaseTable {
    fn committed(&self) -> TableAsked<'_> {
        TableAsked {
            pipeline_id: &self.pipeline_id,
            target: &self.target,
        }
    }
}

impl Relation for DatabaseTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn scan(&self) -> clyote_transform::Batches {
        Box::new(DatabaseScan {
            table: self.clone(),
            open: None,
            done: false,
        })
    }
}

/// One scan of a database table, closed when it is dropped: a query that has the rows it needs
/// leaves the rest unread.
struct DatabaseScan {
    table: DatabaseTable,
    open: Option<u64>,
    done: bool,
}

impl DatabaseScan {
    fn page(&mut self) -> Result<Option<Vec<Value>>, String> {
        let mut database = self
            .table
            .database
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let scan = match self.open {
            Some(scan) => scan,
            None => {
                let scan = database.scan(self.table.committed())?;
                self.open = Some(scan);
                scan
            }
        };
        database.page(scan)
    }
}

impl Iterator for DatabaseScan {
    type Item = Result<RecordBatch, String>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.done {
            match self.page() {
                Err(message) => {
                    self.done = true;
                    return Some(Err(message));
                }
                Ok(None) => self.done = true,
                Ok(Some(records)) if records.is_empty() => {}
                Ok(Some(records)) => {
                    return Some(rows_batch(&self.table.columns, &records).map_err(|_| {
                        self.done = true;
                        "a row does not fit the columns of its table".to_owned()
                    }));
                }
            }
        }
        None
    }
}

impl Drop for DatabaseScan {
    fn drop(&mut self) {
        if let Some(scan) = self.open.take() {
            self.table
                .database
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .close(scan);
        }
    }
}

/// What the tables of one query are read from. Kept until the command ends.
#[derive(Default)]
struct Opened {
    stores: Vec<Arc<Mutex<DestinationStore>>>,
    /// By the type of the destination and the place its connection reaches.
    databases: BTreeMap<(String, String), Database>,
    /// What stops the statement of a database, by the same key.
    cancellers: BTreeMap<(String, String), CancelReading>,
    /// The database table opened last, as its warnings name it.
    target: Option<String>,
}

impl Opened {
    /// Lets go of what the reading holds on each database, before anything is printed: a
    /// reader of the output that is slow keeps no table held.
    fn release(&self) {
        for database in self.databases.values() {
            database
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .release();
        }
    }

    /// What [`Self::release`] does after a query that failed: a thread of it may still be reading
    /// a page, and holds its database while it does.
    fn give_up(&mut self) {
        for (place, database) in &self.databases {
            give_up(database, self.cancellers.remove(place), |database| {
                database.release();
            });
        }
    }
}

/// How long the cancellation of a statement is waited for.
const CANCEL_WAIT: Duration = Duration::from_secs(2);

/// Releases what `held` holds, without waiting for a thread that is using it when its statement
/// can be cancelled: a query that ran out of time says so at once, and the end of the command
/// closes the connection.
fn give_up<T>(held: &Mutex<T>, cancel: Option<CancelReading>, release: impl FnOnce(&mut T)) {
    let mut free = match held.try_lock() {
        Ok(free) => free,
        Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        Err(TryLockError::WouldBlock) => match cancel {
            Some(cancel) => {
                // On a thread of its own: a server that is no longer reached holds nothing up.
                let (done, cancelled) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    cancel();
                    let _ = done.send(());
                });
                let _ = cancelled.recv_timeout(CANCEL_WAIT);
                return;
            }
            None => held.lock().unwrap_or_else(PoisonError::into_inner),
        },
    };
    release(&mut free);
}

/// The process entry of `clyote-transform query`.
pub fn query(args: &QueryArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

/// Runs the query on `console` and returns its exit code: `0` with the result, `2` when the
/// Pipeline or a table could not be used or the SQL is not one `SELECT`, `3` when the engine
/// refused the SQL, a limit was passed or a read failed.
pub fn execute(args: &QueryArgs, console: &mut dyn Console) -> u8 {
    let Some(path) = args.pipeline.as_deref() else {
        return start_failed(
            console,
            args.json,
            None,
            None,
            "configuration_invalid",
            None,
        );
    };
    let folder = args.sample_folder.as_deref();
    let _pinned = match clyote_runtime::invocation::hold_pinned_pipeline(path, folder) {
        Ok(held) => held,
        Err(message) => {
            let refusal = Refusal::before("CLY-RUN-PIPELINE-CONFIG-MISMATCH", message);
            return refuse(console, args.json, refusal);
        }
    };
    // Held until the command ends: every load below reads the sample's Pipeline.
    let sample = match args
        .sample_folder
        .as_deref()
        .map(|folder| samples::open(folder, Some(path)))
        .transpose()
    {
        Ok(sample) => sample,
        Err(refused) => {
            let refusal = Refusal::before(refused.code, refused.message);
            return refuse(console, args.json, refusal);
        }
    };
    let record = sample.as_ref().and_then(|sample| sample.record.as_ref());
    // A person is told "in the query file" only when the query is one.
    if args.file.is_none() {
        clyote_runtime::view::query_is_inline();
    }
    let sql = match (!args.list).then(|| sql_of(args)).transpose() {
        Ok(sql) => sql,
        Err(refusal) => return refuse(console, args.json, refusal),
    };
    let loaded = match load::load_pipeline(Some(path), register) {
        Ok(loaded) => loaded,
        Err(failure) => return not_loaded(console, args.json, failure),
    };
    let document = match clyote_core::read_document_value(path, "pipeline") {
        Ok(document) => document,
        Err(failure) => return not_loaded(console, args.json, failure),
    };
    let name = args
        .asked
        .clone()
        .unwrap_or_else(|| pipeline_arg::shown(path));
    let asked = match args.of_source.as_deref() {
        Some(source) => Asked::Source(source),
        None => Asked::Pipeline {
            name: &name,
            sample: args.sample_folder.is_some(),
        },
    };
    let done = match sql {
        None => list::list(args, path, &loaded, &document, asked, record, console),
        Some(sql) => found(args, path, &loaded, &document, &sql, asked)
            .map(|found| print(args, &sql, found, record, console)),
    };
    match done {
        Ok(code) => code,
        Err(Failure::Load(failure)) => not_loaded(console, args.json, failure),
        Err(Failure::Refused(mut refusal)) => {
            if refusal.code == "CLY-QUERY-TABLE-NOT-COMMITTED"
                && args.sample_folder.is_none()
                && has_sample(path)
            {
                refusal
                    .message
                    .push_str(" There is a sample: add `--sample`.");
            }
            refuse(console, args.json, refusal)
        }
    }
}

/// Whether `query --sample` of the Pipeline at `path` would find rows.
fn has_sample(path: &Path) -> bool {
    let key = samples::Key::Pipeline(clyote_core::candidate::resolved(path));
    samples::place_of(Some(path))
        .and_then(|place| samples::current(&place, &key))
        .is_ok_and(|found| found.is_some_and(|found| !found.expired))
}

/// Why the tables could not be queried.
enum Failure {
    Load(ValidationFailure),
    Refused(Refusal),
}

impl From<Refusal> for Failure {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

fn not_loaded(console: &mut dyn Console, json: bool, failure: ValidationFailure) -> u8 {
    start_failed(
        console,
        json,
        None,
        None,
        "configuration_invalid",
        Some(failure),
    )
}

/// Prints the refusal once: the diagnostic of the code, whose message is what this query met.
fn refuse(console: &mut dyn Console, json: bool, refusal: Refusal) -> u8 {
    let summary = clyote_core::diagnostic_registry::lookup(refusal.code)
        .map_or("The query was refused.", |entry| entry.summary.as_str());
    let message = clyote_core::dynamic_message(refusal.message, summary);
    let diagnostics = ValidationFailure(vec![Diagnostic {
        code: refusal.code,
        document: "query",
        path: String::new(),
        message,
        http_error: None,
    }]);
    if refusal.ran {
        print_run_error(console, json, None, None, refusal.code, Some(diagnostics));
        EXIT_RUN_FAILED
    } else {
        start_failed(console, json, None, None, refusal.code, Some(diagnostics))
    }
}

/// The SQL of `--sql`, or the text of `--file`.
fn sql_of(args: &QueryArgs) -> Result<String, Refusal> {
    if let Some(sql) = &args.sql {
        return Ok(sql.clone());
    }
    let unreadable =
        |detail: &str| Refusal::before("CLY-QUERY-SQL-INVALID", format!("The --file {detail}."));
    let path = args
        .file
        .as_deref()
        .ok_or_else(|| unreadable("is missing"))?;
    let length = std::fs::metadata(path)
        .map_err(|_| unreadable("could not be read"))?
        .len();
    if length > MAX_SQL_BYTES {
        return Err(unreadable("is larger than 1 MiB"));
    }
    std::fs::read_to_string(path).map_err(|_| unreadable("could not be read as text"))
}

/// Every table of the Pipeline: its selected streams, then the tables of its stages.
fn tables_of(loaded: &ValidatedConfiguration, document: &Value) -> Vec<Table> {
    let stages: Vec<(Tool, &str, &Value)> = Tool::ALL
        .into_iter()
        .flat_map(|tool| {
            clyote_core::transform::stages(document, tool)
                .into_iter()
                .map(move |entry| (tool, entry.id, entry.value))
        })
        .collect();
    // A `view` or `files` source extracts nothing for its stages, which read it as it is.
    let extracts = stages.is_empty() || !matches!(loaded.source_type.as_str(), "view" | "files");
    let mut tables = Vec::new();
    if extracts {
        for stream in loaded.plan.selected_stream_descriptors() {
            if let Ok((_, name)) =
                serde_json::from_str::<(Option<String>, String)>(&stream.stream_key)
            {
                tables.push(Table {
                    alias: alias_of(loaded, &stream.stream_key, &name),
                    name,
                    place: Place::Stream {
                        key: stream.stream_key.clone(),
                    },
                });
            }
        }
    }
    for (tool, id, stage) in stages {
        for name in stage
            .get("outputs")
            .and_then(Value::as_object)
            .into_iter()
            .flat_map(serde_json::Map::keys)
        {
            tables.push(Table {
                alias: alias_of(loaded, &clyote_core::commit::stream_key(None, name), name),
                name: name.clone(),
                place: Place::Stage {
                    tool,
                    id: id.to_owned(),
                },
            });
        }
    }
    tables
}

/// The other name the destination gives the table of the stream `key`, which `name` calls it.
fn alias_of(loaded: &ValidatedConfiguration, key: &str, name: &str) -> Option<String> {
    clyote_core::destinations::runtime(&loaded.destination_type)?
        .table_name(loaded, key)
        .filter(|alias| alias != name)
}

/// The types whose committed objects a query reads through the store their runtime opens. A list,
/// so that no type that was not tried slips in.
const OBJECT_STORES: [&str; 4] = ["local", "gcs", "s3", "azure_blob"];

/// Every type a query reads, as its refusal names them: those of [`OBJECT_STORES`], and those
/// whose runtime reads tables.
fn readable_types() -> String {
    let mut names: Vec<&str> = OBJECT_STORES.to_vec();
    names.extend(
        clyote_core::destinations::registered_runtime_types()
            .into_iter()
            .filter(|kind| {
                clyote_core::destinations::runtime(kind)
                    .is_some_and(|runtime| runtime.reads_tables())
            }),
    );
    let names: Vec<String> = names.iter().map(|name| format!("`{name}`")).collect();
    match names.split_last() {
        Some((last, before)) => format!("{} or {last}", before.join(", ")),
        None => String::new(),
    }
}

/// The store of the destination of `loaded`, read only. `None` when it holds nothing yet.
fn store_of(loaded: &ValidatedConfiguration) -> Result<Option<DestinationStore>, Refusal> {
    let unsupported = || {
        Refusal::before(
            "CLY-STAGE-DESTINATION-UNSUPPORTED",
            format!(
                "A query reads a {} destination, not `{}`.",
                readable_types(),
                loaded.destination_type
            ),
        )
    };
    if !OBJECT_STORES.contains(&loaded.destination_type.as_str()) {
        return Err(unsupported());
    }
    let destination = loaded.plan.destination().ok_or_else(unsupported)?;
    let runtime =
        clyote_core::destinations::runtime(&loaded.destination_type).ok_or_else(unsupported)?;
    // Read with the ambient credentials of the store, as a stage reads its input. The only secrets
    // are those the destination block names, which the runtime resolves.
    let secrets = crate::command::secret_backend;
    match runtime.open_store(StoreRequest {
        destination_bytes: &loaded.destination_bytes,
        bucket: &destination.bucket,
        prefix: &destination.prefix,
        access: StoreAccess::ReadOnly,
        secrets: &secrets,
    }) {
        Ok(store) => Ok(store),
        Err(StoreRefusal::Unsupported) => Err(unsupported()),
        Err(StoreRefusal::Failed(code)) => Err(Refusal::during(
            "CLY-QUERY-READ-FAILED",
            format!("The destination could not be opened ({code})."),
        )),
    }
}

fn read_failed(table: &Table, error: &CommitError) -> Refusal {
    Refusal::during(
        "CLY-QUERY-READ-FAILED",
        format!(
            "{} could not be read ({}).",
            table.label(),
            operator_commit_error(error)
        ),
    )
}

/// The refusal of a table that was never committed.
fn never_committed(table: &Table, asked: Asked<'_>) -> Refusal {
    Refusal::before(
        "CLY-QUERY-TABLE-NOT-COMMITTED",
        format!(
            "{} has no committed rows. {} commits it.",
            table.label(),
            table.command(asked)
        ),
    )
}

/// The commit pointer of the pipeline `pipeline_id`, whose data this version can read.
fn pointer_of(
    table: &Table,
    store: &mut DestinationStore,
    pipeline_id: &str,
    asked: Asked<'_>,
) -> Result<CommitPointer, Refusal> {
    if let Some(code) = clyote_core::commit::read_data_version(store, pipeline_id, READ_TIMEOUT)
        .map_err(|error| read_failed(table, &error))?
        .refusal()
    {
        let message = if code == clyote_core::commit::VERSION_NEWER {
            "was written by a newer version: upgrade to that release to read it."
        } else {
            "has no record of its output contract: put back output-contract/v3.json."
        };
        return Err(Refusal::before(
            code,
            format!("{} {message}", table.label()),
        ));
    }
    let pointer = store
        .read(
            &clyote_core::commit::pointer_path(pipeline_id),
            READ_TIMEOUT,
        )
        .map_err(|error| read_failed(table, &error))?
        .ok_or_else(|| never_committed(table, asked))?;
    clyote_core::commit::parse_pointer_object(&pointer).map_err(|error| read_failed(table, &error))
}

fn undecodable(table: &Table) -> Refusal {
    Refusal::during(
        "CLY-QUERY-READ-FAILED",
        format!("The committed schema of {} cannot be read.", table.label()),
    )
}

/// The committed rows of `table`, which the pipeline `pipeline_id` wrote to the destination of
/// `loaded` under the stream `key`.
fn committed(
    table: &Table,
    loaded: &ValidatedConfiguration,
    pipeline_id: &str,
    key: &str,
    asked: Asked<'_>,
    opened: &mut Opened,
) -> Result<Arc<dyn Relation>, Refusal> {
    if clyote_core::destinations::runtime(&loaded.destination_type)
        .is_some_and(|runtime| runtime.reads_tables())
    {
        let relation = database_table(table, loaded, pipeline_id, key, asked, opened)?;
        return Ok(Arc::new(relation));
    }
    let relation = stored_table(table, loaded, pipeline_id, key, asked)?;
    opened.stores.push(Arc::clone(&relation.store));
    Ok(Arc::new(relation))
}

/// A table of a destination that keeps its rows in a database.
fn database_table(
    table: &Table,
    loaded: &ValidatedConfiguration,
    pipeline_id: &str,
    key: &str,
    asked: Asked<'_>,
    opened: &mut Opened,
) -> Result<DatabaseTable, Refusal> {
    let never = || never_committed(table, asked);
    let cannot_open = |message: String| Refusal::during("CLY-QUERY-READ-FAILED", message);
    let runtime = clyote_core::destinations::runtime(&loaded.destination_type).ok_or_else(never)?;
    // A connection is shared only by tables of the same place; where that cannot be told, only by
    // the tables of one pipeline.
    let place = (
        loaded.destination_type.clone(),
        runtime
            .tables_place(loaded)
            .unwrap_or_else(|| pipeline_id.to_owned()),
    );
    let database = match opened.databases.get(&place) {
        Some(database) => Arc::clone(database),
        None => {
            let secrets = crate::command::secret_backend;
            let tables = runtime
                .open_tables(loaded, &secrets)
                .map_err(cannot_open)?
                .ok_or_else(never)?;
            if let Some(cancel) = tables.canceller() {
                opened.cancellers.insert(place.clone(), cancel);
            }
            let database = Arc::new(Mutex::new(tables));
            opened.databases.insert(place, Arc::clone(&database));
            database
        }
    };
    let (target, columns) = {
        let mut held = database.lock().unwrap_or_else(PoisonError::into_inner);
        let pointer = pointer_of(table, held.control(), pipeline_id, asked)?;
        let target = pointer
            .external_streams
            .get(key)
            .ok_or_else(never)?
            .target
            .clone();
        let committed = TableAsked {
            pipeline_id,
            target: &target,
        };
        let columns = held
            .schema(committed)
            .map_err(cannot_open)?
            .ok_or_else(never)?;
        (target, columns)
    };
    let schema = rows_batch(&columns, &[])
        .map_err(|_| undecodable(table))?
        .schema();
    opened.target = Some(format!("{}.{}", target.dataset, target.table));
    Ok(DatabaseTable {
        database,
        pipeline_id: pipeline_id.into(),
        target: Arc::new(target),
        columns: Arc::new(columns),
        schema,
    })
}

/// A table of a destination that keeps its rows in objects.
fn stored_table(
    table: &Table,
    loaded: &ValidatedConfiguration,
    pipeline_id: &str,
    key: &str,
    asked: Asked<'_>,
) -> Result<CommittedTable, Refusal> {
    let never = || never_committed(table, asked);
    let mut store = store_of(loaded)?.ok_or_else(never)?;
    let pointer = pointer_of(table, &mut store, pipeline_id, asked)?;
    let view = pointer.streams.get(key).ok_or_else(never)?;
    let objects =
        clyote_core::commit::view_objects(&mut store, pipeline_id, key, view, READ_TIMEOUT)
            .map_err(|error| read_failed(table, &error))?;
    let document = clyote_core::commit::read_schema_document(
        &mut store,
        pipeline_id,
        &view.identity.schema,
        READ_TIMEOUT,
    )
    .map_err(|error| read_failed(table, &error))?
    .ok_or_else(|| undecodable(table))?;
    let format = loaded
        .plan
        .destination()
        .map(|destination| destination.format)
        .ok_or_else(|| undecodable(table))?;
    let schema = empty_batch(&document, &view.identity, format)
        .map_err(|_| undecodable(table))?
        .schema();
    let memory_bytes = usize::try_from(resources::transform_memory_bytes())
        .unwrap_or(usize::MAX)
        .min(MAX_OBJECT_DECODE_MEMORY_BYTES);
    Ok(CommittedTable {
        identity: view.identity.clone(),
        objects: objects.into(),
        document: Arc::new(document),
        format,
        schema,
        memory_bytes,
        store: Arc::new(Mutex::new(store)),
    })
}

/// What a query gave: the count of every row, and the first rows in the engine's batches.
struct Found {
    schema: Option<SchemaRef>,
    rows: u64,
    kept: Vec<RecordBatch>,
    /// The columns in which a database's reader changed a whole number.
    rounded: Vec<RoundedIntegers>,
}

/// Loads the tables the SQL names and runs it over them.
fn found(
    args: &QueryArgs,
    path: &Path,
    loaded: &ValidatedConfiguration,
    document: &Value,
    sql: &str,
    asked: Asked<'_>,
) -> Result<Found, Failure> {
    let named = clyote_transform::table_references(OUTPUT, sql).map_err(|error| {
        let message = match error {
            PlanError::Syntax { message, .. }
            | PlanError::Plan { message, .. }
            | PlanError::Engine { message, .. } => message,
            PlanError::MissingRelation { relation, .. } => format!("No table is named {relation}."),
        };
        // Refused before anything is read: it is not one `SELECT`, or does not parse.
        Refusal::before("CLY-QUERY-SQL-INVALID", message)
    })?;
    let tables = tables_of(loaded, document);
    let mut relations: BTreeMap<TableName, Arc<dyn Relation>> = BTreeMap::new();
    let mut opened = Opened::default();
    // The name each table of a database is warned about under.
    let mut warned: BTreeMap<TableName, String> = BTreeMap::new();
    for (name, table) in chosen(&tables, &named, asked)? {
        let relation = match &table.place {
            Place::Stream { key } => {
                committed(table, loaded, &loaded.pipeline_id, key, asked, &mut opened)?
            }
            Place::Stage { tool, id } => {
                let stage = load::load_stage(Some(path), *tool, Some(id), register)
                    .map_err(Failure::Load)?;
                let pipeline_id = format!("{id}--{}", table.name);
                let key = clyote_core::commit::stream_key(None, &table.name);
                committed(table, &stage, &pipeline_id, &key, asked, &mut opened)?
            }
        };
        if let Some(target) = opened.target.take() {
            warned.insert(name.clone(), target);
        }
        relations.insert(name, relation);
    }
    let result = run(args, path, &relations, sql);
    let mut rounded: Vec<RoundedIntegers> = Vec::new();
    if result.is_ok() {
        rounded.extend(opened.databases.values().flat_map(|database| {
            let held = database.lock().unwrap_or_else(PoisonError::into_inner);
            held.rounded()
        }));
        opened.release();
        keep_read(&mut rounded, sql, &relations, &warned);
    } else {
        opened.give_up();
    }
    // A store may own an async runtime, which must not be dropped from inside the engine's, where
    // a query that was stopped can let go of it last. The command ends here, so they are kept.
    std::mem::forget(std::mem::take(&mut opened.stores));
    let mut found = result?;
    found.rounded = rounded;
    Ok(found)
}

/// Leaves in `rounded` the columns that `sql` reads: a database gives every column of a row, and
/// one the query leaves out is not in the answer. Where that cannot be told, all of them stay.
fn keep_read(
    rounded: &mut Vec<RoundedIntegers>,
    sql: &str,
    relations: &BTreeMap<TableName, Arc<dyn Relation>>,
    warned: &BTreeMap<TableName, String>,
) {
    if rounded.is_empty() {
        return;
    }
    let schemas = relations
        .iter()
        .map(|(name, relation)| (name.clone(), relation.schema()))
        .collect();
    let Some(read) = clyote_transform::columns_read(&schemas, sql) else {
        return;
    };
    rounded.retain(|said| {
        read.iter().any(|(name, columns)| {
            warned.get(name) == Some(&said.table) && columns.contains(&said.column)
        })
    });
}

/// Runs `sql` over `relations`, counting every row and keeping the first `--limit`.
fn run(
    args: &QueryArgs,
    path: &Path,
    relations: &BTreeMap<TableName, Arc<dyn Relation>>,
    sql: &str,
) -> Result<Found, Refusal> {
    let memory_bytes = resources::transform_memory_bytes();
    let query_limits = clyote_transform::Limits {
        max_memory_bytes: memory_bytes,
        max_input_bytes: memory_bytes,
        ..LIMITS
    };
    let deadline = limits::run_limits(&clyote_core::read_pipeline_limits(Some(path))).elapsed;
    let shown = args.show.unwrap_or(SHOWN_ROWS);
    let mut found = Found {
        schema: None,
        rows: 0,
        kept: Vec::new(),
        rounded: Vec::new(),
    };
    let (mut kept_rows, mut kept_bytes) = (0_usize, 0_u64);
    clyote_transform::run_query::<TransformError>(
        (OUTPUT, sql),
        relations,
        &query_limits,
        Some(deadline),
        Arc::new(AtomicBool::new(false)),
        |batch| {
            found.schema.get_or_insert_with(|| batch.schema());
            found.rows += batch.num_rows() as u64;
            let take = shown.saturating_sub(kept_rows).min(batch.num_rows());
            if take > 0 {
                let part = batch.slice(0, take);
                kept_rows += take;
                kept_bytes = kept_bytes.saturating_add(part.get_array_memory_size() as u64);
                if kept_bytes > memory_bytes {
                    return Err(TransformError::LimitExceeded {
                        kind: LimitKind::MemoryBytes,
                        max: memory_bytes,
                        actual: Some(kept_bytes),
                        output: None,
                    });
                }
                found.kept.push(part);
            }
            Ok(())
        },
    )
    .map_err(refusal_of)?;
    Ok(found)
}

/// The engine's failure as a refusal of the query.
fn refusal_of(error: TransformError) -> Refusal {
    match error {
        TransformError::Sql { message, .. } => Refusal::during("CLY-QUERY-SQL-INVALID", message),
        TransformError::InvalidRequest { message } => {
            Refusal::during("CLY-QUERY-SQL-INVALID", message)
        }
        TransformError::MissingRelation { relation, .. } => Refusal::before(
            "CLY-QUERY-TABLE-UNKNOWN",
            format!("No table is named `{relation}`."),
        ),
        TransformError::Schema { relation, message }
        | TransformError::Read { relation, message } => Refusal::during(
            "CLY-QUERY-READ-FAILED",
            format!("Table `{relation}`: {message}."),
        ),
        TransformError::LimitExceeded {
            kind: LimitKind::Duration,
            max,
            ..
        } => Refusal::during(
            "CLY-QUERY-TIMEOUT",
            format!(
                "The query was still running after {max} milliseconds, the deadline of the Pipeline."
            ),
        ),
        TransformError::LimitExceeded {
            kind, max, actual, ..
        } => {
            let reached = actual.map_or_else(
                || "the query needed more".to_owned(),
                |actual| format!("the query reached {actual}"),
            );
            Refusal::during(
                "CLY-QUERY-LIMIT-EXCEEDED",
                format!(
                    "Limit {} is {max}, and {reached}. No result was made from part of the rows.",
                    kind.name()
                ),
            )
        }
        TransformError::Engine { message, .. } => {
            Refusal::during("CLY-TRANSFORM-ENGINE-FAILED", message)
        }
        TransformError::Cancelled { .. } => {
            Refusal::during("CLY-TRANSFORM-ENGINE-FAILED", "The query was cancelled.")
        }
    }
}

/// Which columns of the result are printed. A column the writer adds is left out unless the SQL
/// names it: always at a terminal, and in JSON only where two of them share a name, so that
/// `SELECT *` over a join still prints.
fn printed_columns(names: &[String], sql: &str, at_terminal: bool) -> Vec<usize> {
    let sql = sql.to_lowercase();
    let added = |name: &str| {
        name.strip_prefix(CLYOTE_COLUMN_PREFIX)
            .is_some_and(|rest| rest != "enrich_status")
    };
    let kept: Vec<usize> = (0..names.len())
        .filter(|&index| {
            let name = &names[index];
            !added(name)
                || sql.contains(&name.to_lowercase())
                || (!at_terminal && names.iter().filter(|other| *other == name).count() == 1)
        })
        .collect();
    if kept.is_empty() {
        (0..names.len()).collect()
    } else {
        kept
    }
}

/// Replaces each record that is stored whole by its own keys, and returns the columns they have;
/// `columns` when no record is.
fn unpack(records: &mut [Value], columns: Vec<String>) -> Vec<String> {
    let mut found = Vec::new();
    for record in records.iter_mut() {
        let std::borrow::Cow::Owned(row) = table::unpacked(record) else {
            continue;
        };
        for key in row.as_object().into_iter().flat_map(|row| row.keys()) {
            if !found.contains(key) {
                found.push(key.clone());
            }
        }
        *record = row;
    }
    if found.is_empty() { columns } else { found }
}

fn print(
    args: &QueryArgs,
    sql: &str,
    found: Found,
    sample: Option<&samples::Record>,
    console: &mut dyn Console,
) -> u8 {
    let person = !args.json && table::at_terminal();
    let names: Vec<String> = found
        .schema
        .iter()
        .flat_map(|schema| schema.fields().iter().map(|field| field.name().clone()))
        .collect();
    let keep = printed_columns(&names, sql, person);
    let mut columns: Vec<String> = keep.iter().map(|&index| names[index].clone()).collect();
    let mut seen = BTreeSet::new();
    if let Some(twice) = columns.iter().find(|name| !seen.insert(name.as_str())) {
        return refuse(
            console,
            args.json,
            Refusal::during(
                "CLY-QUERY-SQL-INVALID",
                format!("Two result columns are named `{twice}`: give one an alias with AS."),
            ),
        );
    }
    let records = found
        .kept
        .iter()
        .map(|batch| batch.project(&keep).ok())
        .collect::<Option<Vec<_>>>()
        .and_then(|batches| batches_to_rows(&batches).ok());
    let Some(mut records) = records else {
        return refuse(
            console,
            args.json,
            Refusal::during(
                "CLY-TRANSFORM-ENGINE-FAILED",
                "The rows of the result could not be written as JSON.",
            ),
        );
    };
    // A null cell is written as `null`, so every record holds every column.
    for record in &mut records {
        if let Value::Object(record) = record {
            for column in &columns {
                record.entry(column.clone()).or_insert(Value::Null);
            }
        }
    }
    let rows = found.rows;
    let truncated = rows > records.len() as u64;
    for rounded in &found.rounded {
        console.err(&if args.json {
            rounded.event().to_string()
        } else {
            format!("Warning: {}", table::clean(&rounded.message()))
        });
    }
    if !person {
        let mut result = json!({
            "columns": columns,
            "rows": rows,
            "records": records,
            "truncated": truncated,
        });
        if let Some(sample) = sample {
            result["sample"] = sample.to_json();
        }
        if !found.rounded.is_empty() {
            let said: Vec<String> = found.rounded.iter().map(RoundedIntegers::message).collect();
            result["warnings"] = json!(said);
        }
        console.out(&result.to_string());
        return EXIT_SUCCESS;
    }
    // A stream with no declared columns: a person who named none of the writer's columns reads
    // the keys of each row, not the columns it is stored in.
    if !sql.to_lowercase().contains(CLYOTE_COLUMN_PREFIX) {
        columns = unpack(&mut records, columns);
    }
    if let Some(sample) = sample {
        console.out(&sample.line());
    }
    console.out(&if truncated {
        format!("{rows} row(s), the first {}.", records.len())
    } else {
        format!("{rows} row(s).")
    });
    if !records.is_empty() {
        let cells: Vec<Vec<String>> = records
            .iter()
            .map(|record| {
                columns
                    .iter()
                    .map(|column| table::cell(&record[column.as_str()]))
                    .collect()
            })
            .collect();
        for line in table::boxed(&columns, &cells, table::width()) {
            console.out(&line);
        }
    }
    console.out("Nothing was written.");
    EXIT_SUCCESS
}

#[cfg(test)]
#[path = "../tests/unit/query.rs"]
mod tests;

//! The run path of the `transform` block.
//!
//! A pipeline with a block reads the committed view of another pipeline (a `clyote-view`
//! source) or the Parquet objects under a storage prefix (a `files` source). The run is the *input
//! run*. Its sink spools every page and writes nothing. When the source has read everything, the
//! sink's finish runs the stage: every output's SQL and every destination schema check complete
//! first, so a failure there commits nothing. Then each output table is written by a nested *output
//! run*, in table order, through the output source family and the same destination writer as any
//! run. The input run commits last, with no object of its own, and that commit advances the origin
//! cursor.
//!
//! Rows move in batches: each query reads the spooled input batch by batch and its result goes to
//! the spool batch by batch ([`SqlProducer::produce_streaming`]), so the stage's memory does not
//! grow with the number of rows.
//!
//! The commit protocol (output pipelines `<pipeline>--<table>`, keys, lease, replay) is the
//! shared derived-output runner's, `clyote_runtime::derived`. This module keeps what is `clyote-transform`'s:
//! the `transform` block read as a [`TransformPlan`], and the stage as a closure over DataFusion,
//! [`SqlProducer`].

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use chrono::{DateTime, Utc};
use clyote_core::commit::{CommitControlPort, LeasePolicy, RunFailure, RunManifest};
use clyote_core::execution::{
    CancellationPort, Clock, DeduplicationProgress, ExecutionError, HttpPort, Limits, SecretPort,
};
use clyote_core::transform::TransformBlock;
use clyote_core::{ValidatedConfiguration, ValidationFailure};
use clyote_runtime::derived::Block;
pub use clyote_runtime::derived::output::{
    OutputConfig, OutputDocuments, OutputSpec, destination_value, output_documents, output_run_id,
    owner_marker_path, refuse, stream_names,
};
use clyote_runtime::derived::run::{self as derived, Emit, Inputs, OutputProducer, Relations};
pub use clyote_runtime::derived::run::{
    NestedRun, NoHttp, NoSecrets, OutputRetry, OutputRunner, StageContext, refused,
};
use clyote_runtime::derived::spool::Spooled;
use clyote_transform::Limits as TransformLimits;

use crate::validate::Finding;

use super::shared::SharedControl;
use super::sink::Captured;
use super::{
    LIMITS, Stop, StreamStop, TargetKind, check_targets, run_outputs_cancellable,
    run_outputs_with_limits, stream_output,
};

/// The largest SQL file the run reads, in bytes.
const MAX_SQL_BYTES: u64 = 1 << 20;

/// The transform stage of a loaded pipeline, read.
#[derive(Clone)]
pub struct TransformPlan {
    /// Outputs in table order.
    pub outputs: Vec<OutputSpec>,
    pub kind: TargetKind,
}

/// Everything the input run's finish needs, besides what the source read.
pub struct Stage<C> {
    pub plan: TransformPlan,
    pub outputs: Vec<OutputConfig>,
    pub runner: OutputRunner<C>,
    /// Called when probing an output finds it was already committed in an earlier attempt, so
    /// pending Iceberg snapshots and domain events are still retried before returning.
    pub retry_pending: Option<OutputRetry<C>>,
    /// The time the output key probe asks the store about expired runs at.
    pub now: Box<dyn Fn() -> DateTime<Utc>>,
    /// The memory budget of the stage, in bytes: the working memory of one query. A run with no
    /// spool directory also holds the buffered origin rows and the buffered outputs to it.
    pub memory_bytes: u64,
}

impl<C> Stage<C> {
    /// The shared runner's stage, with `clyote-transform`'s SQL as the producer of each output's rows.
    fn into_derived(self) -> derived::Stage<C> {
        derived::Stage {
            block: Block::TRANSFORM,
            producer: Box::new(SqlProducer::new(self.plan.kind, self.memory_bytes)),
            specs: self.plan.outputs,
            outputs: self.outputs,
            runner: self.runner,
            retry_pending: self.retry_pending,
            now: self.now,
            memory_bytes: self.memory_bytes,
        }
    }
}

/// The stage as a closure over DataFusion: each output's SQL runs over the captured relations and
/// its result is checked against the destination table schema.
pub(crate) struct SqlProducer {
    kind: TargetKind,
    memory_bytes: u64,
    targets: BTreeMap<String, SchemaRef>,
}

impl SqlProducer {
    pub(crate) fn new(kind: TargetKind, memory_bytes: u64) -> Self {
        Self {
            kind,
            memory_bytes,
            targets: BTreeMap::new(),
        }
    }
}

impl OutputProducer for SqlProducer {
    fn prepare(&mut self, outputs: &[OutputSpec]) -> Result<(), ExecutionError> {
        self.targets.clear();
        for output in outputs {
            let target = self.kind.declared_schema(&output.schema).inspect_err(|_| {
                // Named as `validate` names them.
                for finding in crate::validate::column_type_findings(output) {
                    eprintln!(
                        "{}: {}",
                        finding.diagnostic.code,
                        finding.detail.unwrap_or_default()
                    );
                }
            })?;
            self.targets.insert(output.table.clone(), target);
        }
        let all_sql: BTreeMap<String, String> = outputs
            .iter()
            .map(|output| (output.table.clone(), output.sql.clone()))
            .collect();
        check_targets(&all_sql, &self.targets, self.kind).map_err(refused)
    }

    fn produce(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        budget: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        let query_limits = TransformLimits {
            max_memory_bytes: self.memory_bytes,
            max_input_bytes: self.memory_bytes,
            ..LIMITS
        };
        let one_sql = BTreeMap::from([(output.table.clone(), output.sql.clone())]);
        let one_target =
            BTreeMap::from([(output.table.clone(), self.targets[&output.table].clone())]);
        let mut ran = run_outputs_with_limits(
            &one_sql,
            relations,
            &one_target,
            self.kind,
            &query_limits,
            Some(budget),
        )
        .map_err(refused)?;
        Ok(ran.remove(&output.table).unwrap_or_default())
    }

    fn produce_cancellable(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        budget: Duration,
        _progress: &mut dyn DeduplicationProgress,
        cancellation: &dyn CancellationPort,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        if cancellation.is_cancelled() {
            return Err(ExecutionError::Cancelled);
        }
        let query_limits = TransformLimits {
            max_memory_bytes: self.memory_bytes,
            max_input_bytes: self.memory_bytes,
            ..LIMITS
        };
        let one_sql = BTreeMap::from([(output.table.clone(), output.sql.clone())]);
        let one_target =
            BTreeMap::from([(output.table.clone(), self.targets[&output.table].clone())]);
        let cancel = Arc::new(AtomicBool::new(false));
        let done = AtomicBool::new(false);
        let watcher = cancellation.fork_for_worker();
        let result = std::thread::scope(|scope| {
            if let Some(view) = watcher {
                let (cancel, done) = (&cancel, &done);
                scope.spawn(move || {
                    while !done.load(Ordering::Relaxed) {
                        if view.is_cancelled() {
                            cancel.store(true, Ordering::Relaxed);
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                });
            }
            let result = run_outputs_cancellable(
                &one_sql,
                relations,
                &one_target,
                self.kind,
                &query_limits,
                Some(budget),
                Arc::clone(&cancel),
            );
            done.store(true, Ordering::Relaxed);
            result
        });
        match result {
            Ok(mut ran) => Ok(ran.remove(&output.table).unwrap_or_default()),
            Err(Stop::Cancelled) => Err(ExecutionError::Cancelled),
            Err(Stop::Refused(diagnostic)) => Err(refused(diagnostic)),
        }
    }

    /// The output's SQL over the spooled input, read batch by batch, with each result batch
    /// checked and handed to `emit` as the query makes it. The input's size has `clyote-transform`'s own
    /// limits, in rows and bytes of tables; the memory budget bounds the query's working memory.
    fn produce_streaming(
        &mut self,
        inputs: &Inputs,
        output: &OutputSpec,
        budget: Duration,
        _progress: &mut dyn DeduplicationProgress,
        cancellation: &dyn CancellationPort,
        emit: &mut Emit<'_>,
    ) -> Result<(), ExecutionError> {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        if cancellation.is_cancelled() {
            return Err(ExecutionError::Cancelled);
        }
        let query_limits = TransformLimits {
            max_memory_bytes: self.memory_bytes,
            ..LIMITS
        };
        let relations: BTreeMap<String, Arc<dyn clyote_transform::Relation>> = inputs
            .spooled()
            .iter()
            .map(|(name, spooled)| {
                let relation: Arc<dyn clyote_transform::Relation> =
                    Arc::new(SpooledRelation(spooled.clone()));
                (name.clone(), relation)
            })
            .collect();
        let target = self.targets[&output.table].clone();
        let cancel = Arc::new(AtomicBool::new(false));
        let done = AtomicBool::new(false);
        let watcher = cancellation.fork_for_worker();
        let result = std::thread::scope(|scope| {
            if let Some(view) = watcher {
                let (cancel, done) = (&cancel, &done);
                scope.spawn(move || {
                    while !done.load(Ordering::Relaxed) {
                        if view.is_cancelled() {
                            cancel.store(true, Ordering::Relaxed);
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                });
            }
            let result = stream_output(
                &output.table,
                &output.sql,
                &relations,
                &target,
                self.kind,
                &query_limits,
                Some(budget),
                Arc::clone(&cancel),
                &mut *emit,
            );
            done.store(true, Ordering::Relaxed);
            result
        });
        match result {
            Ok(()) => Ok(()),
            Err(StreamStop::Cancelled) => Err(ExecutionError::Cancelled),
            Err(StreamStop::Refused(diagnostic)) => Err(refused(diagnostic)),
            Err(StreamStop::Emit(error)) => Err(error),
        }
    }
}

/// A spooled input relation as the engine reads it: one batch at a time, as often as a query scans
/// it.
struct SpooledRelation(Spooled);

impl clyote_transform::Relation for SpooledRelation {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn scan(&self) -> clyote_transform::Batches {
        Box::new(
            self.0
                .scan()
                .map(|batch| batch.map_err(|error| error.to_string())),
        )
    }
}

/// Whether the loaded pipeline has a `transform` block.
pub fn has_block(loaded: &ValidatedConfiguration) -> bool {
    clyote_core::transform::pipeline_document(&loaded.pipeline_bytes)
        .is_some_and(|pipeline| pipeline.get("transform").is_some())
}

/// Reads the loaded pipeline's `transform` block and its SQL files. `None` when it has none.
pub fn plan_of(
    loaded: &ValidatedConfiguration,
) -> Result<Option<TransformPlan>, ValidationFailure> {
    plan_with_findings(loaded).map_err(|findings| {
        for finding in &findings {
            if let Some(detail) = &finding.detail {
                eprintln!("{}: {detail}", finding.diagnostic.code);
            }
        }
        ValidationFailure(
            findings
                .into_iter()
                .map(|finding| finding.diagnostic)
                .collect(),
        )
    })
}

/// [`plan_of`], whose refusal keeps the line that says which column or why. An output without a
/// `schema` gets the columns of its SQL here, so every reader of the plan sees one table.
pub(crate) fn plan_with_findings(
    loaded: &ValidatedConfiguration,
) -> Result<Option<TransformPlan>, Vec<Finding>> {
    let Some(pipeline) = clyote_core::transform::pipeline_document(&loaded.pipeline_bytes) else {
        return Ok(None);
    };
    let Some(block) = pipeline.get("transform") else {
        return Ok(None);
    };
    let destination = destination_value(loaded);
    let parsed: TransformBlock = clyote_core::transform::parse(block, &pipeline)
        .map_err(|diagnostics| Finding::of(ValidationFailure(diagnostics)))?;
    let kind = TargetKind::for_destination(&loaded.destination_bytes);
    let dir = loaded.pipeline_dir.as_deref().unwrap_or(Path::new("."));
    let mut outputs = Vec::with_capacity(parsed.outputs.len());
    for output in parsed.outputs {
        let at = format!("/transform/outputs/{}", output.table);
        let sql = read_sql(dir, &dir.join(&output.sql_path)).ok_or_else(|| {
            Finding::of(refuse(
                "CLY-TRANSFORM-SQL-UNREADABLE",
                &format!("{at}/sql"),
                "The SQL file of an output is not a readable text file of at most 1 MiB.",
            ))
        })?;
        let declared = destination
            .pointer(&format!("/stream_schemas/{}", output.table))
            .filter(|schema| schema.is_object())
            .cloned();
        let schema = match declared {
            Some(schema) => schema,
            None => crate::validate::derived_schema(
                loaded,
                &output.table,
                &sql,
                &output.primary_key,
                output.order_by.as_deref(),
            )
            .map_err(|finding| vec![*finding])?,
        };
        if let Some(column) = &output.order_by
            && !clyote_core::transform::order_column_is_typed(&schema, column)
        {
            return Err(Finding::of(refuse(
                "CLY-TRANSFORM-ORDER-INVALID",
                &format!("{at}/order_by"),
                "order_by names one column that the output's stream schema declares as an integer or a date-time string.",
            )));
        }
        outputs.push(OutputSpec {
            table: output.table,
            sql,
            primary_key: output.primary_key,
            order_by: output.order_by,
            schema,
        });
    }
    Ok(Some(TransformPlan { outputs, kind }))
}

/// Reads one SQL file: a regular text file of at most 1 MiB, whose real path (links resolved) is
/// inside the pipeline directory. A link that leaves the directory is not read. A file held before
/// it is written (see [`clyote_core::candidate`]) is read under the same limits.
pub(super) fn read_sql(dir: &Path, path: &Path) -> Option<String> {
    if let Some(bytes) = clyote_core::candidate::held(path) {
        let inside = clyote_core::candidate::resolved(path)
            .starts_with(clyote_core::candidate::resolved(dir));
        return (inside && bytes.len() as u64 <= MAX_SQL_BYTES)
            .then(|| String::from_utf8(bytes).ok())
            .flatten();
    }
    let real = std::fs::canonicalize(path).ok()?;
    if !real.starts_with(std::fs::canonicalize(dir).ok()?) {
        return None;
    }
    let metadata = std::fs::metadata(&real).ok()?;
    if !metadata.is_file() || metadata.len() > MAX_SQL_BYTES {
        return None;
    }
    std::fs::read_to_string(real).ok()
}

/// The synthetic pipeline of each output table, from the shared derived-output runner. A `files`
/// source's rows carry no identity of their own, so its outputs take a content identity.
pub fn output_configurations(
    loaded: &ValidatedConfiguration,
    plan: &TransformPlan,
) -> Result<Vec<OutputConfig>, ValidationFailure> {
    clyote_runtime::derived::output::output_configurations(
        Block::TRANSFORM,
        loaded,
        &plan.outputs,
        loaded.source_type == clyote_files::SOURCE_TYPE,
    )
}

/// Runs the input run of a pipeline with a transform stage, then its outputs, and returns the
/// input run's manifest. `control` becomes the one store of the input run and every output run.
#[allow(clippy::too_many_arguments)]
pub fn run_transform<C: CommitControlPort + 'static>(
    loaded: &ValidatedConfiguration,
    stage: Stage<C>,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    control: C,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: LeasePolicy,
) -> Result<(RunManifest, bool), RunFailure> {
    derived::run_derived(
        loaded,
        stage.into_derived(),
        run_id,
        attempt_id,
        owner,
        limits,
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
    )
}

/// The end of the input run: the stage, then each output run in table order.
pub fn finish_stage<C: CommitControlPort + 'static>(
    stage: Stage<C>,
    captured: Captured,
    progress: &mut dyn DeduplicationProgress,
    control: SharedControl<C>,
    context: &StageContext,
) -> Result<(), ExecutionError> {
    derived::finish_derived(stage.into_derived(), captured, progress, control, context)
}

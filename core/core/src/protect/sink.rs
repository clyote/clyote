//! The sink every source family writes through.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use super::{Action, CODE_FIELD_MISMATCH, Protection};
use crate::dedup::DeduplicationInput;
use crate::execution::{
    AdmissionRefusal, BudgetRefusal, CommittedObject, CursorBeyondCeiling, DateCursor,
    DeduplicationProgress, DestinationBufferMetrics, DestinationFormat, ExecutionError,
    ExecutionReport, FileSinkProvider, MemoryBudget, MemoryPermit, NulledValues,
    PartitionEvictions, ProtectFault, RecordSink, RepairWindowCommit, RepairWindowCommitted,
    RowNulls, SchemaValidation, SecretPort, SourceSchemaObservation,
};
use crate::mapping::value_forms::ValueForms;
use crate::output_contract::COLUMN_PREFIX;
use crate::sources::RecordShape;

type Result<T> = std::result::Result<T, ExecutionError>;

/// The sink of a source run: every row handed to it passes the protection of its stream before
/// the sink behind it sees it. Only this type fits a
/// [`SourceRunContext`](crate::sources::SourceRunContext).
///
/// The methods a source calls are inherent as well, so that an adapter calls them without
/// importing [`RecordSink`].
pub struct SourceSink<'a> {
    inner: &'a mut dyn RecordSink,
    protection: Protection,
    shape: RecordShape,
    /// The columns a table source named, by stream.
    columns: BTreeMap<usize, BTreeSet<String>>,
    /// What [`Self::value_forms`] answers, by stream.
    value_forms: BTreeMap<usize, ValueForms>,
    /// The share of the run's time after which a stream that can go on in the next run ends.
    soft_stop: f64,
}

impl<'a> SourceSink<'a> {
    pub fn new(inner: &'a mut dyn RecordSink, protection: &Protection) -> Self {
        Self {
            inner,
            protection: protection.clone(),
            // The stricter shape until the dispatcher says what the source declares.
            shape: RecordShape::Table,
            columns: BTreeMap::new(),
            value_forms: BTreeMap::new(),
            soft_stop: 1.0,
        }
    }

    /// The same sink for a shorter life, which the object bound of the one behind it must follow.
    pub(crate) fn reborrowed<'b>(self) -> SourceSink<'b>
    where
        'a: 'b,
    {
        SourceSink {
            inner: self.inner,
            protection: self.protection,
            shape: self.shape,
            columns: self.columns,
            value_forms: self.value_forms,
            soft_stop: self.soft_stop,
        }
    }

    /// The sink behind this one and the protection, for the core: the API source protects each
    /// record as it judges it, so its pages do not pass this sink again.
    pub(crate) fn into_parts(self) -> (&'a mut dyn RecordSink, Protection) {
        (self.inner, self.protection)
    }

    /// The protection the rows pass, shared with every clone of it.
    pub(crate) fn protection(&self) -> &Protection {
        &self.protection
    }

    pub(crate) fn set_shape(&mut self, shape: RecordShape) {
        self.shape = shape;
    }

    pub(crate) fn set_soft_stop(&mut self, share: f64) {
        self.soft_stop = share;
    }

    /// The share of the run's time (`limits.soft_stop`) after which a stream that can go on in
    /// the next run ends at its next safe point; 1 when the run has none.
    pub(crate) fn soft_stop(&self) -> f64 {
        self.soft_stop
    }

    pub(crate) fn set_value_forms(&mut self, stream_index: usize, forms: ValueForms) {
        self.value_forms.insert(stream_index, forms);
    }

    /// Read the hash key before the source reads. Returns the version of the secret, when one
    /// was read.
    pub(crate) fn resolve_key(
        &mut self,
        pins: &BTreeMap<String, String>,
        secrets: &mut dyn SecretPort,
        timeout: Duration,
    ) -> Result<Option<String>> {
        let Some((resolved, version)) = self.protection.resolve(pins, secrets, timeout)? else {
            return Ok(None);
        };
        self.protection = resolved;
        Ok(Some(version))
    }

    /// The columns of a stream whose values are hashed, by the names `protect` writes. A source
    /// that reads its rows from text keeps these as the text, before a type is read into them.
    #[must_use]
    pub fn hashed_columns(&self, stream_index: usize) -> BTreeSet<String> {
        self.protection
            .rules(stream_index)
            .into_iter()
            .flat_map(|rules| &rules.fields)
            .filter(|field| field.action == Action::Hash)
            .map(|field| field.path.clone())
            .collect()
    }

    /// The columns of a stream a rule of `protect` names, whatever its action: each by the name
    /// `protect` writes and by the first step of that name.
    #[must_use]
    pub fn protected_columns(&self, stream_index: usize) -> BTreeSet<String> {
        self.protection
            .rules(stream_index)
            .into_iter()
            .flat_map(|rules| &rules.fields)
            .flat_map(|field| [Some(&field.path), field.source.first()])
            .flatten()
            .cloned()
            .collect()
    }

    /// The forms the columns of a stream take, as the destination declares them.
    #[must_use]
    pub fn value_forms(&self, stream_index: usize) -> ValueForms {
        self.value_forms
            .get(&stream_index)
            .cloned()
            .unwrap_or_default()
    }

    /// The read of this stream by a date or time column. It digests each row as this sink
    /// protects it, so a source builds its cursor here and nowhere else.
    #[must_use]
    pub fn date_cursor(
        &self,
        stream_index: usize,
        committed: Option<chrono::DateTime<chrono::Utc>>,
        delivered: BTreeMap<String, u32>,
    ) -> DateCursor {
        DateCursor::resume(committed, delivered).protected_by(&self.protection, stream_index)
    }

    /// Whether a table source names its columns before the rows of this stream: it is protected.
    #[must_use]
    pub fn needs_columns(&self, stream_index: usize) -> bool {
        self.shape == RecordShape::Table && self.protection.protects(stream_index)
    }

    /// Every column the rows of a stream are read with, as the table names them. A protected
    /// field that is none of them stops the run: it was mistyped or renamed.
    ///
    /// # Errors
    /// A protected field is not among `names`.
    pub fn columns<S: AsRef<str>>(
        &mut self,
        stream_index: usize,
        names: impl IntoIterator<Item = S>,
    ) -> Result<()> {
        let Some(rules) = self.protection.rules(stream_index) else {
            return Ok(());
        };
        let names: BTreeSet<String> = names
            .into_iter()
            .map(|name| name.as_ref().to_owned())
            .collect();
        if let Some(field) = rules.fields.iter().find(|field| {
            !names.contains(&field.source[0]) && !names.contains(&field.source.join("."))
        }) {
            return Err(fault(&rules.label(), Some(&field.path)));
        }
        self.columns.insert(stream_index, names);
        Ok(())
    }

    /// A row of a protected table stream holds only the columns its source named, besides the
    /// ones Clyote adds.
    fn check_columns(&self, stream_index: usize, records: &[Value]) -> Result<()> {
        let Some(rules) = self.protection.rules(stream_index) else {
            return Ok(());
        };
        if self.shape != RecordShape::Table {
            return Ok(());
        }
        let columns = self.columns.get(&stream_index);
        let named = columns.is_some_and(|columns| {
            records
                .iter()
                .filter_map(Value::as_object)
                .flat_map(serde_json::Map::keys)
                .all(|key| key.starts_with(COLUMN_PREFIX) || columns.contains(key))
        });
        if named {
            Ok(())
        } else {
            Err(fault(&rules.label(), None))
        }
    }

    pub fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<()> {
        if !self.protection.protects(stream_index) {
            return self.inner.page(stream_index, records);
        }
        self.owned_page(stream_index, records.to_vec())
    }

    pub fn owned_page(&mut self, stream_index: usize, records: Vec<Value>) -> Result<()> {
        if !self.protection.protects(stream_index) {
            return self.inner.owned_page(stream_index, records);
        }
        self.check_columns(stream_index, &records)?;
        let guard = self.protection.guard(stream_index);
        let records = records
            .into_iter()
            .map(|record| Ok(guard.clear(record)?.0.into_value()))
            .collect::<Result<Vec<_>>>()?;
        self.inner.owned_page(stream_index, records)
    }

    /// Say what the source replaced by null in rows of the next page it delivers, by row offset,
    /// and empty `rows`. A run that commits keeps it to name those rows; where nothing does, as in
    /// a sample, it is counted in the source's `report`. Protecting a page keeps its rows, so the
    /// offsets stand.
    pub fn note_replaced(
        &mut self,
        report: &mut ExecutionReport,
        stream_index: usize,
        rows: &mut Vec<(usize, RowNulls)>,
    ) {
        report.note_replaced(self, stream_index, rows);
    }

    /// A protected stream takes no typed page: its source hands its rows over as records.
    ///
    /// The only sink that needs typed pages is a stage's input run, and no protected stream
    /// reaches it: a Pipeline whose stage reads its source itself cannot protect.
    pub fn typed_page(&mut self, stream_index: usize, page: &dyn std::any::Any) -> Result<bool> {
        if self.protection.protects(stream_index) {
            return Ok(false);
        }
        self.inner.typed_page(stream_index, page)
    }

    pub fn origin_schema(
        &mut self,
        stream_index: usize,
        schema: &Value,
        identity: &crate::mapping::OutputIdentity,
        format: DestinationFormat,
    ) {
        self.inner
            .origin_schema(stream_index, schema, identity, format);
    }

    pub fn wants_idle_origin_schema(&self) -> bool {
        self.inner.wants_idle_origin_schema()
    }

    pub fn admitted_run_memory(&self) -> Option<Arc<MemoryBudget>> {
        self.inner.admitted_run_memory()
    }
}

fn fault(stream: &str, field: Option<&String>) -> ExecutionError {
    ExecutionError::Protect(ProtectFault {
        code: CODE_FIELD_MISMATCH,
        stream: Some(stream.to_owned()),
        field: field.cloned(),
    })
}

impl RecordSink for SourceSink<'_> {
    fn file_sinks(&self) -> Option<Arc<dyn FileSinkProvider>> {
        self.inner.file_sinks()
    }
    fn admitted_run_memory(&self) -> Option<Arc<MemoryBudget>> {
        SourceSink::admitted_run_memory(self)
    }
    fn retain_destination_reservation(&mut self, permit: MemoryPermit) -> Option<MemoryPermit> {
        self.inner.retain_destination_reservation(permit)
    }
    fn wants_record_contexts(&self) -> bool {
        self.inner.wants_record_contexts()
    }
    fn reserves_record_metadata(&self) -> bool {
        self.inner.reserves_record_metadata()
    }
    fn set_record_contexts(&mut self, contexts: BTreeMap<String, crate::mapping::RecordContext>) {
        self.inner.set_record_contexts(contexts);
    }
    fn origin_schema(
        &mut self,
        stream_index: usize,
        schema: &Value,
        identity: &crate::mapping::OutputIdentity,
        format: DestinationFormat,
    ) {
        SourceSink::origin_schema(self, stream_index, schema, identity, format);
    }
    fn wants_idle_origin_schema(&self) -> bool {
        SourceSink::wants_idle_origin_schema(self)
    }
    fn api_pages(&mut self, stream_index: usize, count: usize) {
        self.inner.api_pages(stream_index, count);
    }
    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<()> {
        SourceSink::page(self, stream_index, records)
    }
    fn owned_page(&mut self, stream_index: usize, records: Vec<Value>) -> Result<()> {
        SourceSink::owned_page(self, stream_index, records)
    }
    fn typed_page(&mut self, stream_index: usize, page: &dyn std::any::Any) -> Result<bool> {
        SourceSink::typed_page(self, stream_index, page)
    }
    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.inner.destination_buffer_metrics()
    }
    fn delivery_head(&self) -> bool {
        self.inner.delivery_head()
    }
    fn wants_checkpoints(&self) -> bool {
        self.inner.wants_checkpoints()
    }
    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> Result<Option<u64>> {
        self.inner
            .checkpoint(stream_index, checkpoint, expected_generation)
    }
    fn checkpoint_with_clock(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>> {
        self.inner
            .checkpoint_with_clock(stream_index, checkpoint, expected_generation, now)
    }
    fn repair_commits_in_destination(&self) -> bool {
        self.inner.repair_commits_in_destination()
    }
    fn commit_repair_window(
        &mut self,
        stream_index: usize,
        window: &RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<RepairWindowCommitted> {
        self.inner
            .commit_repair_window(stream_index, window, expected_generation, now)
    }
    fn repair_merges_window(&self) -> bool {
        self.inner.repair_merges_window()
    }
    fn merge_repair_window(
        &mut self,
        stream_index: usize,
        input: DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        self.inner
            .merge_repair_window(stream_index, input, progress)
    }
    /// Rows of a repair that are already committed, so already written as they were protected.
    fn repair_rewrite_rows(
        &mut self,
        stream_index: usize,
        rows: &[Value],
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        self.inner.repair_rewrite_rows(stream_index, rows)
    }
    fn visit_committed_rows(
        &mut self,
        object: &CommittedObject<'_>,
        on_rows: &mut dyn FnMut(&[Value]) -> Result<()>,
    ) -> Result<()> {
        self.inner.visit_committed_rows(object, on_rows)
    }
    fn take_checkpoint_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        self.inner.take_checkpoint_objects(stream_index)
    }
    fn discard_uncommitted(&mut self, stream_index: usize) -> Result<bool> {
        self.inner.discard_uncommitted(stream_index)
    }
    fn has_lost_staging(&self) -> bool {
        self.inner.has_lost_staging()
    }
    fn checkpoint_published(&mut self, stream_index: usize) {
        self.inner.checkpoint_published(stream_index);
    }
    fn publish_checkpoint_view(
        &mut self,
        stream_index: usize,
        control: &mut dyn crate::commit::CommitControlPort,
        budget: Duration,
    ) {
        self.inner
            .publish_checkpoint_view(stream_index, control, budget);
    }
    fn confirms_pages(&self) -> bool {
        self.inner.confirms_pages()
    }
    fn page_confirmation_due(&self, stream_index: usize) -> bool {
        self.inner.page_confirmation_due(stream_index)
    }
    fn take_confirmed_page_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        self.inner.take_confirmed_page_objects(stream_index)
    }
    fn windows_remaining(&mut self, stream_index: usize) {
        self.inner.windows_remaining(stream_index);
    }
    fn soft_stopped(&mut self, stream_index: usize, windows_left: usize) {
        self.inner.soft_stopped(stream_index, windows_left);
    }
    fn window_committed_partially(
        &mut self,
        stream_index: usize,
        committed: usize,
        remaining: usize,
    ) {
        self.inner
            .window_committed_partially(stream_index, committed, remaining);
    }
    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, SourceSchemaObservation>,
    ) {
        self.inner.source_schema_observations(observations);
    }
    fn schema_validations(&mut self, validations: &BTreeMap<usize, SchemaValidation>) {
        self.inner.schema_validations(validations);
    }
    fn replaced_in_next_page(&mut self, stream_index: usize, rows: &[(usize, RowNulls)]) -> bool {
        self.inner.replaced_in_next_page(stream_index, rows)
    }
    fn take_replaced_values(&mut self) -> BTreeMap<usize, NulledValues> {
        self.inner.take_replaced_values()
    }
    fn partition_states_evicted(&mut self, stream_index: usize, count: usize) {
        self.inner.partition_states_evicted(stream_index, count);
    }
    fn partition_state_evictions(&mut self, stream_index: usize, evictions: PartitionEvictions) {
        self.inner
            .partition_state_evictions(stream_index, evictions);
    }
    fn partition_state_budget_exceeded(
        &mut self,
        stream_index: usize,
        state_bytes: usize,
        limit_bytes: usize,
    ) {
        self.inner
            .partition_state_budget_exceeded(stream_index, state_bytes, limit_bytes);
    }
    fn cursor_beyond_ceiling(&mut self, stream_index: usize, beyond: CursorBeyondCeiling) {
        self.inner.cursor_beyond_ceiling(stream_index, beyond);
    }
    fn response_ignored(
        &mut self,
        stream_index: usize,
        status_class: &str,
        first_page: bool,
        count: usize,
    ) {
        self.inner
            .response_ignored(stream_index, status_class, first_page, count);
    }
    fn budget_refused(&mut self, stream_index: usize, refusal: &BudgetRefusal) {
        self.inner.budget_refused(stream_index, refusal);
    }
    fn admission_refused(&mut self, refusal: &AdmissionRefusal) {
        self.inner.admission_refused(refusal);
    }
}

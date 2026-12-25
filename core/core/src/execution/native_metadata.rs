//! Output projection for native source adapters that deliver source rows directly.
//! The declarative interpreter already maps its rows; this bridge leaves those alone.
use super::{
    DestinationBufferMetrics, ExecutionError, ExecutionPlan, ExecutionReport, NulledValues,
    RecordSink, Result, RowNulls, SchemaValidation,
};
use crate::mapping::RecordContext;
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) struct NativeMetadataSink<'a> {
    plan: &'a ExecutionPlan,
    sink: &'a mut dyn RecordSink,
    contexts: BTreeMap<String, RecordContext>,
    ordinals: BTreeMap<usize, usize>,
    /// The values written as null in the rows mapped here, by source index.
    nulled: BTreeMap<usize, NulledValues>,
    /// What the source replaced in rows of its next page, by source index and row offset.
    pending: BTreeMap<usize, Vec<(usize, RowNulls)>>,
    admitted_memory: Option<std::sync::Arc<super::MemoryBudget>>,
    /// The records handed to the destination, by source index: 0 for a stream that read nothing.
    read: BTreeMap<usize, u64>,
}

impl<'a> NativeMetadataSink<'a> {
    pub(super) fn new(
        plan: &'a ExecutionPlan,
        sink: &'a mut dyn RecordSink,
        contexts: BTreeMap<String, RecordContext>,
    ) -> Self {
        // A declarative run forgets the previous run's numbers itself; a source that delivers
        // rows directly has no runner to do it.
        plan.schema_validation().begin();
        Self {
            plan,
            sink,
            contexts,
            ordinals: BTreeMap::new(),
            nulled: BTreeMap::new(),
            pending: BTreeMap::new(),
            admitted_memory: None,
            read: plan
                .selected_stream_descriptors()
                .into_iter()
                .map(|stream| (stream.source_index, 0))
                .collect(),
        }
    }

    fn count_read(&mut self, stream_index: usize, records: usize) {
        if let Some(read) = self.read.get_mut(&stream_index) {
            *read = read.saturating_add(records as u64);
        }
    }

    pub(super) fn with_admitted_memory(
        mut self,
        memory: std::sync::Arc<super::MemoryBudget>,
    ) -> Self {
        self.admitted_memory = Some(memory);
        self
    }

    /// Add to the run's report what was written as null here, as a declarative run's report
    /// holds it, and what a destination that maps its own rows counted; and note what was read of
    /// each stream. The read succeeded: a run that did not read does not call this.
    pub(super) fn report_nulled(&mut self, report: &mut ExecutionReport) {
        report.merge_nulled_values(&self.sink.take_replaced_values());
        report.merge_nulled_values(&self.nulled);
        // A source that writes a value as null itself, such as a date no calendar has, counts it
        // in its report: the run's validation says those too.
        if !report.nulled_values.is_empty() {
            self.plan
                .schema_validation()
                .publish(report.schema_validations());
        }
        crate::run_progress::note_read(
            self.plan
                .selected_stream_descriptors()
                .into_iter()
                .filter_map(|stream| {
                    let read = *self.read.get(&stream.source_index)?;
                    Some((stream.stream_key, read))
                })
                .collect(),
        );
    }

    /// Hand what the source replaced in a page this sink does not map to the sink that writes it,
    /// which may know the rows; counted here without ids when it does not take it.
    fn pass_on(&mut self, stream_index: usize) {
        let Some(rows) = self.pending.remove(&stream_index) else {
            return;
        };
        if !self.sink.replaced_in_next_page(stream_index, &rows) {
            self.count_unnamed(stream_index, rows.iter().map(|(_, row)| row));
        }
    }

    fn count_unnamed<'r>(
        &mut self,
        stream_index: usize,
        rows: impl IntoIterator<Item = &'r RowNulls>,
    ) {
        let mut page = NulledValues::default();
        for row in rows {
            page.note_row(None, row);
        }
        self.note_nulled(stream_index, &page);
    }

    /// Count the values of one page written as null, and publish the run's validation as a
    /// declarative run does: its result, warning, event and metrics read it. Nothing examined the
    /// rows against a schema of the source, so `examined`, `matching` and `mismatching` stay 0.
    fn note_nulled(&mut self, stream_index: usize, page: &NulledValues) {
        if page.is_empty() {
            return;
        }
        self.nulled.entry(stream_index).or_default().merge(page);
        let validations = self
            .nulled
            .iter()
            .map(|(&index, nulled)| (index, SchemaValidation::of(None, Some(nulled))))
            .collect();
        self.plan.schema_validation().publish(validations);
    }

    fn page_mapper(&self, stream_index: usize) -> Option<&crate::mapping::Mapper> {
        let adapter = self.plan.source_type();
        // Declarative and committed rows already have their output columns.
        if adapter == crate::sources::SourceType::API.as_str()
            || crate::sources::committed_record_key_of(adapter).is_some()
        {
            return None;
        }
        self.plan.mapper_of(stream_index)
    }

    /// The columns to open in the records of a page that goes to tables as it is: `record_as:
    /// flat`. API records are opened where they are read.
    fn opened_columns(&self, stream_index: usize) -> Option<&'a crate::mapping::StreamColumns> {
        let plan = self.plan;
        if plan.source_type() == crate::sources::SourceType::API.as_str()
            || plan.mapper_of(stream_index).is_some()
        {
            return None;
        }
        plan.record_columns_of(stream_index)
    }

    /// Open `records` for the sink, charging what they grew by and `held` to the run's memory.
    fn open_records(
        &self,
        columns: &crate::mapping::StreamColumns,
        records: &mut [Value],
        held: usize,
    ) -> Result<Option<super::MemoryPermit>> {
        let grown = columns
            .open_all(records)
            .map_err(|_| ExecutionError::Response)?
            .saturating_add(held);
        match self.admitted_run_memory() {
            Some(memory) if grown > 0 => Ok(Some(memory.acquire_forced(grown)?)),
            _ => Ok(None),
        }
    }
}

impl RecordSink for NativeMetadataSink<'_> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn super::FileSinkProvider>> {
        self.sink.file_sinks()
    }

    fn admitted_run_memory(&self) -> Option<std::sync::Arc<super::MemoryBudget>> {
        self.admitted_memory
            .clone()
            .or_else(|| self.sink.admitted_run_memory())
    }
    fn visit_committed_rows(
        &mut self,
        object: &super::CommittedObject<'_>,
        on_rows: &mut dyn FnMut(&[Value]) -> Result<()>,
    ) -> Result<()> {
        self.sink.visit_committed_rows(object, on_rows)
    }
    fn retain_destination_reservation(
        &mut self,
        permit: super::MemoryPermit,
    ) -> Option<super::MemoryPermit> {
        self.sink.retain_destination_reservation(permit)
    }

    fn wants_record_contexts(&self) -> bool {
        self.sink.wants_record_contexts()
    }

    fn api_pages(&mut self, stream_index: usize, count: usize) {
        self.sink.api_pages(stream_index, count);
    }

    fn replaced_in_next_page(&mut self, stream_index: usize, rows: &[(usize, RowNulls)]) -> bool {
        self.pending
            .entry(stream_index)
            .or_default()
            .extend_from_slice(rows);
        true
    }

    fn set_record_contexts(&mut self, contexts: BTreeMap<String, RecordContext>) {
        self.contexts = contexts.clone();
        self.ordinals.clear();
        self.sink.set_record_contexts(contexts);
    }

    fn origin_schema(
        &mut self,
        stream_index: usize,
        schema: &Value,
        identity: &crate::mapping::OutputIdentity,
        format: super::DestinationFormat,
    ) {
        self.sink
            .origin_schema(stream_index, schema, identity, format);
    }

    fn wants_idle_origin_schema(&self) -> bool {
        self.sink.wants_idle_origin_schema()
    }

    /// A typed page is not mapped: it goes to the sink as it is, and only a sink that reads it takes it.
    fn typed_page(&mut self, stream_index: usize, page: &dyn std::any::Any) -> Result<bool> {
        let taken = self.sink.typed_page(stream_index, page)?;
        if taken {
            // Its rows cannot be counted here: what was read of the stream is not known.
            self.read.remove(&stream_index);
        }
        Ok(taken)
    }

    fn owned_page(&mut self, stream_index: usize, mut records: Vec<Value>) -> Result<()> {
        if self.page_mapper(stream_index).is_none() {
            self.pass_on(stream_index);
            self.count_read(stream_index, records.len());
            let _memory = match self.opened_columns(stream_index) {
                Some(columns) => self.open_records(columns, &mut records, 0)?,
                None => None,
            };
            return self.sink.owned_page(stream_index, records);
        }
        self.page(stream_index, &records)
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<()> {
        self.count_read(stream_index, records.len());
        if self.page_mapper(stream_index).is_none() {
            self.pass_on(stream_index);
            let Some(columns) = self.opened_columns(stream_index) else {
                return self.sink.page(stream_index, records);
            };
            // The columns go into a copy: the source keeps its page.
            let held = records.iter().fold(0_usize, |total, record| {
                total.saturating_add(super::retained_value_bytes(record))
            });
            let mut records = records.to_vec();
            let _memory = self.open_records(columns, &mut records, held)?;
            return self.sink.owned_page(stream_index, records);
        }
        let Some(mapper) = self.plan.mapper_of(stream_index) else {
            return Err(ExecutionError::Configuration);
        };
        let pending = self.pending.remove(&stream_index).unwrap_or_default();
        let partition_policy = self.plan.date_partitioning_of(stream_index);
        if !mapper.has_metadata() && partition_policy.is_none() {
            let first = self.ordinals.get(&stream_index).copied().unwrap_or(0);
            let next = first
                .checked_add(records.len())
                .ok_or(ExecutionError::Budget)?;
            let mapped = records
                .iter()
                .enumerate()
                .map(|(offset, record)| {
                    mapper
                        .map_record(stream_index, first + offset, record)
                        .map_err(ExecutionError::Mapping)
                })
                .collect::<Result<Vec<_>>>()?;
            self.count_unnamed(stream_index, pending.iter().map(|(_, row)| row));
            self.sink.owned_page(stream_index, mapped)?;
            self.ordinals.insert(stream_index, next);
            return Ok(());
        }
        let descriptor = self
            .plan
            .selected_stream_descriptors()
            .into_iter()
            .find(|stream| stream.source_index == stream_index)
            .ok_or(ExecutionError::Configuration)?;
        let context = self
            .contexts
            .get(&descriptor.stream_key)
            .ok_or(ExecutionError::Configuration)?;
        let first =
            self.ordinals.get(&stream_index).copied().unwrap_or(
                usize::try_from(context.record_offset).map_err(|_| ExecutionError::Budget)?,
            );
        let next = first
            .checked_add(records.len())
            .ok_or(ExecutionError::Budget)?;
        let key_fields = descriptor
            .primary_key_paths
            .iter()
            .filter_map(|path| path.first())
            .chain(&descriptor.cursor_field)
            .map(String::as_str)
            .collect::<Vec<_>>();
        let mut nulled = NulledValues::default();
        let mut pending = pending.into_iter().collect::<BTreeMap<_, _>>();
        let mapped = records
            .iter()
            .enumerate()
            .map(|(offset, record)| {
                let prepared = partition_policy
                    .map(|policy| {
                        policy.prepare_mapped_record(record, context, stream_index, first + offset)
                    })
                    .transpose()
                    .map_err(ExecutionError::Mapping)?;
                let record = prepared.as_ref().unwrap_or(record);
                let (mapped, mut nulls) = mapper
                    .map_record_with_context_counted(
                        stream_index,
                        first + offset,
                        record,
                        context,
                        &key_fields,
                    )
                    .map_err(ExecutionError::Mapping)?;
                if let Some(replaced) = pending.remove(&offset) {
                    // The mapper sees the null the source wrote in the place of a value.
                    nulls.already_null.retain(|field| {
                        !replaced.replaced.iter().any(|value| value.field == *field)
                    });
                    nulls.replaced.extend(replaced.replaced);
                    nulls.already_null.extend(replaced.already_null);
                }
                if !nulls.is_empty() {
                    let id = mapped
                        .get(crate::output_contract::RAW_ID_COLUMN)
                        .and_then(Value::as_str);
                    nulled.note_row(id, &nulls);
                }
                Ok::<_, ExecutionError>(mapped)
            })
            .collect::<Result<Vec<_>>>()?;
        self.note_nulled(stream_index, &nulled);
        self.sink.owned_page(stream_index, mapped)?;
        self.ordinals.insert(stream_index, next);
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.sink.destination_buffer_metrics()
    }

    fn delivery_head(&self) -> bool {
        self.sink.delivery_head()
    }
    fn wants_checkpoints(&self) -> bool {
        self.sink.wants_checkpoints()
    }

    fn repair_commits_in_destination(&self) -> bool {
        self.sink.repair_commits_in_destination()
    }

    fn repair_merges_window(&self) -> bool {
        self.sink.repair_merges_window()
    }

    fn merge_repair_window(
        &mut self,
        stream_index: usize,
        input: crate::dedup::DeduplicationInput,
        progress: &mut dyn super::DeduplicationProgress,
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        self.sink.merge_repair_window(stream_index, input, progress)
    }

    fn repair_rewrite_rows(
        &mut self,
        stream_index: usize,
        rows: &[Value],
    ) -> Result<Vec<crate::commit::ObjectRef>> {
        self.sink.repair_rewrite_rows(stream_index, rows)
    }

    fn commit_repair_window(
        &mut self,
        stream_index: usize,
        window: &super::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<super::RepairWindowCommitted> {
        self.sink
            .commit_repair_window(stream_index, window, expected_generation, now)
    }

    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> Result<Option<u64>> {
        self.sink
            .checkpoint(stream_index, checkpoint, expected_generation)
    }

    fn checkpoint_with_clock(
        &mut self,
        stream_index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>> {
        self.sink
            .checkpoint_with_clock(stream_index, checkpoint, expected_generation, now)
    }

    fn take_checkpoint_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        self.sink.take_checkpoint_objects(stream_index)
    }

    fn checkpoint_published(&mut self, stream_index: usize) {
        self.sink.checkpoint_published(stream_index);
    }

    fn publish_checkpoint_view(
        &mut self,
        stream_index: usize,
        control: &mut dyn crate::commit::CommitControlPort,
        budget: std::time::Duration,
    ) {
        self.sink
            .publish_checkpoint_view(stream_index, control, budget);
    }

    fn confirms_pages(&self) -> bool {
        self.sink.confirms_pages()
    }
    fn page_confirmation_due(&self, stream_index: usize) -> bool {
        self.sink.page_confirmation_due(stream_index)
    }
    fn take_confirmed_page_objects(
        &mut self,
        stream_index: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        self.sink.take_confirmed_page_objects(stream_index)
    }
    fn windows_remaining(&mut self, stream_index: usize) {
        self.sink.windows_remaining(stream_index);
    }
    fn soft_stopped(&mut self, stream_index: usize, windows_left: usize) {
        self.sink.soft_stopped(stream_index, windows_left);
    }
    fn window_committed_partially(
        &mut self,
        stream_index: usize,
        committed: usize,
        remaining: usize,
    ) {
        self.sink
            .window_committed_partially(stream_index, committed, remaining);
    }
    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, super::SourceSchemaObservation>,
    ) {
        self.sink.source_schema_observations(observations);
    }
    fn schema_validations(&mut self, validations: &BTreeMap<usize, super::SchemaValidation>) {
        self.sink.schema_validations(validations);
    }
    fn partition_states_evicted(&mut self, stream_index: usize, count: usize) {
        self.sink.partition_states_evicted(stream_index, count);
    }
    fn partition_state_evictions(
        &mut self,
        stream_index: usize,
        evictions: super::PartitionEvictions,
    ) {
        self.sink.partition_state_evictions(stream_index, evictions);
    }
    fn partition_state_budget_exceeded(
        &mut self,
        stream_index: usize,
        state_bytes: usize,
        limit_bytes: usize,
    ) {
        self.sink
            .partition_state_budget_exceeded(stream_index, state_bytes, limit_bytes);
    }
    fn cursor_beyond_ceiling(&mut self, stream_index: usize, beyond: super::CursorBeyondCeiling) {
        self.sink.cursor_beyond_ceiling(stream_index, beyond);
    }
    fn response_ignored(
        &mut self,
        stream_index: usize,
        status_class: &str,
        first_page: bool,
        count: usize,
    ) {
        self.sink
            .response_ignored(stream_index, status_class, first_page, count);
    }
    fn budget_refused(&mut self, stream_index: usize, refusal: &super::BudgetRefusal) {
        self.sink.budget_refused(stream_index, refusal);
    }
    fn admission_refused(&mut self, refusal: &super::AdmissionRefusal) {
        self.sink.admission_refused(refusal);
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/native_metadata/tests.rs"]
mod tests;

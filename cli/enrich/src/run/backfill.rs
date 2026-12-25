//! Control port overlay for `clyote enrich run --backfill`.
use std::time::Duration;

use std::collections::{BTreeMap, BTreeSet};

use clyote_core::destinations::DestinationStore;
use clyote_enrich::{Diagnostic, OperationKind};

use crate::plans::TablePlan;

/// Refuses a `--backfill` name the run could fill nothing for: one the stage does not have, a
/// classification that still waits for its taxonomy, or an operation of another kind.
pub(crate) fn check_names(
    plans: &BTreeMap<String, TablePlan>,
    names: &[String],
) -> Result<(), Diagnostic> {
    let mut known = BTreeSet::new();
    let mut waiting = BTreeSet::new();
    for plan in plans.values() {
        for planned in &plan.operations {
            let operation = &planned.operation;
            match &operation.kind {
                OperationKind::Analysis(analysis) => {
                    known.extend(analysis.units.iter().map(|unit| unit.name.as_str()));
                }
                OperationKind::Classification(_) if plan.waiting.contains(&operation.name) => {
                    waiting.insert(operation.name.as_str());
                }
                OperationKind::Classification(_) => {
                    known.insert(operation.name.as_str());
                }
                _ => {}
            }
        }
    }
    for name in names {
        if known.contains(name.as_str()) {
            continue;
        }
        let detail = if waiting.contains(name.as_str()) {
            format!("`{name}` waits for its taxonomy: approve one first")
        } else if known.is_empty() {
            format!("`{name}`: the stage has no analysis field and no classification to fill")
        } else {
            let names: Vec<&str> = known.iter().copied().collect();
            format!("`{name}`: --backfill takes {}", names.join(", "))
        };
        return Err(Diagnostic::new(
            "ENR-BACKFILL-NAME",
            "pipeline",
            "",
            "A --backfill name is not an analysis field or a classification that can run.",
        )
        .with_detail(&detail));
    }
    Ok(())
}

/// Control port for `clyote enrich run --backfill`: keeps the input pipeline's control records in an
/// in-memory overlay so its cursor is neither read nor moved, while routing output-table commits,
/// output verification, view reads and `flat_parts` cleanup to the real destination store.
pub(super) struct BackfillControl {
    pub(super) input_pipeline: String,
    pub(super) memory: crate::plan::Overlay,
    pub(super) real: DestinationStore,
}

impl BackfillControl {
    fn is_input_path(&self, path: &str) -> bool {
        [
            "pipelines/",
            "runs/",
            "commits/",
            "outcomes/",
            "maintenance/",
        ]
        .iter()
        .any(|root| {
            path.strip_prefix(root)
                .and_then(|rest| rest.strip_prefix(self.input_pipeline.as_str()))
                .is_some_and(|rest| rest.starts_with('/'))
        })
    }
}

impl clyote_core::commit::CommitControlPort for BackfillControl {
    fn object_namespace(&self) -> Option<&str> {
        self.real.object_namespace()
    }

    fn holds_former_name_store(
        &mut self,
        pipeline_id: &str,
        timeout: Duration,
    ) -> Result<bool, clyote_core::commit::CommitError> {
        clyote_core::commit::CommitControlPort::holds_former_name_store(
            &mut self.real,
            pipeline_id,
            timeout,
        )
    }

    fn confirm_place(
        &mut self,
        pipeline_id: &str,
        timeout: Duration,
    ) -> Result<(), clyote_core::commit::CommitError> {
        clyote_core::commit::CommitControlPort::confirm_place(&mut self.real, pipeline_id, timeout)
    }

    fn control_read_limit(&self) -> usize {
        clyote_core::commit::CommitControlPort::control_read_limit(&self.real)
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<clyote_core::commit::VersionedObject>, clyote_core::commit::CommitError>
    {
        if self.is_input_path(path) {
            self.memory.read(path, timeout)
        } else {
            self.real.read(path, timeout)
        }
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, clyote_core::commit::CommitError> {
        if self.is_input_path(path) {
            self.memory.create_immutable(path, bytes, timeout)
        } else {
            self.real.create_immutable(path, bytes, timeout)
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<clyote_core::commit::CasResult, clyote_core::commit::CommitError> {
        if self.is_input_path(path) {
            self.memory
                .compare_and_swap(path, expected_generation, bytes, timeout)
        } else {
            self.real
                .compare_and_swap(path, expected_generation, bytes, timeout)
        }
    }

    fn verify_output(
        &mut self,
        object: &clyote_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), clyote_core::commit::CommitError> {
        self.real.verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.real.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[clyote_core::commit::ObjectRef],
        timeout: Duration,
    ) -> Result<(), clyote_core::commit::CommitError> {
        self.real.verify_outputs(objects, timeout)
    }

    fn read_output(
        &mut self,
        object: &clyote_core::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, clyote_core::commit::CommitError> {
        self.real.read_output(object, max_bytes, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.real.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<clyote_core::commit::ListedObject>, clyote_core::commit::CommitError> {
        self.real.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, clyote_core::commit::CommitError> {
        self.real
            .delete_object_generation(path, generation, timeout)
    }
}

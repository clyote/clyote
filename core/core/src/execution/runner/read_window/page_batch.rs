//! Page context and retained original-record sidecars.
use super::execution;
use crate::protect::Cleared;
use serde_json::Value;

/// A page's whole-response context as record templates see it. A page read incrementally has
/// none of it (its templates are judged not to read it) and passes `Null` and a zero count.
#[derive(Clone, Copy)]
pub(in super::super) struct PageView<'a> {
    pub(in super::super) json: &'a Value,
    pub(in super::super) headers: &'a Value,
    pub(in super::super) last_record: &'a Value,
    pub(in super::super) response_record_count: usize,
}

/// The values are dropped before their combined charge, including on early errors.
#[derive(Default)]
pub(in super::super) struct OriginalSidecar {
    pub(in super::super) values: Vec<Value>,
    pub(super) anchor: Option<execution::MemoryPermit>,
}

impl OriginalSidecar {
    pub(super) fn push(&mut self, value: Value, permit: execution::MemoryPermit) {
        if let Some(anchor) = &mut self.anchor {
            anchor.absorb(permit);
        } else {
            self.anchor = Some(permit);
        }
        self.values.push(value);
    }
}

/// The records of a batch. Only a record `protect` was applied to can be added.
#[derive(Default)]
pub(in super::super) struct ClearedRecords(Vec<Value>);

impl ClearedRecords {
    pub(in super::super) fn with_capacity(capacity: usize) -> Self {
        Self(Vec::with_capacity(capacity))
    }

    pub(in super::super) fn push(&mut self, record: Cleared) {
        self.0.push(record.into_value());
    }

    pub(in super::super) fn pop(&mut self) {
        self.0.pop();
    }

    pub(in super::super) fn into_values(self) -> Vec<Value> {
        self.0
    }
}

impl std::ops::Deref for ClearedRecords {
    type Target = [Value];

    fn deref(&self) -> &[Value] {
        &self.0
    }
}

/// Records judged and kept, with an optional aligned provenance sidecar.
/// Uncomposed and unpartitioned pages retain the historical Vec<Value> representation.
#[derive(Default)]
pub(in super::super) struct Batch {
    pub(in super::super) records: ClearedRecords,
    pub(in super::super) originals: OriginalSidecar,
    /// Records a split reset drops that the selector would still yield.
    pub(in super::super) dropped_after_reset: usize,
    /// Records a repair dropped for lying outside its range.
    pub(in super::super) outside_range: usize,
    /// Records the client-side window dropped, which it could only do by reading their cursor.
    pub(in super::super) client_filtered: usize,
}

use std::collections::BTreeMap;

use chrono::Utc;
use clyote_core::commit::ManifestInputs;
use clyote_core::execution::MemoryMetrics;

use crate::receipt::Receipt;

#[test]
fn a_receipt_says_whether_work_remains_and_an_old_one_is_written_back_unchanged() {
    let mut receipt = Receipt {
        schema_version: 1,
        pipeline_id: "orders".to_owned(),
        run_id: "run-1".to_owned(),
        attempt_id: "attempt-1".to_owned(),
        created_at: Utc::now(),
        finished_at: Utc::now(),
        inputs: ManifestInputs::default(),
        boundaries: BTreeMap::new(),
        pins: BTreeMap::new(),
        observations: BTreeMap::new(),
        cursor_states: BTreeMap::new(),
        outputs: Vec::new(),
        total_records: 0,
        memory: MemoryMetrics::default(),
        windows_remaining: true,
        partition_states_evicted: 2,
    };
    let manifest = receipt.manifest();
    assert!(manifest.windows_remaining);
    assert_eq!(manifest.partition_states_evicted, 2);

    receipt.windows_remaining = false;
    receipt.partition_states_evicted = 0;
    let written = serde_json::to_string(&receipt).unwrap();
    assert!(!written.contains("windows_remaining"), "{written}");
    assert!(!written.contains("partition_states_evicted"), "{written}");
    let read: Receipt = serde_json::from_str(&written).unwrap();
    assert!(!read.manifest().windows_remaining);
    assert_eq!(read.manifest().partition_states_evicted, 0);
}

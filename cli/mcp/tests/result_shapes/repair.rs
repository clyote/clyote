//! `repair` and `list_repairs` have no test against a real command here. A plan needs a stream
//! with a committed live cursor and a destination that counts rows by day, a repair reads the
//! source again over the whole range, and the list and `abandon` need a destination that already
//! holds a repair. Their results are checked from recorded documents
//! (`tests/fixtures/results/repair.json` and `list_repairs.json`, taken from the values the
//! command tests of `cli/extract/tests/unit/commands/repair/tests.rs` assert), which the unit
//! test of `src/tools/output.rs` validates against the schemas of `src/tools/output/repair.rs`.

/// The tools whose result a test of this file takes from the real command: none.
pub(super) const CHECKED: &[&str] = &[];

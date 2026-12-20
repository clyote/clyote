//! The names of a store written under the product's first name, defined here once.
//!
//! A destination that an earlier release wrote holds a hidden control area named after the first
//! name of the product (`_<first name>/`) and control columns that carry the same prefix
//! (`_<first name>_*`). The product does not read, migrate or write such a store: it must recognise
//! one in order to refuse it. These constants are the only place of the product's code that spells
//! the old names; `clyote/cli/tests/architecture.rs` (`product_names_are_defined_once`) and the
//! hygiene rule (`clyote/cli/tests/hygiene/`) allow this module and nothing else.
//!
//! The refusal itself (the diagnostic, its hint and the places that ask) is a separate piece of work
//! and uses these names; this module only holds them.

/// The hidden control area of a store written under the first name, as a path segment.
pub const HIDDEN_AREA: &str = "_runnel";

/// The prefix of the control columns of a store written under the first name.
pub const COLUMN_PREFIX: &str = "_runnel_";

/// Whether a path segment is the hidden control area of a store written under the first name.
pub fn is_legacy_area(segment: &str) -> bool {
    segment == HIDDEN_AREA
}

/// Whether a column name is a control column of a store written under the first name.
pub fn is_legacy_column(name: &str) -> bool {
    name.starts_with(COLUMN_PREFIX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_legacy_area_and_prefix_are_the_old_stored_names_and_not_the_current_ones() {
        assert_eq!(COLUMN_PREFIX, format!("{HIDDEN_AREA}_"));
        assert_ne!(HIDDEN_AREA, crate::commit::hidden_area::HIDDEN_AREA);
        assert_ne!(COLUMN_PREFIX, crate::output_contract::COLUMN_PREFIX);
        assert_eq!(
            HIDDEN_AREA.len(),
            crate::commit::hidden_area::HIDDEN_AREA.len()
        );
        assert_eq!(
            COLUMN_PREFIX.len(),
            crate::output_contract::COLUMN_PREFIX.len()
        );
    }

    #[test]
    fn a_legacy_area_or_column_is_recognised_and_a_current_one_is_not() {
        assert!(is_legacy_area(HIDDEN_AREA));
        assert!(!is_legacy_area(crate::commit::hidden_area::HIDDEN_AREA));
        assert!(!is_legacy_area("data"));
        assert!(is_legacy_column(&format!("{COLUMN_PREFIX}record_json")));
        assert!(!is_legacy_column(&format!(
            "{}record_json",
            crate::output_contract::COLUMN_PREFIX
        )));
        assert!(!is_legacy_column("id"));
    }
}

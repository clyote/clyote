//! The names of a store written under the product's first name, defined here once.
//!
//! A destination that an earlier release wrote holds a hidden control area named after the first
//! name of the product (`_<first name>/`) and control columns that carry the same prefix
//! (`_<first name>_*`). The product does not read, migrate or write such a store: it must recognise
//! one in order to refuse it. These constants are the only place of the product's code that spells
//! the old names; `cli/extract/tests/architecture.rs` (`product_names_are_defined_once`) and the
//! hygiene rule (`cli/extract/tests/hygiene/`) allow this module and nothing else.
//!
//! The refusal is `CLY-CONTRACT-FORMER-NAME-STORE` ([`crate::commit::FORMER_NAME_STORE`]): the
//! control store of a destination answers [`crate::commit::CommitControlPort::holds_former_name_store`]
//! when it holds the control state of the pipeline under these names, and the read of the data
//! version (`commit::read_data_version`) refuses a destination that has no control state of its own
//! and does hold the former one. The functions below build the former names from the current ones,
//! so no other module spells them.

/// The first name of the product, the stored names below without their underscores.
pub const NAME: &str = "runnel";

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

/// The first-name spelling of a stored name that carries the current product name, such as a
/// control table (`<name>_control_objects`): the first occurrence of the current name is replaced.
/// The rename of the stored names replaced the name and nothing else, so the result is the name an
/// earlier release stored.
pub fn former_stored_name(current: &str) -> String {
    current.replacen(crate::product::NAME, NAME, 1)
}

/// The hidden root of a destination written under the first name, for a destination whose hidden
/// root is `current_root` (`[<prefix>/]<current hidden area>`). `None` for a root that does not end
/// in the current hidden area.
pub fn former_hidden_root(current_root: &str) -> Option<String> {
    let current = crate::commit::hidden_area::HIDDEN_AREA;
    if current_root == current {
        return Some(HIDDEN_AREA.to_owned());
    }
    current_root
        .strip_suffix(current)
        .filter(|parent| parent.ends_with('/'))
        .map(|parent| format!("{parent}{HIDDEN_AREA}"))
}

/// The object name of the commit pointer of `pipeline_id` in a store written under the first name,
/// for a destination whose hidden root is `current_root`. The pointer is the one record every
/// pipeline that ever ran there has, so it is the marker of a store that holds the pipeline.
pub fn former_pointer_object(current_root: &str, pipeline_id: &str) -> Option<String> {
    let root = former_hidden_root(current_root)?;
    Some(
        crate::commit::hidden_area::control_object_name(
            &root,
            &crate::commit::pointer_path(pipeline_id),
        )
        .into_owned(),
    )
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

    #[test]
    fn a_former_hidden_root_and_pointer_are_built_from_the_current_ones() {
        let current = crate::commit::hidden_area::HIDDEN_AREA;
        assert_eq!(former_hidden_root(current).as_deref(), Some(HIDDEN_AREA));
        assert_eq!(
            former_hidden_root(&format!("exports/daily/{current}")),
            Some(format!("exports/daily/{HIDDEN_AREA}"))
        );
        assert_eq!(former_hidden_root(HIDDEN_AREA), None);
        assert_eq!(former_hidden_root(&format!("prefix{current}")), None);
        assert_eq!(
            former_pointer_object(&format!("p/{current}"), "orders").as_deref(),
            Some(format!("p/{HIDDEN_AREA}/control/pipelines/orders/commit-pointer.json").as_str())
        );
        assert_eq!(former_pointer_object("p", "orders"), None);
    }

    #[test]
    fn a_former_stored_name_replaces_the_current_product_name_once() {
        let current = format!("{}_control_objects", crate::product::NAME);
        assert_eq!(
            former_stored_name(&current),
            format!("{NAME}_control_objects")
        );
        assert_eq!(
            former_stored_name(&format!("_{}", crate::product::NAME)),
            HIDDEN_AREA
        );
        assert_eq!(former_stored_name("orders"), "orders");
        assert_eq!(NAME.len(), crate::product::NAME.len());
    }
}

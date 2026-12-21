//! Each registered `CLY-` code is upper-case kebab: `CLY-`, then groups of upper-case letters and
//! digits joined by `-`, as `CLY-EVENTS-OBJECT-TOO-LARGE` is. No family is an exception: a
//! mixed-case code is refused here, because `clyote explain` and the reference scanner in
//! `diagnostic_registry.rs` read one spelling.

use clyote_core::diagnostic_registry::registry;

/// Whether a code is upper-case kebab.
fn follows_convention(code: &str) -> bool {
    code.strip_prefix("CLY-").is_some_and(|rest| {
        rest.split('-').count() >= 2
            && rest.split('-').all(|group| {
                !group.is_empty()
                    && group
                        .bytes()
                        .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
            })
    })
}

#[test]
fn every_registered_code_follows_the_convention() {
    for entry in registry()
        .iter()
        .filter(|entry| entry.code.starts_with("CLY-"))
    {
        assert!(
            follows_convention(&entry.code),
            "{} is not upper-case kebab",
            entry.code
        );
    }
}

#[test]
fn a_mixed_case_code_is_refused_in_every_family() {
    assert!(follows_convention("CLY-EXECUTION-DEDUP-BUFFER-EXCEEDED"));
    assert!(follows_convention("CLY-EVENTS-OBJECT-TOO-LARGE"));
    assert!(!follows_convention("CLY-EVENTS-Object-Too-Large"));
    assert!(!follows_convention("CLY-EXECUTION-DedupBufferExceeded"));
    assert!(!follows_convention("CLY-MANIFEST-UNSUPPORTED_COMPONENT"));
    assert!(!follows_convention("CLY-EXECUTION-"));
}

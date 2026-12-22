//! The decision of `protect` drift on its own: what a change is allowed in, per write mode.
use super::*;
use crate::mapping::OutputIdentity;
use crate::schema_drift::take_refused;

fn committed(external: bool, released: bool) -> CommittedOutput {
    CommittedOutput {
        identity: OutputIdentity {
            schema: "schema".into(),
            format: "columnar".into(),
        },
        external,
        cursor: None,
        cursor_kind: None,
        released,
        rows: true,
    }
}

fn written(fields: &[(&str, &str)], key_check: Option<&str>) -> StreamDefinition {
    StreamDefinition {
        protect: fields
            .iter()
            .map(|(path, action)| ((*path).to_owned(), (*action).to_owned()))
            .collect(),
        protect_key_check: key_check.map(str::to_owned),
        ..StreamDefinition::default()
    }
}

const MODES: [WriteMode; 4] = [
    WriteMode::Append,
    WriteMode::AppendDeduped,
    WriteMode::Overwrite,
    WriteMode::OverwriteDeduped,
];

fn overwrites(mode: WriteMode) -> bool {
    matches!(mode, WriteMode::Overwrite | WriteMode::OverwriteDeduped)
}

#[test]
fn added_changed_and_removed_protection_is_taken_only_where_the_rows_are_replaced() {
    let hashed = written(&[("email", "hash")], Some("aaaa"));
    let dropped = written(&[("email", "drop")], None);
    let none = written(&[], None);
    for (before, now) in [
        (&none, &hashed),
        (&hashed, &dropped),
        (&hashed, &none),
        (&dropped, &none),
    ] {
        for mode in MODES {
            let object = check(
                "items",
                mode,
                &committed(false, false),
                Some(before),
                now,
                false,
            );
            let expected = if overwrites(mode) {
                Ok(true)
            } else {
                Err(CommitError::ProtectChanged)
            };
            assert_eq!(object, expected, "{mode:?}");
            // A table keeps its old versions and its column types: no write mode replaces it.
            assert_eq!(
                check(
                    "items",
                    mode,
                    &committed(true, false),
                    Some(before),
                    now,
                    false
                ),
                Err(CommitError::ProtectChanged)
            );
            // A view the operator reset takes the change in every mode.
            assert_eq!(
                check(
                    "items",
                    mode,
                    &committed(false, true),
                    Some(before),
                    now,
                    false
                ),
                Ok(true)
            );
        }
    }
    take_refused();
}

/// Rows committed before the record existed were written as the source sent them.
#[test]
fn rows_with_no_record_count_as_unprotected() {
    let now = written(&[("email", "hash")], Some("aaaa"));
    assert_eq!(
        check(
            "items",
            WriteMode::Append,
            &committed(false, false),
            None,
            &now,
            false
        ),
        Err(CommitError::ProtectChanged)
    );
    assert_eq!(
        check(
            "items",
            WriteMode::Append,
            &committed(false, false),
            None,
            &written(&[], None),
            false
        ),
        Ok(false)
    );
    let noted = take_refused();
    assert_eq!(noted.len(), 1);
    assert_eq!(noted[0].code, CODE_CHANGED);
    assert!(noted[0].message.contains("email: not protected -> hash"));
}

#[test]
fn another_key_warns_unless_it_would_write_a_row_twice() {
    let before = written(&[("id", "hash")], Some("aaaa"));
    let now = written(&[("id", "hash")], Some("bbbb"));
    for mode in MODES {
        for external in [false, true] {
            for hashed_key in [false, true] {
                let result = check(
                    "items",
                    mode,
                    &committed(external, false),
                    Some(&before),
                    &now,
                    hashed_key,
                );
                let matched = external
                    || matches!(mode, WriteMode::AppendDeduped | WriteMode::OverwriteDeduped);
                let replaced = !external && overwrites(mode);
                let noted = take_refused();
                if hashed_key && matched && !replaced {
                    assert_eq!(result, Err(CommitError::ProtectChanged), "{mode:?}");
                    assert_eq!(noted[0].code, CODE_CHANGED);
                } else {
                    assert_eq!(result, Ok(true), "{mode:?}");
                    assert_eq!(noted[0].code, CODE_KEY_CHANGED);
                }
            }
        }
    }
}

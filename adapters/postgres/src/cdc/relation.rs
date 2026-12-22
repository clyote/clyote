//! Which relations change capture can follow. `test_decoding` names each change after the
//! relation that stores the row, and writes none for a relation that is not logged, so only an
//! ordinary logged table delivers its changes under its own name.

use std::collections::BTreeSet;

use clyote_core::execution::{ExecutionError, SourceRefusal};
use clyote_core::sources::warnings;

use super::CdcSession;

const RELATION_CODE: &str = "CLY-POSTGRES-CDC-RELATION-UNSUPPORTED";

/// The kind, the persistence, whether another table inherits from it, and the replica identity.
pub(crate) const RELATION_SQL: &str = "SELECT c.relkind::text, c.relpersistence::text, \
     EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = c.oid)::text, c.relreplident::text \
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = $1::text AND c.relname = $2::text";
pub(crate) const PARTITIONS_SQL: &str = "SELECT n.nspname::text, c.relname::text \
     FROM pg_partition_tree($1::text::regclass) AS p JOIN pg_class c ON c.oid = p.relid \
     JOIN pg_namespace n ON n.oid = c.relnamespace WHERE p.isleaf ORDER BY 1, 2";
pub(crate) const CHILDREN_SQL: &str = "SELECT n.nspname::text, c.relname::text \
     FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid \
     JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE i.inhparent = $1::text::regclass ORDER BY 1, 2";

/// The columns whose values the server may store out of line, and leave out of a change.
pub(crate) const OUT_OF_LINE_SQL: &str = "SELECT a.attname::text FROM pg_attribute a \
     WHERE a.attrelid = $1::text::regclass AND a.attnum > 0 AND NOT a.attisdropped \
     AND a.attstorage IN ('x', 'e') ORDER BY a.attnum";

/// How many partitions, child tables or columns a message names before it counts the rest.
const NAMED: usize = 3;

/// The table as a statement names it.
fn quoted(schema: &str, table: &str) -> String {
    format!(
        "{}.{}",
        crate::quote_identifier(schema),
        crate::quote_identifier(table)
    )
}

/// The first few of `names`, then how many more there are.
fn named<'a>(names: impl ExactSizeIterator<Item = &'a str>) -> String {
    let more = names.len().saturating_sub(NAMED);
    let shown = names.take(NAMED).collect::<Vec<_>>().join(", ");
    match more {
        0 => shown,
        more => format!("{shown} and {more} more"),
    }
}

/// What `check` says of a table whose updates can arrive without a value: one with a column
/// stored out of line, among those the stream reads, and no full old row.
pub(crate) fn warn_of_left_out_values(
    session: &mut dyn CdcSession,
    schema: &str,
    table: &str,
    listed: Option<&[String]>,
) -> Result<(), ExecutionError> {
    let relation = quoted(schema, table);
    let columns: Vec<String> = session
        .rows(OUT_OF_LINE_SQL, &[&relation])?
        .into_iter()
        .filter_map(|row| row.into_iter().next().flatten())
        .filter(|column| listed.is_none_or(|listed| listed.contains(column)))
        .collect();
    if !columns.is_empty() {
        warnings::note(format!(
            "PostgreSQL capture of {schema}.{table}: a large value of column(s) {} is stored out of line, and an UPDATE that does not change it arrives without it, so it is written as null. Run `ALTER TABLE {relation} REPLICA IDENTITY FULL` to have every change carry it.",
            named(columns.iter().map(String::as_str))
        ));
    }
    Ok(())
}

/// What a run says when it delivered changes without a value the server did not write again.
pub(super) fn warn_of_incomplete_changes(
    schema: &str,
    table: &str,
    changes: usize,
    columns: &BTreeSet<String>,
) {
    let relation = quoted(schema, table);
    warnings::note(format!(
        "PostgreSQL capture of {schema}.{table}: {changes} change(s) arrived without a value of column(s) {} that did not change, and it is written as null. Run `ALTER TABLE {relation} REPLICA IDENTITY FULL` for the changes to come, and take a new snapshot to restore the rows written.",
        named(columns.iter().map(String::as_str))
    ));
}

/// Refuses a stream whose relation would deliver no change under its name, and returns whether
/// the old row of an update carries every value (`REPLICA IDENTITY FULL`).
pub(crate) fn require_captured_table(
    session: &mut dyn CdcSession,
    schema: &str,
    table: &str,
) -> Result<bool, ExecutionError> {
    let rows = session.rows(RELATION_SQL, &[schema, table])?;
    let name = format!("{schema}.{table}");
    let cell = |index: usize| {
        rows.first()
            .and_then(|row| row.get(index))
            .and_then(Option::as_deref)
    };
    let detail = match (cell(0), cell(1), cell(2)) {
        (None, ..) => format!(
            "table {name} does not exist on the server, or was renamed or dropped. Correct or remove the stream."
        ),
        (Some("p"), ..) => format!(
            "table {name} is partitioned, and each change is logged under the partition that holds the row. {}",
            instead(session, PARTITIONS_SQL, "partitions", schema, table)?
        ),
        (Some("r"), Some("p"), Some("true")) => format!(
            "table {name} has child tables, and each change is logged under the table that holds the row. {}",
            instead(session, CHILDREN_SQL, "child tables", schema, table)?
        ),
        (Some("r"), Some("p"), _) => return Ok(cell(3) == Some("f")),
        (Some("r"), Some("u"), _) => format!(
            "table {name} is unlogged, so the server logs no change of it. Run `ALTER TABLE {name} SET LOGGED`, or read it with replication_method standard."
        ),
        (Some(kind), ..) => {
            let what = match kind {
                "v" => "a view",
                "m" => "a materialized view",
                "f" => "a foreign table",
                _ => "not a permanent table",
            };
            format!(
                "relation {name} is {what}, so the log holds no change under its name. Capture the tables behind it, or read it with replication_method standard."
            )
        }
    };
    Err(ExecutionError::SourceRefused(SourceRefusal {
        code: RELATION_CODE,
        detail,
    }))
}

/// The streams to use instead of a parent table: the first few names, then a count.
fn instead(
    session: &mut dyn CdcSession,
    sql: &str,
    what: &str,
    schema: &str,
    table: &str,
) -> Result<String, ExecutionError> {
    let names: Vec<String> = session
        .rows(sql, &[&quoted(schema, table)])?
        .iter()
        .filter_map(|row| match row.as_slice() {
            [Some(schema), Some(table)] => Some(format!("{schema}.{table}")),
            _ => None,
        })
        .collect();
    if names.is_empty() {
        return Ok(format!(
            "It has no {what} to capture; read it with replication_method standard."
        ));
    }
    Ok(format!(
        "Use its {what} as the streams: {}.",
        named(names.iter().map(String::as_str))
    ))
}

//! Which relations change capture can follow. `test_decoding` names each change after the
//! relation that stores the row, and writes none for a relation that is not logged, so only an
//! ordinary logged table delivers its changes under its own name.

use clyote_core::execution::{ExecutionError, SourceRefusal};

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

/// How many partitions or child tables a message names before it counts the rest.
const NAMED_RELATIONS: usize = 3;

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
    let parent = format!(
        "{}.{}",
        crate::quote_identifier(schema),
        crate::quote_identifier(table)
    );
    let rows = session.rows(sql, &[&parent])?;
    let names: Vec<String> = rows
        .iter()
        .take(NAMED_RELATIONS)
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
    let more = match rows.len().saturating_sub(NAMED_RELATIONS) {
        0 => String::new(),
        more => format!(" and {more} more"),
    };
    Ok(format!(
        "Use its {what} as the streams: {}{more}.",
        names.join(", ")
    ))
}

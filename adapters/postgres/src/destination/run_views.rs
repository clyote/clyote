//! The relations a person reads the runs with, in SQL: six read-only views beside the control
//! table, in its schema.
//!
//! They are views over the JSON of `clyote_control_objects`, so they need no backfill, show the
//! history from before they existed, cannot disagree with the records and add no write to a run. A
//! run succeeded when the commit pointer, or a segment of its archive, references its record in
//! `terminal_outcomes`; a record alone under `commits/` may belong to a run that lost, so every
//! view of the attempts starts from the references.
//!
//! Each view is named after the table it reads, so that no stream table of an ordinary stream meets
//! one. No stream table may take a view's name (see [`holds_name`]), and a relation that already has
//! one is left as it is.
//!
//! The names and the columns are a contract: a later version may add columns at the end of a
//! relation, and never renames, removes or reorders one. The version is the comment of each view;
//! a release that finds a higher one leaves the relations as they are.
//!
//! Nothing here can fail a run. A role that may not create views gets one line that says what to
//! grant, and the run goes on.
use super::config::CONTROL_TABLE;
use super::sql::{qualified, quote_ident};
use clyote_core::commit::hidden_area::{CONTROL_DIR, CONTROL_ROOTS, HIDDEN_AREA};
use clyote_core::product::run_views::{self as names, MARKER};
use postgres::error::SqlState;
use postgres::{Client, GenericClient};
use std::collections::BTreeSet;
use std::sync::Mutex;

/// The version of the relations. Raise it when a column is added at the end of one.
const RELATIONS_VERSION: u32 = 2;

/// The code of the line that says the views were not made.
const NOT_MADE: &str = "CLY-POSTGRES-RUN-VIEWS-NOT-CREATED";

/// The functions the views call, by name, with the text that makes each. None of them raises: a
/// record, a time or a number that cannot be read is NULL in its own row.
const FUNCTIONS: [(&str, &str); 4] = [
    (
        names::JSON_FUNCTION,
        r"CREATE OR REPLACE FUNCTION {s}.{json}(document bytea) RETURNS jsonb
LANGUAGE plpgsql STABLE STRICT AS $run_view$
BEGIN
  RETURN convert_from(document, 'UTF8')::jsonb;
EXCEPTION WHEN others THEN
  RETURN NULL;
END
$run_view$",
    ),
    (
        names::TIME_FUNCTION,
        r"CREATE OR REPLACE FUNCTION {s}.{time}(written text) RETURNS timestamptz
LANGUAGE plpgsql STABLE STRICT AS $run_view$
BEGIN
  RETURN written::timestamptz;
EXCEPTION WHEN others THEN
  RETURN NULL;
END
$run_view$",
    ),
    (
        names::COUNT_FUNCTION,
        r"CREATE OR REPLACE FUNCTION {s}.{count}(value jsonb) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $run_view$
SELECT CASE WHEN jsonb_typeof(value) = 'number' THEN
  CASE WHEN (value::text)::numeric BETWEEN 0 AND 9223372036854775807
  THEN trunc((value::text)::numeric)::bigint END
END
$run_view$",
    ),
    (
        names::STREAM_FUNCTION,
        r"CREATE OR REPLACE FUNCTION {s}.{stream_name}(stream_key text) RETURNS text
LANGUAGE plpgsql STABLE STRICT AS $run_view$
DECLARE
  parts jsonb := {s}.{json}(convert_to(stream_key, 'UTF8'));
BEGIN
  IF jsonb_typeof(parts) IS DISTINCT FROM 'array' THEN
    RETURN stream_key;
  END IF;
  IF jsonb_array_length(parts) <> 2 OR jsonb_typeof(parts -> 1) <> 'string' THEN
    RETURN stream_key;
  END IF;
  RETURN concat_ws('/', parts ->> 0, parts ->> 1);
END
$run_view$",
    ),
];

/// One view: its name, its columns in order with the expression of each, and what it reads.
struct Relation {
    name: &'static str,
    columns: &'static [(&'static str, &'static str)],
    from: &'static str,
}

/// Every row of the control table with its path split: `root` is `[<prefix>/]_clyote/control/`
/// for a row of a `control` block and empty otherwise, `logical` is the path the core wrote.
const ROWS: &str = r"(SELECT o.bytes, o.updated_at, p.root,
    rtrim(regexp_replace(p.root, '{hidden}$', ''), '/') AS control_prefix,
    substr(o.path, length(p.root) + 1) AS logical
  FROM {t} AS o
  CROSS JOIN LATERAL (SELECT coalesce(substring(o.path FROM '^(.*{hidden})'), '') AS root) AS p)";

/// The commit pointer of each pipeline, parsed.
const POINTERS: &str = r"(SELECT r.root, r.control_prefix, split_part(r.logical, '/', 2) AS pipeline_id, j.doc
  FROM {rows} AS r
  CROSS JOIN LATERAL (SELECT {s}.{json}(r.bytes) AS doc OFFSET 0) AS j
  WHERE r.logical ~ '^pipelines/[^/]+/commit-pointer\.json$')";

/// The commit pointer and the segments of its archive. `segment` is NULL for the pointer.
const DOCUMENTS: &str = r"(SELECT r.root, r.control_prefix, split_part(r.logical, '/', 2) AS pipeline_id,
    substring(split_part(r.logical, '/', 4) FROM '^([0-9]+)-')::numeric AS segment, j.doc
  FROM {rows} AS r
  CROSS JOIN LATERAL (SELECT {s}.{json}(r.bytes) AS doc OFFSET 0) AS j
  WHERE r.logical ~ '^pipelines/[^/]+/(commit-pointer|pointer-archive/[^/]+)\.json$')";

/// The records of the attempts that ended, as the pointer and its archive reference them.
const REFERENCES: &str = r"(SELECT DISTINCT d.root, d.control_prefix, d.pipeline_id,
    e.item ->> 'path' AS record, e.item -> 'records' AS records
  FROM {documents} AS d
  CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(d.doc -> 'terminal_outcomes') = 'array'
    THEN d.doc -> 'terminal_outcomes' ELSE '[]'::jsonb END) AS e(item)
  WHERE split_part(e.item ->> 'path', '/', 2) = d.pipeline_id)";

/// One row per ended attempt with its record. A `control` block keeps the families of
/// `CONTROL_ROOTS` under its root and the others beside it, as the store writes them.
const ATTEMPTS: &str = r"(SELECT f.root, f.control_prefix, f.pipeline_id,
    split_part(f.record, '/', 1) AS family,
    split_part(f.record, '/', 3) AS run_id,
    regexp_replace(split_part(f.record, '/', 4), '\.json$', '') AS attempt_id,
    f.records, o.updated_at, j.doc
  FROM {references} AS f
  LEFT JOIN {t} AS o ON o.path = CASE WHEN split_part(f.record, '/', 1) IN ({roots})
    THEN f.root || f.record ELSE f.record END
  CROSS JOIN LATERAL (SELECT {s}.{json}(o.bytes) AS doc OFFSET 0) AS j)";

/// The last committed history entry of each stream. A repair never moves the live cursor.
const LAST_COMMITS: &str = r"(SELECT DISTINCT ON (d.root, d.pipeline_id, h.entry ->> 'stream')
    d.root, d.pipeline_id, h.entry ->> 'stream' AS stream,
    h.entry ->> 'run_id' AS run_id, h.entry ->> 'attempt_id' AS attempt_id,
    coalesce(h.entry -> 'prepared_record' ->> 'path',
      concat_ws('/', 'outcomes', d.pipeline_id, h.entry ->> 'run_id', (h.entry ->> 'attempt_id') || '.json')) AS record
  FROM {documents} AS d
  CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(d.doc -> 'history') = 'array'
    THEN d.doc -> 'history' ELSE '[]'::jsonb END) WITH ORDINALITY AS h(entry, position)
  WHERE h.entry ->> 'repair_id' IS NULL
  ORDER BY d.root, d.pipeline_id, h.entry ->> 'stream', d.segment DESC NULLS FIRST, h.position DESC)";

static RELATIONS: [Relation; 6] = [
    Relation {
        name: names::RUNS,
        columns: &[
            ("control_prefix", "a.control_prefix"),
            ("pipeline_id", "a.pipeline_id"),
            ("run_id", "a.run_id"),
            ("attempt_id", "a.attempt_id"),
            (
                "kind",
                r"CASE WHEN a.family = 'maintenance' THEN 'maintenance' WHEN a.run_id ~ '^repair-r[0-9]+-[0-9]+$' THEN 'repair' ELSE 'run' END",
            ),
            (
                "state",
                "CASE WHEN a.family = 'outcomes' THEN a.doc ->> 'status' ELSE 'succeeded' END",
            ),
            ("started_at", "t.started_at"),
            ("finished_at", "t.finished_at"),
            (
                "seconds",
                "round(extract(epoch FROM t.finished_at - t.started_at)::numeric, 3)",
            ),
            (
                "records",
                "CASE WHEN a.family <> 'outcomes' THEN {s}.{count}(a.records) END",
            ),
            (
                "tables_written",
                "CASE WHEN a.family LIKE '%-commits' AND jsonb_typeof(a.doc -> 'outputs') = 'array' THEN jsonb_array_length(a.doc -> 'outputs')::bigint END",
            ),
            (
                "objects_written",
                "CASE WHEN a.family = 'commits' AND jsonb_typeof(a.doc -> 'streams') = 'array' THEN (SELECT coalesce(sum(jsonb_array_length(CASE WHEN jsonb_typeof(x.entry -> 'objects') = 'array' THEN x.entry -> 'objects' ELSE '[]'::jsonb END)), 0)::bigint FROM jsonb_array_elements(CASE WHEN jsonb_typeof(a.doc -> 'streams') = 'array' THEN a.doc -> 'streams' ELSE '[]'::jsonb END) AS x(entry)) END",
            ),
            ("error_code", "a.doc ->> 'safe_error_code'"),
            (
                "failed_step",
                "coalesce(a.doc -> 'step_failure' ->> 'step', a.doc -> 'execution_failure' ->> 'step')",
            ),
            ("failure_kind", "a.doc -> 'execution_failure' ->> 'kind'"),
            (
                "http_status",
                "{s}.{count}(a.doc -> 'http_error' -> 'status')",
            ),
            (
                "ended_by_expiry",
                "CASE WHEN a.doc IS NOT NULL THEN coalesce(a.doc ->> 'ended_by_expiry' = 'true', false) END",
            ),
            (
                "destination_type",
                "nullif(t.inputs ->> 'destination_type', '')",
            ),
            (
                "pipeline_sha256",
                "nullif(t.inputs ->> 'pipeline_sha256', '')",
            ),
            ("source_sha256", "nullif(t.inputs ->> 'source_sha256', '')"),
            ("recorded_at", "a.updated_at"),
        ],
        from: "{attempts} AS a CROSS JOIN LATERAL (SELECT {s}.{time}(a.doc ->> 'created_at') AS started_at, {s}.{time}(a.doc ->> 'finished_at') AS finished_at, coalesce(a.doc -> 'manifest_inputs', a.doc -> 'inputs') AS inputs OFFSET 0) AS t",
    },
    Relation {
        name: names::RUN_STREAMS,
        columns: &[
            ("control_prefix", "a.control_prefix"),
            ("pipeline_id", "a.pipeline_id"),
            ("run_id", "a.run_id"),
            ("attempt_id", "a.attempt_id"),
            ("stream", "{s}.{stream_name}(e.entry ->> 'stream')"),
            ("write_mode", "e.entry ->> 'mode'"),
            (
                "records",
                "CASE WHEN a.family = 'commits' THEN (SELECT coalesce(sum({s}.{count}(w.object -> 'records')), 0)::bigint FROM jsonb_array_elements(CASE WHEN jsonb_typeof(e.entry -> 'objects') = 'array' THEN e.entry -> 'objects' ELSE '[]'::jsonb END) AS w(object)) ELSE {s}.{count}(e.entry -> 'records') END",
            ),
            (
                "table_name",
                "nullif(concat_ws('.', nullif(e.entry -> 'target' ->> 'project', ''), nullif(e.entry -> 'target' ->> 'dataset', ''), nullif(e.entry -> 'target' ->> 'table', '')), '')",
            ),
            (
                "cursor_after",
                "a.doc -> 'cursor_states' -> (e.entry ->> 'stream') -> 'value'",
            ),
            ("finished_at", "{s}.{time}(a.doc ->> 'finished_at')"),
            ("recorded_at", "a.updated_at"),
        ],
        from: "{attempts} AS a CROSS JOIN LATERAL (SELECT CASE WHEN a.family = 'commits' THEN a.doc -> 'streams' WHEN a.family LIKE '%-commits' THEN a.doc -> 'outputs' END AS list OFFSET 0) AS l CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(l.list) = 'array' THEN l.list ELSE '[]'::jsonb END) AS e(entry)",
    },
    Relation {
        name: names::CURSORS,
        columns: &[
            ("control_prefix", "p.control_prefix"),
            ("pipeline_id", "p.pipeline_id"),
            ("stream", "{s}.{stream_name}(c.key)"),
            ("mode", "c.value ->> 'sync_mode'"),
            ("kind", "c.value ->> 'kind'"),
            ("value", "c.value -> 'value'"),
            ("run_id", "m.run_id"),
            ("attempt_id", "m.attempt_id"),
            ("committed_at", "{s}.{time}(j.doc ->> 'finished_at')"),
        ],
        from: "{pointers} AS p CROSS JOIN LATERAL jsonb_each(CASE WHEN jsonb_typeof(p.doc -> 'cursor_states') = 'object' THEN p.doc -> 'cursor_states' ELSE '{}'::jsonb END) AS c(key, value) LEFT JOIN {last_commits} AS m ON m.root = p.root AND m.pipeline_id = p.pipeline_id AND m.stream = c.key LEFT JOIN {t} AS o ON o.path = CASE WHEN split_part(m.record, '/', 1) IN ({roots}) THEN p.root || m.record ELSE m.record END CROSS JOIN LATERAL (SELECT {s}.{json}(o.bytes) AS doc OFFSET 0) AS j",
    },
    Relation {
        name: names::CHECKS,
        columns: &[
            ("control_prefix", "r.control_prefix"),
            ("pipeline_id", "split_part(r.logical, '/', 2)"),
            ("run_id", "split_part(r.logical, '/', 3)"),
            (
                "attempt_id",
                r"regexp_replace(split_part(r.logical, '/', 4), '\.json$', '')",
            ),
            ("stream", "{s}.{stream_name}(c.entry ->> 'stream')"),
            ("check_name", "c.entry ->> 'check'"),
            ("unit", "{s}.{count}(c.entry -> 'unit')"),
            ("status", "c.entry ->> 'status'"),
            ("on_fail", "c.entry ->> 'on_fail'"),
            ("code", "c.entry ->> 'code'"),
            ("records", "{s}.{count}(c.entry -> 'observed' -> 'records')"),
            (
                "invalid_records",
                "{s}.{count}(c.entry -> 'observed' -> 'invalid_records')",
            ),
            // `newest`, of a freshness check, is a value of the source: it stays in the record.
            (
                "observed",
                "CASE WHEN jsonb_typeof(c.entry -> 'observed') = 'object' THEN (c.entry -> 'observed') - 'newest'::text END",
            ),
            ("expected", "c.entry -> 'expected'"),
            ("outcome", "j.doc ->> 'outcome'"),
            ("recorded_at", "r.updated_at"),
        ],
        from: r"{rows} AS r CROSS JOIN LATERAL (SELECT {s}.{json}(r.bytes) AS doc OFFSET 0) AS j CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(j.doc -> 'report' -> 'results') = 'array' THEN j.doc -> 'report' -> 'results' ELSE '[]'::jsonb END) AS c(entry) WHERE r.logical ~ '^quality/[^/]+/[^/]+/[^/]+\.json$' AND split_part(r.logical, '/', 4) <> 'nulls.json'",
    },
    Relation {
        name: names::RUNNING,
        columns: &[
            ("control_prefix", "p.control_prefix"),
            ("pipeline_id", "p.pipeline_id"),
            ("run_id", "l.lease ->> 'run_id'"),
            ("attempt_id", "l.lease ->> 'attempt_id'"),
            ("started_at", "{s}.{time}(l.lease ->> 'created_at')"),
            ("lease_until", "{s}.{time}(l.lease ->> 'lease_deadline')"),
            (
                "destination_type",
                "nullif(l.lease -> 'manifest_inputs' ->> 'destination_type', '')",
            ),
            (
                "pipeline_sha256",
                "nullif(l.lease -> 'manifest_inputs' ->> 'pipeline_sha256', '')",
            ),
            (
                "source_sha256",
                "nullif(l.lease -> 'manifest_inputs' ->> 'source_sha256', '')",
            ),
        ],
        from: "{pointers} AS p CROSS JOIN LATERAL (SELECT p.doc -> 'active_run' AS lease OFFSET 0) AS l WHERE jsonb_typeof(l.lease) = 'object' AND {s}.{time}(l.lease ->> 'lease_deadline') > now()",
    },
    Relation {
        name: names::MODEL_SPEND,
        columns: &[
            ("control_prefix", "r.control_prefix"),
            ("pipeline_id", "split_part(r.logical, '/', 2)"),
            ("run_id", "j.doc ->> 'run_id'"),
            ("table_name", "j.doc ->> 'table'"),
            ("operation", "j.doc ->> 'operation'"),
            ("day", "({s}.{time}(j.doc ->> 'day'))::date"),
            ("made_at", "{s}.{time}(j.doc ->> 'at')"),
            ("provider_calls", "{s}.{count}(j.doc -> 'provider_calls')"),
            ("cache_hits", "{s}.{count}(j.doc -> 'cache_hits')"),
            ("input_tokens", "{s}.{count}(j.doc -> 'input_tokens')"),
            ("output_tokens", "{s}.{count}(j.doc -> 'output_tokens')"),
            (
                "cost_usd",
                "CASE WHEN jsonb_typeof(j.doc -> 'cost_usd') = 'number' THEN (j.doc ->> 'cost_usd')::numeric END",
            ),
            ("items", "{s}.{count}(j.doc -> 'items')"),
            ("recorded_at", "r.updated_at"),
            ("model", "j.doc ->> 'model'"),
        ],
        from: r"{rows} AS r CROSS JOIN LATERAL (SELECT {s}.{json}(r.bytes) AS doc OFFSET 0) AS j WHERE r.logical ~ '^enrich/[^/]+/stats/dt=[^/]+/.+\.json$' AND j.doc ->> 'kind' = 'run-stats'",
    },
];

/// `text` with the shared parts and the names of this schema put in. A part may name the parts
/// after it.
fn expand(text: &str, schema: &str) -> String {
    let roots = CONTROL_ROOTS
        .iter()
        .map(|root| format!("'{root}'"))
        .collect::<Vec<_>>()
        .join(", ");
    text.replace("{attempts}", ATTEMPTS)
        .replace("{references}", REFERENCES)
        .replace("{last_commits}", LAST_COMMITS)
        .replace("{documents}", DOCUMENTS)
        .replace("{pointers}", POINTERS)
        .replace("{rows}", ROWS)
        .replace("{roots}", &roots)
        .replace("{hidden}", &format!("{HIDDEN_AREA}/{CONTROL_DIR}/"))
        .replace("{json}", names::JSON_FUNCTION)
        .replace("{time}", names::TIME_FUNCTION)
        .replace("{count}", names::COUNT_FUNCTION)
        .replace("{stream_name}", names::STREAM_FUNCTION)
        .replace("{t}", &qualified(schema, CONTROL_TABLE))
        .replace("{s}", &quote_ident(schema))
}

/// The statements that make one view and mark it. `security_barrier` keeps a reader from seeing,
/// through a function of their own, a row of the control table the view does not give.
fn view_sql(relation: &Relation, schema: &str) -> String {
    let columns = relation
        .columns
        .iter()
        .map(|(name, expression)| format!("{expression} AS {name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let target = qualified(schema, relation.name);
    let select = expand(&format!("SELECT {columns} FROM {}", relation.from), schema);
    format!(
        "CREATE OR REPLACE VIEW {target} WITH (security_barrier = true) AS {select}; COMMENT ON VIEW {target} IS '{MARKER}{RELATIONS_VERSION}'"
    )
}

/// The version a comment gives, when it is the comment of a view this module made.
fn version_of(comment: Option<&str>) -> Option<u32> {
    comment?.strip_prefix(MARKER)?.parse().ok()
}

/// Whether `table` is the name of one of the views, which no stream table may take.
pub(super) fn holds_name(table: &str) -> bool {
    RELATIONS.iter().any(|relation| relation.name == table)
}

/// Whether a relation of `relkind` with `comment` is one of these views, of any version.
fn is_run_view(relkind: &str, comment: Option<&str>) -> bool {
    relkind == "v" && version_of(comment).is_some()
}

/// A relation of the schema that has one of the names: its name, kind and comment.
type Found = (String, String, Option<String>);

/// What has to be done to the relations of a schema.
#[derive(Debug, Default, PartialEq, Eq)]
struct Plan {
    /// Views to make: nothing has the name.
    create: Vec<&'static str>,
    /// Views of an older version to make again.
    replace: Vec<&'static str>,
    /// Names something else holds: it is left as it is.
    taken: Vec<&'static str>,
}

impl Plan {
    fn writes(&self) -> bool {
        !self.create.is_empty() || !self.replace.is_empty()
    }
}

/// The plan for a schema that holds `found`. A view of a higher version says a newer release made
/// the relations: nothing is changed beside it.
fn plan(found: &[Found]) -> Plan {
    let mut plan = Plan::default();
    if found.iter().any(|(_, kind, comment)| {
        kind == "v" && version_of(comment.as_deref()).is_some_and(|v| v > RELATIONS_VERSION)
    }) {
        return plan;
    }
    for relation in &RELATIONS {
        match found.iter().find(|(name, ..)| name == relation.name) {
            None => plan.create.push(relation.name),
            Some((_, kind, comment)) if is_run_view(kind, comment.as_deref()) => {
                if version_of(comment.as_deref()) != Some(RELATIONS_VERSION) {
                    plan.replace.push(relation.name);
                }
            }
            Some(_) => plan.taken.push(relation.name),
        }
    }
    plan
}

fn found<C: GenericClient>(client: &mut C, schema: &str) -> Result<Vec<Found>, postgres::Error> {
    let names: Vec<&str> = RELATIONS.iter().map(|relation| relation.name).collect();
    Ok(client
        .query(
            "SELECT c.relname::text, c.relkind::text, obj_description(c.oid, 'pg_class') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname::text = ANY($2)",
            &[&schema, &names],
        )?
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect())
}

/// What making the relations did.
enum Outcome {
    /// Nothing to say: they are there, or a newer release made them.
    Current,
    Made {
        taken: Vec<&'static str>,
    },
    /// The role may not create in the schema.
    NotAllowed {
        role: String,
    },
}

fn make(client: &mut Client, schema: &str) -> Result<Outcome, postgres::Error> {
    let first = plan(&found(client, schema)?);
    if !first.writes() {
        // With every name held there is nothing of ours to find later: say which they are.
        return Ok(if first.taken.len() == RELATIONS.len() {
            Outcome::Made { taken: first.taken }
        } else {
            Outcome::Current
        });
    }
    let row = client.query_one(
        "SELECT has_schema_privilege($1::text, 'CREATE'), current_user::text",
        &[&schema],
    )?;
    if !row.get::<_, bool>(0) {
        return Ok(Outcome::NotAllowed { role: row.get(1) });
    }
    let mut transaction = client.transaction()?;
    // A short wait: a person's long query on a view must not hold a run.
    transaction.batch_execute("SET LOCAL lock_timeout = '2s'")?;
    // Its own key: the key of the other DDL is held for as long as a publication lasts.
    transaction.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        &[&format!("{}:views:{schema}", clyote_core::product::NAME)],
    )?;
    let plan = plan(&found(&mut transaction, schema)?);
    if !plan.writes() {
        return Ok(Outcome::Current);
    }
    let names: Vec<&str> = FUNCTIONS.iter().map(|(name, _)| *name).collect();
    let present: BTreeSet<String> = transaction
        .query(
            "SELECT p.proname::text FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1 AND p.proname::text = ANY($2)",
            &[&schema, &names],
        )?
        .iter()
        .map(|row| row.get(0))
        .collect();
    for (name, sql) in FUNCTIONS {
        // Replaced only with an upgrade: replacing a function needs to own it.
        if !present.contains(name) || !plan.replace.is_empty() {
            transaction.batch_execute(&expand(sql, schema))?;
        }
    }
    for relation in &RELATIONS {
        if plan.create.contains(&relation.name) || plan.replace.contains(&relation.name) {
            transaction.batch_execute(&view_sql(relation, schema))?;
        }
    }
    transaction.commit()?;
    Ok(if plan.create.is_empty() {
        Outcome::Current
    } else {
        Outcome::Made { taken: plan.taken }
    })
}

/// What a person reads after [`make`], or nothing.
fn message(
    outcome: &Result<Outcome, postgres::Error>,
    database: &str,
    schema: &str,
) -> Option<String> {
    let not_made =
        format!("Warning: {NOT_MADE}: the SQL views of the runs were not made in schema");
    match outcome {
        Ok(Outcome::Current) => None,
        Ok(Outcome::Made { taken }) => {
            let made: Vec<&str> = RELATIONS
                .iter()
                .map(|relation| relation.name)
                .filter(|name| !taken.contains(name))
                .collect();
            if made.is_empty() {
                return Some(format!(
                    "{not_made} {schema}, and the run goes on: something else has each of their names: {}.",
                    taken.join(", ")
                ));
            }
            let mut said = format!(
                "The runs can now be read with SQL in database {database}, schema {schema}: {} (docs/operations/run-tables.md).",
                made.join(", ")
            );
            if !taken.is_empty() {
                said.push_str(&format!(
                    " Not made, because something else has the name: {}.",
                    taken.join(", ")
                ));
            }
            Some(said)
        }
        Ok(Outcome::NotAllowed { role }) => Some(format!(
            "{not_made} {schema}, and the run goes on. To have them: GRANT CREATE ON SCHEMA {} TO {};",
            quote_ident(schema),
            quote_ident(role)
        )),
        Err(error) => match error.code() {
            // Another process holds a view or is making them: the next run looks again.
            Some(code) if *code == SqlState::LOCK_NOT_AVAILABLE => None,
            Some(code) if *code == SqlState::INSUFFICIENT_PRIVILEGE => Some(format!(
                "{not_made} {schema}, and the run goes on: another role owns some of them. Run once with the role that owns them."
            )),
            // The text of the server is not repeated: it can quote what a row holds.
            code => Some(format!(
                "{not_made} {schema}, and the run goes on (SQLSTATE {}).",
                code.map_or("unknown", SqlState::code)
            )),
        },
    }
}

/// Make the relations of `schema`, or bring them to this version. It never fails: what stops it is
/// said once in the process, on standard error.
pub(super) fn ensure(client: &mut Client, database: &str, schema: &str) {
    static SAID: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    let outcome = make(client, schema);
    let Some(said) = message(&outcome, database, schema) else {
        return;
    };
    let first = SAID
        .lock()
        .is_ok_and(|mut seen| seen.insert(format!("{database}\0{schema}")));
    if first {
        clyote_core::errln!("{said}");
    }
}

#[cfg(test)]
#[path = "../../tests/unit/destination/run_views_tests.rs"]
mod tests;

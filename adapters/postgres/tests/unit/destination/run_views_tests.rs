use super::*;

/// The relations and columns a release has shipped. A later version adds columns at the end of a
/// list and never takes one out: a person's query and a dashboard name them. Add a released column
/// here; never remove, rename or move one.
const RELEASED: [(&str, &[&str]); 6] = [
    (
        "clyote_control_runs",
        &[
            "control_prefix",
            "pipeline_id",
            "run_id",
            "attempt_id",
            "kind",
            "state",
            "started_at",
            "finished_at",
            "seconds",
            "records",
            "tables_written",
            "objects_written",
            "error_code",
            "failed_step",
            "failure_kind",
            "http_status",
            "ended_by_expiry",
            "destination_type",
            "pipeline_sha256",
            "source_sha256",
            "recorded_at",
        ],
    ),
    (
        "clyote_control_run_streams",
        &[
            "control_prefix",
            "pipeline_id",
            "run_id",
            "attempt_id",
            "stream",
            "write_mode",
            "records",
            "table_name",
            "cursor_after",
            "finished_at",
            "recorded_at",
        ],
    ),
    (
        "clyote_control_cursors",
        &[
            "control_prefix",
            "pipeline_id",
            "stream",
            "mode",
            "kind",
            "value",
            "run_id",
            "attempt_id",
            "committed_at",
        ],
    ),
    (
        "clyote_control_checks",
        &[
            "control_prefix",
            "pipeline_id",
            "run_id",
            "attempt_id",
            "stream",
            "check_name",
            "unit",
            "status",
            "on_fail",
            "code",
            "records",
            "invalid_records",
            "observed",
            "expected",
            "outcome",
            "recorded_at",
        ],
    ),
    (
        "clyote_control_running",
        &[
            "control_prefix",
            "pipeline_id",
            "run_id",
            "attempt_id",
            "started_at",
            "lease_until",
            "destination_type",
            "pipeline_sha256",
            "source_sha256",
        ],
    ),
    (
        "clyote_control_model_spend",
        &[
            "control_prefix",
            "pipeline_id",
            "run_id",
            "table_name",
            "operation",
            "day",
            "made_at",
            "provider_calls",
            "cache_hits",
            "input_tokens",
            "output_tokens",
            "cost_usd",
            "items",
            "recorded_at",
            "model",
        ],
    ),
];

#[test]
fn no_released_relation_or_column_goes_away() {
    for (name, columns) in RELEASED {
        let relation = RELATIONS
            .iter()
            .find(|relation| relation.name == name)
            .unwrap_or_else(|| panic!("the relation {name} is gone"));
        let declared: Vec<&str> = relation.columns.iter().map(|(column, _)| *column).collect();
        assert!(
            declared.starts_with(columns),
            "{name} no longer begins with its released columns: {declared:?}"
        );
        // A new column is released by adding it to the list above and raising the version.
        assert_eq!(declared, columns, "{name}");
    }
    assert_eq!(RELEASED.len(), RELATIONS.len());
    assert_eq!(RELATIONS_VERSION, 2);
}

#[test]
fn every_part_of_a_view_is_put_in() {
    for relation in &RELATIONS {
        let sql = view_sql(relation, "clyote");
        for part in [
            "{attempts}",
            "{references}",
            "{last_commits}",
            "{documents}",
            "{pointers}",
            "{rows}",
            "{roots}",
            "{hidden}",
            "{json}",
            "{time}",
            "{count}",
            "{stream_name}",
            "{t}",
            "{s}",
        ] {
            assert!(!sql.contains(part), "{}: {part}", relation.name);
        }
        assert!(
            sql.contains("\"clyote\".\"clyote_control_objects\""),
            "{sql}"
        );
        assert!(sql.ends_with("IS 'clyote:run-view:v2'"), "{sql}");
    }
    for (name, function) in FUNCTIONS {
        let sql = expand(function, "clyote");
        assert!(!sql.contains("{s}"), "{sql}");
        assert!(sql.contains(&format!("\"clyote\".{name}(")), "{sql}");
    }
}

#[test]
fn a_reference_is_read_where_a_control_location_writes_it() {
    let sql = expand("{roots}", "clyote");
    assert!(sql.contains("'commits', 'outcomes'"), "{sql}");
    assert!(!sql.contains("postgres-commits"), "{sql}");
}

fn view(name: &str, version: u32) -> Found {
    (
        name.to_owned(),
        "v".to_owned(),
        Some(format!("clyote:run-view:v{version}")),
    )
}

fn every_name() -> Vec<&'static str> {
    RELATIONS.iter().map(|relation| relation.name).collect()
}

#[test]
fn an_empty_schema_gets_every_view_and_a_current_one_nothing() {
    let made = plan(&[]);
    assert_eq!(made.create, every_name());
    assert!(made.replace.is_empty() && made.taken.is_empty());

    let current: Vec<Found> = every_name()
        .into_iter()
        .map(|name| view(name, RELATIONS_VERSION))
        .collect();
    assert!(!plan(&current).writes());
}

#[test]
fn an_older_view_is_made_again_and_a_newer_one_is_left_with_the_rest() {
    let older = plan(&[view("clyote_control_runs", 0)]);
    assert_eq!(older.replace, ["clyote_control_runs"]);
    assert_eq!(older.create.len(), RELATIONS.len() - 1);

    // One view of a later release: this one changes nothing, not even what is missing.
    let newer = plan(&[view("clyote_control_runs", RELATIONS_VERSION + 1)]);
    assert_eq!(newer, Plan::default());
}

#[test]
fn a_table_or_a_foreign_view_with_a_name_is_left_as_it_is() {
    let held = plan(&[
        (
            "clyote_control_runs".to_owned(),
            "r".to_owned(),
            Some("clyote:v1:orders".to_owned()),
        ),
        ("clyote_control_checks".to_owned(), "v".to_owned(), None),
    ]);
    assert_eq!(held.taken, ["clyote_control_runs", "clyote_control_checks"]);
    assert!(!held.create.contains(&"clyote_control_runs"));
    assert!(!held.create.contains(&"clyote_control_checks"));
    assert!(held.replace.is_empty());

    assert!(is_run_view("v", Some("clyote:run-view:v1")));
    assert!(!is_run_view("r", Some("clyote:run-view:v1")));
    assert!(!is_run_view("v", Some("clyote:v1:orders")));
    assert!(!is_run_view("v", None));
}

#[test]
fn every_view_is_named_after_the_control_table() {
    for relation in &RELATIONS {
        assert!(
            relation.name.starts_with("clyote_control_"),
            "{}",
            relation.name
        );
        assert!(holds_name(relation.name));
    }
    assert!(!holds_name("clyote_runs"));
}

#[test]
fn names_that_are_all_held_are_said() {
    let said = message(
        &Ok(Outcome::Made {
            taken: every_name(),
        }),
        "warehouse",
        "public",
    )
    .unwrap();
    assert!(
        said.starts_with("Warning: CLY-POSTGRES-RUN-VIEWS-NOT-CREATED: "),
        "{said}"
    );
    assert!(said.contains("clyote_control_model_spend"), "{said}");
}

#[test]
fn a_role_that_may_not_create_is_told_the_grant() {
    let said = message(
        &Ok(Outcome::NotAllowed {
            role: "loader".to_owned(),
        }),
        "warehouse",
        "public",
    )
    .unwrap();
    assert!(
        said.starts_with("Warning: CLY-POSTGRES-RUN-VIEWS-NOT-CREATED: "),
        "{said}"
    );
    assert!(
        said.ends_with("GRANT CREATE ON SCHEMA \"public\" TO \"loader\";"),
        "{said}"
    );
    assert!(!said.contains('\n'));
}

#[test]
fn the_first_making_says_where_the_views_are() {
    let said = message(
        &Ok(Outcome::Made {
            taken: vec!["clyote_control_checks"],
        }),
        "warehouse",
        "clyote",
    )
    .unwrap();
    assert!(
        said.contains(
            "database warehouse, schema clyote: clyote_control_runs, clyote_control_run_streams,"
        ),
        "{said}"
    );
    assert!(
        said.ends_with("something else has the name: clyote_control_checks."),
        "{said}"
    );
    assert_eq!(message(&Ok(Outcome::Current), "warehouse", "clyote"), None);
}

use serde_json::{Value, json};

use super::*;
use crate::execution::SyncMode;
use crate::sources::SelectedSourceStream;

fn rules() -> WhereRules {
    WhereRules {
        grammar: || Box::new(grammar::PostgreSqlDialect {}),
        identifier_quotes: &['"'],
        national_strings: false,
        concat_bars: true,
        double_colon: true,
        quote_in_string: true,
        functions: &["lower", "coalesce", "length", "now"],
        bare_functions: &["current_date"],
    }
}

#[test]
fn a_condition_is_sent_as_the_parser_prints_it() {
    for (written, printed) in [
        (
            "status <> 'draft' AND created_at >= '2026-01-01'",
            "status <> 'draft' AND created_at >= '2026-01-01'",
        ),
        ("a!=1\n\tor\n\tnot b", "a <> 1 OR NOT b"),
        ("name = 'O''Brien'", "name = 'O''Brien'"),
        (
            "lower( \"Status\" )in('a','b')",
            "lower(\"Status\") IN ('a', 'b')",
        ),
        (
            "(deleted_at is null) and amount between -5 and 10 * 2",
            "(deleted_at IS NULL) AND amount BETWEEN -5 AND 10 * 2",
        ),
        (
            "coalesce(a, b) like '10!%' escape '!'",
            "coalesce(a, b) LIKE '10!%' ESCAPE '!'",
        ),
        (
            "case when a > 1 then true else false end",
            "CASE WHEN a > 1 THEN true ELSE false END",
        ),
        (
            "cast(a as int) > 0 and b::text = 'x' and c > date '2026-01-01'",
            "CAST(a AS INT) > 0 AND b::TEXT = 'x' AND c > DATE '2026-01-01'",
        ),
        (
            "d > current_date and e < now()",
            "d > current_date AND e < now()",
        ),
    ] {
        assert_eq!(sent(written, &rules()).as_deref(), Ok(printed), "{written}");
    }
}

#[test]
fn what_is_not_one_plain_condition_is_refused() {
    for written in ["", "   "] {
        assert!(sent(written, &rules()).is_err(), "{written:?}");
    }
    for written in [
        // Statements and comments.
        "a = 1; delete from t",
        "a = 1;",
        "a = 1 -- b",
        "a = 1 /* b */",
        "a = 1) or (1 = 1",
        // The print of this one would be read as a comment.
        "- -a = 1",
        "a = 1 order by 1",
        "a = 1 union select 1",
        // Subqueries.
        "a in (select id from t)",
        "exists (select 1)",
        "(select max(a) from t) > 0",
        // Placeholders, variables and strings only one side reads.
        "a = $1",
        "a = ?",
        "a = :name",
        "a = @name",
        "a = $$x$$",
        "a = E'x'",
        "a = N'x'",
        "a = X'0F'",
        "a = 'x\\'",
        "a = 'unclosed",
        "a = \"x\" \"y\"",
        "`a` = 1",
        // Aggregates, windows and functions that are not listed.
        "count(*) > 1",
        "sum(a) > 1",
        "lower(a) over () = 'x'",
        "pg_sleep(10) is null",
        "pg_read_file('/x') <> ''",
        "set_config('a', 'b', false) <> ''",
        "nextval('s') > 0",
        "repeat('a', 1000000000) = a",
        "pg_catalog.lower(a) = 'x'",
        "\"lower\"(a) = 'x'",
        "lower(distinct a) = 'x'",
        "session_user = 'x'",
        // Names before or after a column, and forms that are not listed.
        "t.a = 1",
        "a.b.c = 1",
        "a[1] = 1",
        "a = any(b)",
        "a ~ 'x'",
        "a @> b",
        "cast(a as regclass) > 0",
        "a::jsonb is null",
        "a collate \"C\" = 'x'",
        "a at time zone 'UTC' > now()",
        // A value, not a condition.
        "1",
        "'x'",
        "a + 1",
    ] {
        assert!(sent(written, &rules()).is_err(), "{written}");
    }
}

#[test]
fn length_and_depth_are_bounded() {
    let long = format!("a = '{}'", "x".repeat(MAX_CHARS));
    assert!(sent(&long, &rules()).is_err());
    let deep = vec!["a"; MAX_DEPTH + 2].join(" or ");
    assert!(sent(&deep, &rules()).is_err());
    let nested = format!("{}a{}", "(".repeat(900), ")".repeat(900));
    assert!(sent(&nested, &rules()).is_err());
    let negated = format!("{}a", "not ".repeat(400));
    assert!(sent(&negated, &rules()).is_err());
}

#[test]
fn a_message_never_holds_the_text() {
    for written in [
        "email = 'canary@example.test' -- x",
        "canary_function('canary@example.test')",
        "email = 'canary@example.test'; select 1",
        "email = 'canary@example.test",
    ] {
        let message = sent(written, &rules()).unwrap_err();
        assert!(!message.contains("canary"), "{message}");
    }
}

#[test]
fn a_clause_keeps_the_condition_in_parentheses() {
    assert_eq!(clause(None, None), "");
    assert_eq!(clause(Some("a OR b"), None), " WHERE (a OR b)");
    assert_eq!(clause(None, Some("c > ?")), " WHERE c > ?");
    assert_eq!(
        clause(Some("a OR b"), Some("c > ?")),
        " WHERE (a OR b) AND c > ?"
    );
}

fn plan() -> SourceDocumentPlan {
    SourceDocumentPlan {
        streams: Vec::new(),
        selected_streams: vec![SelectedSourceStream {
            source_index: 1,
            sync_mode: SyncMode::FullRefresh,
        }],
        adapter_plan: json!({"queries": [{}, {}]}),
    }
}

fn codes(result: Result<(), Vec<Diagnostic>>) -> Vec<(&'static str, String)> {
    result
        .err()
        .unwrap_or_default()
        .into_iter()
        .map(|diagnostic| (diagnostic.code, diagnostic.path))
        .collect()
}

#[test]
fn the_printed_condition_goes_to_the_streams_query() {
    let pipeline = json!({"streams": [{"name": "b", "where": "a!=1"}]});
    let mut plan = plan();
    apply(Some(rules()), &pipeline, &mut plan).expect("where");
    assert_eq!(
        plan.adapter_plan,
        json!({"queries": [{}, {"where": "a <> 1"}]})
    );
    assert_eq!(condition(&plan.adapter_plan["queries"][1]), Some("a <> 1"));
    assert_eq!(condition(&plan.adapter_plan["queries"][0]), None);
    assert_eq!(without(pipeline), json!({"streams": [{"name": "b"}]}));
}

#[test]
fn a_condition_that_cannot_be_applied_is_refused_and_never_dropped() {
    let stream = |value: Value| json!({"streams": [{"name": "b", "where": value}]});
    let at = |code| vec![(code, "/streams/0/where".to_owned())];
    assert_eq!(
        codes(apply(None, &stream(json!("a = 1")), &mut plan())),
        at(CODE_UNSUPPORTED)
    );
    let mut cdc = stream(json!("a = 1"));
    cdc["config"] = json!({"replication_method": "cdc"});
    assert_eq!(
        codes(apply(Some(rules()), &cdc, &mut plan())),
        at(CODE_UNSUPPORTED)
    );
    for value in [json!(null), json!(1), json!(["a = 1"]), json!("a ~ 'x'")] {
        assert_eq!(
            codes(apply(Some(rules()), &stream(value), &mut plan())),
            at(CODE_INVALID)
        );
    }
    let mut no_queries = plan();
    no_queries.adapter_plan = json!({});
    assert_eq!(
        codes(apply(
            Some(rules()),
            &stream(json!("a = 1")),
            &mut no_queries
        )),
        at(CODE_UNSUPPORTED)
    );
}

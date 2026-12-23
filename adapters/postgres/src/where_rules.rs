//! What the PostgreSQL source takes in a stream's `where`.

use clyote_core::sources::row_filter::{WhereRules, grammar};

/// The functions are built in: none reads a file, the network, a lock or a session, waits,
/// changes anything, or makes a value much larger than its input.
pub(crate) const RULES: WhereRules = WhereRules {
    grammar: || Box::new(grammar::PostgreSqlDialect {}),
    identifier_quotes: &['"'],
    national_strings: false,
    concat_bars: true,
    double_colon: true,
    quote_in_string: true,
    functions: &[
        "coalesce",
        "nullif",
        "greatest",
        "least",
        "lower",
        "upper",
        "length",
        "char_length",
        "octet_length",
        "ltrim",
        "rtrim",
        "btrim",
        "left",
        "right",
        "strpos",
        "starts_with",
        "concat",
        "abs",
        "round",
        "ceiling",
        "mod",
        "sign",
        "date_trunc",
        "date_part",
        "now",
    ],
    bare_functions: &["current_date", "current_timestamp"],
};

#[cfg(test)]
mod tests {
    use clyote_core::sources::row_filter::sent;

    use super::RULES;

    #[test]
    fn conditions_of_this_server_are_read_and_printed() {
        for written in [
            "status <> 'draft' AND created_at >= '2026-01-01'",
            "\"Region\" IN ('a', 'b') AND deleted_at IS NULL",
            "note = 'it''s' OR name ILIKE 'a%'",
            "created_at > now() - INTERVAL '7 days'",
            "lower(btrim(email)) <> '' AND id::text <> '0'",
            "date_part('year', created_at) = 2026",
            "upper(left(code, 2)) = 'BR'",
            "first || ' ' || last <> ''",
            "paid_on >= DATE '2026-01-01' AND paid_on < current_date",
        ] {
            let printed = sent(written, &RULES).unwrap_or_else(|rule| panic!("{written}: {rule}"));
            // What is sent reads the same when it is read again.
            assert_eq!(sent(&printed, &RULES), Ok(printed.clone()), "{written}");
        }
    }

    #[test]
    fn what_does_more_than_choose_rows_is_refused() {
        for written in [
            "a = 1; delete from t",
            "a = 1 -- b",
            "a = 1 /* b */",
            "a in (select id from t)",
            "exists (select 1)",
            "count(*) > 1",
            "max(a) > 1",
            "a = ?",
            "a = 'x\\'",
            "t.a = 1",
            "a + 1",
            "a = $1",
            "a = $$x$$",
            "a = E'x'",
            "a = N'x'",
            "`a` = 1",
            "pg_sleep(5) IS NULL",
            "pg_read_file('x') <> ''",
            "pg_advisory_lock(1) IS NULL",
            "set_config('a', 'b', false) <> ''",
            "current_setting('a') <> ''",
            "nextval('s') > 0",
            "dblink_exec('a', 'b') <> ''",
            "lo_import('x') > 0",
            "query_to_xml('select 1', true, true, '') IS NULL",
            "repeat('a', 1000000) <> a",
            "pg_catalog.lower(a) = 'x'",
            "current_user = 'x'",
            "user = 'x'",
            "a ~ 'x'",
            "a::regclass > 0",
            "a = ANY(b)",
            "a -> 'b' = 'c'",
        ] {
            assert!(sent(written, &RULES).is_err(), "{written}");
        }
    }
}

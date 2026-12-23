//! What the DuckDB source takes in a stream's `where`.

use clyote_core::sources::row_filter::{WhereRules, grammar};

/// The functions are built in: none reads a file, the network, a lock or a session, waits,
/// changes anything, or makes a value much larger than its input.
pub(crate) const RULES: WhereRules = WhereRules {
    grammar: || Box::new(grammar::DuckDbDialect),
    identifier_quotes: &['"'],
    national_strings: false,
    concat_bars: true,
    double_colon: true,
    quote_in_string: true,
    functions: &[
        "coalesce",
        "nullif",
        "ifnull",
        "greatest",
        "least",
        "lower",
        "upper",
        "length",
        "ltrim",
        "rtrim",
        "left",
        "right",
        "concat",
        "strpos",
        "instr",
        "starts_with",
        "ends_with",
        "abs",
        "round",
        "ceiling",
        "mod",
        "sign",
        "date_trunc",
        "date_part",
        "date_diff",
        "date_add",
        "year",
        "month",
        "day",
        "now",
        "today",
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
            "starts_with(lower(email), 'a') AND id::VARCHAR <> '0'",
            "date_part('year', created_at) = 2026",
            "first || ' ' || last <> ''",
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
            "read_text('x') IS NULL",
            "read_csv('x') IS NULL",
            "getenv('HOME') <> ''",
            "current_setting('a') <> ''",
            "nextval('s') > 0",
            "sleep_ms(1000) IS NULL",
            "repeat('a', 1000000) <> a",
            "range(1000000000) IS NULL",
            "a IN range(10)",
            "system.main.lower(a) = 'x'",
            "a ~ 'x'",
            "a[1] = 1",
            "{'a': 1} IS NULL",
            "[1, 2] IS NULL",
        ] {
            assert!(sent(written, &RULES).is_err(), "{written}");
        }
    }
}

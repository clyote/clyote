//! What the MySQL source takes in a stream's `where`.

use clyote_core::sources::row_filter::{WhereRules, grammar};

/// The functions are built in: none reads a file, the network, a lock or a session, waits,
/// changes anything, or makes a value much larger than its input.
pub(crate) const RULES: WhereRules = WhereRules {
    grammar: || Box::new(grammar::MySqlDialect {}),
    identifier_quotes: &['`'],
    national_strings: false,
    concat_bars: false,
    double_colon: false,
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
        "char_length",
        "ltrim",
        "rtrim",
        "left",
        "right",
        "concat",
        "instr",
        "locate",
        "abs",
        "round",
        "ceiling",
        "mod",
        "sign",
        "date",
        "year",
        "month",
        "day",
        "dayofweek",
        "datediff",
        "date_add",
        "date_sub",
        "now",
        "curdate",
        "utc_timestamp",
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
            "`Region` IN ('a', 'b') AND deleted_at IS NULL",
            "note = 'it''s' OR name LIKE 'a%'",
            "created_at > date_sub(now(), INTERVAL 7 DAY)",
            "ifnull(lower(email), '') <> ''",
            "year(created_at) = 2026 AND MOD(id, 10) = 0",
            "concat(first, ' ', last) <> ''",
            "paid_on < curdate()",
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
            "a = 1 # b",
            "a = \"x\"",
            "a || b",
            "a = $$x$$",
            "a = @x",
            "a = @@version",
            "sleep(5) = 0",
            "load_file('x') IS NULL",
            "benchmark(100000000, 1) = 0",
            "get_lock('a', 10) = 1",
            "release_all_locks() > 0",
            "last_insert_id(5) > 0",
            "repeat('a', 1000000) <> a",
            "extractvalue(a, '/x') <> ''",
            "mysql.f(a) = 1",
            "a REGEXP 'x'",
            "a = 1 INTO OUTFILE 'x'",
            "a <=> b",
            // The driver would rewrite `:y` inside the string.
            "a > -'1' AND b = 'x:y'",
            "a > -`b`",
        ] {
            assert!(sent(written, &RULES).is_err(), "{written}");
        }
    }
}

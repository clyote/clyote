//! What the BigQuery source takes in a stream's `where`.

use clyote_core::sources::row_filter::{WhereRules, grammar};

/// The functions are built in: none reads a file, the network, a lock or a session, waits,
/// changes anything, or makes a value much larger than its input.
pub(crate) const RULES: WhereRules = WhereRules {
    grammar: || Box::new(grammar::BigQueryDialect),
    identifier_quotes: &['`'],
    national_strings: false,
    concat_bars: true,
    double_colon: false,
    quote_in_string: false,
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
        "strpos",
        "starts_with",
        "ends_with",
        "abs",
        "round",
        "ceiling",
        "mod",
        "sign",
        "date",
        "datetime",
        "timestamp",
        "date_trunc",
        "datetime_trunc",
        "timestamp_trunc",
        "date_add",
        "date_sub",
        "date_diff",
        "datetime_add",
        "datetime_sub",
        "datetime_diff",
        "timestamp_add",
        "timestamp_sub",
        "timestamp_diff",
    ],
    bare_functions: &["current_date", "current_datetime", "current_timestamp"],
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
            "starts_with(lower(email), 'a') OR name LIKE 'a%'",
            "created_at > timestamp_sub(current_timestamp(), INTERVAL 7 DAY)",
            "_PARTITIONTIME >= TIMESTAMP '2026-01-01'",
            "date_diff(current_date(), paid_on, DAY) < 30",
            "CAST(id AS STRING) <> '0' AND day = DATE '2026-01-01'",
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
            "a = '''x'''",
            "a = 'it''s'",
            "a = r'x'",
            "a = b'x'",
            "a = @x",
            "a = @@project_id",
            "session_user() = 'x'",
            "keys.new_keyset('x') IS NULL",
            "net.host(a) = 'x'",
            "ml.predict(a) IS NULL",
            "repeat('a', 1000000) <> a",
            "generate_array(1, 100000000) IS NULL",
            "a IN UNNEST([1, 2])",
            "error('x') IS NULL",
        ] {
            assert!(sent(written, &RULES).is_err(), "{written}");
        }
    }
}

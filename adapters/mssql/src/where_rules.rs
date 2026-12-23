//! What the SQL Server source takes in a stream's `where`.

use clyote_core::sources::row_filter::{WhereRules, grammar};

/// The functions are built in: none reads a file, the network, a lock or a session, waits,
/// changes anything, or makes a value much larger than its input.
pub(crate) const RULES: WhereRules = WhereRules {
    grammar: || Box::new(grammar::MsSqlDialect {}),
    identifier_quotes: &['[', '"'],
    national_strings: true,
    concat_bars: false,
    double_colon: false,
    quote_in_string: true,
    functions: &[
        "coalesce",
        "nullif",
        "isnull",
        "greatest",
        "least",
        "lower",
        "upper",
        "len",
        "datalength",
        "ltrim",
        "rtrim",
        "left",
        "right",
        "concat",
        "charindex",
        "abs",
        "round",
        "ceiling",
        "sign",
        "year",
        "month",
        "day",
        "datepart",
        "datediff",
        "dateadd",
        "eomonth",
        "getdate",
        "getutcdate",
        "sysdatetime",
        "sysutcdatetime",
    ],
    bare_functions: &["current_timestamp"],
};

#[cfg(test)]
mod tests {
    use clyote_core::sources::row_filter::sent;

    use super::RULES;

    #[test]
    fn conditions_of_this_server_are_read_and_printed() {
        for written in [
            "status <> 'draft' AND created_at >= '2026-01-01'",
            "[Region] IN (N'a', 'b') AND deleted_at IS NULL",
            "\"Order Id\" > 0",
            "note = 'it''s' OR name LIKE 'a%'",
            "created_at > dateadd(day, -7, getutcdate())",
            "isnull(lower(email), '') <> ''",
            "len(code) = 2 AND datepart(year, created_at) = 2026",
            "CAST(amount AS money) > 10",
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
            "a = 1 GO",
            "a = @x",
            "a = @@version",
            "#a = 1",
            "a || b = 'x'",
            "a = $$x$$",
            "openrowset('a', 'b') IS NULL",
            "xp_cmdshell('x') = 0",
            "replicate('a', 1000000) <> a",
            "user_name() = 'x'",
            "dbo.f(a) = 1",
            "a = 1 WAITFOR DELAY '00:01'",
            "a = 1 FOR XML AUTO",
            "a COLLATE Latin1_General_CI_AS = 'x'",
            "next value for s > 0",
        ] {
            assert!(sent(written, &RULES).is_err(), "{written}");
        }
    }
}

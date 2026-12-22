//! What a statement of the binary log does to the captured table.
//!
//! The log holds rows as row events, and statements for everything else: the start and end of a
//! transaction, schema changes, `TRUNCATE`, and the data changes of a session with
//! `binlog_format=STATEMENT` or `MIXED`. No SQL is parsed: the leading keywords and the names a
//! statement mentions decide, and where they leave doubt the table counts as changed. A change
//! through a view or a trigger names the view or the other table, and cannot be told from the text.

/// What a statement means for a capture of one table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Effect {
    /// A transaction starts.
    Opens,
    /// A transaction ends.
    Closes,
    /// The captured table keeps its rows.
    Nothing,
    /// `TRUNCATE` of the captured table.
    Truncates,
    /// The rows of the captured table may have changed with no row event to say how.
    Changes,
}

/// A keyword or a name of a statement, and the name written before it with a dot.
struct Word {
    text: String,
    quoted: bool,
    qualifier: Option<String>,
}

/// The text up to the closing `quote`, which a doubled quote and, in a string, a backslash keep.
fn quoted(chars: &mut std::iter::Peekable<std::str::Chars<'_>>, quote: char) -> String {
    let mut text = String::new();
    while let Some(c) = chars.next() {
        if c == quote {
            if chars.next_if_eq(&quote).is_none() {
                break;
            }
            text.push(quote);
        } else if c == '\\' && quote == '\'' {
            text.extend(chars.next());
        } else {
            text.push(c);
        }
    }
    text
}

fn starts_dash_comment(after_dash: &std::iter::Peekable<std::str::Chars<'_>>) -> bool {
    let mut ahead = after_dash.clone();
    ahead.next() == Some('-') && ahead.next().is_none_or(char::is_whitespace)
}

fn is_name(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$' || !c.is_ascii()
}

/// The words of a statement, without its strings and comments. The text of an executable comment
/// (`/*! ... */`) is part of the statement. A text in double quotes is read as a name, which it is
/// under `ANSI_QUOTES`.
fn words(statement: &str) -> Vec<Word> {
    let mut words: Vec<Word> = Vec::new();
    let mut chars = statement.chars().peekable();
    let mut dotted = false;
    while let Some(c) = chars.next() {
        let (text, in_quotes) = match c {
            '\'' => {
                quoted(&mut chars, c);
                dotted = false;
                continue;
            }
            '`' | '"' => (quoted(&mut chars, c), true),
            '#' => {
                while chars.next_if(|c| *c != '\n').is_some() {}
                continue;
            }
            // `--` starts a comment only before a space or the end of a line.
            '-' if starts_dash_comment(&chars) => {
                while chars.next_if(|c| *c != '\n').is_some() {}
                continue;
            }
            '/' if chars.next_if_eq(&'*').is_some() => {
                if chars.next_if_eq(&'!').is_some() {
                    while chars.next_if(char::is_ascii_digit).is_some() {}
                } else {
                    let mut last = ' ';
                    for c in chars.by_ref() {
                        if last == '*' && c == '/' {
                            break;
                        }
                        last = c;
                    }
                }
                continue;
            }
            '.' => {
                dotted = true;
                continue;
            }
            c if is_name(c) => {
                let mut text = String::from(c);
                while let Some(c) = chars.next_if(|c| is_name(*c)) {
                    text.push(c);
                }
                (text, false)
            }
            c => {
                dotted &= c.is_whitespace();
                continue;
            }
        };
        let qualifier = words
            .last()
            .filter(|_| dotted)
            .map(|word| word.text.clone());
        words.push(Word {
            text,
            quoted: in_quotes,
            qualifier,
        });
        dotted = false;
    }
    words
}

fn same(a: &str, b: &str) -> bool {
    a.to_lowercase() == b.to_lowercase()
}

/// What `statement`, run with `default_database`, does to the table `database`.`table`.
pub(crate) fn effect(
    statement: &str,
    default_database: &str,
    database: &str,
    table: &str,
) -> Effect {
    let words = words(statement);
    let keyword = |index: usize| {
        words
            .get(index)
            .filter(|word| !word.quoted)
            .map_or_else(String::new, |word| word.text.to_ascii_uppercase())
    };
    let at_home = default_database.is_empty() || same(default_database, database);
    // The table with its database before it, or alone while that database is the default one.
    let names_table = || {
        words.iter().any(|word| {
            same(&word.text, table)
                && word
                    .qualifier
                    .as_ref()
                    .map_or(at_home, |qualifier| same(qualifier, database))
        })
    };
    let names_database = || words.iter().any(|word| same(&word.text, database));
    let changes = |yes: bool| {
        if yes {
            Effect::Changes
        } else {
            Effect::Nothing
        }
    };
    match keyword(0).as_str() {
        "BEGIN" => Effect::Opens,
        "COMMIT" => Effect::Closes,
        "ROLLBACK" if keyword(1) == "TO" => Effect::Nothing,
        "ROLLBACK" => Effect::Closes,
        "XA" => match keyword(1).as_str() {
            "START" | "BEGIN" => Effect::Opens,
            "COMMIT" | "ROLLBACK" => Effect::Closes,
            _ => Effect::Nothing,
        },
        "SAVEPOINT" | "RELEASE" | "SET" | "USE" | "CREATE" | "GRANT" | "REVOKE" | "FLUSH"
        | "ANALYZE" | "OPTIMIZE" | "REPAIR" => Effect::Nothing,
        "TRUNCATE" if names_table() => Effect::Truncates,
        "TRUNCATE" => Effect::Nothing,
        "DROP" => match keyword(1).as_str() {
            "TABLE" | "TABLES" => changes(names_table()),
            "DATABASE" | "SCHEMA" => changes(names_database()),
            _ => Effect::Nothing,
        },
        "RENAME" => changes(matches!(keyword(1).as_str(), "TABLE" | "TABLES") && names_table()),
        "ALTER" => changes(keyword(1) == "TABLE" && names_table() && moves_rows(&words)),
        // A stored function that changed data is logged as the call: what it changed is not said.
        "SELECT" | "DO" | "CALL" => changes(at_home || names_database()),
        _ => changes(names_table()),
    }
}

/// Whether an `ALTER TABLE` takes rows away from the table or gives it others.
fn moves_rows(words: &[Word]) -> bool {
    let keywords: Vec<String> = words
        .iter()
        .map(|word| {
            if word.quoted {
                String::new()
            } else {
                word.text.to_ascii_uppercase()
            }
        })
        .collect();
    keywords.iter().enumerate().any(|(index, keyword)| {
        let next = keywords.get(index + 1).map_or("", String::as_str);
        match keyword.as_str() {
            "EXCHANGE" | "DISCARD" | "IMPORT" | "TRUNCATE" => true,
            "DROP" => next == "PARTITION",
            "RENAME" => !matches!(next, "COLUMN" | "INDEX" | "KEY"),
            _ => false,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(statement: &str) -> Effect {
        effect(statement, "shop", "shop", "orders")
    }

    #[test]
    fn transaction_statements_open_and_close() {
        for statement in ["BEGIN", "XA START X'7831',X'',1"] {
            assert_eq!(of(statement), Effect::Opens, "{statement}");
        }
        for statement in ["COMMIT", "ROLLBACK", "XA COMMIT X'7831',X'',1"] {
            assert_eq!(of(statement), Effect::Closes, "{statement}");
        }
        for statement in ["SAVEPOINT `s1`", "ROLLBACK TO `s1`", "XA END X'7831',X'',1"] {
            assert_eq!(of(statement), Effect::Nothing, "{statement}");
        }
    }

    #[test]
    fn a_truncate_of_the_table_is_told_from_one_of_another() {
        for statement in [
            "TRUNCATE TABLE orders /* xid=321 */",
            "truncate `shop`.`orders`",
            "/* app */ TRUNCATE TABLE Shop.Orders",
        ] {
            assert_eq!(of(statement), Effect::Truncates, "{statement}");
        }
        for statement in ["TRUNCATE other", "TRUNCATE TABLE archive.orders"] {
            assert_eq!(of(statement), Effect::Nothing, "{statement}");
        }
        assert_eq!(
            effect("TRUNCATE orders", "archive", "shop", "orders"),
            Effect::Nothing
        );
    }

    #[test]
    fn a_data_change_written_as_text_changes_the_table_it_names() {
        for statement in [
            "INSERT INTO orders VALUES (4,'stmt')",
            "UPDATE /* hint */ shop.orders SET status='y' WHERE id=4",
            "DELETE FROM `orders` WHERE id=4",
            "REPLACE INTO\norders VALUES (1, 'a')",
            "LOAD DATA INFILE '/tmp/x' INTO TABLE `orders` FIELDS TERMINATED BY '\\t'",
            "WITH old AS (SELECT 1) DELETE FROM orders",
            "UPDATE other JOIN orders USING (id) SET other.a = 1",
            "DELETE FROM /*!80000 orders */",
            "DELETE FROM \"orders\"",
            "SELECT `shop`.`f`()",
        ] {
            assert_eq!(of(statement), Effect::Changes, "{statement}");
        }
        for statement in [
            "INSERT INTO other VALUES (4,'orders')",
            "UPDATE archive.orders SET status='y'",
            "DELETE FROM other WHERE note = 'it''s in \\' orders'",
            "INSERT INTO other (a) VALUES (1) -- orders",
            "INSERT INTO other (a) VALUES (1) # orders",
            "INSERT INTO orders_old VALUES (1)",
        ] {
            assert_eq!(of(statement), Effect::Nothing, "{statement}");
        }
        assert_eq!(
            effect("DELETE FROM orders", "archive", "shop", "orders"),
            Effect::Nothing
        );
        assert_eq!(
            effect("SELECT `archive`.`f`()", "archive", "shop", "orders"),
            Effect::Nothing
        );
    }

    #[test]
    fn a_schema_change_matters_when_it_takes_rows_away() {
        for statement in [
            "DROP TABLE `orders` /* generated by server */ /* xid=1 */",
            "DROP TABLE IF EXISTS `other`,`orders`",
            "DROP DATABASE shop",
            "RENAME TABLE orders TO orders_old, orders_new TO orders",
            "ALTER TABLE orders RENAME TO orders_old",
            "ALTER TABLE orders RENAME orders_old",
            "ALTER TABLE orders TRUNCATE PARTITION p0",
            "ALTER TABLE orders DROP PARTITION p0",
            "ALTER TABLE parts EXCHANGE PARTITION p0 WITH TABLE orders",
            "ALTER TABLE orders DISCARD TABLESPACE",
            "ALTER TABLE orders IMPORT TABLESPACE",
        ] {
            assert_eq!(of(statement), Effect::Changes, "{statement}");
        }
        for statement in [
            "ALTER TABLE orders ADD c INT",
            "ALTER TABLE orders DROP COLUMN c, RENAME COLUMN a TO b, RENAME INDEX i TO j",
            "ALTER TABLE parts TRUNCATE PARTITION p0",
            "CREATE TABLE IF NOT EXISTS other LIKE orders",
            "CREATE DEFINER=`root`@`%` FUNCTION `f`() RETURNS int BEGIN DELETE FROM orders; END",
            "CREATE INDEX i ON orders (status)",
            "DROP INDEX i ON orders",
            "DROP TEMPORARY TABLE IF EXISTS `orders`",
            "DROP TABLE IF EXISTS `other2`,`nothing`",
            "DROP DATABASE IF EXISTS nothing_here",
            "OPTIMIZE TABLE orders",
            "GRANT SELECT ON shop.orders TO reader",
        ] {
            assert_eq!(of(statement), Effect::Nothing, "{statement}");
        }
    }
}

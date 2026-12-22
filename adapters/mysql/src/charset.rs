//! The character set of a text column. A table read gets text from the server in `utf8mb4`, but a
//! row of the binlog carries the bytes of the column's own set, so change capture keeps the set
//! with the declared type and decodes by it. A value is never decoded by guessing.

use clyote_core::execution::{ExecutionError, SourceRefusal};

/// A column is in a character set whose bytes in the log are not decoded.
pub(crate) const CHARSET_CODE: &str = "CLY-MYSQL-CDC-CHARSET";

/// What separates a column's declared type from its character set.
const MARK: &str = " character set ";

/// The sets that are read, and what each is read as.
const DECODED: [(&str, &str); 5] = [
    ("utf8", "utf8"),
    ("utf8mb3", "utf8"),
    ("utf8mb4", "utf8"),
    ("ascii", "utf8"),
    ("latin1", "latin1"),
];

/// `latin1` of MySQL is cp1252. These are its bytes `0x80` to `0x9F`; the five that cp1252 leaves
/// undefined are the code points of the same number, as in the server.
const CP1252_HIGH: [char; 32] = [
    '\u{20AC}', '\u{81}', '\u{201A}', '\u{192}', '\u{201E}', '\u{2026}', '\u{2020}', '\u{2021}',
    '\u{2C6}', '\u{2030}', '\u{160}', '\u{2039}', '\u{152}', '\u{8D}', '\u{17D}', '\u{8F}',
    '\u{90}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}', '\u{2022}', '\u{2013}', '\u{2014}',
    '\u{2DC}', '\u{2122}', '\u{161}', '\u{203A}', '\u{153}', '\u{9D}', '\u{17E}', '\u{178}',
];

/// The declared type of a column with its character set, when it holds text. The values of an
/// `enum` and a `set` are numbers in the log, so their set does not matter.
pub(crate) fn declared(column_type: String, charset: Option<&str>) -> String {
    let lower = column_type.to_ascii_lowercase();
    match charset {
        Some(charset) if !lower.starts_with("enum(") && !lower.starts_with("set(") => {
            format!("{column_type}{MARK}{charset}")
        }
        _ => column_type,
    }
}

/// The character set [`declared`] added to a type.
fn of(column_type: &str) -> Option<&str> {
    if column_type.starts_with("enum(") || column_type.starts_with("set(") {
        return None;
    }
    column_type
        .rsplit_once(MARK)
        .map(|(_, charset)| charset.trim())
}

/// How the text of a column of this type is read, for a saved position to compare: `utf8`,
/// `latin1`, or the name of a set that is not read. `None` for a type without text.
pub(crate) fn form(column_type: &str) -> Option<&str> {
    let charset = of(column_type)?;
    Some(
        DECODED
            .iter()
            .find(|(name, _)| charset.eq_ignore_ascii_case(name))
            .map_or(charset, |(_, form)| form),
    )
}

/// Refuses a table with a column, of those the stream reads, whose set is not decoded.
pub(crate) fn require_decodable(
    table: &str,
    columns: &[(String, String)],
    listed: Option<&[String]>,
) -> Result<(), ExecutionError> {
    let refused = columns
        .iter()
        .filter(|(name, _)| listed.is_none_or(|listed| listed.contains(name)))
        .find_map(|(name, column_type)| {
            let charset = of(column_type)?;
            let decoded = DECODED
                .iter()
                .any(|(known, _)| charset.eq_ignore_ascii_case(known));
            (!decoded).then_some((name, charset))
        });
    match refused {
        None => Ok(()),
        Some((column, charset)) => Err(ExecutionError::SourceRefused(SourceRefusal {
            code: CHARSET_CODE,
            detail: format!("Column {column} of table {table} is in character set {charset}."),
        })),
    }
}

/// The text of the bytes a row of the log holds for a column of this type, or `None` when they
/// are not text of its set.
pub(crate) fn text(bytes: Vec<u8>, column_type: &str) -> Option<String> {
    match form(&column_type.to_ascii_lowercase()) {
        Some("latin1") => Some(
            bytes
                .into_iter()
                .map(|byte| match byte {
                    0x80..=0x9F => CP1252_HIGH[usize::from(byte - 0x80)],
                    byte => char::from(byte),
                })
                .collect(),
        ),
        Some("utf8") | None => String::from_utf8(bytes).ok(),
        Some(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(column_type: &str, charset: Option<&str>) -> String {
        declared(column_type.to_owned(), charset)
    }

    #[test]
    fn latin1_is_read_as_the_server_reads_it() {
        let latin1 = column("varchar(20)", Some("latin1"));
        assert_eq!(text(b"caf\xE9".to_vec(), &latin1).unwrap(), "café");
        assert_eq!(
            text(
                vec![0x80, 0x81, 0x8D, 0x8F, 0x90, 0x9D, 0x9F, 0xFF],
                &latin1
            )
            .unwrap(),
            "\u{20AC}\u{81}\u{8D}\u{8F}\u{90}\u{9D}\u{178}\u{FF}"
        );
    }

    #[test]
    fn bytes_that_are_not_text_of_their_set_are_no_text() {
        for charset in [Some("utf8mb4"), Some("utf8mb3"), Some("ascii"), None] {
            let column = column("text", charset);
            assert_eq!(text(b"ok".to_vec(), &column).unwrap(), "ok");
            assert_eq!(text(b"caf\xE9".to_vec(), &column), None, "{column}");
        }
    }

    #[test]
    fn a_set_that_is_not_read_is_refused_by_the_column_that_has_it() {
        let columns = vec![
            ("id".to_owned(), "int".to_owned()),
            ("kind".to_owned(), column("enum('a','b')", Some("sjis"))),
            ("title".to_owned(), column("varchar(20)", Some("utf8mb4"))),
            ("body".to_owned(), column("text", Some("gbk"))),
        ];
        let Err(ExecutionError::SourceRefused(refusal)) =
            require_decodable("app.notes", &columns, None)
        else {
            panic!("gbk was not refused");
        };
        assert_eq!(refusal.code, CHARSET_CODE);
        assert_eq!(
            refusal.detail,
            "Column body of table app.notes is in character set gbk."
        );
        // A column the stream does not read is not decoded.
        let listed = ["id".to_owned(), "title".to_owned()];
        require_decodable("app.notes", &columns, Some(&listed)).unwrap();
    }
}

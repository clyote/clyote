use chrono::{DateTime, NaiveDateTime, Utc};
use clyote_core::commit::CommitError;
use mysql_async::Value as Parameter;
use serde_json::Value;
use std::collections::BTreeSet;

const INVALID: CommitError = CommitError::InvalidPreparedOutput;
pub const KEY: &str = "_clyote_key";
pub use clyote_core::output_contract::PAYLOAD_COLUMN as PAYLOAD;
use clyote_core::output_contract::{
    CONTROL_COLUMNS, ContractColumn, LogicalType, PAYLOAD as PAYLOAD_CONTRACT,
};
pub const CURSOR: &str = "_clyote_cursor_rank";
const ORDINAL: &str = "_clyote_stage_ordinal";

pub fn valid_identifier(name: &str) -> bool {
    !name.is_empty()
        && !name.ends_with(' ')
        && name.chars().count() <= 64
        && name.chars().all(|c| c != '\0' && u32::from(c) <= 0xffff)
}

pub fn quote(name: &str) -> String {
    let delimiter = char::from(96);
    format!(
        "{delimiter}{}{delimiter}",
        name.replace(delimiter, &delimiter.to_string().repeat(2))
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Null,
    Json,
    Boolean,
    Integer,
    Decimal { precision: u8, scale: u8 },
    Text,
    Date,
    Timestamp,
    LocalTimestamp,
}

impl Kind {
    pub fn sql(self) -> std::borrow::Cow<'static, str> {
        let ty = match self {
            Self::Null | Self::Json => "json",
            Self::Boolean => "tinyint(1)",
            Self::Integer => "bigint",
            Self::Decimal { precision, scale } => {
                return format!("decimal({precision},{scale})").into();
            }
            Self::Text => "longtext",
            Self::Date => "date",
            Self::Timestamp | Self::LocalTimestamp => "datetime(6)",
        };
        ty.into()
    }

    /// The kind that stores a contract column. The payload is the record's JSON text, so it is
    /// `longtext`: MySQL's `json` keeps a number as a double, which would change the record.
    pub fn of_contract(column: &ContractColumn) -> Self {
        match (column.logical_type, column.name == PAYLOAD_CONTRACT.name) {
            (LogicalType::Json, true) | (LogicalType::Text, _) => Self::Text,
            (LogicalType::Json, false) => Self::Json,
            (LogicalType::Timestamp, _) => Self::Timestamp,
            (LogicalType::Integer, _) => Self::Integer,
        }
    }

    fn from_schema(schema: &Value) -> Result<Self, CommitError> {
        let kind = match schema.get("type") {
            Some(Value::String(kind)) => Some(kind.as_str()),
            Some(Value::Array(kinds)) => {
                let mut nonnull = kinds
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|kind| *kind != "null");
                let kind = nonnull.next();
                if nonnull.next().is_some() {
                    return Ok(Self::Json);
                }
                kind.or(Some("null"))
            }
            None => None,
            _ => return Err(INVALID),
        };
        Ok(match kind {
            Some("null") => Self::Null,
            Some("array" | "object") | None => Self::Json,
            Some("boolean") => Self::Boolean,
            Some("integer") => Self::Integer,
            Some("number") => {
                // Only a number declared with `format: decimal` carries a precision and a scale.
                let declared = schema.get("format").and_then(Value::as_str) == Some("decimal");
                let precision = schema
                    .get("x-clyote-precision")
                    .and_then(Value::as_u64)
                    .filter(|_| declared);
                let scale = schema
                    .get("x-clyote-scale")
                    .and_then(Value::as_u64)
                    .filter(|_| declared);
                let (precision, scale) = match (precision, scale) {
                    (None, None) => (65, 30),
                    (Some(precision), Some(scale))
                        if (1..=65).contains(&precision) && scale <= precision && scale <= 30 =>
                    {
                        (precision as u8, scale as u8)
                    }
                    _ => return Err(INVALID),
                };
                Self::Decimal { precision, scale }
            }
            Some("string") => match schema.get("format").and_then(Value::as_str) {
                Some("date") => Self::Date,
                Some("date-time") => Self::Timestamp,
                Some("date-time-local" | "datetime") => Self::LocalTimestamp,
                _ => Self::Text,
            },
            _ => return Err(INVALID),
        })
    }

    pub fn parameter(self, value: &Value) -> Result<Parameter, CommitError> {
        if value.is_null() {
            return Ok(Parameter::NULL);
        }
        match self {
            Self::Null => Err(INVALID),
            Self::Json => {
                // MySQL's binary JSON represents fractional numbers as doubles. Refuse numeric
                // values which the server cannot preserve exactly instead of silently rounding.
                Ok(Parameter::Bytes(
                    json_value(value)?.to_string().into_bytes(),
                ))
            }
            Self::Boolean => Ok(Parameter::Int(i64::from(value.as_bool().ok_or(INVALID)?))),
            Self::Integer => Ok(Parameter::Int(
                decimal(value, 19, 0)?.parse::<i64>().map_err(|_| INVALID)?,
            )),
            Self::Decimal { precision, scale } => Ok(Parameter::Bytes(
                decimal(value, u16::from(precision - scale), scale)?.into_bytes(),
            )),
            Self::Text => Ok(Parameter::Bytes(
                value.as_str().ok_or(INVALID)?.as_bytes().to_vec(),
            )),
            Self::Date => {
                let date =
                    clyote_core::time::parse_date(value.as_str().ok_or(INVALID)?).ok_or(INVALID)?;
                Ok(Parameter::Bytes(
                    date.format("%Y-%m-%d").to_string().into_bytes(),
                ))
            }
            Self::Timestamp | Self::LocalTimestamp => {
                let text = value.as_str().ok_or(INVALID)?;
                let datetime = if self == Self::Timestamp {
                    DateTime::parse_from_rfc3339(text)
                        .map_err(|_| INVALID)?
                        .with_timezone(&Utc)
                        .naive_utc()
                } else {
                    NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                        .ok()
                        .filter(|_| clyote_core::time::has_full_year(text))
                        .ok_or(INVALID)?
                };
                Ok(Parameter::Bytes(
                    datetime
                        .format("%Y-%m-%d %H:%M:%S%.6f")
                        .to_string()
                        .into_bytes(),
                ))
            }
        }
    }
}

/// The most digits a double has after its point: the least one is 2^-1074.
const DOUBLE_DECIMALS: usize = 1074;

/// `value` as it is sent to a `json` column, which keeps a number with a fraction, or past 64 bits,
/// as a double. One that is neither the shortest nor the exact spelling of its double is refused.
/// The others are sent in the shortest: MySQL can read a long run of digits, such as 10^30 written
/// in full, as a neighbouring double. It reads some shortest spellings one step off too, such as
/// 0.38595771669529844, and stores those so.
fn json_value(value: &Value) -> Result<Value, CommitError> {
    Ok(match value {
        Value::Array(values) => {
            Value::Array(values.iter().map(json_value).collect::<Result<_, _>>()?)
        }
        Value::Object(values) => Value::Object(
            values
                .iter()
                .map(|(name, value)| Ok((name.clone(), json_value(value)?)))
                .collect::<Result<_, CommitError>>()?,
        ),
        Value::Number(number) if number.as_i64().is_none() && number.as_u64().is_none() => {
            let written = Digits::of(&number.to_string())?;
            let double = number.as_f64().ok_or(INVALID)?;
            let shortest = serde_json::Number::from_f64(double).ok_or(INVALID)?;
            if written != Digits::of(&shortest.to_string())?
                && written != Digits::of(&format!("{double:.DOUBLE_DECIMALS$}"))?
            {
                return Err(INVALID);
            }
            Value::Number(shortest)
        }
        _ => value.clone(),
    })
}

/// A decimal number by its digits: two spellings of one number are equal, however small or large
/// it is.
#[derive(PartialEq, Eq)]
struct Digits {
    negative: bool,
    /// Without a zero at either end; empty for zero.
    significant: String,
    /// How many of the digits stand before the point: less than zero where zeros follow it first.
    point: i64,
}

impl Digits {
    /// Reads the text of a JSON number without passing through a float.
    fn of(token: &str) -> Result<Self, CommitError> {
        let (negative, token) = token
            .strip_prefix('-')
            .map_or((false, token), |rest| (true, rest));
        let (mantissa, exponent) = match token.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().map_err(|_| INVALID)?),
            None => (token, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = format!("{whole}{fraction}");
        let significant = digits.trim_start_matches('0');
        if significant.is_empty() {
            return Ok(Self {
                negative: false,
                significant: String::new(),
                point: 0,
            });
        }
        let point = i64::try_from(whole.len()).map_err(|_| INVALID)? + i64::from(exponent)
            - i64::try_from(digits.len() - significant.len()).map_err(|_| INVALID)?;
        Ok(Self {
            negative,
            significant: significant.trim_end_matches('0').to_owned(),
            point,
        })
    }
}

/// Expand a JSON number into a decimal string without passing through a float.
fn decimal(value: &Value, integer_digits: u16, scale: u8) -> Result<String, CommitError> {
    let Digits {
        negative,
        significant,
        point,
    } = Digits::of(&value.as_number().ok_or(INVALID)?.to_string())?;
    if significant.is_empty() {
        return Ok("0".into());
    }
    let sign = if negative { "-" } else { "" };
    let fraction_len = i64::try_from(significant.len()).map_err(|_| INVALID)? - point;
    if point > i64::from(integer_digits) || fraction_len > i64::from(scale) {
        return Err(INVALID);
    }
    Ok(if point <= 0 {
        format!("{sign}0.{}{significant}", "0".repeat((-point) as usize))
    } else {
        let point = point as usize;
        if point >= significant.len() {
            format!(
                "{sign}{significant}{}",
                "0".repeat(point - significant.len())
            )
        } else {
            format!("{sign}{}.{}", &significant[..point], &significant[point..])
        }
    })
}

pub struct Column {
    pub name: String,
    pub kind: Kind,
}

fn resolve<'a>(root: &'a Value, mut field: &'a Value) -> Result<&'a Value, CommitError> {
    let mut seen = BTreeSet::new();
    while let Some(reference) = field.get("$ref").and_then(Value::as_str) {
        let pointer = reference
            .strip_prefix('#')
            .filter(|path| path.starts_with('/'))
            .ok_or(INVALID)?;
        if !seen.insert(pointer) {
            return Err(INVALID);
        }
        field = root.pointer(pointer).ok_or(INVALID)?;
    }
    Ok(field)
}

pub fn columns(schema: &Value) -> Result<Vec<Column>, CommitError> {
    let mut names = BTreeSet::new();
    let mut columns = Vec::new();
    if let Some(properties) = schema.get("properties") {
        for (name, field) in properties.as_object().ok_or(INVALID)? {
            if !valid_identifier(name)
                || clyote_core::output_contract::is_reserved_column(&name.to_ascii_lowercase())
                || !names.insert(name.to_lowercase())
            {
                return Err(INVALID);
            }
            columns.push(Column {
                name: name.clone(),
                kind: Kind::from_schema(resolve(schema, field)?)?,
            });
        }
    }
    // The payload and the control columns follow the declared columns, in the contract's order.
    columns.extend(
        std::iter::once(&PAYLOAD_CONTRACT)
            .chain(CONTROL_COLUMNS.iter())
            .map(|column| Column {
                name: column.name.to_owned(),
                kind: Kind::of_contract(column),
            }),
    );
    Ok(columns)
}

pub fn create(name: &str, columns: &[Column], keyed: bool, stage: bool, comment: &str) -> String {
    create_with_ordinal(name, columns, keyed, stage, false, comment)
}

/// Like [`create`], and a staging table that is not keyed gets the position of each row when
/// `ordinal` is set: a repair that compares keys needs it to pick the row extracted last.
pub fn create_with_ordinal(
    name: &str,
    columns: &[Column],
    keyed: bool,
    stage: bool,
    ordinal: bool,
    comment: &str,
) -> String {
    let mut definitions: Vec<_> = columns
        .iter()
        .map(|column| format!("{} {} NULL", quote(&column.name), column.kind.sql()))
        .collect();
    if keyed {
        definitions.push(format!(
            "{} varbinary(2048) NOT NULL {}",
            quote(KEY),
            if stage { "" } else { "INVISIBLE PRIMARY KEY" }
        ));
        definitions.push(format!(
            "{} bigint NULL {}",
            quote(CURSOR),
            if stage { "" } else { "INVISIBLE" }
        ));
        if stage {
            definitions.push(format!(
                "{} bigint unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY",
                quote(ORDINAL)
            ));
        }
    }
    if stage && !keyed && ordinal {
        definitions.push(format!(
            "{} bigint unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY",
            quote(ORDINAL)
        ));
    }
    // Callers supply only an empty string or a marker constructed from ASCII hex.
    assert!(
        comment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    );
    format!(
        "CREATE {}TABLE {} ({}) ENGINE=InnoDB DEFAULT CHARACTER SET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='{comment}'",
        if stage { "TEMPORARY " } else { "" },
        quote(name),
        definitions.join(", ")
    )
}

/// The precision and the scale of a `decimal(p,s)` column type as `information_schema` spells it.
fn decimal_of(column_type: &str) -> Option<(u8, u8)> {
    let inner = column_type.strip_prefix("decimal(")?.strip_suffix(')')?;
    let (precision, scale) = inner.split_once(',')?;
    Some((precision.trim().parse().ok()?, scale.trim().parse().ok()?))
}

/// Whether a column that holds `existing` (its `COLUMN_TYPE`) may be changed to `to` by a widening
/// without changing a stored value or its text form. Only the schema drift policy asks for a
/// widening, and only these pairs are applied; every other pair is a type conflict.
///
/// * `bigint` to a decimal with at least 19 digits before the point (this is also the type of a
///   `number`, `decimal(65,30)`), and to text: an integer reads the same as text.
/// * a decimal to a decimal with at least as many digits before and after the point.
/// * `date` to a timestamp (midnight), and to text: a date reads the same as text.
///
/// A boolean, a timestamp or a decimal changed to text would change how existing values read
/// (`1`, `2024-01-01 00:00:00.000000`, a scale padded with zeros), so the destination refuses it.
pub fn widens(existing: &str, to: Kind) -> bool {
    match (existing, to) {
        ("bigint", Kind::Decimal { precision, scale }) => precision.saturating_sub(scale) >= 19,
        ("bigint" | "date", Kind::Text) => true,
        ("date", Kind::Timestamp | Kind::LocalTimestamp) => true,
        (existing, Kind::Decimal { precision, scale }) => {
            decimal_of(existing).is_some_and(|(old_precision, old_scale)| {
                scale >= old_scale
                    && precision.saturating_sub(scale) >= old_precision.saturating_sub(old_scale)
            })
        }
        _ => false,
    }
}

/// Widen a column in place: the server converts every stored value to the wider type. MySQL
/// copies the table for this and commits at once.
pub fn modify_column(table: &str, column: &Column) -> String {
    format!(
        "ALTER TABLE {} MODIFY COLUMN {} {} NULL",
        quote(table),
        quote(&column.name),
        column.kind.sql()
    )
}

pub fn insert_batch(stage: &str, columns: &[Column], keyed: bool, count: usize) -> String {
    let names = names(columns, keyed);
    let entry = format!("({})", vec!["?"; names.len()].join(", "));
    format!(
        "INSERT INTO {} ({}) VALUES {}",
        quote(stage),
        names.join(", "),
        vec![entry; count].join(", ")
    )
}

fn names(columns: &[Column], keyed: bool) -> Vec<String> {
    let mut names: Vec<_> = columns.iter().map(|column| quote(&column.name)).collect();
    if keyed {
        names.extend([quote(KEY), quote(CURSOR)]);
    }
    names
}

pub fn move_rows(
    stage: &str,
    target: &str,
    columns: &[Column],
    keyed: bool,
    update: bool,
) -> String {
    let columns = names(columns, keyed);
    let list = columns.join(", ");
    let target = quote(target);
    let stage = quote(stage);
    if !keyed {
        return format!("INSERT INTO {target} ({list}) SELECT {list} FROM {stage}");
    }
    let key = quote(KEY);
    let cursor = quote(CURSOR);
    let ordinal = quote(ORDINAL);
    let source_columns = columns
        .iter()
        .enumerate()
        .map(|(index, column)| format!("{column} AS incoming_{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let incoming = (0..columns.len())
        .map(|index| format!("_clyote_ranked.incoming_{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut sql = format!(
        "INSERT INTO {target} ({list}) SELECT {incoming} FROM (SELECT {source_columns}, ROW_NUMBER() OVER (PARTITION BY {key} ORDER BY {cursor} DESC, {ordinal} DESC) AS winner_rank FROM {stage}) AS _clyote_ranked WHERE _clyote_ranked.winner_rank = 1"
    );
    if update {
        let incoming_cursor = format!("_clyote_ranked.incoming_{}", columns.len() - 1);
        let old_cursor = format!("{target}.{cursor}");
        let condition = format!("{old_cursor} IS NULL OR {incoming_cursor} >= {old_cursor}");
        // MySQL evaluates assignments left-to-right. Update the rank after all data columns.
        let assignments = columns
            .iter()
            .enumerate()
            .filter(|(_, column)| **column != key)
            .map(|(index, column)| {
                format!(
                    "{column} = IF({condition}, _clyote_ranked.incoming_{index}, {target}.{column})"
                )
            })
            .collect::<Vec<_>>();
        sql.push_str(" ON DUPLICATE KEY UPDATE ");
        sql.push_str(&assignments.join(", "));
    }
    sql
}

/// A window bound as a literal of the cursor column's type. Only a date or a timestamp can hold one;
/// the literal is built from a number of the destination's own, never from a value of a document.
pub fn window_bound(kind: Kind, at: DateTime<Utc>) -> Result<String, CommitError> {
    match kind {
        Kind::Timestamp | Kind::LocalTimestamp => Ok(format!(
            "'{}'",
            at.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f")
        )),
        // A date holds midnights: any other bound would cut at another instant than the window's.
        Kind::Date if at.time() == chrono::NaiveTime::MIN => {
            Ok(format!("'{}'", at.naive_utc().date().format("%Y-%m-%d")))
        }
        _ => Err(INVALID),
    }
}

/// A bound of the plan's count: a date column counts a bound that is not a midnight by the day it
/// falls in, because a count deletes nothing.
fn count_bound(kind: Kind, at: DateTime<Utc>) -> Result<String, CommitError> {
    match kind {
        Kind::Date => Ok(format!("'{}'", at.naive_utc().date().format("%Y-%m-%d"))),
        _ => window_bound(kind, at),
    }
}

/// A repair of `none`: the rows of the table whose cursor lies in `[begin, end)` go, so the
/// window's staged rows replace them.
pub fn repair_delete_window(
    target: &str,
    cursor: &str,
    kind: Kind,
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<String, CommitError> {
    let cursor = quote(cursor);
    Ok(format!(
        "DELETE FROM {} WHERE {cursor} >= {} AND {cursor} < {}",
        quote(target),
        window_bound(kind, begin)?,
        window_bound(kind, end)?
    ))
}

/// The window's staged rows with the rank of each among those that share its key: the row
/// extracted last has rank 1.
fn repair_ranked(stage: &str, keys: &[String]) -> String {
    let partition: Vec<String> = keys.iter().map(|key| quote(key)).collect();
    format!(
        "(SELECT {stage_q}.*, ROW_NUMBER() OVER (PARTITION BY {} ORDER BY {} DESC) AS clyote_rank FROM {stage_q}) AS clyote_winner",
        partition.join(", "),
        quote(ORDINAL),
        stage_q = quote(stage)
    )
}

fn same_key(left: &str, right: &str, keys: &[String]) -> String {
    keys.iter()
        .map(|key| format!("{left}.{} <=> {right}.{}", quote(key), quote(key)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// A repair of `when_changed`: a row of the table whose key the window repeats with another payload
/// goes, so the staged row takes its place.
pub fn repair_delete_changed(stage: &str, target: &str, keys: &[String]) -> String {
    format!(
        "DELETE clyote_existing FROM {} AS clyote_existing JOIN {} ON clyote_winner.clyote_rank = 1 AND {} WHERE NOT (clyote_existing.{payload} <=> clyote_winner.{payload})",
        quote(target),
        repair_ranked(stage, keys),
        same_key("clyote_existing", "clyote_winner", keys),
        payload = quote(PAYLOAD)
    )
}

/// A repair of `skip_existing` and, after its delete, of `when_changed`: the window's rows whose
/// key the table does not hold are inserted.
pub fn repair_insert_absent(
    stage: &str,
    target: &str,
    columns: &[Column],
    keys: &[String],
) -> String {
    let names = names(columns, false);
    let winner: Vec<String> = names
        .iter()
        .map(|name| format!("clyote_winner.{name}"))
        .collect();
    format!(
        "INSERT INTO {t} ({}) SELECT {} FROM {} WHERE clyote_winner.clyote_rank = 1 AND NOT EXISTS (SELECT 1 FROM {t} AS clyote_existing WHERE {})",
        names.join(", "),
        winner.join(", "),
        repair_ranked(stage, keys),
        same_key("clyote_existing", "clyote_winner", keys),
        t = quote(target)
    )
}

/// The rows of a table by the UTC day of their cursor column inside `[begin, end)`.
pub fn repair_count_by_day(
    target: &str,
    cursor: &str,
    kind: Kind,
    begin: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<String, CommitError> {
    let cursor = quote(cursor);
    Ok(format!(
        "SELECT DATE_FORMAT(DATE({cursor}), '%Y-%m-%d'), CAST(COUNT(*) AS SIGNED) FROM {} WHERE {cursor} >= {} AND {cursor} < {} GROUP BY 1",
        quote(target),
        count_bound(kind, begin)?,
        count_bound(kind, end)?
    ))
}

#[cfg(test)]
#[path = "../tests/unit/sql_tests.rs"]
mod tests;

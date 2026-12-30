//! The form a source gives a value in when it could give more than one: a number or its text, a
//! nested value as JSON or as the source shows it. The declaration of the destination decides.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::{Mapper, non_null_types};

/// The keywords of a schema root that check no value of a column.
const PLAIN_ROOT: [&str; 10] = [
    "type",
    "properties",
    "required",
    "additionalProperties",
    "$schema",
    "$id",
    "$defs",
    "definitions",
    "title",
    "description",
];

/// The keywords of a property, besides `type`, that check no value.
const PLAIN_PROPERTY: [&str; 10] = [
    "title",
    "description",
    "default",
    "examples",
    "deprecated",
    "$comment",
    "readOnly",
    "writeOnly",
    "nullable",
    super::PATH_KEYWORD,
];

/// The forms the columns of one stream take.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ValueForms {
    pub numbers: NumberColumns,
    /// The columns whose declaration checks more than the type. A constraint was written for the
    /// text the source shows, so a nested value of one of them keeps that text.
    pub checked: BTreeSet<String>,
}

/// The columns of a stream that take a number where the source could also give its text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NumberColumns {
    /// The run writes to no destination: every column.
    All,
    Only(BTreeMap<String, NumberColumn>),
}

impl Default for NumberColumns {
    fn default() -> Self {
        Self::Only(BTreeMap::new())
    }
}

/// Which numbers a column takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumberColumn {
    Integer,
    Number,
}

impl NumberColumn {
    /// The number the column holds for `text`, a source's spelling of a numeric value. `None`
    /// where it holds none, so the value stays text and is judged as text.
    #[must_use]
    pub fn number(self, text: &str) -> Option<serde_json::Number> {
        match self {
            Self::Integer => {
                let whole = match text.split_once('.') {
                    Some((whole, zeros))
                        if !zeros.is_empty() && zeros.bytes().all(|byte| byte == b'0') =>
                    {
                        whole
                    }
                    Some(_) => return None,
                    None => text,
                };
                whole.parse::<i64>().ok().map(Into::into)
            }
            // What the encoders of a `number` column refuse would stop the run.
            Self::Number => text
                .parse::<serde_json::Number>()
                .ok()
                .filter(|number| exact_number_as_f64(number).is_some()),
        }
    }
}

impl Mapper {
    /// The forms the declared columns take. A number goes only to a plain `integer` or `number`
    /// property that is not `partition_column`, under a root that checks nothing else: a number
    /// would otherwise meet a constraint the text never met, or name another partition.
    pub(crate) fn value_forms(&self, partition_column: Option<&str>) -> ValueForms {
        ValueForms::of(self.declared_schema(), partition_column)
    }
}

impl ValueForms {
    /// The forms the columns `schema` declares take.
    pub(crate) fn of(schema: Option<&Value>, partition_column: Option<&str>) -> Self {
        let mut numbers = BTreeMap::new();
        let mut checked = BTreeSet::new();
        let schema = schema.and_then(Value::as_object);
        let plain_root =
            schema.is_some_and(|root| root.keys().all(|key| PLAIN_ROOT.contains(&key.as_str())));
        let properties = schema
            .and_then(|root| root.get("properties"))
            .and_then(Value::as_object);
        for (name, property) in properties.into_iter().flatten() {
            let plain = plain_root
                && property.as_object().is_some_and(|property| {
                    property
                        .keys()
                        .all(|key| key == "type" || PLAIN_PROPERTY.contains(&key.as_str()))
                });
            if !plain {
                checked.insert(name.clone());
            } else if partition_column != Some(name.as_str())
                && let Some(column) = number_column(property)
            {
                numbers.insert(name.clone(), column);
            }
        }
        Self {
            numbers: NumberColumns::Only(numbers),
            checked,
        }
    }
}

/// The numbers a property of one type, or of that type and `null`, takes.
fn number_column(property: &Value) -> Option<NumberColumn> {
    let kind = match property.get("type")? {
        Value::String(kind) => kind.as_str(),
        Value::Array(types) => {
            let mut kinds = non_null_types(types);
            let only = kinds.next()?;
            if kinds.next().is_some() {
                return None;
            }
            only
        }
        _ => return None,
    };
    match kind {
        "integer" => Some(NumberColumn::Integer),
        "number" => Some(NumberColumn::Number),
        _ => None,
    }
}

/// `value` as a JSON number that [`exact_number_as_f64`] takes back: the shortest spelling, unless
/// that hides digits of a whole number, as `1e23` does. `None` for NaN and the infinities.
#[must_use]
pub fn number_of_double(value: f64) -> Option<serde_json::Number> {
    let shortest = serde_json::Number::from_f64(value)?;
    if exact_number_as_f64(&shortest).is_some() {
        return Some(shortest);
    }
    format!("{value:.1}").parse().ok()
}

/// The binary64 value of `value`, when it holds it: an integer a double would round is refused.
#[must_use]
pub fn exact_number_as_f64(value: &serde_json::Number) -> Option<f64> {
    let converted = value.as_f64()?;
    // JSON integer values also have decimal/exponent spellings and can exceed u64.
    // Determine integrality from the decimal token, without first rounding it or
    // expanding an arbitrarily large exponent. Fractional values retain the
    // destination's existing binary64 representation contract.
    let token = value.to_string();
    let unsigned = token.strip_prefix('-').unwrap_or(&token);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let fraction = mantissa
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let digits = mantissa.replace('.', "");
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some(converted);
    }
    let coefficient = significant.trim_end_matches('0');
    let exponent = match exponent.parse::<i64>() {
        Ok(exponent) => exponent,
        // A negative exponent beyond i64 cannot be cancelled by a bounded JSON
        // mantissa; it describes a fraction. A positive one cannot fit binary64.
        Err(_) if exponent.starts_with('-') => return Some(converted),
        Err(_) => return None,
    };
    let scale = exponent
        .saturating_sub(i64::try_from(fraction).ok()?)
        .saturating_add(i64::try_from(significant.len() - coefficient.len()).ok()?);
    if scale < 0 {
        return Some(converted);
    }
    // Fixed formatting exposes the exact integer represented by binary64, even
    // beyond u64 (shortest-round-trip notation alone can hide rounded digits).
    let actual = format!("{:.0}", converted.abs());
    let scale = usize::try_from(scale).ok()?;
    (coefficient.len().checked_add(scale)? == actual.len()
        && actual.starts_with(coefficient)
        && actual[coefficient.len()..]
            .bytes()
            .all(|digit| digit == b'0'))
    .then_some(converted)
}

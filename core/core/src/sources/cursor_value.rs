//! The cursor of a table: its kind, and a value of its column as Clyote compares it.

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::time::parse_datetime;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorKind {
    Incrementing,
    Datetime,
}

impl CursorKind {
    pub fn parse_bound(self, value: &Value) -> Option<CursorValue> {
        match self {
            Self::Incrementing => value
                .as_i64()
                .or_else(|| value.as_str()?.parse().ok())
                .map(CursorValue::Integer),
            Self::Datetime => parse_datetime(value.as_str()?).map(CursorValue::Datetime),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CursorValue {
    Integer(i64),
    Datetime(DateTime<Utc>),
}

impl CursorValue {
    /// The committed lower bound is exclusive. Values of different kinds cannot share a window.
    pub fn follows(&self, lower: &Self) -> bool {
        match (self, lower) {
            (Self::Integer(value), Self::Integer(lower)) => value > lower,
            (Self::Datetime(value), Self::Datetime(lower)) => value > lower,
            _ => false,
        }
    }
}

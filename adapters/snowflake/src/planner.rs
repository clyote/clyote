//! Pure SQL helpers for Snowflake: identifier quoting and bind variables.

/// Snowflake write modes matching Clyote's SQL destination semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    Append,
    Overwrite,
    IncrementalDedup,
    OverwriteDeduped,
}

/// A bind variable value for the Snowflake SQL API v2 `bindings` object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindParam {
    pub type_name: &'static str,
    pub value: String,
}

impl BindParam {
    #[must_use]
    pub fn text(value: impl Into<String>) -> Self {
        Self {
            type_name: "TEXT",
            value: value.into(),
        }
    }

    #[must_use]
    pub fn fixed(value: i64) -> Self {
        Self {
            type_name: "FIXED",
            value: value.to_string(),
        }
    }
}

/// Quote a Snowflake identifier with double quotes, preserving case and escaping `"` as `""`.
///
/// Rejects NUL bytes.
pub fn quote_ident(ident: &str) -> Result<String, PlannerError> {
    if ident.is_empty() {
        return Err(PlannerError::EmptyIdentifier);
    }
    if ident.contains('\0') {
        return Err(PlannerError::InvalidIdentifier(ident.to_owned()));
    }
    let escaped = ident.replace('"', "\"\"");
    Ok(format!("\"{escaped}\""))
}

/// Quote a three-part Snowflake table name: `"DB"."SCHEMA"."TABLE"`.
pub fn qualified_table(database: &str, schema: &str, table: &str) -> Result<String, PlannerError> {
    Ok(format!(
        "{}.{}.{}",
        quote_ident(database)?,
        quote_ident(schema)?,
        quote_ident(table)?
    ))
}

/// Errors from the Snowflake SQL planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlannerError {
    EmptyIdentifier,
    InvalidIdentifier(String),
}

impl std::fmt::Display for PlannerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyIdentifier => write!(f, "Snowflake identifier must not be empty"),
            Self::InvalidIdentifier(id) => write!(f, "invalid Snowflake identifier: {id}"),
        }
    }
}

impl std::error::Error for PlannerError {}

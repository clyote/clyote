//! `env:NAME` references: a value read at access time from the process environment, else from
//! the project's `.env` when that file is read at all (`super::dotenv`).
//!
//! Environment values are not versioned. Every read reports the version `env:NAME@1`, so a
//! change to the variable between attempts of one run is not detected.

use super::{SecretSyntax, dotenv};
use crate::execution::{ExecutionError, SecretValue};
use std::time::Duration;

const PREFIX: &str = "env:";
const RESOLVED_SUFFIX: &str = "@1";
const MAX_NAME_BYTES: usize = 128;
const MAX_VALUE_BYTES: usize = 65_536;

/// Variables that hold a serve bearer token or its digest. A document must never read them
/// through `env:`: the one who writes a Pipeline, Source or Destination is not the one who holds
/// the token.
pub const RESERVED_VARIABLES: [&str; 4] = [
    crate::product::env::SERVE_AUTH_TOKEN,
    crate::product::env::SERVE_AUTH_TOKEN_SHA256,
    crate::product::env::SERVE_AUTH_PREVIOUS_TOKEN,
    crate::product::env::SERVE_AUTH_PREVIOUS_TOKEN_SHA256,
];

/// Whether `text` is `env:NAME` or `env:NAME@1` with a `NAME` that holds a serve token. The
/// comparison ignores ASCII case, because Windows treats variable names that way.
pub fn names_reserved_variable(text: &str) -> bool {
    named_variable(text).is_some_and(|name| {
        RESERVED_VARIABLES
            .iter()
            .any(|reserved| reserved.eq_ignore_ascii_case(name))
    })
}

/// What `reference` names after `env:`, without the `@1` of its resolved form: `env:NAME` and
/// `env:NAME@1` name one variable. It is not checked to be a well-formed name. `None` for a
/// reference of another kind. Whatever compares variable names compares this.
#[must_use]
pub fn named_variable(reference: &str) -> Option<&str> {
    let name = reference.strip_prefix(PREFIX)?;
    Some(name.strip_suffix(RESOLVED_SUFFIX).unwrap_or(name))
}

/// The variable name in `env:NAME`, or `None` when the name is not well-formed:
/// `[A-Za-z_][A-Za-z0-9_]{0,127}`, or when it names a reserved serve-token variable.
fn name_of(reference: &str) -> Option<&str> {
    let name = reference.strip_prefix(PREFIX)?;
    let mut bytes = name.bytes();
    let first = bytes.next()?;
    let well_formed = (first.is_ascii_alphabetic() || first == b'_')
        && name.len() <= MAX_NAME_BYTES
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    (well_formed && !names_reserved_variable(reference)).then_some(name)
}

/// The variable name in `env:NAME` or in its resolved form `env:NAME@1`.
fn variable_of(text: &str) -> Option<&str> {
    name_of(text).or_else(|| name_of(text.strip_suffix(RESOLVED_SUFFIX)?))
}

/// The value of the variable `name`: the process's, which wins even when empty, else the one of
/// the project's `.env`. A process that `clyote mcp` started reads only the names it was given
/// (`--secret-env`), whatever else is in its environment: an agent writes both the name and the
/// address the value is sent to.
fn value_of(name: &str) -> Option<std::ffi::OsString> {
    let withheld = std::env::var_os(crate::product::env::DOTENV_NAMES)
        .is_some_and(|names| !names.to_string_lossy().split(',').any(|each| each == name));
    if withheld {
        return None;
    }
    std::env::var_os(name).or_else(|| dotenv::value(name).map(Into::into))
}

/// Reads `env:NAME` references.
#[derive(Clone, Copy, Debug, Default)]
pub struct EnvSecrets;

impl EnvSecrets {
    /// Whether this backend owns `reference`. A malformed `env:` reference is owned here too,
    /// so it is refused here instead of reaching another backend.
    pub fn handles(reference: &str) -> bool {
        reference.starts_with(PREFIX)
    }

    /// Whether the variable `reference` names holds a value now. The value is not copied, kept or
    /// returned: this answers readiness, and an unset, malformed or blank reference is `false`.
    pub fn is_set(reference: &str) -> bool {
        name_of(reference).is_some_and(|name| {
            value_of(name).is_some_and(|value| !value.to_string_lossy().trim().is_empty())
        })
    }

    /// Read the variable named by `reference`, `env:NAME` or the resolved form `env:NAME@1` that a
    /// run records and reads again. A zero `timeout` is a deadline failure. A missing,
    /// empty, non-Unicode or oversized value is a secret failure, and so is one of only spaces
    /// and line breaks.
    pub fn access(
        &self,
        reference: &str,
        timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let name = variable_of(reference).ok_or(ExecutionError::Secret)?;
        let value = value_of(name)
            .and_then(|value| value.into_string().ok())
            .ok_or(ExecutionError::Secret)?;
        if value.trim().is_empty() || value.len() > MAX_VALUE_BYTES {
            return Err(ExecutionError::Secret);
        }
        // Said by the surface, as a name alone: see `dotenv::unsaid`.
        if std::env::var_os(name).is_none() {
            dotenv::took(name);
        }
        Ok(SecretValue {
            version: format!("{PREFIX}{name}{RESOLVED_SUFFIX}"),
            value,
        })
    }
}

/// The syntax of `env:NAME` and of its resolved form `env:NAME@1`. A pin never names an
/// explicit version here, because environment values are not versioned.
#[derive(Clone, Copy, Debug, Default)]
pub struct EnvSyntax;

impl SecretSyntax for EnvSyntax {
    fn name(&self) -> &'static str {
        "env"
    }

    fn parses(&self, text: &str) -> bool {
        variable_of(text).is_some()
    }

    fn is_pinned(&self, _reference: &str) -> bool {
        false
    }

    fn check_pin(&self, reference: &str, resolved: &str) -> bool {
        variable_of(reference)
            .is_some_and(|name| resolved == format!("{PREFIX}{name}{RESOLVED_SUFFIX}"))
    }

    fn secret_of(&self, reference: &str) -> String {
        reference.to_owned()
    }

    fn latest(&self, reference: &str) -> String {
        reference.to_owned()
    }

    fn stand_in_pin(&self, reference: &str) -> String {
        variable_of(reference).map_or_else(
            || reference.to_owned(),
            |name| format!("{PREFIX}{name}{RESOLVED_SUFFIX}"),
        )
    }
}

#[cfg(test)]
#[path = "../../tests/unit/secrets/env/tests.rs"]
mod tests;

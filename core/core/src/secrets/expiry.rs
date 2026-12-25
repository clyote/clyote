//! A secret that says when it expires: a block of `from` and `expires_on` in place of the one
//! line. The date is a notice only: nothing is refused for it, and the run still tries.
//!
//! The loader replaces each block by its reference ([`lift`]), so nothing that reads a Pipeline
//! knows the block. What the blocks said is read from the file again ([`of_file`]).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use chrono::NaiveDate;
use serde_json::Value;

use crate::diagnostics::{Diagnostic, diagnostic};
use crate::product::env::TEST_TODAY;
use crate::transform::Tool;

/// The notice starts this many days before the date, where no `settings.yaml` says another number.
pub const NOTICE_DAYS: i64 = 14;

const FROM: &str = "from";
const EXPIRES_ON: &str = "expires_on";

/// The references whose date has come in a Pipeline this process loaded.
static PAST: Mutex<BTreeMap<String, NaiveDate>> = Mutex::new(BTreeMap::new());

/// One secret of a Pipeline that says when it expires.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Expiring {
    /// `source`, `destination`, or `transform.ID` and `enrich.ID` for the destination of a stage.
    pub owner: String,
    /// The name the secret has under `secrets`.
    pub name: String,
    pub reference: String,
    pub expires_on: NaiveDate,
}

impl Expiring {
    /// Days from `today` to the date: zero on the date, negative after it.
    #[must_use]
    pub fn days_left(&self, today: NaiveDate) -> i64 {
        (self.expires_on - today).num_days()
    }

    /// What a person reads: `api_key expires in 9 days`. `None` while the date is farther than
    /// `ahead` days.
    #[must_use]
    pub fn notice(&self, today: NaiveDate, ahead: i64) -> Option<String> {
        let left = self.days_left(today);
        if left > ahead {
            return None;
        }
        let secret = match self.owner.as_str() {
            "source" => self.name.clone(),
            "destination" => format!("destination {}", self.name),
            stage => format!("{} of {stage}", self.name),
        };
        Some(match left {
            1 => format!("{secret} expires in 1 day"),
            0 => format!("{secret} expires today"),
            -1 => format!("{secret} expired 1 day ago"),
            past if past < 0 => format!("{secret} expired {} days ago", -past),
            days => format!("{secret} expires in {days} days"),
        })
    }
}

/// The day it is, in UTC. A debug build takes `CLYOTE_TEST_TODAY` instead, so a test can choose it.
#[must_use]
pub fn today() -> NaiveDate {
    if cfg!(debug_assertions)
        && let Some(set) = std::env::var(TEST_TODAY).ok().as_deref().and_then(date)
    {
        return set;
    }
    chrono::Utc::now().date_naive()
}

/// `YYYY-MM-DD` and no other writing of a date.
#[must_use]
pub fn date(text: &str) -> Option<NaiveDate> {
    let shaped = text.len() == 10
        && text.bytes().enumerate().all(|(at, byte)| match at {
            4 | 7 => byte == b'-',
            _ => byte.is_ascii_digit(),
        });
    shaped
        .then(|| NaiveDate::parse_from_str(text, "%Y-%m-%d").ok())
        .flatten()
}

/// The date of `reference`, when it has come.
pub(crate) fn past(reference: &str) -> Option<NaiveDate> {
    PAST.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(reference)
        .copied()
}

/// What the blocks of the Pipeline at `path` say. A file that cannot be read says nothing here:
/// the command that loads it reports why.
#[must_use]
pub fn of_file(path: &Path) -> Vec<Expiring> {
    let Ok(bytes) = crate::document::read_config_file(path, "pipeline") else {
        return Vec::new();
    };
    let Ok(mut value) = crate::document::parse_as_written(&bytes, "pipeline", path) else {
        return Vec::new();
    };
    let Ok(under_extract) = crate::documents::lift_extract(&mut value) else {
        return Vec::new();
    };
    lift(&mut value, under_extract).unwrap_or_default()
}

/// Replace each block of `from` and `expires_on` among the secrets of a Pipeline by the reference
/// it names, and return what the blocks said.
pub(crate) fn lift(pipeline: &mut Value, under_extract: bool) -> Result<Vec<Expiring>, Diagnostic> {
    let mut found = Vec::new();
    let prefix = if under_extract { "/extract" } else { "" };
    for side in ["source", "destination"] {
        if let Some(secrets) = pipeline.pointer_mut(&format!("/{side}/secrets")) {
            lift_map(
                secrets,
                side,
                &format!("{prefix}/{side}/secrets"),
                &mut found,
            )?;
        }
    }
    for tool in Tool::ALL {
        let Some(stages) = pipeline.get_mut(tool.key()).and_then(Value::as_object_mut) else {
            continue;
        };
        for (id, stage) in stages {
            let Some(secrets) = stage.pointer_mut("/destination/secrets") else {
                continue;
            };
            let owner = format!("{}.{id}", tool.key());
            let pointer = format!("/{}/{id}/destination/secrets", tool.key());
            lift_map(secrets, &owner, &pointer, &mut found)?;
        }
    }
    if !found.is_empty() {
        let today = today();
        let mut past = PAST.lock().unwrap_or_else(PoisonError::into_inner);
        for secret in &found {
            if secret.days_left(today) <= 0 {
                past.insert(secret.reference.clone(), secret.expires_on);
            } else {
                past.remove(&secret.reference);
            }
        }
    }
    Ok(found)
}

fn lift_map(
    secrets: &mut Value,
    owner: &str,
    pointer: &str,
    found: &mut Vec<Expiring>,
) -> Result<(), Diagnostic> {
    let Some(map) = secrets.as_object_mut() else {
        return Ok(());
    };
    for (name, value) in map {
        let Some(block) = value
            .as_object()
            .filter(|block| block.contains_key(FROM) || block.contains_key(EXPIRES_ON))
        else {
            continue;
        };
        let text = |key: &str| block.get(key).and_then(Value::as_str);
        let (Some(reference), Some(expires_on), 2) = (
            text(FROM).map(str::to_owned),
            text(EXPIRES_ON).and_then(date),
            block.len(),
        ) else {
            return Err(diagnostic(
                "CLY-SECRET-REFERENCE-INVALID",
                "pipeline",
                format!("{pointer}/{}", name.replace('~', "~0").replace('/', "~1")),
                "A secret with an expiry is a block of `from`, its reference, and `expires_on`, a date written \"YYYY-MM-DD\".",
            ));
        };
        found.push(Expiring {
            owner: owner.to_owned(),
            name: name.clone(),
            reference: reference.clone(),
            expires_on,
        });
        *value = Value::String(reference);
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/secrets/expiry/tests.rs"]
mod tests;

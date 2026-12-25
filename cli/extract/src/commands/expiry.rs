//! The notice of a secret whose `expires_on` is near or past: one `WARNING` event for each, which
//! a person reads as one line. It changes no exit code, and the command goes on.

use std::path::Path;

use clyote_core::product::event::SECRET_EXPIRING;
use clyote_core::secrets::expiry;
use serde_json::{Value, json};

/// Say it for each such secret of the Pipeline. A command calls this once for a Pipeline.
pub(crate) fn warn(pipeline: Option<&Path>) {
    let Ok(path) = super::selected_pipeline(pipeline) else {
        return;
    };
    for event in notices(&path) {
        clyote_runtime::log::emit(&event);
    }
}

fn notices(path: &Path) -> Vec<Value> {
    let secrets = expiry::of_file(path);
    if secrets.is_empty() {
        return Vec::new();
    }
    let document = clyote_core::read_document_value(path, "pipeline").unwrap_or_default();
    let today = expiry::today();
    let ahead = clyote_core::settings::of_pipeline(path)
        .ok()
        .flatten()
        .and_then(|settings| settings.expiry_notice_days())
        .map_or(expiry::NOTICE_DAYS, i64::from);
    secrets
        .iter()
        .filter_map(|secret| {
            let mut notice = secret.notice(today, ahead)?;
            // `validate` says this of several Pipelines, so each line names its own.
            if let Some(id) = document["id"].as_str() {
                notice = format!("{notice} (pipeline {id})");
            }
            Some(json!({
                "severity": "WARNING",
                "event": SECRET_EXPIRING,
                "pipeline_id": document["id"],
                "owner": secret.owner,
                "secret_name": secret.name,
                "expires_on": secret.expires_on.to_string(),
                "days_left": secret.days_left(today),
                "notice": notice,
            }))
        })
        .collect()
}

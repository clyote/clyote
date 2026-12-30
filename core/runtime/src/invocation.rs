//! Run identity derivation, `--max-runs` continuation policy, idempotency-key validation, and
//! pinned pipeline digest checking shared by `clyote` and `clyote-transform`.
use clyote_core::commit::{RunManifest, TerminalStatus};
use uuid::Uuid;

/// The logical ID of a run: a UUID v5 over the pipeline ID and the idempotency key, so a retry
/// under the same key finds the run it already made.
pub fn logical_run_id(pipeline_id: &str, idempotency_key: &str) -> String {
    Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!("clyote:pipeline:{pipeline_id}:invocation:{idempotency_key}").as_bytes(),
    )
    .to_string()
}

/// The idempotency key of the `run`th run (from 1): the base key for the first run, and
/// `<key>:<run>` for each subsequent run.
pub fn chained_idempotency_key(idempotency_key: &str, run: u32) -> String {
    if run == 1 {
        idempotency_key.to_owned()
    } else {
        format!("{idempotency_key}:{run}")
    }
}

/// The logical ID of the `run`th run (from 1) of a `--max-runs` chain: the idempotency key's ID
/// for the first, and one derived from it for subsequent runs so the same key retried later finds
/// every run of the chain it already made.
pub fn chained_run_id(pipeline_id: &str, idempotency_key: &str, run: u32) -> String {
    logical_run_id(pipeline_id, &chained_idempotency_key(idempotency_key, run))
}

/// Whether a `--max-runs` chain starts another run after the `runs`th: the last one succeeded
/// leaving windows for the next, the chain has runs left, and nothing asked it to stop.
pub fn runs_again(manifest: &RunManifest, runs: u32, max_runs: u32, cancelled: bool) -> bool {
    manifest.status == TerminalStatus::Succeeded
        && manifest.windows_remaining
        && runs < max_runs
        && !cancelled
}

/// Whether an idempotency key is accepted: 1 to 128 ASCII letters, digits, or `.`, `_`, `:`, `-`.
pub fn valid_idempotency_key(key: &str) -> bool {
    (1..=128).contains(&key.len())
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

/// The configuration SHA-256 digest pin the operator set via `CLYOTE_PIPELINE_CONFIG_SHA256`, if any.
pub fn configured_pipeline_digest() -> Option<String> {
    std::env::var(clyote_core::product::env::PIPELINE_CONFIG_SHA256).ok()
}

/// For a command that reads the Pipeline at `path` more than once: with a digest pinned, the bytes
/// that match it are the ones every later read gets, until the returned value is dropped. `Err`
/// for other bytes, with the message of `CLY-RUN-PIPELINE-CONFIG-MISMATCH`. A file that cannot be read is left to the loader, which says so.
///
/// `sample` is the folder of the sample the command reads, and the call comes before the sample is
/// opened: the pin names the file the person named, which is then only compared, as the sample's
/// own document takes its path. A document inside that folder is the sample's, not one to pin.
pub fn hold_pinned_pipeline(
    path: &std::path::Path,
    sample: Option<&std::path::Path>,
) -> Result<Option<clyote_core::candidate::Held>, String> {
    use clyote_core::candidate::resolved;
    if sample.is_some_and(|folder| resolved(path).starts_with(resolved(folder))) {
        return Ok(None);
    }
    let (Some(pin), Ok(bytes)) = (
        configured_pipeline_digest(),
        clyote_core::candidate::read(path),
    ) else {
        return Ok(None);
    };
    if !pipeline_digest_matches(&clyote_core::digest::sha256_hex(&bytes), Some(&pin)) {
        return Err(format!(
            "The Pipeline document is not the one {} names, so nothing was read.",
            clyote_core::product::env::PIPELINE_CONFIG_SHA256
        ));
    }
    Ok(sample
        .is_none()
        .then(|| clyote_core::candidate::hold([(path.to_path_buf(), bytes)])))
}

/// Whether the Pipeline document's digest matches the pinned one, or no pin is set.
pub fn pipeline_digest_matches(actual: &str, expected: Option<&str>) -> bool {
    expected.is_none_or(|expected| {
        expected.len() == 64
            && expected.bytes().all(|byte| byte.is_ascii_hexdigit())
            && actual.eq_ignore_ascii_case(expected)
    })
}

#[cfg(test)]
#[path = "../tests/unit/invocation/tests.rs"]
mod tests;

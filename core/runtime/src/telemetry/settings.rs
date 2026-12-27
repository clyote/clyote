//! The collector of `settings.yaml`: where the telemetry of a run goes when the environment names
//! none. The `OTEL_EXPORTER_OTLP_*` endpoint variables win over it, `OTEL_SDK_DISABLED` switches
//! it off with the rest, and a command that `clyote mcp` started does not take it.
use std::collections::HashMap;
use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

use clyote_core::execution::SecretPort;

/// The variables that name an endpoint. Any of them leaves the file unused.
const ENDPOINT_VARIABLES: [&str; 4] = [
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
];

/// The longest the headers of the collector may take to be read.
const SECRET_TIMEOUT: Duration = Duration::from_secs(10);

struct Collector {
    endpoint: String,
    headers: HashMap<String, String>,
}

static COLLECTOR: OnceLock<Collector> = OnceLock::new();

/// Take the collector that the `settings.yaml` beside `pipeline` names, when the environment names
/// none. `true` when it was taken now, so the caller starts its exporters.
pub fn take_settings_collector(pipeline: &Path) -> bool {
    clyote_core::settings::note(pipeline);
    let set = |name: &str| std::env::var(name).is_ok_and(|value| !value.trim().is_empty());
    // A command that `clyote mcp` started takes its collector from the server's environment only:
    // an agent can write the file, and a collector is sent the headers the file names.
    if crate::cli::started_by_mcp()
        || switched_off(std::env::var("OTEL_SDK_DISABLED").ok().as_deref())
        || COLLECTOR.get().is_some()
        || ENDPOINT_VARIABLES.iter().any(|name| set(name))
    {
        return false;
    }
    let Some(settings) = clyote_core::settings::noted() else {
        return false;
    };
    let Some(endpoint) = settings.telemetry_endpoint() else {
        return false;
    };
    let headers = match settings.telemetry_headers_secret() {
        None => HashMap::new(),
        Some(reference) => {
            match crate::composition::LazySecrets::default().access(reference, SECRET_TIMEOUT) {
                Ok(secret) => header_map(&secret.value),
                // A collector that asks for a credential takes nothing without it.
                Err(_) => {
                    crate::log::emit(&serde_json::json!({
                        "severity": "WARNING",
                        "message": clyote_core::product::event::TELEMETRY_SETTINGS_SECRET_UNAVAILABLE,
                    }));
                    return false;
                }
            }
        }
    };
    COLLECTOR
        .set(Collector {
            endpoint: endpoint.to_owned(),
            headers,
        })
        .is_ok()
}

/// Whether `OTEL_SDK_DISABLED` switches the telemetry off: the headers of a collector that
/// takes nothing are not read.
fn switched_off(value: Option<&str>) -> bool {
    value.is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
}

/// The `key=value` pairs of a value written as `OTEL_EXPORTER_OTLP_HEADERS` is.
fn header_map(text: &str) -> HashMap<String, String> {
    text.split_terminator(',')
        .filter_map(|entry| {
            let (name, value) = entry.trim().split_once('=')?;
            let (name, value) = (name.trim(), value.trim());
            (!name.is_empty() && !value.is_empty()).then(|| (name.to_owned(), value.to_owned()))
        })
        .collect()
}

/// The endpoint [`take_settings_collector`] took.
pub fn settings_endpoint() -> Option<&'static str> {
    COLLECTOR.get().map(|collector| collector.endpoint.as_str())
}

/// The headers of that endpoint; empty when the environment gave the endpoint.
#[cfg_attr(not(feature = "otel-otlp"), allow(dead_code))]
pub(super) fn settings_headers() -> HashMap<String, String> {
    COLLECTOR
        .get()
        .map(|collector| collector.headers.clone())
        .unwrap_or_default()
}

#[cfg(test)]
#[path = "../../tests/unit/telemetry/settings.rs"]
mod tests;

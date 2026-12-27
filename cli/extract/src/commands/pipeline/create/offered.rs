//! The streams a source offers to a Pipeline: those it declares or was found to have, and those
//! named for a source type that lists none without being read.
use super::{Offered, Problem};

/// The streams a built-in source kind offers: the ones named, each able to run in either mode.
pub(super) fn named_streams(requests: &[String]) -> Result<Vec<Offered>, Vec<Problem>> {
    if requests.is_empty() {
        return Err(vec![Problem::new(
            "CLY-PIPELINE-STREAM-INVALID",
            "pipeline",
            "/extract/streams",
            "This source type lists its streams only by reading the source: name each one with --stream.",
        )]);
    }
    Ok(requests
        .iter()
        .map(|request| {
            let name = match request.rsplit_once(':') {
                Some((name, "full_refresh" | "incremental")) => name,
                _ => request.as_str(),
            };
            let (namespace, bare) = match name.split_once('/') {
                Some((namespace, bare)) => (Some(namespace.to_owned()), bare),
                None => (None, name),
            };
            Offered {
                name: bare.to_owned(),
                namespace,
                modes: vec!["full_refresh".to_owned(), "incremental".to_owned()],
            }
        })
        .collect())
}

pub(super) fn offered_streams(
    streams: &[clyote_core::execution::DiscoveredStream],
) -> Result<Vec<Offered>, String> {
    let value = serde_json::to_value(streams).map_err(|_| "could not read static streams")?;
    let streams = value.as_array().expect("streams serialize as a list");
    if streams.is_empty() {
        return Err("the manifest declares no static streams".into());
    }
    streams
        .iter()
        .map(|stream| {
            Ok(Offered {
                name: stream["name"]
                    .as_str()
                    .ok_or("stream has no name")?
                    .to_owned(),
                namespace: stream["namespace"].as_str().map(str::to_owned),
                modes: stream["supported_sync_modes"]
                    .as_array()
                    .ok_or("stream has no modes")?
                    .iter()
                    .filter_map(|mode| mode.as_str().map(str::to_owned))
                    .collect(),
            })
        })
        .collect()
}

//! The destinations of this build (`list destinations`, `show destination`) and the check of the one
//! a pipeline names, which `check` runs.
use clyote_core::destinations::Access;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::outln;
use clyote_runtime::table;
use std::process::ExitCode;

/// `clyote list destinations`.
pub(crate) fn list_command(json: bool) -> ExitCode {
    finish(list(json))
}

/// `clyote show destination ID`.
pub(crate) fn describe_command(id: &str, json: bool) -> ExitCode {
    finish(describe(id, json))
}

fn finish(result: Result<(), String>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(line) => {
            eprint!("{}", clyote_core::diagnostic_stderr_text_of_lines(&line));
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The stability the manifest of `entry` declares, `stable` or `experimental`. A manifest that
/// declares none reads as `experimental`: the schema requires the field, so this is a defect of the
/// build, and the safe word is the one that does not promise.
fn stability_of(entry: &clyote_core::destinations::CatalogEntry) -> &'static str {
    match entry
        .manifest
        .get("stability")
        .and_then(serde_json::Value::as_str)
    {
        Some("stable") => "stable",
        _ => "experimental",
    }
}

/// Whether this build can run the destination type, and the Cargo feature to rebuild with when it
/// cannot (`None` when no feature provides it).
pub(crate) fn availability(destination_type: &str) -> (bool, Option<String>) {
    if clyote_core::destinations::registered(destination_type).is_some() {
        return (true, None);
    }
    let feature = clyote_core::destinations::not_compiled(destination_type).and_then(|message| {
        let mut parts = message.split('`');
        parts.next()?;
        parts.next().map(str::to_owned)
    });
    (false, feature)
}

fn list(json: bool) -> Result<(), String> {
    let entries: Vec<_> = clyote_core::destinations::catalog_ids()
        .into_iter()
        .filter_map(clyote_core::destinations::catalog_entry)
        .collect();
    if json {
        let destinations: Vec<serde_json::Value> = entries
            .iter()
            .map(|entry| {
                let (available, feature) = availability(&entry.connector);
                let mut item = serde_json::json!({
                    "id": entry.id,
                    "destination_type": entry.connector,
                    "available": available,
                    "stability": stability_of(entry),
                });
                if let Some(feature) = feature {
                    item["feature"] = serde_json::json!(feature);
                }
                item
            })
            .collect();
        clyote_runtime::result::print_line(
            &serde_json::to_string_pretty(
                &serde_json::json!({"schema_version": 1, "destinations": destinations}),
            )
            .expect("a destination list serializes"),
        );
        return Ok(());
    }
    let rows = entries
        .iter()
        .map(|entry| {
            let (available, feature) = availability(&entry.connector);
            let state = match (available, feature) {
                (true, _) => "yes".to_owned(),
                (false, Some(feature)) => format!("no (cargo feature {feature})"),
                (false, None) => "no".to_owned(),
            };
            vec![
                entry.id.to_string(),
                entry.connector.to_string(),
                state,
                stability_of(entry).to_string(),
            ]
        })
        .collect();
    for line in table::listing(
        &["ID", "DESTINATION TYPE", "AVAILABLE", "STABILITY"],
        rows,
        table::at_terminal(),
    ) {
        clyote_runtime::result::print_line(&line);
    }
    Ok(())
}

fn describe(id: &str, json: bool) -> Result<(), String> {
    use super::values::{Role, text_of, values_of};
    let entry = clyote_core::destinations::catalog_entry(id).ok_or_else(|| {
        clyote_core::diagnostic_text_line(
            "CLY-MANIFEST-NOT-FOUND",
            "destination",
            &format!(
                "No destination has this id. The destinations of this build are: {}.",
                clyote_core::destinations::catalog_ids().join(", ")
            ),
            "",
        )
    })?;
    let schema = entry
        .manifest
        .get("config_schema")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let values = values_of(&schema, Role::Destination);
    let (available, feature) = availability(&entry.connector);
    let list = |key: &str| {
        entry
            .manifest
            .get(key)
            .cloned()
            .unwrap_or(serde_json::json!([]))
    };
    let flag = |key: &str| {
        entry
            .manifest
            .get(key)
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    };
    if json {
        let mut described = serde_json::json!({
            "schema_version": 1,
            "role": "destination",
            "id": entry.id,
            "destination_type": entry.connector,
            "available": available,
            "stability": stability_of(&entry),
            "write_modes": list("write_modes"),
            "formats": list("formats"),
            "dual_source": flag("dual_source"),
            "cdc_supported": flag("cdc_supported"),
            "schema_drift": entry.manifest.get("schema_drift").cloned().unwrap_or(serde_json::Value::Null),
            "record_as": entry.manifest.get("record_as").cloned().unwrap_or(serde_json::Value::Null),
            "values": values.iter().map(|value| value.to_json()).collect::<Vec<_>>(),
        });
        if let Some(feature) = feature {
            described["feature"] = serde_json::json!(feature);
        }
        // The schema of the Destination document, for a validator or an agent that checks a
        // document before writing it; only a destination this build compiles has one.
        if let Some(specification) = clyote_core::destinations::specification(&entry.connector) {
            described["specification"] = specification;
        }
        outln!(
            "{}",
            serde_json::to_string_pretty(&described).expect("a destination description serializes")
        );
        return Ok(());
    }
    let words = |key: &str| {
        list(key)
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    };
    outln!(
        "destination {} (type {}, {})",
        entry.id,
        entry.connector,
        match (available, &feature) {
            (true, _) => "available".to_owned(),
            (false, Some(feature)) => format!("not available: cargo feature {feature}"),
            (false, None) => "not available".to_owned(),
        }
    );
    outln!("\nstability: {}", stability_of(&entry));
    outln!("write modes: {}", words("write_modes"));
    outln!("formats: {}", words("formats"));
    outln!("dual source: {}", flag("dual_source"));
    outln!("cdc supported: {}", flag("cdc_supported"));
    outln!("\nvalues:");
    if values.is_empty() {
        outln!("  none: the manifest asks for no value");
    }
    for value in &values {
        let text = text_of(value);
        clyote_runtime::result::print_line(text.strip_suffix('\n').unwrap_or(&text));
    }
    Ok(())
}

/// The destinations a check asked nothing, because their type has no access check: `None` is the
/// Pipeline's own, `Some` the one of a stage.
pub(crate) type NotChecked = Vec<Option<String>>;

/// Check access to the destination of a Pipeline. The Pipeline is loaded as `validate` loads
/// it, so its values are checked against both manifests before the adapter is asked; the adapter
/// then checks the merged destination and publishes nothing. A destination type with no check is
/// not a failure: it is named in the answer.
pub(crate) fn check_destination(
    pipeline: Option<&std::path::Path>,
    timeout: std::time::Duration,
) -> Result<NotChecked, String> {
    if timeout.is_zero() {
        return Err("CLY-DESTINATION-CHECK-DEADLINE".to_owned());
    }
    let loaded = super::load_pipeline(pipeline)
        .map_err(|failure| failure.to_string().trim_end().to_owned())?;
    let destination: serde_json::Value = serde_json::from_slice(&loaded.destination_bytes)
        .map_err(|_| "CLY-DESTINATION-CONFIG-INVALID".to_owned())?;
    // The access check writes nothing and reads no control record, so a destination with no place
    // for them would be called reachable and then refused by the run.
    if clyote_core::destinations::control_place_missing(
        &loaded.destination_type,
        &loaded.destination_bytes,
        std::env::var(clyote_core::product::env::CONTROL_BUCKET)
            .ok()
            .as_deref(),
    ) {
        return Err(clyote_core::ValidationFailure(vec![clyote_core::diagnostic(
            clyote_core::destinations::CONTROL_PLACE_REQUIRED,
            "pipeline",
            "/destination",
            "This destination holds rows only and no place for the control records is given.",
        )])
        .to_string()
        .trim_end()
        .to_owned());
    }
    let mut not_checked = NotChecked::new();
    if reach(pipeline, &loaded.destination_type, destination, timeout)? == Access::NotChecked {
        not_checked.push(None);
    }
    let path = super::selected_pipeline(pipeline)
        .map_err(|failure| failure.to_string().trim_end().to_owned())?;
    for (stage, destination_type, values) in stage_destinations(&path) {
        let access = reach(Some(&path), &destination_type, values, timeout)
            .map_err(|code| format!("{code}: the destination of stage {stage}"))?;
        if access == Access::NotChecked {
            not_checked.push(Some(stage));
        }
    }
    Ok(not_checked)
}

/// The destinations the stages of the Pipeline at `path` name for themselves: each stage's id, the
/// type of its destination and the values of it. The load of the Pipeline has checked them; a file
/// that cannot be read names none.
fn stage_destinations(path: &std::path::Path) -> Vec<(String, String, serde_json::Value)> {
    use clyote_core::transform::{Tool, stages};
    let Ok(document) = clyote_core::read_document_value(path, "pipeline") else {
        return Vec::new();
    };
    Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(&document, tool))
        .filter_map(|stage| {
            let block = stage.value.get("destination")?;
            let manifest = block.get("manifest")?.as_str()?;
            let destination_type = clyote_core::destinations::catalog_entry(manifest)
                .map_or_else(|| manifest.to_owned(), |entry| entry.connector);
            let mut values = serde_json::Map::new();
            for map in ["config", "secrets"] {
                if let Some(written) = block.get(map).and_then(serde_json::Value::as_object) {
                    values.extend(written.clone());
                }
            }
            values.insert("type".to_owned(), destination_type.clone().into());
            Some((
                stage.id.to_owned(),
                destination_type,
                serde_json::Value::Object(values),
            ))
        })
        .collect()
}

/// Reaches the destination of the type `destination_type` with the values `destination`, which the
/// Pipeline at `pipeline` names, writing nothing.
fn reach(
    pipeline: Option<&std::path::Path>,
    destination_type: &str,
    mut destination: serde_json::Value,
    timeout: std::time::Duration,
) -> Result<Access, String> {
    // A relative setting, such as the `path` of a local directory, binds to the Pipeline's
    // directory, as the load of a run binds it.
    if let Some(registered) = clyote_core::destinations::registered(destination_type) {
        let document = super::selected_pipeline(pipeline)
            .map_err(|failure| failure.to_string().trim_end().to_owned())?;
        // A stage's local destination without a `path` takes the one the load gives it.
        if let Ok(written) = clyote_core::read_document_value(&document, "pipeline")
            && let Some(id) = written.get("id").and_then(serde_json::Value::as_str)
        {
            registered
                .contract
                .default_settings(id, Some(&document), &mut destination);
        }
        registered
            .contract
            .resolve_document(&document, &mut destination)
            .map_err(|_| "CLY-DESTINATION-CONFIG-INVALID".to_owned())?;
    }
    let runtime = clyote_core::destinations::runtime(destination_type)
        .ok_or_else(|| "CLY-DESTINATION-TYPE-UNAVAILABLE".to_owned())?;
    // Built only when the runtime asks for it; a runtime that needs no secrets never builds it.
    let secrets = || -> Result<Box<dyn clyote_core::execution::SecretBackend>, &'static str> {
        super::composition::secrets()
            .map(|secrets| Box::new(secrets) as _)
            .map_err(|_| "CLY-SECRET-BACKEND-UNAVAILABLE")
    };
    runtime
        .check(&destination, &secrets, timeout)
        .map_err(str::to_owned)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/destination/tests.rs"]
mod tests;

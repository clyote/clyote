//! The `output.schema` of a new Pipeline whose destination takes one schema for every stream (it
//! has no `stream_schemas`) while the manifest does not declare the same one for each chosen
//! stream: every column of every stream. A column a stream does not have stays null in its rows.
use super::super::Problem;
use clyote_core::documents::shared_output_schema;
use serde_json::Value;

/// The schema to write for `destination`, when the loader cannot take it from the manifest.
/// `declared` is what the manifest says of each chosen stream.
pub(super) fn for_destination(
    destination: &str,
    declared: &[Option<&Value>],
) -> Result<Option<Value>, Vec<Problem>> {
    let takes_one = clyote_core::destinations::registered(destination)
        .is_some_and(|found| !found.contract.allowed_fields().contains(&"stream_schemas"));
    if !takes_one {
        return Ok(None);
    }
    shared_output_schema(declared).map_err(|column| {
        vec![Problem::new(
            "CLY-DESTINATION-SCHEMA-INCOMPATIBLE",
            "pipeline",
            "/extract/streams",
            format!(
                "The streams give column `{column}` types one column cannot hold, and this destination takes one schema: choose with --stream."
            ),
        )]
    })
}

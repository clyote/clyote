//! The refusal of a load for a Pipeline that has no destination, with the command that gives it one.
use super::*;

/// A Pipeline without a `destination` block is read, discovered, checked and sampled; a load
/// that compiles what the destination writes needs the block.
pub(super) fn require_destination(merged: &Merged) -> Result<(), ValidationFailure> {
    if merged.has_destination {
        return Ok(());
    }
    let cli = crate::product::binary::CLI;
    let pipeline = merged.pipeline["id"].as_str().unwrap_or("<name>");
    let source = manifest_name(&merged.source_path).unwrap_or("<source>");
    let generic = "This command writes to or reads from a destination, and the Pipeline has no destination block. Add a `destination` block; list streams, sample and check need none.";
    let message = crate::dynamic_message(
        format!(
            "This command writes to or reads from a destination, and the Pipeline has no destination block. Add one with `{cli} create pipeline {pipeline} --source {source} --destination duckdb --yes --force`, which writes the Pipeline file again; list streams, sample and check need none."
        ),
        generic,
    );
    let missing = ValidationFailure(vec![diagnostic(
        "CLY-PIPELINE-DESTINATION-REQUIRED",
        "pipeline",
        "/destination",
        message,
    )]);
    Err(written::authored(missing, merged.under_extract))
}

/// The id of the manifest at `path`: the folder that holds it, or the one above for a published
/// version.
fn manifest_name(path: &Path) -> Option<&str> {
    let folder = path.parent()?;
    let above = folder.parent()?;
    let published = above.parent().and_then(Path::file_name)
        == Some(std::ffi::OsStr::new(crate::official::FOLDER));
    if published { above } else { folder }.file_name()?.to_str()
}

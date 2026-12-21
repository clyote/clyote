//! `clyote manifest import`: derive a draft Clyote manifest from an OpenAPI 3 document.
use clyote_core::product::binary::CLI;
use std::path::{Path, PathBuf};

#[derive(Clone, clap::ValueEnum)]
enum ImportFormat {
    // An OpenAPI 3 document: a draft manifest of its GET operations, derived offline.
    Openapi,
}

#[derive(clap::Args)]
pub(crate) struct ImportArgs {
    /// Format of the input.
    #[arg(long, value_enum)]
    from: ImportFormat,
    /// Path to the file to convert.
    input: PathBuf,
    /// The `id` of the manifest written: a lowercase letter, then lowercase letters, digits,
    /// hyphens or underscores, at most 64 characters. Defaults to the name of the input file, or
    /// to the name of its directory when the file is named `manifest`.
    #[arg(long, value_parser = manifest_id)]
    id: Option<String>,
    /// Write the manifest YAML to this path instead of stdout.
    #[arg(short = 'o', long, visible_alias = "output")]
    out: Option<PathBuf>,
    /// Emit a JSON report to stderr, keeping stdout available for YAML.
    #[arg(long)]
    report_json: bool,
}

/// Accepts a manifest `id` as the manifest schema defines it.
fn manifest_id(value: &str) -> Result<String, String> {
    let mut characters = value.chars();
    let valid = value.len() <= 64
        && characters.next().is_some_and(|c| c.is_ascii_lowercase())
        && characters
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'));
    if valid {
        Ok(value.to_owned())
    } else {
        Err("a manifest id is a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters".to_owned())
    }
}

pub(super) fn run(args: ImportArgs) -> Result<(), String> {
    let report = |message: String| report_error(&args, message);
    match args.from {
        ImportFormat::Openapi => import_openapi(&args).map_err(report),
    }
}

fn report_error(args: &ImportArgs, message: String) -> String {
    if args.report_json {
        serde_json::json!({"status": "error", "message": message}).to_string()
    } else {
        message
    }
}

/// Derive a draft manifest from an OpenAPI 3 document, offline. What the draft could not carry over
/// goes to stderr, one `openapi gap:` line each, so stdout stays the manifest.
fn import_openapi(args: &ImportArgs) -> Result<(), String> {
    let (id, bytes, gaps) = super::openapi::bootstrap_manifest(&args.input, args.id.as_deref())?;
    for gap in &gaps {
        eprintln!("openapi gap: {gap}");
    }
    let yaml = String::from_utf8(bytes).map_err(|_| "the draft manifest is not text".to_owned())?;
    super::write_or_print_manifest(&args.input, args.out.as_deref(), false, &yaml)?;
    if args.report_json {
        eprintln!(
            "{}",
            serde_json::json!({"status": "ok", "id": id, "gaps": gaps.len()})
        );
    } else {
        eprintln!("{}", next_step(args.out.as_deref(), &id));
    }
    Ok(())
}

/// The last line of an import: the command that makes a Pipeline of the draft, and where the
/// draft has to be for it. The draft reads one page, so the line also says how to find the rest.
fn next_step(out: Option<&Path>, id: &str) -> String {
    let home = Path::new("manifests").join(id).join("manifest.yaml");
    let directory = out.filter(|path| path.ends_with(&home)).map(|path| {
        path.ancestors()
            .nth(3)
            .filter(|dir| !dir.as_os_str().is_empty() && *dir != Path::new("."))
    });
    let (save, dir) = match directory {
        Some(Some(dir)) => (String::new(), format!(" --dir {}", dir.display())),
        Some(None) => (String::new(), String::new()),
        None => (
            format!("save the draft as {}, then ", home.display()),
            String::new(),
        ),
    };
    format!(
        "Next: {save}run `{CLI} pipeline create --pipeline {id} --source {id}{dir} --interactive`. If the API answers in pages, then `{CLI} manifest detect-pagination --pipeline pipelines/{id}/pipeline.yaml --stream <stream> --write`."
    )
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/import/tests.rs"]
mod tests;

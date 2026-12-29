//! `clyote detect`: what a source does, found by asking it.
use std::process::ExitCode;

use super::manifest;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct DetectArgs {
    #[command(subcommand)]
    command: DetectCommand,
}

#[derive(clap::Subcommand)]
enum DetectCommand {
    /// Find how a stream pages with a few GET requests, and write it to the manifest.
    Pagination(PaginationVerb),
    /// Infer each stream's JSON Schema from a bounded sample and write it to the manifest.
    Schema(SchemaVerb),
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
struct PaginationVerb {
    #[command(subcommand)]
    kind: PaginationKind,
}

#[derive(clap::Subcommand)]
enum PaginationKind {
    /// Find how a source's stream pages with a few GET requests, and write it to its manifest.
    #[command(alias = "manifest")]
    Source(Box<manifest::detect_pagination::DetectPaginationArgs>),
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
struct SchemaVerb {
    #[command(subcommand)]
    kind: SchemaKind,
}

#[derive(clap::Subcommand)]
enum SchemaKind {
    /// Infer the JSON Schema of each stream of a source from a sample, and write it to its
    /// manifest.
    #[command(alias = "manifest")]
    Source(Box<manifest::infer_schema::InferSchemaArgs>),
}

pub(crate) fn run(args: DetectArgs, json: bool) -> ExitCode {
    match args.command {
        DetectCommand::Pagination(PaginationVerb {
            kind: PaginationKind::Source(args),
        }) => pagination(*args, json),
        DetectCommand::Schema(SchemaVerb {
            kind: SchemaKind::Source(args),
        }) => schema(*args, json),
    }
}

fn pagination(mut args: manifest::detect_pagination::DetectPaginationArgs, json: bool) -> ExitCode {
    if let Err(code) = args.subject.name_pipeline("detect pagination", json) {
        return code;
    }
    if !json {
        return manifest::finish(manifest::detect_pagination::run(args).map(manifest::say_written));
    }
    // The document says it all: no line of a step goes beside it.
    args.quiet = true;
    let (stream, plan) = (args.stream.clone(), args.plan);
    let mut said = manifest::Said::default();
    let result = manifest::detect_pagination::run_keeping(args, Some(&mut said));
    manifest::finish_json(result, &said, stream.as_deref(), plan, |before, after| {
        serde_json::json!({
            "pagination": after.get("pagination"),
            "added": before.get("pagination") != after.get("pagination"),
        })
    })
}

fn schema(mut args: manifest::infer_schema::InferSchemaArgs, json: bool) -> ExitCode {
    if let Err(code) = args.subject.name_pipeline("detect schema", json) {
        return code;
    }
    if !json {
        return manifest::finish(manifest::infer_schema::run(args).map(manifest::say_written));
    }
    // The document says it all: no line of a step goes beside it.
    args.quiet = true;
    let (stream, plan) = (args.stream.clone(), args.plan);
    let mut said = manifest::Said::default();
    let result = manifest::infer_schema::run_keeping(args, Some(&mut said));
    manifest::finish_json(result, &said, stream.as_deref(), plan, |before, after| {
        serde_json::json!({
            "fields": after["schema"]["properties"].as_object().map(serde_json::Map::len),
            "added": before.get("schema") != after.get("schema"),
        })
    })
}

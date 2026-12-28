//! `clyote infer`: what a source's records look like, read from a sample.
use std::process::ExitCode;

use super::manifest;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct InferArgs {
    #[command(subcommand)]
    command: InferCommand,
}

#[derive(clap::Subcommand)]
enum InferCommand {
    /// Infer each stream's JSON Schema from a bounded sample and write it to the manifest.
    Schema(SchemaVerb),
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

pub(crate) fn run(args: InferArgs, json: bool) -> ExitCode {
    let InferCommand::Schema(SchemaVerb {
        kind: SchemaKind::Source(args),
    }) = args.command;
    let mut args = *args;
    if let Err(code) = args.subject.name_pipeline("infer schema", json) {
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

//! The calls of `clyote run`, which may spend, and of `clyote reset state`: what each is told when
//! the typed confirmation is missing, and the digest the operator approves a spending run with.
use super::*;

/// `clyote run`. With `with_enrich` it spends, so it needs the typed confirmation: without it the
/// call is the plan, with the most the enrich stages may cost, and nothing runs. With it, the
/// operator must also have approved the Pipeline's digest before anything starts, and the run is
/// pinned to those bytes. The token limits are `clyote enrich`'s own, for every caller.
pub(super) fn run(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let asked = arguments.value("plan") == Some(&Value::Bool(true));
    let enrich = arguments.value("with_enrich") == Some(&Value::Bool(true));
    let pipeline_id = guard::pipeline_id(admitted.pipeline());
    let consent = format!(
        "{}:enrich",
        pipeline_id.as_deref().unwrap_or("<pipeline id>")
    );
    let unconfirmed = enrich
        && !asked
        && (pipeline_id.is_none()
            || arguments.value("confirm").and_then(Value::as_str) != Some(consent.as_str()));
    let plan = asked || unconfirmed;
    let pinned = (enrich && !plan)
        .then(|| approved_enrich(server, admitted.pipeline()))
        .transpose()?;
    // `--quiet` keeps the progress events of the run out of the result; errors still come.
    let mut argv = words(&["run", "--json", "--quiet", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    for name in ["stage", "with_enrich", "no_stages", "backfill"] {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    if plan {
        argv.push("--plan".into());
    } else {
        arguments.flag("max_runs", "--max-runs", &mut argv);
        arguments.flag("idempotency_key", "--idempotency-key", &mut argv);
    }
    let mut command = command_for(server, &server.clyote, ChildEnvironment::Clyote);
    name_stage_tools(server, &mut command);
    if let Some(pin) = &pinned {
        command.env(clyote_core::product::env::PIPELINE_CONFIG_SHA256, pin);
    }
    let captured = spawn(
        server,
        id,
        admitted,
        command,
        argv,
        CLYOTE_UNAVAILABLE,
        "The clyote executable",
    )?;
    let mut reply = report(captured, Shape::Json);
    if plan {
        name_hosts(admitted.pipeline(), &mut reply.body);
    }
    if unconfirmed && !reply.is_error {
        reply.body["ran"] = Value::Bool(false);
        reply.body["confirm_required"] = Value::from(consent);
    }
    Ok(reply)
}

/// Say in the plan of `body`, for each enrich stage, the host its rows go to.
pub(super) fn name_hosts(pipeline: &Path, body: &mut Value) {
    let Ok(document) = clyote_core::read_document_value(pipeline, "pipeline") else {
        return;
    };
    let stages = body
        .pointer_mut("/output/stages")
        .and_then(Value::as_array_mut);
    for entry in stages.into_iter().flatten() {
        let Some(block) = entry["stage"]
            .as_str()
            .and_then(|stage| document["enrich"].get(stage))
        else {
            continue;
        };
        entry["sends_rows_to"] = Value::from(companion::model_host(block));
    }
}

/// `clyote reset state` of one stream. Without `plan` the guard has checked `confirm`, which is
/// the consent the command asks for with `--yes`.
pub(super) fn reset_state(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["reset", "state", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    arguments.flag("stream", "--stream", &mut argv);
    argv.push(
        if arguments.value("plan") == Some(&Value::Bool(true)) {
            "--plan"
        } else {
            "--yes"
        }
        .into(),
    );
    Ok(report(
        clyote(server, id, admitted, argv)?,
        Shape::Text("output"),
    ))
}

pub(super) fn approved_enrich(server: &Server, path: &Path) -> Result<String, Stop> {
    let pin = server.environment.iter().find_map(|(name, value)| {
        (name == clyote_core::product::env::ENRICH_MCP_PIPELINE_SHA256)
            .then_some(value)
            .and_then(|value| value.to_str())
    });
    check_enrich_pipeline(path, &pointer("pipeline"), pin)
}

/// Check the budget and the operator-approved digest against the same Pipeline bytes.
pub(super) fn check_enrich_pipeline(
    path: &Path,
    argument: &str,
    pin: Option<&str>,
) -> Result<String, Stop> {
    use std::io::Read;

    let invalid = || {
        Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The `clyote enrich` Pipeline document cannot be read or parsed.",
        )
    };
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(16 * 1024 * 1024 + 1).read_to_end(&mut bytes))
        .map_err(|_| invalid())?;
    let document = clyote_core::transform::pipeline_document(&bytes).ok_or_else(invalid)?;
    companion::check_enrich(&document, argument)?;
    let digest = clyote_core::digest::sha256_hex(&bytes);
    if !pin.is_some_and(|pin| pin.eq_ignore_ascii_case(&digest)) {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The `clyote enrich` Pipeline must match the operator-approved CLYOTE_ENRICH_MCP_PIPELINE_SHA256 digest. The Pipeline sets the model pricing used to estimate spend.",
        ).into());
    }
    Ok(digest)
}

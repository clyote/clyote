//! The calls that may spend, `clyote run` and `clyote enrich propose taxonomy`, and of
//! `clyote reset state`: what each is told when the typed confirmation is missing, and the digest
//! the operator approves a spending call with.
use super::*;

/// `clyote run`. With `with_enrich`, or `step: enrich`, it spends, so it needs the typed
/// confirmation: without it the call is the plan, with what the enrich stages may cost, and
/// nothing runs. With it, the operator must also have approved the Pipeline's digest before
/// anything starts, and the run is pinned to those bytes. The token limits are `clyote enrich`'s
/// own, for every caller.
pub(super) fn run(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let asked = arguments.value("plan") == Some(&Value::Bool(true));
    let enrich = run_spends(|name| arguments.value(name));
    let (consent, confirmed) = consent(arguments, admitted, "enrich");
    let unconfirmed = enrich && !asked && !confirmed;
    let plan = asked || unconfirmed;
    let pinned = (enrich && !plan)
        .then(|| approved_enrich(server, admitted.pipeline()))
        .transpose()?;
    let argv = run_words(arguments, admitted, enrich, plan);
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
    if unconfirmed && !reply.is_error {
        reply.body["ran"] = Value::Bool(false);
        reply.body["confirm_required"] = Value::from(consent);
    }
    Ok(reply)
}

/// `clyote enrich propose taxonomy`, which calls a paid model and so follows [`run`]: without the
/// typed confirmation the call is the plan and no model is asked; with it, the operator must have
/// approved the Pipeline's digest, and the command is pinned to those bytes.
/// The words of the `clyote run` that answers a call. A source is admitted only with `sample`, and
/// this says `--sample` for it in any case: without it `run source` would make a pipeline, which
/// is the person's or `create_pipeline`'s to do.
fn run_words(
    arguments: &Arguments<'_>,
    admitted: &Admitted,
    enrich: bool,
    plan: bool,
) -> Vec<OsString> {
    if let Some(source) = arguments.text("source") {
        let mut argv = words(&["run", "source", "--json", "--quiet", "--sample"]);
        for name in [
            "parallel",
            "pages",
            "source_value",
            "source_secret",
            "stream",
        ] {
            arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
        }
        argv.push("--".into());
        argv.push(source.into());
        return argv;
    }
    // `--quiet` keeps the progress events of the run out of the result; errors still come.
    let mut argv = words(&["run", "pipeline", "--json", "--quiet"]);
    for name in ["backfill", "parallel"] {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    // `step: enrich` names the stages that spend and is confirmed as `with_enrich` is, so the
    // command is given both.
    if enrich {
        argv.push("--with-enrich".into());
    }
    if plan {
        argv.push("--plan".into());
    } else {
        arguments.flag("max_runs", "--max-runs", &mut argv);
        arguments.flag("idempotency_key", "--idempotency-key", &mut argv);
        // The plan a spending call is answered with is that of the real run, so only a call
        // that runs takes these.
        arguments.flag("sample", "--sample", &mut argv);
        arguments.flag("pages", "--pages", &mut argv);
    }
    name_part(&mut argv, arguments, admitted, &["stage", "step"]);
    argv
}

pub(super) fn taxonomy_propose(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let asked = arguments.value("plan") == Some(&Value::Bool(true));
    let (consent, confirmed) = consent(arguments, admitted, "taxonomy_propose");
    let unconfirmed = !asked && !confirmed;
    let plan = asked || unconfirmed;
    let pinned = (!plan)
        .then(|| approved_enrich(server, admitted.pipeline()))
        .transpose()?;
    let mut argv = words(&["propose", "taxonomy", "pipeline", "--json"]);
    for name in ["operation", "name", "version", "sample_size"] {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    if plan {
        argv.push("--plan".into());
    }
    name_part(&mut argv, arguments, admitted, &["stage"]);
    let captured = companion_run(
        server,
        id,
        admitted,
        Companion::Enrich,
        argv,
        pinned.as_deref(),
    )?;
    let mut reply = command_report(captured);
    if unconfirmed && !reply.is_error {
        reply.body["ran"] = Value::Bool(false);
        reply.body["confirm_required"] = Value::from(consent);
    }
    Ok(reply)
}

/// The `confirm` that lets a call of `effect` spend on the Pipeline, and whether the call carries
/// it. A Pipeline whose id cannot be read is confirmed by no text.
fn consent(arguments: &Arguments<'_>, admitted: &Admitted, effect: &str) -> (String, bool) {
    let pipeline_id = guard::pipeline_id(admitted.pipeline());
    let consent = format!(
        "{}:{effect}",
        pipeline_id.as_deref().unwrap_or("<pipeline id>")
    );
    let given = pipeline_id.is_some()
        && arguments.value("confirm").and_then(Value::as_str) == Some(consent.as_str());
    (consent, given)
}

/// `clyote reset state` of one stream, or with `start_over` of the whole Pipeline. Without `plan`
/// the guard has checked the `confirm` of what was asked, which is the consent the command asks
/// for with `--yes`.
pub(super) fn reset_state(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["reset", "state", "pipeline"]);
    argv.push(
        if arguments.value("plan") == Some(&Value::Bool(true)) {
            "--plan"
        } else {
            "--yes"
        }
        .into(),
    );
    if arguments.value("start_over") == Some(&Value::Bool(true)) {
        argv.push("--start-over".into());
    }
    name_part(&mut argv, arguments, admitted, &["stream"]);
    Ok(report(
        clyote(server, id, admitted, argv)?,
        Shape::Text("output"),
    ))
}

pub(super) fn approved_enrich(server: &Server, path: &Path) -> Result<String, Stop> {
    check_enrich_pipeline(path, &pointer("pipeline"), approved_pin(server))
}

/// The digest the server has as the operator's approval of an enrich Pipeline.
pub(super) fn approved_pin(server: &Server) -> Option<&str> {
    server.environment.iter().find_map(|(name, value)| {
        (name == clyote_core::product::env::ENRICH_MCP_PIPELINE_SHA256)
            .then_some(value)
            .and_then(|value| value.to_str())
    })
}

/// The stages whose model server `check` would ask, when the server holds the operator's approval
/// of an enrich Pipeline and the Pipeline at `path` is not the approved one: a `chat_completions`
/// or `ollama` stage with no key, whose address is what its document says.
pub(super) fn unapproved_models(server: &Server, path: &Path) -> Vec<String> {
    let Some(pin) = approved_pin(server) else {
        return Vec::new();
    };
    let approved = std::fs::read(path)
        .is_ok_and(|bytes| pin.eq_ignore_ascii_case(&clyote_core::digest::sha256_hex(&bytes)));
    let Ok(document) = clyote_core::read_document_value(path, "pipeline") else {
        return Vec::new();
    };
    if approved {
        return Vec::new();
    }
    clyote_core::transform::stages(&document, clyote_core::transform::Tool::Enrich)
        .into_iter()
        .filter(|stage| {
            let model = |key: &str| stage.value.get("model").and_then(|model| model.get(key));
            matches!(
                model("provider").and_then(Value::as_str),
                Some("chat_completions" | "ollama")
            ) && model("api_key_secret").is_none()
        })
        .map(|stage| stage.id.to_owned())
        .collect()
}

/// Say in the output of `check` which model servers were not asked, and why.
pub(super) fn say_unasked(body: &mut Value, stages: &[String]) {
    let Some(output) = body.get_mut("output").and_then(Value::as_object_mut) else {
        return;
    };
    if stages.is_empty() {
        return;
    }
    let variable = clyote_core::product::env::ENRICH_MCP_PIPELINE_SHA256;
    let message = format!(
        "Not asked: the SHA-256 of this Pipeline is not the one the operator approved in {variable}."
    );
    let models: Vec<Value> = stages
        .iter()
        .map(|stage| json!({"stage": stage, "status": "not_asked", "message": message}))
        .collect();
    output.insert("models".to_owned(), Value::from(models));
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
        )
        .with_hint(
            "The operator sets that variable to the SHA-256 of the reviewed Pipeline and gives the server `--pass-env` for it.",
        )
        .into());
    }
    Ok(digest)
}

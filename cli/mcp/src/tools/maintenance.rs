//! The calls of the commands that remove or rewrite: `clyote ops` and `clyote repair`. Each says
//! `--yes` only for a call the guard let through with its typed confirmation.
use super::*;

/// What a maintenance command is told about writing. The guard lets a call that removes or
/// rewrites through with its typed confirmation only, so `--yes` is never said without one.
pub(super) fn plan_or_yes(plan: bool) -> OsString {
    if plan { "--plan" } else { "--yes" }.into()
}

/// The words of `clyote ops <verb> --json`; the Pipeline of the call ends them.
pub(super) fn ops_words(verb: &str) -> Vec<OsString> {
    words(&[verb, "--json"])
}

pub(super) fn ops_run(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    argv: Vec<OsString>,
) -> Result<Reply, Stop> {
    let captured = companion_run(server, id, admitted, Companion::Ops, argv, None)?;
    Ok(command_report(captured))
}

/// `clyote ops clean`. Without `delete` it only lists. With `cache`, `clyote ops` runs `clyote
/// enrich`, which holds the cache, so that tool is named to it.
pub(super) fn ops_clean(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let enabled = |name| arguments.value(name) == Some(&Value::Bool(true));
    let mut argv = ops_words("clean");
    for name in ["files", "cache", "retention_days", "timeout_seconds"] {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    argv.extend(admitted.kept().map(|path| path_flag("--keep", path)));
    argv.push(plan_or_yes(!enabled("delete")));
    name_pipeline(&mut argv, admitted);
    if !enabled("cache") {
        return ops_run(server, id, admitted, argv);
    }
    let Some(program) = server.companions.get(Companion::Ops) else {
        return Err(Stop::Refused(Refusal::new(
            companion::UNAVAILABLE,
            "",
            companion::install_hint(Companion::Ops),
        )));
    };
    let mut command = command_for(server, program, ChildEnvironment::Companion);
    name_stage_tools(server, &mut command);
    let captured = spawn(
        server,
        id,
        admitted,
        command,
        argv,
        companion::UNAVAILABLE,
        &format!("The {} executable", Companion::Ops.command()),
    )?;
    Ok(command_report(captured))
}

pub(super) fn ops_migrate(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = ops_words("migrate");
    arguments.flag("timeout_seconds", "--timeout-seconds", &mut argv);
    argv.push(plan_or_yes(
        arguments.value("plan") == Some(&Value::Bool(true)),
    ));
    name_pipeline(&mut argv, admitted);
    ops_run(server, id, admitted, argv)
}

pub(super) fn ops_iceberg(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["iceberg"]);
    arguments.flag("retain_snapshots", "--retain-snapshots", &mut argv);
    argv.push(plan_or_yes(
        arguments.value("plan") == Some(&Value::Bool(true)),
    ));
    name_pipeline(&mut argv, admitted);
    ops_run(server, id, admitted, argv)
}

/// `clyote ops flat-parts`, which asks only when it deletes.
pub(super) fn ops_flat_parts(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = ops_words("flat-parts");
    if arguments.value("prune") == Some(&Value::Bool(true)) {
        argv.extend(words(&["--prune", "--yes"]));
    }
    name_pipeline(&mut argv, admitted);
    ops_run(server, id, admitted, argv)
}

/// `clyote ops repartition`: `--plan --out` writes the plan file and publishes nothing,
/// `--from-plan` applies it.
pub(super) fn ops_repartition(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = ops_words("repartition");
    let out = admitted.path("out");
    if out.as_os_str().is_empty() {
        argv.push(path_flag("--from-plan", admitted.path("from_plan")));
        argv.push("--yes".into());
    } else {
        argv.push("--plan".into());
        argv.push(path_flag("--out", out));
    }
    arguments.flag("stream", "--stream", &mut argv);
    arguments.flag("timeout_seconds", "--timeout-seconds", &mut argv);
    name_pipeline(&mut argv, admitted);
    ops_run(server, id, admitted, argv)
}

/// `clyote ops history index`: a build, a removal or, with `collect`, a deletion; `plan` says what
/// it would do. Only a deletion is asked about, and the guard has checked its typed confirmation.
pub(super) fn ops_history_index(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let enabled = |name| arguments.value(name) == Some(&Value::Bool(true));
    let mut argv = words(&["history", "index", "--json"]);
    arguments.flag("timeout_seconds", "--timeout-seconds", &mut argv);
    arguments.flag("collect", "--collect", &mut argv);
    arguments.flag("remove", "--remove", &mut argv);
    if enabled("plan") {
        argv.push("--plan".into());
    } else if enabled("collect") {
        argv.push("--yes".into());
    }
    name_pipeline(&mut argv, admitted);
    ops_run(server, id, admitted, argv)
}

/// `clyote repair`: the repair, `--plan` or `--abandon`. Every form that writes asks a person, so
/// the guard has checked its typed confirmation.
pub(super) fn repair(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["repair", "--json"]);
    for name in [
        "stream",
        "from",
        "to",
        "step",
        "dedup",
        "allow_before_start_date",
        "client_side_range",
        "count",
        "low_ratio",
        "max_runs",
        "abandon",
    ] {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    argv.push(plan_or_yes(
        arguments.value("plan") == Some(&Value::Bool(true)),
    ));
    name_pipeline(&mut argv, admitted);
    Ok(command_report(clyote(server, id, admitted, argv)?))
}

/// What a command said when it refused without a code: the `message` of its
/// `{"error": ..., "message": ...}` line, such as the Pipelines `clean --cache` must be told to
/// keep. A flag it names is an input of the tool.
pub(super) fn refusal_said(body: &Value) -> Option<String> {
    let line = body["events"]
        .as_array()?
        .iter()
        .find(|line| line["error"].is_string() && line["message"].is_string())?;
    let mut said = line["message"].as_str()?.to_owned();
    if said.contains("--keep") {
        said.push_str(" Here: name them in the input `keep`.");
    }
    Some(said)
}

pub(super) fn command_report(captured: Captured) -> Reply {
    let mut reply = report(captured, Shape::Json);
    let known = |code: &str| {
        clyote_core::product::diagnostic::has_prefix(code)
            && clyote_core::diagnostic_registry::lookup(code).is_some()
    };
    // The code of a failure is on standard error as a diagnostic, or in the error object of
    // standard output, which the tool returns as `output` (CHANGELOG 0.1.0-rc.3, Breaking).
    let on_stderr = reply.body["diagnostics"].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| item["code"].as_str().is_some_and(known))
    });
    if reply.is_error && !on_stderr && !output_codes(&reply.body).into_iter().any(known) {
        let diagnostic = json!({
            "code": "CLY-MCP-COMMAND-FAILED",
            "message": refusal_said(&reply.body).unwrap_or_else(|| {
                "The command failed. Read its output and messages for details.".to_owned()
            }),
        });
        if let Some(items) = reply.body["diagnostics"].as_array_mut() {
            items.push(diagnostic);
        } else {
            reply.body["diagnostics"] = json!([diagnostic]);
        }
    }
    reply
}

//! `publish_config` and `list_config_versions`: the versions of the config at the address the
//! person who started the server gave. No argument of a tool names it.
use super::*;

/// Why this server does not offer `tool`, when it was not started for it, and what fixes that.
pub(super) fn not_started_for(policy: &Policy, tool: &str) -> Option<(&'static str, &'static str)> {
    match tool {
        "publish_config" if policy.publish_to.is_none() => Some((
            "A person can start this server with --publish-to to offer it.",
            "Ask the person to start this server with `--publish-to` and the address to publish to, beside `--allow-effects`.",
        )),
        "list_config_versions" if policy.versions_address().is_none() => Some((
            "A person can start this server with --config-location or --publish-to, naming an address that keeps versions, to offer it.",
            "Ask the person to start this server with `--config-location` or `--publish-to` and a gs://, s3://, az:// or postgres:// address.",
        )),
        _ => None,
    }
}

pub(super) fn publish_config(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let to = server
        .policy
        .publish_to
        .as_ref()
        .map_or("", |address| address.text.as_str());
    let mut argv = words(&["publish", "config", "--json"]);
    argv.push(format!("--to={to}").into());
    match arguments.value("version").and_then(Value::as_u64) {
        Some(version) => argv.push(format!("--version={version}").into()),
        None => argv.push(path_flag("--dir", admitted.path("dir"))),
    }
    let plan = arguments.value("plan") == Some(&Value::Bool(true));
    argv.push(if plan { "--plan" } else { "--yes" }.into());
    Ok(command_report(clyote(server, id, admitted, argv)?))
}

pub(super) fn list_config_versions(
    server: &Server,
    _arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let address = server.policy.versions_address().unwrap_or_default();
    let mut argv = words(&["list", "config-versions", "--json"]);
    argv.push(format!("--config-location={address}").into());
    Ok(command_report(clyote(server, id, admitted, argv)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_not_started_for_a_config_tool_says_what_to_start_it_with() {
        let policy = Policy::open();
        for (tool, option) in [
            ("publish_config", "`--publish-to`"),
            (
                "list_config_versions",
                "`--config-location` or `--publish-to`",
            ),
        ] {
            let (_, fix) = not_started_for(&policy, tool).unwrap();
            assert!(fix.contains(option), "{fix}");
        }
        assert!(not_started_for(&policy, "validate").is_none());
    }
}

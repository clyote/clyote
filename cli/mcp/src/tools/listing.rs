//! `clyote list pipelines` and `clyote list updates` for a call: the tools that answer about every
//! Pipeline of a project.
use super::*;

/// With a list set, only the Pipelines on it are given.
pub(super) fn list_pipelines(
    server: &Server,
    _arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let dir = admitted.path("dir");
    let mut argv = words(&["list", "pipelines", "--json"]);
    argv.push(path_flag("--dir", dir));
    let mut reply = command_report(clyote(server, id, admitted, argv)?);
    if let Some(output) = reply.body.get_mut("output") {
        crate::reads::only_listed(server, dir, output);
    }
    Ok(reply)
}

/// With a list set, only what is said of the Pipelines on it is given.
pub(super) fn update(
    server: &Server,
    _arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let dir = admitted.path("dir");
    let mut argv = words(&["list", "updates", "--json"]);
    argv.push(path_flag("--dir", dir));
    let mut reply = command_report(clyote(server, id, admitted, argv)?);
    if let Some(output) = reply.body.get_mut("output") {
        crate::reads::only_listed(server, dir, output);
    }
    Ok(reply)
}

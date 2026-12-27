//! The Model Context Protocol over stdio: JSON-RPC 2.0 messages, one per line, read from standard
//! input and answered on standard output. The server implements the life cycle (`initialize`,
//! `notifications/initialized`, `ping`), `tools/list`, `tools/call`, `resources/list`,
//! `resources/read`, `resources/templates/list`, `prompts/list`, `prompts/get` and
//! `notifications/cancelled`.
//!
//! Requests are served one at a time, in the order they arrive. A second thread reads the client,
//! so a cancellation ends the `clyote` child of the request being served.
use std::io::{BufRead, Write};
use std::sync::Arc;
use std::sync::mpsc;

use serde_json::{Map, Value, json};

use crate::child::Running;
use crate::prompts;
use crate::resources;
use crate::tools::{self, Called, Server};

/// The protocol revisions this server speaks, newest first. `initialize` answers with the
/// client's revision when it is one of these, and with the newest otherwise.
pub(crate) const PROTOCOL_VERSIONS: [&str; 4] =
    ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

/// The longest message read, in bytes. A longer line is dropped and answered with a parse error.
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const MAX_PENDING_REQUESTS: usize = 16;

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
/// The code the protocol gives a resource that does not exist.
const RESOURCE_NOT_FOUND: i64 = -32002;

const INSTRUCTIONS: &str = "A manifest describes one API, which is the source. A destination says where data goes. A pipeline connects the two and names the streams; `create_pipeline` writes it. Each tool carries the words of one `clyote` command, and a verb has one tool: `run`, `validate`, `sample` and `status` cover the `transform` and `enrich` stages too, with `stage`. For an API, first look in `list_manifests` for a published source: give its id to `create_pipeline` as `source`, which downloads it, and write no manifest. Only for an API with none, work in this order: create_manifest (with `from_openapi` when the API publishes an OpenAPI 3 document); detect_pagination and infer_schema on it (`manifest`); create_pipeline; validate; sample; check; then run, when effects are allowed. Where effects are allowed, `write: true` on the first three writes the manifest file; without it, save each returned `manifest` in the working directory yourself. A result starts with `status`, then `rows`, `cause` (file, key, fix) and `next`; `details: true` adds digests and estimates. Ask the person before anything that writes to a shared place, spends or deletes; the tools with effects need a server started with --allow-effects and an audit log, those that delete, reset or pay a model need a typed confirmation, and `plan: true` says what would happen and writes nothing. Credentials are references whose values the operator sets: never ask for or write a value. All paths are inside the working directory. `help` gives the commands, `explain` a diagnostic code, and the prompt create_manifest starts from documentation of the API, which you read yourself: the server does not fetch documentation.";

enum Incoming {
    Message(Value),
    /// A line that is not JSON, or one longer than [`MAX_MESSAGE_BYTES`].
    Malformed,
}

fn pending_requests() -> (mpsc::SyncSender<Incoming>, mpsc::Receiver<Incoming>) {
    mpsc::sync_channel(MAX_PENDING_REQUESTS)
}

/// One line of `reader`, without its end. `None` at the end of the input; `Err(())` for a line
/// longer than `limit`, which is consumed to its end.
fn read_line(reader: &mut impl BufRead, limit: usize) -> Option<Result<Vec<u8>, ()>> {
    let mut line = Vec::new();
    let mut too_long = false;
    loop {
        let buffer = match reader.fill_buf() {
            Ok(buffer) if !buffer.is_empty() => buffer,
            _ => {
                return if too_long {
                    Some(Err(()))
                } else if line.is_empty() {
                    None
                } else {
                    Some(Ok(line))
                };
            }
        };
        let end = buffer.iter().position(|byte| *byte == b'\n');
        let take = end.unwrap_or(buffer.len());
        if line.len() + take > limit {
            too_long = true;
            line.clear();
        } else if !too_long {
            line.extend_from_slice(&buffer[..take]);
        }
        reader.consume(end.map_or(take, |end| end + 1));
        if end.is_some() {
            return Some(if too_long { Err(()) } else { Ok(line) });
        }
    }
}

/// Read the client to its end. A cancellation is applied here, at once; every other message
/// goes to the serving thread. At the end of the input the requests already read are still
/// answered, and then the server ends.
fn read_client(mut reader: impl BufRead, running: &Running, messages: &mpsc::SyncSender<Incoming>) {
    while let Some(line) = read_line(&mut reader, MAX_MESSAGE_BYTES) {
        let incoming = match line {
            Ok(line) if line.iter().all(u8::is_ascii_whitespace) => continue,
            Ok(line) => match serde_json::from_slice::<Value>(&line) {
                Ok(message) => {
                    if message.get("method").and_then(Value::as_str)
                        == Some("notifications/cancelled")
                    {
                        if let Some(id) = message.pointer("/params/requestId") {
                            running.cancel(id);
                        }
                        continue;
                    }
                    Incoming::Message(message)
                }
                Err(_) => Incoming::Malformed,
            },
            Err(()) => Incoming::Malformed,
        };
        if messages.send(incoming).is_err() {
            break;
        }
    }
}

fn error(id: Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn result(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// The state of one session.
#[derive(Default)]
struct Session {
    /// `initialize` was answered.
    initialized: bool,
    /// The revision `initialize` answered with: the client's own when the server speaks it, the newest
    /// otherwise. Empty before `initialize`.
    revision: &'static str,
}

/// The revision the session speaks: the client's when it is one of [`PROTOCOL_VERSIONS`], the newest
/// otherwise.
fn negotiate(params: &Value) -> &'static str {
    let requested = params.get("protocolVersion").and_then(Value::as_str);
    PROTOCOL_VERSIONS
        .iter()
        .find(|version| Some(**version) == requested)
        .unwrap_or(&PROTOCOL_VERSIONS[0])
}

fn initialize(version: &'static str) -> Value {
    json!({
        "protocolVersion": version,
        "capabilities": {
            "tools": {"listChanged": false},
            "resources": {"subscribe": false, "listChanged": false},
            "prompts": {"listChanged": false},
        },
        "serverInfo": {
            "name": clyote_core::product::mcp::SERVER_NAME,
            "title": clyote_core::product::mcp::SERVER_TITLE,
            "version": env!("CARGO_PKG_VERSION"),
        },
        "instructions": INSTRUCTIONS,
    })
}

/// The text of a result: compact JSON with what the agent decides on first.
fn leading_text(body: &Value) -> String {
    let Some(object) = body.as_object() else {
        return body.to_string();
    };
    let first = tools::LEADING
        .iter()
        .filter_map(|key| object.get(*key).map(|value| (*key, value)));
    let rest = object
        .iter()
        .map(|(key, value)| (key.as_str(), value))
        .filter(|(key, _)| !tools::LEADING.contains(key));
    let members: Vec<String> = first
        .chain(rest)
        .map(|(key, value)| format!("{}:{value}", Value::from(key)))
        .collect();
    format!("{{{}}}", members.join(","))
}

/// The `tools/call` response of `called`, or `None` for a cancelled request.
fn tool_result(id: Value, called: Called, mask: &crate::redact::Mask) -> Option<Value> {
    match called {
        Called::Cancelled => None,
        Called::Unknown => Some(error(id, INVALID_PARAMS, "Unknown tool.")),
        Called::Invalid(reason) => Some(error(id, INVALID_PARAMS, reason)),
        Called::Reply(reply) => {
            let body = mask.value(reply.body);
            let text = leading_text(&body);
            Some(result(
                id,
                json!({
                    "content": [{"type": "text", "text": text}],
                    "structuredContent": body,
                    "isError": reply.is_error,
                }),
            ))
        }
    }
}

/// Answer one message. `None` for a notification, a response of the client and a cancelled request.
fn answer(server: &Server, session: &mut Session, message: &Value) -> Option<Value> {
    let Some(object) = message.as_object() else {
        // A batch (an array) is not part of the revisions served without it, and is refused in all.
        return Some(error(
            Value::Null,
            INVALID_REQUEST,
            "A message is one JSON object.",
        ));
    };
    let Some(method) = object.get("method").and_then(Value::as_str) else {
        // A response to a request: this server sends none, so there is nothing to match.
        return (!object.contains_key("result") && !object.contains_key("error"))
            .then(|| error(Value::Null, INVALID_REQUEST, "A message names a method."));
    };
    let Some(id) = object.get("id") else {
        if method == "notifications/initialized" {
            session.initialized = true;
        }
        return None;
    };
    if !(id.is_string() || id.is_number()) {
        return Some(error(
            Value::Null,
            INVALID_REQUEST,
            "A request id is a string or a number.",
        ));
    }
    let id = id.clone();
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Some(error(
            id,
            INVALID_REQUEST,
            "The message is not JSON-RPC 2.0.",
        ));
    }
    let empty = Value::Object(Map::new());
    let params = object.get("params").unwrap_or(&empty);
    match method {
        "initialize" => {
            session.initialized = true;
            session.revision = negotiate(params);
            Some(result(id, initialize(session.revision)))
        }
        "ping" => Some(result(id, json!({}))),
        _ if !session.initialized => Some(error(
            id,
            INVALID_REQUEST,
            "The session is not initialized: send `initialize` first.",
        )),
        "tools/list" => Some(result(
            id,
            tools::list(server, tools::output_schemas_offered(session.revision)),
        )),
        "tools/call" => {
            let no_arguments = Map::new();
            let request: tools::Request<'_> = match params.get("name").and_then(Value::as_str) {
                None => Err("`name` is required."),
                Some(name) => match params.get("arguments") {
                    None | Some(Value::Null) => Ok((name, &no_arguments)),
                    Some(Value::Object(arguments)) => Ok((name, arguments)),
                    Some(_) => Err("`arguments` is an object."),
                },
            };
            let called = tools::call(server, request, &id);
            tool_result(id, called, &server.mask)
        }
        "resources/list" => Some(result(id, resources::list())),
        "resources/templates/list" => Some(result(id, json!({"resourceTemplates": []}))),
        "resources/read" => {
            let Some(uri) = params.get("uri").and_then(Value::as_str) else {
                return Some(error(id, INVALID_PARAMS, "`uri` is required."));
            };
            Some(match resources::read(uri) {
                Some(contents) => result(id, contents),
                None => error(id, RESOURCE_NOT_FOUND, "Resource not found."),
            })
        }
        "prompts/list" => Some(result(id, prompts::list())),
        "prompts/get" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(error(id, INVALID_PARAMS, "`name` is required."));
            };
            Some(
                match crate::reads::prompt(server, name, params.get("arguments"))
                    .map_err(prompts::Refused::argument)
                    .and_then(|()| prompts::get(&server.workdir, name, params.get("arguments")))
                {
                    Ok(prompt) => result(id, prompt),
                    Err(refused) => {
                        let mut response = error(id, refused.code, &refused.message);
                        if let Some(data) = refused.data {
                            response["error"]["data"] = data;
                        }
                        response
                    }
                },
            )
        }
        _ => Some(error(id, METHOD_NOT_FOUND, "Method not found.")),
    }
}

/// Serve the client on `input` until it closes it. Every message written to `output` passes the
/// mask of the server first.
pub(crate) fn serve(
    server: &Server,
    input: impl BufRead + Send + 'static,
    output: &mut impl Write,
) -> std::io::Result<()> {
    let (sender, receiver) = pending_requests();
    let running = Arc::clone(&server.running);
    let reader = std::thread::spawn(move || read_client(input, &running, &sender));
    let mut session = Session::default();
    for incoming in receiver {
        let response = match incoming {
            Incoming::Malformed => Some(error(Value::Null, PARSE_ERROR, "Parse error.")),
            Incoming::Message(message) => answer(server, &mut session, &message),
        };
        if let Some(response) = response {
            let line = serde_json::to_string(&server.mask.value(response))?;
            output.write_all(line.as_bytes())?;
            output.write_all(b"\n")?;
            output.flush()?;
        }
    }
    let _ = reader.join();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::companion::{Companion, Executables, beside};

    #[test]
    fn excessive_pending_requests_are_backpressured() {
        let (sender, receiver) = pending_requests();
        for _ in 0..MAX_PENDING_REQUESTS {
            sender.try_send(Incoming::Malformed).unwrap();
        }
        assert!(matches!(
            sender.try_send(Incoming::Malformed),
            Err(mpsc::TrySendError::Full(_))
        ));
        assert!(matches!(receiver.recv(), Ok(Incoming::Malformed)));
        assert!(sender.try_send(Incoming::Malformed).is_ok());
    }

    #[test]
    fn both_copies_of_a_result_mask_a_secret_with_json_special_characters() {
        let secret = "sample\"credential";
        let mask = crate::redact::Mask::new(&[secret.to_owned()]);
        let called = Called::Reply(crate::tools::Reply {
            body: json!({"message": secret}),
            is_error: true,
        });
        let response = mask.value(tool_result(json!(1), called, &mask).unwrap());
        assert_eq!(
            response["result"]["structuredContent"]["message"],
            "[REDACTED]"
        );
        let text = response["result"]["content"][0]["text"].as_str().unwrap();
        let body: Value = serde_json::from_str(text).unwrap();
        assert_eq!(body["message"], "[REDACTED]");
    }

    use crate::confine::Workdir;
    use crate::redact::Mask;

    fn server(allow_effects: bool, secrets: &[&str]) -> Server {
        let secrets: Vec<String> = secrets.iter().map(|secret| (*secret).to_owned()).collect();
        Server {
            workdir: Workdir::open(&std::env::temp_dir()).unwrap(),
            allow_effects,
            clyote: beside("/nonexistent/clyote"),
            companions: Executables::default(),
            feature_commands: Default::default(),
            environment: Vec::new(),
            mask: Mask::new(&secrets),
            running: Arc::new(Running::default()),
            policy: crate::guard::Policy::open(),
            audit: None,
        }
    }

    /// The responses to `lines`, in order.
    fn exchange(server: &Server, lines: &[Value]) -> Vec<Value> {
        let mut input = String::new();
        for line in lines {
            input.push_str(&line.to_string());
            input.push('\n');
        }
        exchange_text(server, input)
    }

    fn exchange_text(server: &Server, input: String) -> Vec<Value> {
        let mut output = Vec::new();
        serve(
            server,
            std::io::Cursor::new(input.into_bytes()),
            &mut output,
        )
        .unwrap();
        String::from_utf8(output)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).expect("one JSON value per line"))
            .collect()
    }

    fn request(id: u64, method: &str, params: Value) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
    }

    fn handshake() -> Vec<Value> {
        vec![
            request(
                1,
                "initialize",
                json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}),
            ),
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        ]
    }

    #[test]
    fn initialize_answers_the_clients_revision_or_the_newest() {
        let server = server(false, &[]);
        let responses = exchange(&server, &handshake());
        assert_eq!(responses.len(), 1, "the notification has no response");
        let result = &responses[0]["result"];
        assert_eq!(result["protocolVersion"], "2025-06-18");
        assert_eq!(result["serverInfo"]["name"], "clyote");
        assert!(result["capabilities"]["tools"].is_object());
        assert!(result["capabilities"]["resources"].is_object());
        assert_eq!(
            result["capabilities"]["prompts"],
            json!({"listChanged": false})
        );
        let unknown = exchange(
            &server,
            &[request(
                1,
                "initialize",
                json!({"protocolVersion": "1999-01-01"}),
            )],
        );
        assert_eq!(
            unknown[0]["result"]["protocolVersion"],
            PROTOCOL_VERSIONS[0]
        );
    }

    #[test]
    fn a_request_before_initialize_is_refused_and_ping_is_not() {
        let server = server(false, &[]);
        let responses = exchange(
            &server,
            &[
                request(1, "tools/list", json!({})),
                request(2, "ping", json!({})),
            ],
        );
        assert_eq!(responses[0]["error"]["code"], INVALID_REQUEST);
        assert_eq!(responses[1]["result"], json!({}));
    }

    #[test]
    fn the_list_hides_the_tools_that_write_unless_they_are_allowed() {
        let listed = |allow: bool| -> Vec<Value> {
            let mut lines = handshake();
            lines.push(request(2, "tools/list", json!({})));
            let mut server = server(allow, &[]);
            server.companions.set(
                Companion::Transform,
                beside("/nonexistent/clyote-transform"),
            );
            server
                .companions
                .set(Companion::Enrich, beside("/nonexistent/clyote-enrich"));
            exchange(&server, &lines)[1]["result"]["tools"]
                .as_array()
                .unwrap()
                .clone()
        };
        let named = |tools: &[Value], name: &str| -> Option<Value> {
            tools.iter().find(|tool| tool["name"] == name).cloned()
        };
        let default = listed(false);
        for tool in &default {
            assert_eq!(tool["annotations"]["readOnlyHint"], true, "{tool}");
            assert!(tool["annotations"]["destructiveHint"] != true, "{tool}");
        }
        assert!(named(&default, "validate").is_some());
        assert!(named(&default, "enrich_taxonomy_approve").is_none());
        // A tool that writes and has a form that does not is offered in that form only.
        for name in [
            "create_pipeline",
            "create_stage",
            "run",
            "repair",
            "reset_state",
            "enrich_taxonomy_propose",
        ] {
            let tool = named(&default, name).expect("the read form of a tool");
            assert_eq!(tool["inputSchema"]["properties"]["plan"]["const"], true);
            let required = tool["inputSchema"]["required"].as_array().unwrap();
            assert!(required.contains(&json!("plan")), "{tool}");
        }
        let allowed = listed(true);
        // The tools that write and have no form that does not.
        assert_eq!(allowed.len(), default.len() + 2);
        let writes: Vec<&str> = allowed
            .iter()
            .filter(|tool| tool["annotations"]["readOnlyHint"] == false)
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        for name in [
            "create_manifest",
            "detect_pagination",
            "infer_schema",
            "create_pipeline",
            "run",
            "repair",
            "reset_state",
            "check",
        ] {
            assert!(writes.contains(&name), "{name}");
        }
        // `ops_clean` deletes with `delete`, so it is not listed as read only where that is taken.
        let mut with_ops = server(true, &[]);
        with_ops
            .companions
            .set(Companion::Ops, beside("/nonexistent/clyote-ops"));
        let mut lines = handshake();
        lines.push(request(2, "tools/list", json!({})));
        let ops = exchange(&with_ops, &lines)[1]["result"]["tools"]
            .as_array()
            .unwrap()
            .clone();
        let clean = named(&ops, "ops_clean").expect("a tool of the ops companion");
        assert_eq!(clean["annotations"]["readOnlyHint"], false, "{clean}");
        // `write` is offered where the server allows effects, and nowhere else.
        for name in ["create_manifest", "detect_pagination", "infer_schema"] {
            let offered = |tools: &[Value]| {
                named(tools, name).unwrap()["inputSchema"]["properties"]
                    .get("write")
                    .is_some()
            };
            assert!(offered(&allowed), "{name}");
            assert!(!offered(&default), "{name}");
        }
        let run = named(&allowed, "run").unwrap();
        assert!(
            run["inputSchema"]["properties"]["plan"]
                .get("const")
                .is_none()
        );
    }

    #[test]
    fn a_companion_tool_is_neither_offered_nor_run_without_its_executable() {
        let mut lines = handshake();
        lines.push(request(2, "tools/list", json!({})));
        lines.push(request(
            3,
            "tools/call",
            json!({"name": "enrich_taxonomy_propose", "arguments": {"pipeline": "pipeline.yaml"}}),
        ));
        let responses = exchange(&server(true, &[]), &lines);
        let offered: Vec<&str> = responses[1]["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert!(!offered.contains(&"enrich_taxonomy_propose"));
        assert!(!offered.contains(&"ops_clean"));
        let result = &responses[2]["result"];
        assert_eq!(result["isError"], true);
        assert_eq!(
            result["structuredContent"]["diagnostics"][0]["code"],
            crate::companion::UNAVAILABLE
        );
    }

    #[test]
    fn a_tool_that_writes_is_refused_without_the_option_and_nothing_runs() {
        let mut lines = handshake();
        lines.push(request(
            2,
            "tools/call",
            json!({"name": "run", "arguments": {"pipeline": "pipeline.yaml"}}),
        ));
        lines.push(request(
            3,
            "tools/call",
            json!({"name": "reset_state", "arguments": {}}),
        ));
        let responses = exchange(&server(false, &[]), &lines);
        for response in &responses[1..] {
            let result = &response["result"];
            assert_eq!(result["isError"], true);
            assert_eq!(
                result["structuredContent"]["diagnostics"][0]["code"],
                tools::EFFECTS_DISABLED
            );
        }
    }

    #[test]
    fn a_tool_call_without_a_name_or_with_arguments_that_are_not_an_object_is_invalid_params() {
        let mut lines = handshake();
        lines.push(request(2, "tools/call", json!({})));
        lines.push(request(3, "tools/call", json!({"arguments": {}})));
        lines.push(request(
            4,
            "tools/call",
            json!({"name": "explain", "arguments": "CLY-FILE-READ"}),
        ));
        lines.push(request(
            5,
            "tools/call",
            json!({"name": "explain", "arguments": null}),
        ));
        let responses = exchange(&server(false, &[]), &lines);
        let errors: Vec<(i64, &str)> = responses[1..4]
            .iter()
            .map(|response| {
                (
                    response["error"]["code"].as_i64().unwrap(),
                    response["error"]["message"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            errors,
            [
                (INVALID_PARAMS, "`name` is required."),
                (INVALID_PARAMS, "`name` is required."),
                (INVALID_PARAMS, "`arguments` is an object."),
            ]
        );
        // `null` arguments are no arguments: the tool is reached, and refuses its missing value.
        assert_eq!(responses[4]["result"]["isError"], true);
    }

    #[test]
    fn protocol_errors_use_the_json_rpc_codes() {
        let mut lines = handshake();
        lines.push(request(2, "tools/call", json!({"name": "no_such_tool"})));
        lines.push(request(3, "no/such/method", json!({})));
        lines.push(request(
            4,
            "resources/read",
            json!({"uri": "clyote://nothing"}),
        ));
        lines.push(json!([request(5, "ping", json!({}))]));
        lines.push(json!({"jsonrpc": "2.0", "id": 6, "result": {}}));
        lines.push(json!({"jsonrpc": "1.0", "id": 7, "method": "ping"}));
        let responses = exchange(&server(false, &[]), &lines);
        let codes: Vec<i64> = responses[1..]
            .iter()
            .map(|response| response["error"]["code"].as_i64().unwrap())
            .collect();
        assert_eq!(
            codes,
            [
                INVALID_PARAMS,
                METHOD_NOT_FOUND,
                RESOURCE_NOT_FOUND,
                INVALID_REQUEST,
                INVALID_REQUEST
            ]
        );
    }

    #[test]
    fn a_malformed_or_oversized_line_is_a_parse_error_and_the_session_goes_on() {
        let server = server(false, &[]);
        let long = "x".repeat(MAX_MESSAGE_BYTES + 10);
        let input = format!("{{not json\n\n{long}\n{}\n", request(9, "ping", json!({})));
        let responses = exchange_text(&server, input);
        assert_eq!(responses.len(), 3);
        assert_eq!(responses[0]["error"]["code"], PARSE_ERROR);
        assert_eq!(responses[1]["error"]["code"], PARSE_ERROR);
        assert_eq!(responses[2]["id"], 9);
    }

    #[test]
    fn resources_are_listed_and_read() {
        let mut lines = handshake();
        lines.push(request(2, "resources/list", json!({})));
        lines.push(request(
            3,
            "resources/read",
            json!({"uri": "clyote://schemas/clyote-manifest.schema.json"}),
        ));
        lines.push(request(
            4,
            "resources/read",
            json!({"uri": "clyote://docs/reference/glossary.md"}),
        ));
        let responses = exchange(&server(false, &[]), &lines);
        let listed = responses[1]["result"]["resources"].as_array().unwrap();
        assert_eq!(listed.len(), resources::RESOURCES.len());
        for resource in listed {
            assert!(resource["uri"].as_str().unwrap().starts_with("clyote://"));
        }
        let schema = responses[2]["result"]["contents"][0]["text"]
            .as_str()
            .unwrap();
        let schema: Value = serde_json::from_str(schema).expect("the schema is JSON");
        assert!(schema["properties"]["streams"].is_object());
        assert!(
            responses[3]["result"]["contents"][0]["text"]
                .as_str()
                .unwrap()
                .starts_with("# Glossary")
        );
    }

    #[test]
    fn the_tools_that_read_are_listed_in_at_most_40_kilobytes() {
        // A server with a config location offers one tool more.
        for location in [None, Some("postgres://db.example.com/warehouse")] {
            listed_within_40_kilobytes(location);
        }
    }

    fn listed_within_40_kilobytes(location: Option<&str>) {
        let mut server = server(false, &[]);
        server.policy.location = location.map(|text| crate::guard::Address {
            text: text.to_owned(),
            location: clyote_runtime::config_location::Location::parse(text).unwrap(),
        });
        for companion in Companion::ALL {
            server.companions.set(companion, beside("/nonexistent/x"));
        }
        server
            .feature_commands
            .extend(tools::FEATURE_COMMANDS.iter().map(|(name, _, _, _)| *name));
        let listed = tools::list(&server, true);
        let size = serde_json::to_string(&listed).unwrap().len();
        assert!(size <= 40 * 1000, "{size} bytes at {location:?}");
        let names: Vec<&Value> = listed["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| &tool["name"])
            .collect();
        assert_eq!(
            names.contains(&&json!("list_config_versions")),
            location.is_some()
        );
        for tool in listed["tools"].as_array().unwrap() {
            assert_eq!(
                tool["outputSchema"]["required"],
                json!(["status"]),
                "{tool}"
            );
        }
    }

    #[test]
    fn a_result_starts_with_what_the_agent_decides_on() {
        let body = json!({"cause": {"code": "C"}, "attempts": 1, "status": "failed", "rows": 2, "next": "n"});
        assert_eq!(
            leading_text(&body),
            r#"{"status":"failed","rows":2,"cause":{"code":"C"},"next":"n","attempts":1}"#
        );
    }

    #[test]
    fn explain_answers_from_the_registry() {
        let mut lines = handshake();
        lines.push(request(
            2,
            "tools/call",
            json!({"name": "explain", "arguments": {"code": "CLY-MCP-EFFECTS-DISABLED"}}),
        ));
        lines.push(request(
            3,
            "tools/call",
            json!({"name": "explain", "arguments": {"code": "NO-SUCH-CODE"}}),
        ));
        let responses = exchange(&server(false, &[]), &lines);
        let known = &responses[1]["result"];
        assert_eq!(known["isError"], false);
        assert_eq!(
            known["structuredContent"]["output"]["code"],
            "CLY-MCP-EFFECTS-DISABLED"
        );
        assert!(
            known["structuredContent"]["output"]["action"]
                .as_str()
                .unwrap()
                .contains("--allow-effects")
        );
        assert_eq!(responses[2]["result"]["isError"], true);
    }

    #[test]
    fn every_response_passes_the_mask() {
        let secret = "SYNTHETIC_TOKEN_PHASE1";
        let server = server(false, &[secret]);
        let mut lines = handshake();
        // The value comes back in an echo of the request id and inside a refusal.
        lines.push(json!({"jsonrpc": "2.0", "id": secret, "method": "no/such/method"}));
        lines.push(request(
            3,
            "tools/call",
            json!({"name": "explain", "arguments": {secret: 1}}),
        ));
        // And in the file that the cause of a refusal names.
        lines.push(request(
            4,
            "tools/call",
            json!({"name": "validate", "arguments": {"pipeline": format!("../{secret}.yaml")}}),
        ));
        let mut output = Vec::new();
        let mut input = String::new();
        for line in &lines {
            input.push_str(&line.to_string());
            input.push('\n');
        }
        serve(
            &server,
            std::io::Cursor::new(input.into_bytes()),
            &mut output,
        )
        .unwrap();
        let output = String::from_utf8(output).unwrap();
        assert_eq!(output.lines().count(), 4);
        assert!(!output.contains(secret), "{output}");
        assert!(output.contains(r#""cause""#), "{output}");
        assert!(output.contains(crate::redact::MASK));
    }

    #[cfg(unix)]
    #[test]
    fn a_pipeline_name_is_its_file_and_is_confined_as_one() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-name-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work/pipelines/inside")).unwrap();
        std::fs::create_dir_all(dir.join("outside")).unwrap();
        for file in [
            "work/pipelines/inside/pipeline.yaml",
            "outside/pipeline.yaml",
        ] {
            std::fs::write(dir.join(file), "kind: pipeline\n").unwrap();
        }
        std::os::unix::fs::symlink(dir.join("outside"), dir.join("work/pipelines/leaves")).unwrap();
        let mut server = server(false, &[]);
        server.workdir = Workdir::open(&dir.join("work")).unwrap();
        let mut lines = handshake();
        for (id, name) in [(2, "inside"), (3, "leaves"), (4, "nobody-has-this-name")] {
            lines.push(request(
                id,
                "tools/call",
                json!({"name": "validate", "arguments": {"pipeline": name}}),
            ));
        }
        let responses = exchange(&server, &lines);
        let code = |id: u64| {
            let response = responses
                .iter()
                .find(|response| response["id"] == id)
                .expect("an answer");
            response["result"]["structuredContent"]["diagnostics"][0]["code"].clone()
        };
        // The guard lets the name through: only the missing executable stops it.
        assert_eq!(code(2), tools::CLYOTE_UNAVAILABLE);
        assert_eq!(code(3), crate::confine::PATH_OUTSIDE);
        assert_eq!(code(4), crate::confine::ARGUMENT_INVALID);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_missing_executable_is_a_tool_error_with_its_code() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-protocol-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("pipeline.yaml"), "kind: pipeline\n").unwrap();
        let mut server = server(false, &[]);
        server.workdir = Workdir::open(&dir).unwrap();
        let mut lines = handshake();
        lines.push(request(
            2,
            "tools/call",
            json!({"name": "validate", "arguments": {"pipeline": "pipeline.yaml"}}),
        ));
        let responses = exchange(&server, &lines);
        let result = &responses[1]["result"];
        assert_eq!(result["isError"], true);
        assert_eq!(
            result["structuredContent"]["diagnostics"][0]["code"],
            tools::CLYOTE_UNAVAILABLE
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

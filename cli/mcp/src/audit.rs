//! The audit log: one JSON line for every tool call, in the file the operator names with
//! `--audit-log`. The server does not know who the client is, so a line records the call, not the
//! person: the time, the tool, its arguments with every `--secret-env` value masked, the effect,
//! the outcome (the exit code and the diagnostic codes, or a refusal), how long it took, and, for
//! a tool that spends, the tokens the run used and the limit that stopped it.
//!
//! The file is opened for append at start-up, so a start that cannot write it fails there. A tool
//! with an effect first writes and flushes an intent line, and is refused when that write fails,
//! so a call that cannot be recorded does not run. Its completion line carries the `intent` id of
//! that line. A line that cannot be written later makes the server refuse every tool with an
//! effect from then on.
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

use crate::confine::Refusal;
use crate::guard::Class;
use crate::redact::{MASK, Mask};
use crate::report::output_codes;
use crate::tools::{Called, Server, Tool};

pub(crate) const AUDIT_LOG_FAILED: &str = "CLY-MCP-AUDIT-LOG-FAILED";

/// Before a call is dispatched: the intent line of a call with an effect, when the server keeps a
/// log and offers effects. `Err` means the log cannot be written and the call is refused.
pub(crate) fn begin(server: &Server, call: &Call<'_>) -> Result<Option<String>, ()> {
    match server.audit.as_ref().filter(|_| server.allow_effects) {
        Some(audit) => audit.begin(&server.mask, call),
        None => Ok(None),
    }
}

/// The refusal of a tool with an effect when the log cannot be written.
pub(crate) fn failure() -> Refusal {
    Refusal::new(
        AUDIT_LOG_FAILED,
        "",
        "The audit log cannot be written, so no tool with an effect runs. A person can restart clyote mcp once the log is writable.",
    )
}

/// The longest string of an argument that a line keeps whole.
const MAX_ARGUMENT_BYTES: usize = 2048;

pub(crate) struct Audit {
    /// The file, resolved: no tool takes it as an argument.
    path: PathBuf,
    file: Mutex<File>,
    failed: AtomicBool,
    /// The number of the next intent line, with the start time making an id unique in a file that
    /// several servers append to.
    next_intent: AtomicU64,
}

impl Audit {
    /// Open `path`, already resolved, for append, creating it.
    pub(crate) fn open(path: &Path) -> std::io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            path: path.to_path_buf(),
            file: Mutex::new(file),
            failed: AtomicBool::new(false),
            next_intent: AtomicU64::new(1),
        })
    }

    /// The resolved path of the file.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// A line could not be written: no tool with an effect runs any more.
    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    /// Before a call is dispatched: write and flush the intent line of a call with an effect and
    /// return its id, or `Ok(None)` for a call without one. `Err` means the line could not be
    /// written, and the call is refused.
    fn begin(&self, mask: &Mask, call: &Call<'_>) -> Result<Option<String>, ()> {
        let Some(tool) = call
            .tool
            .filter(|tool| tool.class_for(call.arguments).has_effect())
        else {
            return Ok(None);
        };
        let id = format!(
            "{:x}-{}",
            call.started
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
            self.next_intent.fetch_add(1, Ordering::SeqCst)
        );
        let line = json!({
            "time": rfc3339(call.started),
            "phase": "intent",
            "intent": id,
            "tool": call.name,
            "arguments": arguments_of(mask, call),
            "effect": tool.class_for(call.arguments).effect(),
        });
        if self.append(&line) {
            Ok(Some(id))
        } else {
            Err(())
        }
    }

    /// Append the line of one call. `intent` is the id of the intent line written before it ran.
    pub(crate) fn record(
        &self,
        mask: &Mask,
        call: &Call<'_>,
        called: &Called,
        intent: Option<&str>,
    ) {
        let tool = call.tool;
        let class = tool.map(|tool| tool.class_for(call.arguments));
        let mut line = json!({
            "time": rfc3339(call.started),
            "tool": call.name,
            "arguments": arguments_of(mask, call),
            "effect": class.map_or("unknown", Class::effect),
            "network": tool.is_some_and(|tool| tool.network),
            "outcome": outcome(called),
            "duration_ms": u64::try_from(call.took.as_millis()).unwrap_or(u64::MAX),
        });
        if let Some(intent) = intent {
            line["intent"] = Value::from(intent);
        }
        if class == Some(Class::Spends)
            && let Some(tokens) = tokens(called)
        {
            line["tokens"] = tokens;
        }
        self.append(&line);
    }

    /// Append one line and flush it; a failure stops every tool with an effect from then on.
    fn append(&self, line: &Value) -> bool {
        let mut text = line.to_string();
        text.push('\n');
        let written = self.file.lock().map_err(|_| ()).and_then(|mut file| {
            file.write_all(text.as_bytes())
                .and_then(|()| file.flush())
                .map_err(|_| ())
        });
        if written.is_err() {
            self.failed.store(true, Ordering::SeqCst);
        }
        written.is_ok()
    }
}

/// The arguments of a call as a line keeps them: secrets redacted, every `--secret-env`
/// value masked in the whole text, and only then each long string cut. Cutting first would leave
/// the start of a secret that straddles the cut, which no mask recognizes.
fn arguments_of(mask: &Mask, call: &Call<'_>) -> Value {
    let arguments = redacted(call.arguments);
    let Value::Object(masked) = mask.value(Value::Object(arguments)) else {
        return Value::Object(Map::new());
    };
    Value::Object(shortened(&masked))
}

/// The arguments without what carries a secret or its reference, whatever the tool, a name no
/// tool has included: every argument named after a secret, whole; the value of an entry of a
/// `NAME=VALUE` list whose NAME is one of a credential, where someone pasted it as a plain value;
/// and in every text the user, password and credential parameters of an address.
fn redacted(arguments: &Map<String, Value>) -> Map<String, Value> {
    arguments
        .iter()
        .map(|(argument, value)| {
            let value = match value {
                _ if argument.contains("secret") => Value::from(MASK),
                Value::Array(entries) => entries.iter().map(redacted_entry).collect(),
                Value::String(text) => Value::from(redacted_address(text)),
                value => value.clone(),
            };
            (argument.clone(), value)
        })
        .collect()
}

/// One entry of a list, with its value redacted when it is `NAME=VALUE` and NAME is a credential's.
fn redacted_entry(entry: &Value) -> Value {
    let Some(text) = entry.as_str() else {
        return entry.clone();
    };
    match text.split_once('=') {
        Some((name, _)) if carries_credential(name) => Value::from(format!("{name}={MASK}")),
        _ => Value::from(redacted_address(text)),
    }
}

fn carries_credential(name: &str) -> bool {
    let key = name.to_ascii_lowercase();
    key != "primary_key"
        && (clyote_core::authoring::credential_name(name)
            || ["secret", "password", "credential", "signature"]
                .iter()
                .any(|word| key.contains(word))
            || key.ends_with("token")
            || key.ends_with("_key"))
}

/// `text` with `user:password` of each address in it, and the value of each query parameter named
/// like a credential, redacted. The rest is kept as it was written.
fn redacted_address(text: &str) -> String {
    let mut kept = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("://") {
        let (before, after) = rest.split_at(at + 3);
        kept.push_str(before);
        let authority = after.find(['/', '?', '#', ' ']).unwrap_or(after.len());
        rest = match after[..authority].rfind('@') {
            Some(user) => {
                kept.push_str(MASK);
                &after[user..]
            }
            None => after,
        };
    }
    kept.push_str(rest);
    if !kept.contains('?') {
        return kept;
    }
    let mut out = String::with_capacity(kept.len());
    // The first part has no parameter; each other one starts after a `?`, a `&` or a `#`.
    for (index, part) in kept.split_inclusive(['?', '&', '#']).enumerate() {
        let (body, mark) = match part.char_indices().last() {
            Some((at, '?' | '&' | '#')) => part.split_at(at),
            _ => (part, ""),
        };
        match body.split_once('=') {
            Some((name, _)) if index > 0 && carries_credential(name) => {
                out.push_str(&format!("{name}={MASK}"));
            }
            _ => out.push_str(body),
        }
        out.push_str(mark);
    }
    out
}

/// What the line says of the call itself.
pub(crate) struct Call<'a> {
    /// `None` for a name no tool has.
    pub(crate) tool: Option<&'a Tool>,
    pub(crate) name: &'a str,
    pub(crate) arguments: &'a Map<String, Value>,
    pub(crate) started: SystemTime,
    pub(crate) took: Duration,
}

impl<'a> Call<'a> {
    pub(crate) fn new(
        tool: Option<&'a Tool>,
        name: &'a str,
        arguments: &'a Map<String, Value>,
    ) -> Self {
        Self {
            tool,
            name,
            arguments,
            started: SystemTime::now(),
            took: Duration::ZERO,
        }
    }
}

/// The arguments with each long string cut, so a line stays a line.
fn shortened(arguments: &Map<String, Value>) -> Map<String, Value> {
    arguments
        .iter()
        .map(|(name, value)| {
            let value = match value {
                Value::String(text) if text.len() > MAX_ARGUMENT_BYTES => {
                    let mut end = MAX_ARGUMENT_BYTES;
                    while !text.is_char_boundary(end) {
                        end -= 1;
                    }
                    Value::String(format!("{}…", &text[..end]))
                }
                other => other.clone(),
            };
            (name.clone(), value)
        })
        .collect()
}

/// How the call ended: the exit code and the codes of the diagnostics, or why it was refused.
fn outcome(called: &Called) -> Value {
    let reply = match called {
        Called::Cancelled => return json!({"status": "cancelled"}),
        Called::Unknown => return json!({"status": "unknown_tool"}),
        Called::Invalid(_) => return json!({"status": "invalid_params"}),
        Called::Reply(reply) => reply,
    };
    let mut codes: Vec<&str> = reply.body["diagnostics"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item["code"].as_str())
                .collect()
        })
        .unwrap_or_default();
    // A failed command writes its error object to standard output, which the tool returns as
    // `output`: its codes count as the codes of the diagnostics, once each. Codes only, never text.
    if reply.is_error {
        for code in output_codes(&reply.body) {
            if !codes.contains(&code) {
                codes.push(code);
            }
        }
    }
    let mut outcome = Map::new();
    match reply.body.get("exit_code") {
        _ if reply.body["timed_out"] == true => {
            outcome.insert("status".to_owned(), json!("timed_out"));
        }
        Some(code) if !code.is_null() => {
            outcome.insert("status".to_owned(), json!("completed"));
            outcome.insert("exit_code".to_owned(), code.clone());
        }
        // A tool without a child, `explain`, has no exit code and is not refused when it succeeds.
        _ if !reply.is_error => {
            outcome.insert("status".to_owned(), json!("completed"));
        }
        _ => {
            outcome.insert("status".to_owned(), json!("refused"));
        }
    }
    if !codes.is_empty() {
        outcome.insert("codes".to_owned(), json!(codes));
    }
    if reply.body["output"]["status"] == "limit_reached"
        && let Some(limit) = reply.body["output"].get("limit")
    {
        outcome.insert(
            "limit".to_owned(),
            json!({
                "level": limit["level"],
                "key": limit["key"],
                "used": limit["used"],
                "limit": limit["limit"],
            }),
        );
    }
    Value::Object(outcome)
}

/// The tokens a run of `clyote enrich` used, as its result states them.
fn tokens(called: &Called) -> Option<Value> {
    let Called::Reply(reply) = called else {
        return None;
    };
    let output = reply.body.get("output")?;
    let input = output.get("input_tokens")?.as_u64()?;
    let produced = output.get("output_tokens")?.as_u64()?;
    Some(json!({"input": input, "output": produced}))
}

/// `time` as `2026-12-05T10:00:00.123Z`.
fn rfc3339(time: SystemTime) -> String {
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = since.as_secs();
    let (days, rest) = (seconds / 86_400, seconds % 86_400);
    // The civil date of a day count (Howard Hinnant's algorithm).
    let shifted = i64::try_from(days).unwrap_or_default() + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60,
        since.subsec_millis()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_written_in_utc_to_the_millisecond() {
        assert_eq!(rfc3339(UNIX_EPOCH), "1970-01-01T00:00:00.000Z");
        let leap_day = UNIX_EPOCH + Duration::new(1_709_210_096, 7_000_000);
        assert_eq!(rfc3339(leap_day), "2024-02-29T12:34:56.007Z");
        let later = UNIX_EPOCH + Duration::from_secs(1_796_468_400);
        assert_eq!(rfc3339(later), "2026-12-05T11:00:00.000Z");
    }

    fn failed(body: Value) -> Called {
        Called::Reply(crate::tools::Reply {
            body,
            is_error: true,
        })
    }

    /// Redaction goes by the name of the argument, so every argument that takes a secret or its
    /// reference has `secret` in its name, and no tool is listed.
    #[test]
    fn an_argument_that_carries_a_secret_is_redacted_whatever_the_tool() {
        for tool in crate::tools::TOOLS {
            for property in tool.properties {
                let takes = matches!(
                    property.kind,
                    crate::tools::Kind::TextList { secrets: true }
                );
                assert!(
                    !takes || property.name.contains("secret"),
                    "{} {}",
                    tool.name,
                    property.name
                );
            }
        }
        let arguments = json!({
            "source_secret": ["token=env:MADEUP"],
            "enrich_api_key_secret": "madeup-pasted-key",
            "secrets": "madeup-misspelled",
            "source_value": ["host=db.example.com", "password=madeup-password", "api_key=madeup"],
            "primary_key": "id",
            "header": ["Authorization=Bearer madeup-key", "X-Api-Key=madeup-key", "Accept=text/csv"],
            "param": ["api_key=madeup-key", "status=open"],
            "stream": ["orders=/orders?status=open&api_key=madeup-key"],
            "url": "https://madeup-user:madeup-pass@api.example.test/v1?token=madeup-key&page=2#top",
        });
        let kept = Value::Object(redacted(arguments.as_object().unwrap()));
        assert_eq!(
            kept,
            json!({
                "source_secret": MASK,
                "enrich_api_key_secret": MASK,
                "secrets": MASK,
                "source_value": [
                    "host=db.example.com",
                    format!("password={MASK}"),
                    format!("api_key={MASK}"),
                ],
                "primary_key": "id",
                "header": [
                    format!("Authorization={MASK}"),
                    format!("X-Api-Key={MASK}"),
                    "Accept=text/csv",
                ],
                "param": [format!("api_key={MASK}"), "status=open"],
                "stream": [format!("orders=/orders?status=open&api_key={MASK}")],
                "url": format!("https://{MASK}@api.example.test/v1?token={MASK}&page=2#top"),
            })
        );
    }

    #[test]
    fn the_codes_of_a_failure_on_standard_output_reach_the_outcome() {
        // `clyote run --json` writes its one error object to standard output; the tool returns it
        // as `output` and standard error holds only the text line, which is a message.
        let called = failed(json!({
            "exit_code": 2,
            "output": {
                "code": "CLY-RUN-IDEMPOTENCY-KEY-INVALID",
                "diagnostics": [{"code": "ENR-FIELD-REQUIRED", "message": "a secret text"}],
            },
            "messages": ["CLY-RUN-IDEMPOTENCY-KEY-INVALID"],
        }));
        let outcome = outcome(&called);
        assert_eq!(outcome["status"], "completed");
        assert_eq!(outcome["exit_code"], 2);
        assert_eq!(
            outcome["codes"],
            json!(["CLY-RUN-IDEMPOTENCY-KEY-INVALID", "ENR-FIELD-REQUIRED"])
        );
        assert!(!outcome.to_string().contains("secret"), "{outcome}");
    }

    #[test]
    fn a_code_is_counted_once_and_only_a_code_shaped_string_is() {
        let called = failed(json!({
            "exit_code": 2,
            "diagnostics": [{"code": "CLY-RUN-MAX-RUNS-INVALID"}],
            "output": {"code": "CLY-RUN-MAX-RUNS-INVALID", "diagnostics": [{"code": "not a code, a sentence"}]},
        }));
        assert_eq!(
            outcome(&called)["codes"],
            json!(["CLY-RUN-MAX-RUNS-INVALID"])
        );
    }

    #[test]
    fn the_code_of_an_output_that_is_no_failure_is_no_diagnostic() {
        let called = Called::Reply(crate::tools::Reply {
            body: json!({"exit_code": 0, "output": {"code": "CLY-SYNC-MODE-INVALID"}}),
            is_error: false,
        });
        assert!(outcome(&called).get("codes").is_none());
    }

    #[test]
    fn a_long_argument_is_cut_at_a_character_boundary() {
        let mut arguments = Map::new();
        arguments.insert("note".to_owned(), json!("é".repeat(MAX_ARGUMENT_BYTES)));
        let cut = shortened(&arguments);
        let text = cut["note"].as_str().unwrap();
        assert!(text.ends_with('…') && text.len() <= MAX_ARGUMENT_BYTES + 3);
    }
}

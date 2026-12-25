//! The webhook listener of a `clyote serve` that hosts one pipeline (experimental).
//!
//! The listener belongs to a `clyote run` child, which owns the pipeline's plan, its feed and
//! its commit: records arrive at the child's socket, and the child answers a request after the
//! batch that holds its records is committed. The service starts that child when it starts,
//! gives it the address and port it was configured with, and starts it again whenever it ends
//! (a session reaches its maximum duration, a run fails) after a short wait that grows with
//! failures in a row. A run that ends with exit code 0 is not a failure, however short. While no
//! child runs, the port refuses connections and a sender posts again, which is what the retryable
//! statuses ask of it anyway.
//!
//! A restart can fix what went wrong while the service ran, not what was wrong at the start. A
//! child that exits with `EXIT_NOT_STARTED` (a secret it needs is unavailable, the listener
//! could not bind, the configuration is invalid) ends the service at once, naming the code the
//! child gave. A child that fails [`MAX_FAILURES_IN_A_ROW`] times in a row, each time before
//! [`HEALTHY`], ends it as well. The service exits with a non-zero code in both cases, so the
//! platform that runs it sees the failure instead of a service that is up and takes nothing.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_FAILED};
use uuid::Uuid;

use super::{Children, RunSlots, ServeArgs, log, run_command, service_child_output};

/// A child that lived at least this long is not counted as a failure.
const HEALTHY: Duration = Duration::from_secs(60);
const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// A child that ended well sooner than this is started again only after a wait of this long, so
/// that the loop does not spin.
const SHORTEST_SESSION: Duration = Duration::from_secs(1);
/// Children that fail this many times in a row, each within [`HEALTHY`], end the service.
const MAX_FAILURES_IN_A_ROW: u32 = 10;

const NOT_GIVEN_UP: u8 = 0;
const GAVE_UP_NOT_STARTED: u8 = 1;
const GAVE_UP_FAILING: u8 = 2;

/// What `GET /webhooks` answers: the settings the listener was given and whether it runs now.
pub(super) struct WebhookStatus {
    address: String,
    port: u16,
    paths: Vec<String>,
    public: bool,
    running: AtomicBool,
    restarts: AtomicU32,
    /// Why the supervisor stopped restarting, when it did.
    gave_up: AtomicU8,
}

impl WebhookStatus {
    /// The exit code the service ends with when the supervisor gave up, and the message for
    /// the person who started it.
    pub(super) fn gave_up(&self) -> Option<(u8, String)> {
        match self.gave_up.load(Ordering::SeqCst) {
            GAVE_UP_NOT_STARTED => Some((
                EXIT_NOT_STARTED,
                "CLY-SERVE-WEBHOOK-STOPPED: the run that holds the webhook listener could not start, and a restart cannot change that; the service stopped (see the clyote_serve_webhook_stopped event for the diagnostic code)".to_owned(),
            )),
            GAVE_UP_FAILING => Some((
                EXIT_RUN_FAILED,
                format!("CLY-SERVE-WEBHOOK-STOPPED: the run that holds the webhook listener failed {MAX_FAILURES_IN_A_ROW} times in a row; the service stopped"),
            )),
            _ => None,
        }
    }

    pub(super) fn body(&self) -> Vec<u8> {
        serde_json::json!({
            "webhook": {
                "address": self.address,
                "port": self.port,
                "paths": self.paths,
                "public": self.public,
                "running": self.running.load(Ordering::SeqCst),
                "restarts": self.restarts.load(Ordering::SeqCst),
            }
        })
        .to_string()
        .into_bytes()
    }
}

/// The status of the listener this service must run, or `None` for a pipeline that declares no
/// webhook stream. A pipeline that declares one and has no port is refused.
pub(super) fn prepare(
    loaded: &clyote_core::ValidatedConfiguration,
    args: &ServeArgs,
) -> Result<Option<Arc<WebhookStatus>>, String> {
    let streams = loaded.plan.webhook_streams();
    if streams.is_empty() {
        return Ok(None);
    }
    let Some(port) = args.webhook.webhook_port else {
        return Err(
            "CLY-SERVE-WEBHOOK-PORT-REQUIRED: this pipeline declares a webhook stream; pass --webhook-port (and --webhook-bind to listen beyond loopback)"
                .to_owned(),
        );
    };
    if port == 0 {
        return Err(
            "CLY-SERVE-WEBHOOK-PORT-REQUIRED: --webhook-port 0 picks another port at every restart, and a sender could never know where to post; give a fixed port"
                .to_owned(),
        );
    }
    if args.max_active_runs > 1 {
        return Err(
            "CLY-SERVE-WEBHOOK-ACTIVE-RUNS: a pipeline with a webhook stream needs --max-active-runs 1, because a second run would try to bind the listener's port"
                .to_owned(),
        );
    }
    let ip = args.webhook.address().map_err(|_| {
        "CLY-RUN-WEBHOOK-LISTENER-FAILED: --webhook-bind is not an IP address".to_owned()
    })?;
    Ok(Some(Arc::new(WebhookStatus {
        address: ip.to_string(),
        port,
        paths: streams
            .iter()
            .filter_map(|(_, settings)| {
                settings
                    .webhook
                    .as_ref()
                    .map(|webhook| webhook.path.clone())
            })
            .collect(),
        public: !ip.is_loopback(),
        running: AtomicBool::new(false),
        restarts: AtomicU32::new(0),
        gave_up: AtomicU8::new(NOT_GIVEN_UP),
    })))
}

fn sleep_unless_stopping(wait: Duration, stopping: &AtomicBool) {
    let end = Instant::now() + wait;
    while !stopping.load(Ordering::SeqCst) && Instant::now() < end {
        thread::sleep(Duration::from_millis(50));
    }
}

/// The failures in a row once a child ended, and how long to wait before the next one. `clean` is
/// an exit with code 0: a session that reached its limit, however short that limit is.
fn after_child(failures: u32, clean: bool, lived: Duration) -> (u32, Duration) {
    let failures = if clean || lived >= HEALTHY {
        0
    } else {
        failures.saturating_add(1)
    };
    let wait = if failures > 0 {
        Duration::from_secs(1)
            .saturating_mul(1 << failures.min(5))
            .min(LONGEST_WAIT)
    } else if lived < SHORTEST_SESSION {
        SHORTEST_SESSION
    } else {
        Duration::from_millis(100)
    };
    (failures, wait)
}

/// Keep one `clyote run` child alive, which runs the listener, until the service stops.
pub(super) fn supervise(
    args: Arc<ServeArgs>,
    children: Arc<Children>,
    slots: Arc<RunSlots>,
    stopping: Arc<AtomicBool>,
    status: Arc<WebhookStatus>,
) -> Option<JoinHandle<()>> {
    thread::Builder::new()
        .name("clyote-webhook-supervisor".to_owned())
        .spawn(move || {
            let mut failures = 0u32;
            while !stopping.load(Ordering::SeqCst) {
                // The child holds an extraction slot for as long as it runs.
                let Some(slot) = slots.try_acquire() else {
                    sleep_unless_stopping(Duration::from_secs(1), &stopping);
                    continue;
                };
                let Ok(exe) = std::env::current_exe() else {
                    return;
                };
                let key = format!("webhook-{}", Uuid::new_v4().simple());
                let Some(mut command) = run_command(exe, &key, &args) else {
                    return;
                };
                status.running.store(true, Ordering::SeqCst);
                let started = Instant::now();
                let outcome = service_child_output(&mut command, &children, |event| {
                    log::emit_relayed(&event)
                });
                status.running.store(false, Ordering::SeqCst);
                drop(slot);
                status.restarts.fetch_add(1, Ordering::SeqCst);
                let exit = outcome
                    .as_ref()
                    .ok()
                    .and_then(|output| output.status.code());
                let (in_a_row, wait) = after_child(failures, exit == Some(0), started.elapsed());
                failures = in_a_row;
                if stopping.load(Ordering::SeqCst) {
                    return;
                }
                let not_started = exit == Some(i32::from(EXIT_NOT_STARTED));
                if not_started || failures >= MAX_FAILURES_IN_A_ROW {
                    // A failed `run --json` writes its one error object to standard output.
                    let code = outcome
                        .as_ref()
                        .ok()
                        .and_then(|output| diagnostic_code(&output.stdout));
                    log::emit(&serde_json::json!({
                        "severity": "ERROR",
                        "message": "clyote_serve_webhook_stopped",
                        "reason": if not_started { "not_started" } else { "failing_in_a_row" },
                        "error_code": code,
                        "exit_code": exit,
                        "failures_in_a_row": failures,
                    }));
                    status.gave_up.store(
                        if not_started {
                            GAVE_UP_NOT_STARTED
                        } else {
                            GAVE_UP_FAILING
                        },
                        Ordering::SeqCst,
                    );
                    // The service ends: its server stops taking requests and drains.
                    stopping.store(true, Ordering::SeqCst);
                    return;
                }
                log::emit(&serde_json::json!({
                    "severity": "NOTICE",
                    "message": "clyote_serve_webhook_restart",
                    "exited_cleanly": outcome.as_ref().is_ok_and(|output| output.status.success()),
                    "failures_in_a_row": failures,
                }));
                sleep_unless_stopping(wait, &stopping);
            }
        })
        .ok()
}

/// The `CLY-…` diagnostic code in a child's error object, when it names one.
fn diagnostic_code(answer: &[u8]) -> Option<String> {
    let answer: serde_json::Value = serde_json::from_slice(answer).ok()?;
    ["error_code", "code"]
        .iter()
        .filter_map(|key| answer.get(key).and_then(serde_json::Value::as_str))
        .find(|code| {
            clyote_core::product::diagnostic::has_prefix(code)
                && code.len() <= 96
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'-')
        })
        .map(str::to_owned)
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/webhook_tests.rs"]
mod tests;

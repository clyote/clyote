//! `clyote serve --serve-project`: the process side of hosting several pipelines. It reads the
//! serve project, runs each run of a Clyote pipeline in this process (so runs that name one
//! `budget_group` draw from one window) and each run of a `clyote-transform` pipeline as a `clyote-transform run` child
//! (`clyote-transform`), answers the routes with a pipeline selector, and stops within the project's
//! shutdown deadline. The loops, the admission and the `after` chains are in `multi`.
use clyote_runtime::companion::Located;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use clyote_core::execution::{
    CancellationPort, RequestObserver, RequestPurpose, RetryAttempt, RetryReason, StatusClass,
    TransportCause,
};
use clyote_runtime::result::Collect;
use hyper::HeaderMap;
use hyper::body::Incoming;
use serde_json::{Value, json};

use super::multi::{Host, HostedPipeline, HostedRunner, SystemWallClock, loop_refused};
use super::project::{self, ServeProject, Trigger};
use super::readiness::{self, Readiness};
use super::routes::{Reply, read_limited};
use super::server::ConnTimers;
use super::transform::{self, TransformRunner};
use super::{
    Children, PUBSUB_BODY_TIMEOUT, PUBSUB_ENVELOPE_LIMIT, ServeArgs, log, maintenance,
    pubsub_answer, pubsub_idempotency_key, resolve_run_idempotency_key,
};
use crate::commands::run::{self, RunHost};
use crate::commands::telemetry::Telemetry;
#[cfg(feature = "otel")]
use crate::commands::telemetry::trace_context::request_context;

impl maintenance::RunActivity for HostedPipeline {
    fn is_idle(&self) -> bool {
        HostedPipeline::is_idle(self)
    }
}

/// Cancellation of the in-process runs: the host's stop flag.
#[derive(Clone)]
struct StopCancellation(Arc<AtomicBool>);

impl CancellationPort for StopCancellation {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

/// What the requests of one budget group did, summed over the process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct GroupCounts {
    pub(super) requests: u64,
    pub(super) waits: u64,
    pub(super) wait: Duration,
}

/// The request observer of every in-process run: it counts the budget-group requests and waits of
/// the process, and passes everything on to the telemetry's observer.
pub(super) struct ServeObserver {
    inner: Option<Arc<dyn RequestObserver>>,
    groups: Arc<Mutex<BTreeMap<String, GroupCounts>>>,
}

impl ServeObserver {
    pub(super) fn new(inner: Option<Arc<dyn RequestObserver>>) -> Self {
        Self {
            inner,
            groups: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// An observer for the runs of one pipeline: it passes everything on to `inner`, the
    /// telemetry's observer of that pipeline, and counts into this observer's groups.
    pub(super) fn scoped(&self, inner: Option<Arc<dyn RequestObserver>>) -> Self {
        Self {
            inner,
            groups: Arc::clone(&self.groups),
        }
    }

    pub(super) fn groups(&self) -> BTreeMap<String, GroupCounts> {
        self.groups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn count(&self, group: &str, update: impl FnOnce(&mut GroupCounts)) {
        let mut groups = self.groups.lock().unwrap_or_else(PoisonError::into_inner);
        update(groups.entry(group.to_owned()).or_default());
    }
}

impl RequestObserver for ServeObserver {
    fn attempt_finished(&self, stream: &str, status: StatusClass, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.attempt_finished(stream, status, duration);
        }
    }

    fn attempt_failed(&self, stream: &str, cause: TransportCause, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.attempt_failed(stream, cause, duration);
        }
    }

    fn retry_scheduled(&self, stream: &str, reason: RetryReason, attempt: RetryAttempt) {
        if let Some(inner) = &self.inner {
            inner.retry_scheduled(stream, reason, attempt);
        }
    }

    fn backoff_waited(&self, stream: &str, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.backoff_waited(stream, duration);
        }
    }

    fn auxiliary_attempt_finished(
        &self,
        purpose: RequestPurpose,
        stream: Option<&str>,
        status: StatusClass,
        duration: Duration,
    ) {
        if let Some(inner) = &self.inner {
            inner.auxiliary_attempt_finished(purpose, stream, status, duration);
        }
    }

    fn files_landed(&self, stream: &str, status: &'static str, count: u64) {
        if let Some(inner) = &self.inner {
            inner.files_landed(stream, status, count);
        }
    }

    fn pages_read(&self, stream: &str, count: u64) {
        if let Some(inner) = &self.inner {
            inner.pages_read(stream, count);
        }
    }

    fn file_bytes_stored(&self, stream: &str, bytes: u64) {
        if let Some(inner) = &self.inner {
            inner.file_bytes_stored(stream, bytes);
        }
    }

    fn file_landing(&self, event: &clyote_core::file_download::FileLandingEvent<'_>) {
        if let Some(inner) = &self.inner {
            inner.file_landing(event);
        }
    }

    fn partition_retries(&self, stream: &str, outcome: &'static str, count: u64) {
        if let Some(inner) = &self.inner {
            inner.partition_retries(stream, outcome, count);
        }
    }

    fn credential_rested(&self, stream: &str, credential: &str) {
        if let Some(inner) = &self.inner {
            inner.credential_rested(stream, credential);
        }
    }

    fn credential_removed(&self, stream: &str, credential: &str) {
        if let Some(inner) = &self.inner {
            inner.credential_removed(stream, credential);
        }
    }

    fn budget_group_request(&self, group: &str) {
        self.count(group, |counts| counts.requests += 1);
        if let Some(inner) = &self.inner {
            inner.budget_group_request(group);
        }
    }

    fn budget_group_waited(&self, group: &str, duration: Duration) {
        self.count(group, |counts| {
            counts.waits += 1;
            counts.wait += duration;
        });
        if let Some(inner) = &self.inner {
            inner.budget_group_waited(group, duration);
        }
    }
}

/// One hosted pipeline as the runner and the status route see it.
struct Entry {
    pipeline: PathBuf,
    pin: Option<String>,
    /// A `clyote-transform` pipeline: its runs are `clyote-transform run` children.
    transform: bool,
    /// The stage a `clyote-transform` run executes, passed as `--stage`.
    stage: Option<String>,
    /// The stages of a Clyote pipeline that the project lists as entries of their own.
    listed_stages: Vec<String>,
}

/// Runs each run of a Clyote pipeline in this process, with the body `clyote run` itself uses,
/// and each run of a `clyote-transform` pipeline as a `clyote-transform run` child.
struct InProcessRunner {
    entries: BTreeMap<String, Entry>,
    /// Present when the project lists a `clyote-transform` pipeline.
    transform: Option<TransformRunner>,
    /// Where the children of the stages are registered, and what gives them their memory.
    children: Arc<Children>,
    environment: Vec<(String, String)>,
    resources: super::super::resources::ResourceArgs,
    runs_sharing: u32,
    telemetry: Arc<Telemetry>,
    observer: Arc<ServeObserver>,
    cancellation: StopCancellation,
}

impl HostedRunner for InProcessRunner {
    fn run(&self, pipeline: &HostedPipeline, idempotency_key: &str) -> (u16, Vec<u8>) {
        let Some(entry) = self.entries.get(&pipeline.id) else {
            return (500, br#"{"code":"configuration_invalid"}"#.to_vec());
        };
        if entry.transform {
            return match &self.transform {
                Some(transform) => crate::commands::notify::hosted_stage(
                    &entry.pipeline,
                    entry.stage.as_deref(),
                    entry.pin.as_deref(),
                    &self.cancellation,
                    || {
                        transform.run(
                            &pipeline.id,
                            &entry.pipeline,
                            entry.stage.as_deref(),
                            entry.pin.as_deref(),
                            idempotency_key,
                        )
                    },
                ),
                None => (500, br#"{"code":"runtime_unavailable"}"#.to_vec()),
            };
        }
        let args = run::hosted_run_args(
            entry.pipeline.clone(),
            idempotency_key.to_owned(),
            self.resources.clone(),
        )
        .without_stages(entry.listed_stages.clone());
        let host = RunHost {
            cancellation: &self.cancellation,
            telemetry: &self.telemetry,
            pipeline_pin: entry.pin.clone(),
            runs_sharing: self.runs_sharing,
            request_observer: Some(Arc::new(
                self.observer
                    .scoped(self.telemetry.request_observer_for(&pipeline.id)),
            ) as Arc<dyn RequestObserver>),
            process_context: false,
            service: Some(run::ServedStages {
                children: &self.children,
                environment: &self.environment,
            }),
        };
        let mut console = Collect::default();
        let code = run::execute(&args, &mut console, &host);
        super::project_service_output(
            code == 0,
            console.stdout.as_bytes(),
            console.stderr.as_bytes(),
        )
    }
}

/// The readiness of every hosted pipeline: ready only when each is.
pub(super) struct HostReadiness {
    entries: Vec<(String, Readiness)>,
}

impl HostReadiness {
    pub(super) fn new(entries: Vec<(String, Readiness)>) -> Self {
        Self { entries }
    }

    /// The status and body of `GET /readyz`. The pipelines are checked at once, each through its
    /// own cache, so the answer takes as long as the slowest pipeline, not their sum.
    pub(super) fn report(&self) -> (u16, Vec<u8>) {
        let reports: Vec<readiness::Report> = std::thread::scope(|scope| {
            let handles: Vec<_> = self
                .entries
                .iter()
                .map(|(_, readiness)| scope.spawn(|| readiness.report()))
                .collect();
            handles
                .into_iter()
                .map(|handle| {
                    handle.join().unwrap_or(readiness::Report {
                        configuration: false,
                        secrets: false,
                        control_store: false,
                    })
                })
                .collect()
        });
        let ready = reports.iter().all(|report| report.ready());
        let pipelines: serde_json::Map<String, Value> = self
            .entries
            .iter()
            .zip(&reports)
            .map(|((id, _), report)| {
                let body = serde_json::from_slice(&report.body()).unwrap_or(Value::Null);
                (id.clone(), body)
            })
            .collect();
        let body = json!({"ready": ready, "pipelines": pipelines});
        (
            if ready { 200 } else { 503 },
            serde_json::to_vec(&body).unwrap_or_default(),
        )
    }
}

/// Everything the routes of a serve project need.
pub(super) struct Hosted {
    pub(super) host: Arc<Host>,
    pub(super) readiness: HostReadiness,
    /// Each pipeline's arguments, as `GET /status` reads them.
    statuses: BTreeMap<String, Arc<ServeArgs>>,
}

impl Hosted {
    pub(super) fn new(
        host: Arc<Host>,
        readiness: HostReadiness,
        statuses: BTreeMap<String, Arc<ServeArgs>>,
    ) -> Self {
        Self {
            host,
            readiness,
            statuses,
        }
    }
}

/// The path of a request target and its query parameters. `None` for a query that is not plain
/// `key=value` pairs, each key once.
fn split_target(target: &str) -> Option<(&str, BTreeMap<&str, &str>)> {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut parameters = BTreeMap::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=')?;
        if value.contains('%') || parameters.insert(key, value).is_some() {
            return None;
        }
    }
    Some((path, parameters))
}

/// The hosted pipeline a request names with `pipeline=`, or the answer that refuses it.
/// Only the parameters in `allowed` may appear.
fn selected<'a>(
    hosted: &'a Hosted,
    parameters: &BTreeMap<&str, &str>,
    allowed: &[&str],
) -> Result<&'a Arc<HostedPipeline>, Reply> {
    if parameters.keys().any(|key| !allowed.contains(key)) {
        return Err(Reply::json(
            400,
            br#"{"code":"invalid_request"}"#.as_slice(),
        ));
    }
    let Some(id) = parameters.get("pipeline") else {
        return Err(Reply::json(
            400,
            br#"{"code":"pipeline_required"}"#.as_slice(),
        ));
    };
    hosted
        .host
        .pipeline(id)
        .ok_or_else(|| Reply::json(404, br#"{"code":"pipeline_unknown"}"#.as_slice()))
}

/// A run requested over HTTP: the admission of a tick, then the run on the blocking pool.
async fn run_now(
    hosted: &Arc<Hosted>,
    id: String,
    idempotency_key: String,
    #[cfg(feature = "otel")] trace_context: opentelemetry::Context,
) -> Option<(u16, Vec<u8>)> {
    let hosted = Arc::clone(hosted);
    tokio::task::spawn_blocking(move || {
        #[cfg(feature = "otel")]
        let _trace_context = trace_context.attach();
        let host = &hosted.host;
        let pipeline = host.pipeline(&id)?;
        let ticket = host.try_start(pipeline).ok()?;
        Some(host.run(ticket, &idempotency_key))
    })
    .await
    .ok()
    .flatten()
}

/// What a `GET /status` asks: with a `run_id`, one run; without one, the newest runs (`limit` is
/// optional).
fn status_selection(
    parameters: &BTreeMap<&str, &str>,
) -> Result<(Option<String>, Option<u64>), Reply> {
    let refused = |body: &'static [u8]| Err(Reply::json(400, body));
    let run_id = match parameters.get("run_id") {
        None => None,
        Some(value) => match uuid::Uuid::parse_str(value) {
            Ok(id) => Some(id.to_string()),
            Err(_) => return refused(br#"{"code":"run_id_invalid"}"#),
        },
    };
    let limit = match parameters.get("limit") {
        None => None,
        Some(value) => match value.parse::<u64>() {
            Ok(limit) if run_id.is_none() && crate::commands::status::listable(limit) => {
                Some(limit)
            }
            _ => return refused(br#"{"code":"limit_invalid"}"#),
        },
    };
    Ok((run_id, limit))
}

/// Answer one request of a serve project, after the pools admitted it. Probes are answered in
/// `routes`.
pub(super) async fn dispatch(
    hosted: &Arc<Hosted>,
    timers: &ConnTimers,
    method: &hyper::Method,
    target: &str,
    headers: &HeaderMap,
    body: Incoming,
) -> Reply {
    let Some((path, parameters)) = split_target(target) else {
        return Reply::json(400, br#"{"code":"invalid_request"}"#.as_slice());
    };
    match (method.as_str(), path) {
        ("GET", "/status") => {
            let pipeline = match selected(hosted, &parameters, &["pipeline", "run_id", "limit"]) {
                Ok(pipeline) => pipeline,
                Err(reply) => return reply,
            };
            let (run_id, limit) = match status_selection(&parameters) {
                Ok(selection) => selection,
                Err(reply) => return reply,
            };
            // A `clyote-transform` pipeline has no status route: `clyote-transform` reads its own runs.
            let Some(args) = hosted.statuses.get(&pipeline.id).cloned() else {
                return Reply::json(501, br#"{"code":"status_unavailable"}"#.as_slice());
            };
            match tokio::task::spawn_blocking(move || match run_id {
                Some(run_id) => super::execute_service_status(&run_id, &args),
                None => super::execute_service_status_list(limit, &args),
            })
            .await
            {
                Ok((status, body)) => Reply::json(status, body),
                Err(_) => Reply::json(500, br#"{"code":"runtime_unavailable"}"#.as_slice()),
            }
        }
        ("POST", "/run") => {
            let pipeline = match selected(hosted, &parameters, &["pipeline"]) {
                Ok(pipeline) => pipeline.id.clone(),
                Err(reply) => return reply,
            };
            use hyper::body::Body;
            if body.size_hint().exact().is_some_and(|length| length > 0)
                || headers.contains_key(hyper::header::TRANSFER_ENCODING)
            {
                return Reply::json(400, br#"{"code":"invalid_request"}"#.as_slice());
            }
            let idempotency_key = match resolve_run_idempotency_key(headers) {
                Ok(key) => key,
                Err((status, body)) => return Reply::json(status, body),
            };
            match run_now(
                hosted,
                pipeline,
                idempotency_key,
                #[cfg(feature = "otel")]
                request_context(headers, None),
            )
            .await
            {
                Some((status, body)) => Reply::json(status, body),
                None => Reply::busy(),
            }
        }
        ("POST", "/pubsub") => {
            let pipeline = match selected(hosted, &parameters, &["pipeline"]) {
                Ok(pipeline) => pipeline.id.clone(),
                Err(reply) => return reply,
            };
            let timeout = timers.body_budget().min(PUBSUB_BODY_TIMEOUT);
            let body = match read_limited(body, PUBSUB_ENVELOPE_LIMIT, timeout).await {
                Ok(body) => body,
                Err("envelope_timeout") => {
                    return Reply::json(408, br#"{"code":"envelope_timeout"}"#.as_slice());
                }
                Err(code) => return Reply::json(400, format!(r#"{{"code":"{code}"}}"#)),
            };
            let Some(idempotency_key) = pubsub_idempotency_key(&body) else {
                return Reply::json(400, br#"{"code":"envelope_invalid"}"#.as_slice());
            };
            match run_now(
                hosted,
                pipeline,
                idempotency_key,
                #[cfg(feature = "otel")]
                request_context(headers, Some(&body)),
            )
            .await
            {
                Some((status, body)) => {
                    let (status, body) = pubsub_answer(status, body);
                    Reply::json(status, body)
                }
                None => Reply::busy(),
            }
        }
        _ => Reply::json(404, br#"{"code":"not_found"}"#.as_slice()),
    }
}

/// The arguments of one hosted pipeline, as `GET /status`, readiness and the maintenance tick
/// read them: its document in the one-document form, and the process's flags.
fn pipeline_args(args: &ServeArgs, pipeline: &Path) -> ServeArgs {
    ServeArgs {
        serve_project: None,
        pipeline: Some(pipeline.to_path_buf()),
        bind: args.bind.clone(),
        port: args.port,
        max_active_runs: args.max_active_runs,
        resources: args.resources.clone(),
        // A serve project hosts no listener: a pipeline with a webhook stream is refused
        // when its run starts, with the code that names the missing setting.
        webhook: Default::default(),
        given: args.given,
    }
}

fn refuse(message: &str) -> ExitCode {
    eprintln!("{message}");
    ExitCode::from(EXIT_NOT_STARTED)
}

/// Serve the pipelines of the serve project at `path` until SIGTERM.
pub(super) fn serve_project(mut args: ServeArgs, path: &Path) -> ExitCode {
    if super::configured_pipeline_digest().is_some() {
        return refuse(
            "clyote serve --serve-project refuses CLYOTE_PIPELINE_CONFIG_SHA256: pin each pipeline with the sha256 of its entry",
        );
    }
    if std::env::var_os(clyote_core::product::env::MANIFEST_SHA256).is_some() {
        return refuse(
            "clyote serve --serve-project refuses CLYOTE_MANIFEST_SHA256: a single manifest pin cannot select several pipelines",
        );
    }
    // What is the whole process's is in the file beside the serve project, not in a Pipeline's.
    let beside = project::settings_beside(path);
    if let Ok(Some(settings)) = &beside {
        clyote_runtime::cli::settings_log(settings);
        // Of `serve`, the address and the port count here: `limits` size the runs.
        (args.bind, args.port) = args.address(Some(settings));
    }
    // Before the runs are sized; `limits` of the project win over it.
    clyote_core::settings::pin_process(beside.as_ref().ok().cloned().flatten());
    let load = |pipeline: &Path| super::load_selected_pipeline(Some(pipeline));
    let project = match project::read(path, &load, &args.resources) {
        Ok(project) => project,
        Err(failure) => {
            eprintln!("{}", super::CONFIGURATION_INVALID);
            eprint!("{}", failure.stderr_text());
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    // A file that is in the folder of no listed Pipeline: no load has said what is wrong with it.
    if let Err(failure) = beside {
        eprintln!("{}", super::CONFIGURATION_INVALID);
        eprint!("{}", failure.stderr_text());
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    let transform_program = match transform::startup_check(&project) {
        Ok(program) => program,
        Err(diagnostics) => {
            eprintln!("{}", super::CONFIGURATION_INVALID);
            eprintln!("{}", Value::Array(diagnostics));
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let transform_version = transform_program
        .as_ref()
        .map(|_| env!("CARGO_PKG_VERSION"));
    for loaded in project
        .entries
        .iter()
        .filter_map(project::ProjectEntry::loaded)
    {
        if let Err(message) = super::check_control_store(loaded) {
            return refuse(&message);
        }
    }
    // The stages an extraction entry runs itself: those the project does not list as entries.
    for entry in &project.entries {
        if let Some(loaded) = entry.loaded()
            && let Err(message) = super::check_stages(
                &entry.pipeline,
                &loaded.pipeline_id,
                &project.listed_stages(&entry.pipeline),
            )
        {
            return refuse(&message);
        }
    }
    let mut maintenance_passes = Vec::new();
    for entry in &project.entries {
        let pass = entry
            .loaded()
            .map(|loaded| super::maintenance_pass(loaded, Some(entry.pipeline.as_path())))
            .transpose();
        match pass {
            Ok(pass) => maintenance_passes.push(pass.flatten()),
            Err(message) => return refuse(message),
        }
    }
    let stopping = Arc::new(AtomicBool::new(false));
    let stopped_at = Arc::new(OnceLock::new());
    let (flag, at) = (Arc::clone(&stopping), Arc::clone(&stopped_at));
    let handler = move || {
        let _ = at.set(Instant::now());
        flag.store(true, Ordering::SeqCst);
    };
    if ctrlc::set_handler(handler).is_err() {
        return refuse("clyote serve could not install its shutdown handler");
    }
    let (listener, serve_auth) =
        match super::auth::listener_and_auth(args.bind.as_deref(), args.port) {
            Ok(configured) => configured,
            Err(message) => return refuse(&message),
        };
    let _settings_logs = Telemetry::take_settings(
        project
            .entries
            .first()
            .map(|entry| entry.pipeline.as_path()),
    );
    let telemetry = Arc::new(Telemetry::from_environment());
    // Counts the budget groups of the process; each run's own scope passes on to the telemetry.
    let observer = Arc::new(ServeObserver::new(None));
    let children = Arc::new(Children::default());
    let parts = Parts {
        telemetry: &telemetry,
        observer: &observer,
        stopping: &stopping,
        children: &children,
        transform: transform_program,
    };
    let (host, hosted) = build(&args, &project, parts);
    let loops = match host.spawn_loops() {
        Ok(loops) => loops,
        Err(pipeline_id) => {
            stopping.store(true, Ordering::SeqCst);
            return refuse(&loop_refused(&format!("the timer of `{pipeline_id}`")));
        }
    };
    let mut maintenance_workers = Vec::new();
    for (entry, pass) in project.entries.iter().zip(maintenance_passes) {
        let (Some((policy, pass)), Some(pipeline)) = (pass, host.pipeline(entry.pipeline_id()))
        else {
            continue;
        };
        maintenance_workers.extend(super::spawn_maintenance(
            policy,
            pass,
            Arc::clone(pipeline) as Arc<dyn maintenance::RunActivity>,
            Arc::clone(&stopping),
            Arc::clone(&telemetry),
        ));
    }
    log::emit(&json!({
        "severity": "NOTICE",
        "message": "clyote_serve_started",
        "transform_version": transform_version,
        "pipelines": project.entries.len(),
        "max_concurrent_runs": project.limits.max_concurrent_runs,
    }));
    let service = super::routes::Service::hosted(Arc::new(args), hosted, Arc::clone(&stopping))
        .with_auth(serve_auth)
        .with_telemetry(Arc::clone(&telemetry));
    // The registry hands SIGTERM to every `clyote-transform` child when the process stops.
    let drain_grace = super::shutdown_drain_grace(project.limits.shutdown, &telemetry);
    let served = super::server::run_server_with_stop_time(
        listener,
        Arc::new(service),
        &children,
        drain_grace,
        &stopped_at,
    );
    stopping.store(true, Ordering::SeqCst);
    let stopped_at = stopped_at.get().copied().unwrap_or_else(Instant::now);
    let deadline = stopped_at + drain_grace;
    let still_running = host.wait_for_runs(deadline);
    if still_running > 0 {
        log::emit(&json!({
            "severity": "WARNING",
            "message": "clyote_serve_shutdown_incomplete",
            "still_running": still_running,
        }));
    }
    for handle in loops {
        // Each loop sees the flag within one poll slice.
        let _ = handle.join();
    }
    super::drain_maintenance(maintenance_workers, deadline);
    log::emit(&summary_event(&host, &observer));
    telemetry.shutdown_with_timeout(
        (stopped_at + project.limits.shutdown).saturating_duration_since(Instant::now()),
    );
    if let Err(message) = served {
        return refuse(message);
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// What the host of a serve project is built with besides the project.
struct Parts<'a> {
    telemetry: &'a Arc<Telemetry>,
    observer: &'a Arc<ServeObserver>,
    stopping: &'a Arc<AtomicBool>,
    children: &'a Arc<Children>,
    /// Where `clyote-transform` is, when the project lists a `clyote-transform` pipeline.
    transform: Option<Located>,
}

/// The host and the routes of `project`.
fn build(args: &ServeArgs, project: &ServeProject, parts: Parts<'_>) -> (Arc<Host>, Arc<Hosted>) {
    let resources = project.resources(&args.resources);
    let runs = project.limits.max_concurrent_runs;
    let transform = parts.transform.map(|program| TransformRunner {
        program,
        runs,
        resources: resources.clone(),
        memory: transform::memory_environment(project.limits.memory_bytes, runs),
        children: Arc::clone(parts.children),
    });
    let runner = InProcessRunner {
        entries: project
            .entries
            .iter()
            .map(|entry| {
                (
                    entry.pipeline_id().to_owned(),
                    Entry {
                        pipeline: entry.pipeline.clone(),
                        pin: entry.sha256.clone(),
                        transform: entry.is_transform(),
                        stage: entry.stage().map(str::to_owned),
                        listed_stages: project.listed_stages(&entry.pipeline),
                    },
                )
            })
            .collect(),
        transform,
        children: Arc::clone(parts.children),
        environment: transform::memory_environment(project.limits.memory_bytes, runs),
        resources,
        runs_sharing: runs,
        telemetry: Arc::clone(parts.telemetry),
        observer: Arc::clone(parts.observer),
        cancellation: StopCancellation(Arc::clone(parts.stopping)),
    };
    let pipelines = project
        .entries
        .iter()
        .map(|entry| {
            let (id, class) = (entry.pipeline_id().to_owned(), entry.class.clone());
            match &entry.trigger {
                Trigger::Every { cadence, phase } => HostedPipeline::new(id, class, *cadence)
                    .with_phase(*phase)
                    .with_failure_backoff(super::interval::failure_backoff_from_env()),
                Trigger::Calendar(calendar) => HostedPipeline::new(id, class, Duration::ZERO)
                    .with_calendar(calendar.clone())
                    .with_failure_backoff(super::interval::failure_backoff_from_env()),
                Trigger::After(after) => HostedPipeline::chained(id, class, after.clone()),
            }
            .with_transform(entry.is_transform())
            .with_catch_up(entry.catch_up)
        })
        .collect();
    let metrics = Arc::clone(parts.telemetry);
    let host = Arc::new(
        Host::new(
            pipelines,
            &project.classes,
            runs,
            Arc::new(runner),
            Arc::new(SystemWallClock),
            Arc::clone(parts.stopping),
        )
        .with_events(Box::new(move |pipeline, event| {
            metrics.record_serve(&pipeline.id, &pipeline.class, event);
        })),
    );
    let mut statuses = BTreeMap::new();
    let mut readiness = Vec::new();
    for entry in &project.entries {
        let id = entry.pipeline_id().to_owned();
        let Some(loaded) = entry.loaded() else {
            let probes = transform::TransformProbes {
                pipeline: entry.pipeline.clone(),
                pipeline_id: id.clone(),
                stage: entry.stage().unwrap_or_default().to_owned(),
            };
            readiness.push((
                id,
                Readiness::new(
                    Box::new(probes),
                    Box::new(readiness::SystemReadinessClock),
                    readiness::READINESS_CACHE_TTL,
                ),
            ));
            continue;
        };
        let pipeline_args = Arc::new(pipeline_args(args, &entry.pipeline));
        readiness.push((id.clone(), super::live_readiness(loaded, &pipeline_args)));
        statuses.insert(id, pipeline_args);
    }
    let hosted = Arc::new(Hosted::new(
        Arc::clone(&host),
        HostReadiness::new(readiness),
        statuses,
    ));
    (host, hosted)
}

/// The event a stopping process logs: each pipeline's counts and each budget group's requests
/// and waits. Group names are operator-chosen labels, never a URL or a credential.
pub(super) fn summary_event(host: &Host, observer: &ServeObserver) -> Value {
    let groups: serde_json::Map<String, Value> = observer
        .groups()
        .into_iter()
        .map(|(name, counts)| {
            (
                name,
                json!({
                    "requests": counts.requests,
                    "waits": counts.waits,
                    "wait_ms": u64::try_from(counts.wait.as_millis()).unwrap_or(u64::MAX),
                }),
            )
        })
        .collect();
    json!({
        "severity": "NOTICE",
        "message": "clyote_serve_summary",
        "pipelines": host.counts(),
        "budget_groups": groups,
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/hosted_tests.rs"]
mod tests;

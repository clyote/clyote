//! The execution error every interpreter stage reports, and its result alias.
use super::limits::MAXIMUM_RESPONSE_BYTES;
use crate::mapping::MappingError;
use std::collections::BTreeMap;

/// The safe failure classification for a source request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceHttpFailureCategory {
    ConfigError,
    SystemError,
    TransientError,
}
impl SourceHttpFailureCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConfigError => "config_error",
            Self::SystemError => "system_error",
            Self::TransientError => "transient_error",
        }
    }
}

/// The response decision retained when a source request fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SourceHttpAction {
    Success,
    Retry,
    Fail,
    Ignore,
    ResetPagination,
    RateLimited,
    RefreshTokenThenRetry,
    ReducePageSize,
    SplitRequestWindow,
}
impl SourceHttpAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "SUCCESS",
            Self::Retry => "RETRY",
            Self::Fail => "FAIL",
            Self::Ignore => "IGNORE",
            Self::ResetPagination => "RESET_PAGINATION",
            Self::RateLimited => "RATE_LIMITED",
            Self::RefreshTokenThenRetry => "REFRESH_TOKEN_THEN_RETRY",
            Self::ReducePageSize => "REDUCE_PAGE_SIZE",
            Self::SplitRequestWindow => "SPLIT_REQUEST_WINDOW",
        }
    }
    pub(super) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "SUCCESS" => Self::Success,
            "RETRY" => Self::Retry,
            "FAIL" => Self::Fail,
            "IGNORE" => Self::Ignore,
            "RESET_PAGINATION" => Self::ResetPagination,
            "RATE_LIMITED" => Self::RateLimited,
            "REFRESH_TOKEN_THEN_RETRY" => Self::RefreshTokenThenRetry,
            "REDUCE_PAGE_SIZE" => Self::ReducePageSize,
            "SPLIT_REQUEST_WINDOW" => Self::SplitRequestWindow,
            _ => return None,
        })
    }
}

/// The existing execution reason that stopped a request with HTTP context.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceHttpStopReason {
    Budget,
    Deadline,
    WaitExceedsBudget,
    WaitExceedsMaximum,
    #[serde(rename = "oauth_token_endpoint")]
    OAuthTokenEndpoint,
    #[serde(rename = "oauth_token_malformed")]
    OAuthTokenMalformed,
    #[serde(rename = "oauth_token_missing")]
    OAuthTokenMissing,
    SessionLoginEndpoint,
    SessionTokenMalformed,
    SessionTokenMissing,
}
impl SourceHttpStopReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Budget => "budget",
            Self::Deadline => "deadline",
            Self::WaitExceedsBudget => "wait_exceeds_budget",
            Self::WaitExceedsMaximum => "wait_exceeds_maximum",
            Self::OAuthTokenEndpoint => "oauth_token_endpoint",
            Self::OAuthTokenMalformed => "oauth_token_malformed",
            Self::OAuthTokenMissing => "oauth_token_missing",
            Self::SessionLoginEndpoint => "session_login_endpoint",
            Self::SessionTokenMalformed => "session_token_malformed",
            Self::SessionTokenMissing => "session_token_missing",
        }
    }
    fn from_error(error: &ExecutionError) -> Option<Self> {
        Some(match error {
            ExecutionError::Budget | ExecutionError::PageTooLarge { .. } => Self::Budget,
            ExecutionError::Deadline => Self::Deadline,
            ExecutionError::WaitExceedsBudget => Self::WaitExceedsBudget,
            ExecutionError::RetryWaitExceedsDeadline { constant, .. } => {
                if *constant {
                    Self::Deadline
                } else {
                    Self::WaitExceedsBudget
                }
            }
            ExecutionError::WaitExceedsMaximum => Self::WaitExceedsMaximum,
            ExecutionError::OAuthTokenEndpoint => Self::OAuthTokenEndpoint,
            ExecutionError::OAuthTokenMalformed => Self::OAuthTokenMalformed,
            ExecutionError::OAuthTokenMissing => Self::OAuthTokenMissing,
            ExecutionError::SessionLoginEndpoint => Self::SessionLoginEndpoint,
            ExecutionError::SessionTokenMalformed => Self::SessionTokenMalformed,
            ExecutionError::SessionTokenMissing => Self::SessionTokenMissing,
            _ => return None,
        })
    }
    fn permits_success_context(self) -> bool {
        matches!(
            self,
            Self::Budget
                | Self::Deadline
                | Self::OAuthTokenMalformed
                | Self::OAuthTokenMissing
                | Self::SessionTokenMalformed
                | Self::SessionTokenMissing
        )
    }
}

/// The step of a run's deduplicating finish that failed. Closed labels: they name where the run
/// stopped, never a record, URL or provider text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureStep {
    /// Reading one of the stream's committed objects back for the merge.
    CommittedRead,
    /// The merge of the stream's rows and the writes of its winners, after every committed object
    /// was read.
    DedupFinish,
}

impl FailureStep {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CommittedRead => "committed_read",
            Self::DedupFinish => "dedup_finish",
        }
    }
}

/// The kind of execution failure that stopped a step. Closed labels, so no provider text, record
/// content or path is persisted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    Auth,
    Budget,
    Cancelled,
    Checkpoint,
    Configuration,
    Deadline,
    DedupSpillCapExceeded,
    DedupSpillUnusable,
    Http,
    Lease,
    Mapping,
    Pagination,
    Sink,
    SourceCursor,
    SourceIntegrity,
    SourceOriginMismatch,
    Other,
}

impl FailureKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auth => "auth",
            Self::Budget => "budget",
            Self::Cancelled => "cancelled",
            Self::Checkpoint => "checkpoint",
            Self::Configuration => "configuration",
            Self::Deadline => "deadline",
            Self::DedupSpillCapExceeded => "dedup_spill_cap_exceeded",
            Self::DedupSpillUnusable => "dedup_spill_unusable",
            Self::Http => "http",
            Self::Lease => "lease",
            Self::Mapping => "mapping",
            Self::Pagination => "pagination",
            Self::Sink => "sink",
            Self::SourceCursor => "source_cursor",
            Self::SourceIntegrity => "source_integrity",
            Self::SourceOriginMismatch => "source_origin_mismatch",
            Self::Other => "other",
        }
    }
}

/// Where a run's execution failed, and of what kind. Persisted with the failed terminal outcome
/// (absent when not recorded), so an operator sees the failing step without the run's logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionFailure {
    pub step: FailureStep,
    pub kind: FailureKind,
}

/// Bounded source failure evidence. A missing status means no HTTP response arrived.
/// Request URLs and headers are never retained. A retry rule's message is held in memory to be
/// shown to a person, and is never serialized.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceHttpDiagnostic {
    pub status: Option<u16>,
    pub category: SourceHttpFailureCategory,
    pub action: SourceHttpAction,
    pub attempts: u32,
    pub retry_exhausted: bool,
    /// Absent on plain HTTP failures. Keeps the local/auth error
    /// reason alongside the response that preceded it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<SourceHttpStopReason>,
    /// The provider's request ID from the response, for a support ticket: the first usable of
    /// [`REQUEST_ID_HEADERS`], visible ASCII, at most [`MAX_REQUEST_ID_BYTES`] bytes. Absent when
    /// the response had none, and on a failure with no response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// The `error_message` of the retry rule that matched (see [`super::source_message_note`]).
    #[serde(skip)]
    pub source_message: Option<super::SourceMessage>,
}

/// The response headers that carry a provider's request ID, tried in this order. Every other
/// header stays out of a diagnostic, because a header can carry a secret.
pub(crate) const REQUEST_ID_HEADERS: [&str; 3] = ["x-request-id", "cf-ray", "x-amzn-requestid"];
/// The longest request ID a diagnostic keeps, in bytes.
pub(crate) const MAX_REQUEST_ID_BYTES: usize = 128;

/// A request ID is visible ASCII with no space, so it is one token in a log line and a cut at any
/// byte is a cut between characters.
fn request_id_usable(id: &str) -> bool {
    !id.is_empty() && id.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

impl SourceHttpDiagnostic {
    /// Keep the provider's request ID from `headers` (lower-case names): the first allow-listed
    /// header whose value is usable, cut to [`MAX_REQUEST_ID_BYTES`]. A response without one
    /// leaves the diagnostic with none, so an earlier response's ID is never carried forward.
    pub fn with_request_id(mut self, headers: &BTreeMap<String, String>) -> Self {
        self.request_id = REQUEST_ID_HEADERS.iter().find_map(|name| {
            let value = headers.get(*name)?.trim();
            request_id_usable(value)
                .then(|| value[..value.len().min(MAX_REQUEST_ID_BYTES)].to_owned())
        });
        self
    }

    /// Validate persisted data against the runtime's request bound and the HTTP adapter's
    /// three-digit status range, including extension codes from 600 through 999.
    pub fn is_valid(&self) -> bool {
        self.status
            .is_none_or(|status| (100..=999).contains(&status))
            && (1..=10_000).contains(&self.attempts)
            && self
                .request_id
                .as_deref()
                .is_none_or(|id| id.len() <= MAX_REQUEST_ID_BYTES && request_id_usable(id))
            && match self.action {
                SourceHttpAction::Success => {
                    !self.retry_exhausted
                        && self
                            .status
                            .is_some_and(|status| (200..300).contains(&status))
                        && self
                            .stop_reason
                            .is_some_and(SourceHttpStopReason::permits_success_context)
                }
                SourceHttpAction::Fail => !self.retry_exhausted,
                SourceHttpAction::Retry
                | SourceHttpAction::RateLimited
                | SourceHttpAction::RefreshTokenThenRetry => true,
                _ => false,
            }
            && (self.status.is_some()
                || (self.action == SourceHttpAction::Retry
                    && self.category == SourceHttpFailureCategory::TransientError))
            && (!self.retry_exhausted
                || self.stop_reason.is_none_or(|reason| {
                    matches!(
                        reason,
                        SourceHttpStopReason::OAuthTokenEndpoint
                            | SourceHttpStopReason::SessionLoginEndpoint
                    )
                }))
            && self.stop_reason.is_none_or(|reason| {
                !matches!(
                    reason,
                    SourceHttpStopReason::OAuthTokenMalformed
                        | SourceHttpStopReason::OAuthTokenMissing
                        | SourceHttpStopReason::SessionTokenMalformed
                        | SourceHttpStopReason::SessionTokenMissing
                ) || (self.action == SourceHttpAction::Success
                    && self
                        .status
                        .is_some_and(|status| (200..300).contains(&status)))
            })
    }
    pub fn canonical_message(&self) -> &'static str {
        if let Some(reason) = self.stop_reason {
            return match reason {
                SourceHttpStopReason::Budget => "Source request stopped at a resource budget.",
                SourceHttpStopReason::Deadline => "Source request stopped at its deadline.",
                SourceHttpStopReason::WaitExceedsBudget => {
                    "Source retry wait does not fit the remaining budget or time."
                }
                SourceHttpStopReason::WaitExceedsMaximum => {
                    "Source retry wait exceeds the configured maximum."
                }
                SourceHttpStopReason::OAuthTokenEndpoint => "Source OAuth token exchange failed.",
                SourceHttpStopReason::OAuthTokenMalformed => {
                    "Source OAuth token response was malformed."
                }
                SourceHttpStopReason::OAuthTokenMissing => {
                    "Source OAuth token response did not contain a usable token."
                }
                SourceHttpStopReason::SessionLoginEndpoint => "Source session login failed.",
                SourceHttpStopReason::SessionTokenMalformed => {
                    "Source session token response was malformed."
                }
                SourceHttpStopReason::SessionTokenMissing => {
                    "Source session response did not contain a usable token."
                }
            };
        }
        match (self.status, self.retry_exhausted) {
            (None, true) => "Source transport failed after retry attempts were exhausted.",
            (None, false) => "Source transport failed without an HTTP response.",
            (Some(429), true) => {
                "Source HTTP rate limit persisted after retry attempts were exhausted."
            }
            (Some(401), true) => {
                "Source HTTP authentication failed after retry attempts were exhausted."
            }
            (Some(403), true) => {
                "Source HTTP access remained forbidden after retry attempts were exhausted."
            }
            (Some(408), true) => {
                "Source HTTP request timed out after retry attempts were exhausted."
            }
            (Some(500..=599), true) => {
                "Source HTTP server error persisted after retry attempts were exhausted."
            }
            (Some(_), true) => "Source HTTP request failed after retry attempts were exhausted.",
            (Some(400), false) => "Source HTTP server rejected the request as invalid.",
            (Some(401), false) => "Source HTTP authentication failed.",
            (Some(403), false) => "Source HTTP access was forbidden.",
            (Some(404), false) => "Source HTTP resource was not found.",
            (Some(405), false) => "Source HTTP request method was not allowed.",
            (Some(429), false) => "Source HTTP rate limit was reached.",
            (Some(300..=399), false) => "Source HTTP redirect was refused.",
            (Some(_), false) => "Source HTTP request failed.",
        }
    }
    /// The stable class of this failure for monitors: the stop reason when there is one, and
    /// otherwise the status. The values are listed in `docs/operations/run-status-and-logs.md`.
    pub fn kind(&self) -> &'static str {
        if let Some(reason) = self.stop_reason {
            return match reason {
                SourceHttpStopReason::Budget
                | SourceHttpStopReason::WaitExceedsBudget
                | SourceHttpStopReason::WaitExceedsMaximum => "budget",
                SourceHttpStopReason::Deadline => "deadline",
                SourceHttpStopReason::OAuthTokenEndpoint
                | SourceHttpStopReason::OAuthTokenMalformed
                | SourceHttpStopReason::OAuthTokenMissing
                | SourceHttpStopReason::SessionLoginEndpoint
                | SourceHttpStopReason::SessionTokenMalformed
                | SourceHttpStopReason::SessionTokenMissing => "auth",
            };
        }
        match self.status {
            None => "transport",
            Some(401) => "auth",
            Some(403) => "permission",
            Some(404) => "not_found",
            Some(429) => "rate_limited",
            Some(408 | 500..=599) => "server",
            Some(300..=399) => "redirect",
            Some(400..=499) => "rejected",
            Some(_) => "other",
        }
    }
    /// Whether running again can end differently, as one closed class (see [`retry_class`]).
    /// Derived from [`Self::kind`] and the status of a token endpoint, so there is one rule.
    pub fn retry_class(&self) -> &'static str {
        let kind = self.kind();
        // A token endpoint that stayed unavailable is the provider's state, not a refused
        // credential: the same run can pass later.
        if kind == "auth"
            && matches!(
                self.stop_reason,
                Some(
                    SourceHttpStopReason::OAuthTokenEndpoint
                        | SourceHttpStopReason::SessionLoginEndpoint
                )
            )
            && matches!(self.status, None | Some(408 | 429 | 500..=599))
        {
            return "transient";
        }
        match kind {
            "transport" | "rate_limited" | "server" | "budget" | "deadline" => "transient",
            "auth" | "permission" => "config",
            "not_found" | "rejected" | "redirect" => "input",
            _ => "unknown",
        }
    }
    pub(super) fn exhausted(mut self) -> Self {
        self.retry_exhausted = true;
        self
    }
}
impl std::fmt::Display for SourceHttpDiagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.canonical_message())?;
        match self.status {
            Some(status) => write!(f, " status={status}")?,
            None => f.write_str(" status=none")?,
        }
        write!(
            f,
            " category={} action={} attempts={} retry_exhausted={}",
            self.category.as_str(),
            self.action.as_str(),
            self.attempts,
            self.retry_exhausted
        )?;
        if let Some(reason) = self.stop_reason {
            write!(f, " stop_reason={}", reason.as_str())?;
        }
        if let Some(id) = &self.request_id {
            write!(f, " request_id={id}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub enum ExecutionError {
    Unsupported,
    Template,
    /// A template is outside the supported set of the template engine.
    TemplateUnsupported,
    Configuration,
    /// An `add_fields` value declared `value_type: string` evaluated to a list or an object. Holds
    /// the field's path as the manifest writes it, never the value. Its code is that of
    /// [`ExecutionError::Configuration`].
    AddedValueNotScalar(String),
    UnsafeRequest,
    /// The egress rules refused the host of a request: a private, loopback, link-local or local
    /// name host that `network.allow_hosts` does not list, or a cloud metadata address. Nothing
    /// was sent to it, and waiting cannot change that, so no retry path takes it. Holds the host
    /// alone, never a credential, a path or a query.
    EgressRefused(String),
    Collision,
    Budget,
    Deadline,
    Http,
    /// The server's TLS certificate was refused: an unknown issuer, an expired certificate or one
    /// for another host name. Unlike [`ExecutionError::Http`], waiting cannot fix it, so no retry
    /// path takes it.
    HttpCertificate,
    /// The HTTP adapter received a status but rejected the bounded body. Request
    /// execution converts this metadata into a Budget with current-response context.
    HttpResponseBudget {
        status: u16,
    },
    /// A source response or transport failure, with bounded safe evidence.
    SourceHttp(SourceHttpDiagnostic),
    /// A local/authenticator error whose original typed reason remains primary.
    WithHttpContext {
        cause: Box<ExecutionError>,
        diagnostic: SourceHttpDiagnostic,
    },
    /// The cursor of a stream that committed between two pages could not be put back behind the
    /// records the run has not read. The reason stays primary; `remedy` is the command that
    /// reads them.
    CursorNotPutBack {
        stream: String,
        remedy: String,
        cause: Box<ExecutionError>,
    },
    /// An origin store error and the execution classification it maps to.
    WithOriginReadCause {
        primary: Box<ExecutionError>,
        #[serde(skip)]
        cause: crate::commit::CommitError,
    },
    /// An origin decode error and the execution classification it maps to.
    WithOriginDecodeCause {
        primary: Box<ExecutionError>,
        cause: Box<ExecutionError>,
    },
    /// A `decoder: text` page whose bytes are not text of its charset: that of `Content-Type`,
    /// UTF-8 without one. No `charset` when `Content-Type` names one that is not known.
    PageNotText {
        page: String,
        charset: Option<&'static str>,
    },
    /// A `decoder: text` page larger than `limits.max_response_bytes`. A budget failure that names
    /// the page.
    PageTooLarge {
        page: String,
        max_response_bytes: usize,
    },
    Response,
    Secret,
    Sink,
    /// The opt-in dedup spill directory is missing, relative, not a directory, not writable or
    /// out of space, or its byte cap is not usable. Nothing is published.
    DedupSpillUnusable,
    /// The opt-in dedup spill files would pass their byte cap. Nothing is published.
    DedupSpillCapExceeded,
    /// A deduplicating stream's rows passed the run's in-memory dedup buffer budget, and no spill directory is
    /// set. Nothing is published.
    DedupBufferExceeded,
    /// An opt-in destination policy refused replacing a stream with no output records.
    EmptyOverwriteRejected,
    /// A data-quality check with `on_fail: fail` did not pass (see [`crate::quality`]), so the
    /// commit unit it judged is not published.
    QualityCheckFailed,
    /// A row a stage produced does not fit the schema its Pipeline declares for the table, so
    /// nothing of the window is published. The same run cannot succeed until the Pipeline or its
    /// input changes (see [`CODE_OUTPUT_ROWS_INVALID`]).
    OutputRowsInvalid,
    SingleStreamCommitRequired,
    FullRefreshRequired,
    Lease,
    /// Durable async-source job state could not be read or fenced safely.
    SourceJobControl,
    Cancelled,
    /// A streaming read met an event larger than the stream's `max_event_bytes`. The event is
    /// never truncated or skipped: the run fails.
    StreamEventTooLarge,
    /// A streaming read met one event that holds more records than the run's `limits.max_records`
    /// allows. The event is never split or skipped: the run fails.
    StreamEventTooManyRecords,
    /// A streaming read could not reconnect within the stream's `reconnect.max_attempts`.
    StreamReconnectsExhausted,
    /// A gRPC streaming read named a method the descriptor does not define, or the server answered
    /// that it does not offer it.
    StreamGrpcMethod,
    /// A gRPC streaming read could not use the stream's descriptor: it is not a valid descriptor
    /// set, the request does not fit the method's request message, or a response message does not
    /// decode as the method's response message.
    StreamGrpcDescriptor,
    /// A `protobuf` response decoder's descriptor is empty or is not a valid descriptor set.
    ProtobufDescriptor,
    /// A `protobuf` response decoder names a message the descriptor does not define.
    ProtobufMessage,
    /// A response body does not decode as the `protobuf` decoder's message.
    ProtobufBody,
    /// A response body is larger than the response limit a `protobuf` decoder may read.
    ProtobufBodyTooLarge,
    /// An `xml` response decoder with `namespaces: strip` met two names that the drop of their
    /// prefixes made one (`a:id` and `b:id` on an element, `a:item` and `b:item` under one).
    XmlNameCollision,
    /// A worker task panicked while executing a bounded concurrent run.
    Concurrency,
    /// A cursor pagination token repeated within one stream partition.
    PageTokenRepeated,
    /// A response filter requested a bounded pagination reset.
    PaginationResetRequested,
    /// A response filter chose `IGNORE`: the response yields no records and the
    /// stream moves on. Never reaches the caller.
    ResponseIgnored,
    IncompletePagination,
    /// Pagination reset could not advance the cursor window safely.
    PaginationResetNoProgress,
    /// A checkpointed stream's run could hold only windows it had already read (its partition
    /// limit is too small for its lookback), so it could never move its cursor.
    CheckpointNoProgress,
    /// A stream reads partitions at once and lands files, and the run's memory limit cannot hold
    /// the downloads of every worker together: refused before the first request.
    FilePoolMemory,
    /// A checkpoint's publication failed in the commit protocol (not the lease): the run ends
    /// as a commit failure.
    CheckpointCommit,
    CheckpointOutcomeUnknown,
    CheckpointWriteNotApplied,
    /// A checkpoint appends under an identity that does not continue the committed one.
    CheckpointAppendIdentityMismatch,
    /// A response rule requested bounded datetime request-window splitting.
    RequestWindowSplitRequested,
    /// A request window could not be subdivided within configured bounds.
    RequestWindowSplitNoProgress(Option<String>),
    /// The source asked to split a request window after a page of it was delivered. The halves
    /// would read that page again, and no destination reduces by a key that is independent of
    /// the request interval, so the run ends before the halves are read.
    RequestWindowSplitAfterDelivery,
    /// A record of a repair has no cursor value the repair can place in its range, so the repair
    /// cannot tell which window the record belongs to.
    RepairCursorMissing,
    /// The keys of a folder a repair window touches do not fit the run's memory budget.
    /// Carries the folder label (`dt=YYYY-MM-DD`, or the stream label).
    RepairDedupMemory(String),
    /// The committed rows of a folder could not be read for a repair's deduplication.
    RepairDedupRead,
    /// The objects a replacing repair's window supersedes do not fit the run's memory budget to
    /// be rewritten. Carries the stream label.
    RepairReplaceMemory(String),
    /// The objects a replacing repair's window supersedes could not be read.
    RepairReplaceRead,
    /// A partition, or a parent, of a replacing repair answered with an error that the manifest
    /// ignores and that does not say there is no data, so its rows cannot be replaced.
    RepairReplaceIgnored,
    /// A `RequestPath` next-page URL left the stream's base URL origin, or
    /// carried userinfo or a fragment.
    NextPageUrlRejected,
    /// A next-page URL gave a parameter the request sends another value than the request. Holds
    /// its name, as the manifest writes it.
    NextPageUrlParameter(String),
    /// The path of a cursor pagination asks a list of the response for a name, so it reads no
    /// token on any page. Holds the list's path and the name, both as the manifest writes them.
    CursorPathList {
        list: String,
        name: String,
    },
    /// The OAuth token endpoint could not be reached or answered with a
    /// non-2xx status.
    OAuthTokenEndpoint,
    /// The OAuth token response was not a JSON object, or its access token
    /// was not a usable string.
    OAuthTokenMalformed,
    /// The OAuth token response carried no access token.
    OAuthTokenMissing,
    /// A token obtained before an asynchronous job started expired while the job ran: a job
    /// outlasting its token is refused rather than sent unauthenticated.
    AsyncTokenExpired,
    /// An asynchronous job's download request carries a credential and the provider's download
    /// target is not at the configured download origin or one the pipeline names
    /// (`async_download_origins`): refused before the request is built, so no credential or
    /// request goes there.
    DownloadOriginRefused,
    /// The login this machine has of itself would have gone to a host that is not the provider's,
    /// not this machine and not named in `CLYOTE_IDENTITY_HOSTS`: refused before a token is asked
    /// for. Holds the host alone, the provider, and the setting that takes a token of its own.
    IdentityHostRefused {
        host: String,
        provider: &'static str,
        instead: &'static str,
    },
    /// A request used plain `http://` for a host the pipeline's `insecure_http_hosts` does not
    /// list, or a scheme other than `http` and `https`: refused before it is sent, so no
    /// credential or data goes there. Waiting cannot fix it, so no retry path takes it.
    InsecureHttpRefused,
    /// A response rule said `IGNORE` for a request of an asynchronous job: the job yields no
    /// data. Caught where the job runs; never reaches the caller.
    AsyncJobIgnored,
    /// The JWT signing key is not a usable key for the declared algorithm
    /// (for example, not an unencrypted PKCS#1 or PKCS#8 PEM private key),
    /// or the signed token is not sendable.
    JwtSigning,
    /// A session login endpoint could not be
    /// reached or answered with a non-2xx status.
    SessionLoginEndpoint,
    /// The session login response was not JSON, or its session token was not
    /// a usable string.
    SessionTokenMalformed,
    /// The session login response carried no session token.
    SessionTokenMissing,
    /// Every credential of a token pool was refused with an authentication failure.
    TokenPoolExhausted,
    /// A backoff or API-budget wait does not fit the retry-delay budget or
    /// the time left before the run deadline (minus the reserved commit
    /// tail). The run fails before waiting.
    WaitExceedsBudget,
    /// Internal distinction for a retry wait blocked specifically by time. The
    /// public primary error remains Deadline for constant waits and WaitExceedsBudget
    /// otherwise. Async jobs compare the requested wake time with their actual
    /// deadline, without confusing a shorter lease timeout with job expiration.
    RetryWaitExceedsDeadline {
        wake_at: std::time::Duration,
        constant: bool,
    },
    /// A server-directed wait reached the strategy's declared
    /// `max_waiting_time_in_seconds`, so the run stops instead of waiting.
    WaitExceedsMaximum,
    /// A request of a `budget_group` member would wait longer for the group's shared window or
    /// pause than `MAX_GROUP_WAIT`, or than the time left before the run deadline. The run fails
    /// before waiting.
    BudgetGroupWaitExceeded,
    /// A run named a `budget_group` whose earlier members in this process declare other
    /// `api_budget` limits: every member of a group must declare the same limits.
    BudgetGroupMismatch,
    /// An OAuth `token_rotation` the manifest declares is malformed or cannot be served
    /// by this runtime. Displays as its validation code.
    RefreshTokenUpdater,
    /// An origin object does not match the reference its committed pointer records: its bytes,
    /// digest, generation or row count differ, or its bytes do not decode. Nothing from it is emitted.
    SourceObjectIntegrity,
    /// A record's cursor value is dated after the cursor's ceiling (the earlier of the window end
    /// and the run's clock) and the stream says `incremental.beyond: fail`: the run fails rather
    /// than move the cursor past the ceiling or deliver the record.
    CursorBeyondCeiling,
    /// A response page held records and not one cursor value that could be read, at least one of
    /// them in another form: the run fails rather than keep a cursor that no longer moves.
    CursorUnreadable {
        stream: String,
        field: String,
    },
    /// A committed source cursor cannot be read: it is corrupt, it names another schema version, or
    /// it names a place the source no longer has, because it was restored or its log was dropped.
    /// The run refuses to start from it; resetting the stream's state reads the origin again.
    SourceCursorInvalid,
    /// The origin a view source reads does not write the column profile and record layout its source
    /// document declares, or writes columns the view cannot read. The run refuses before it emits a row.
    SourceOriginMismatch,
    /// A database source does not read a table as it is configured: its cursor column, the rows
    /// of it or a server setting. Nothing was emitted.
    SourceRefused(super::database_cursor::SourceRefusal),
    /// A raw-file landing refusal: the destination's object at a record's key does not fit the
    /// stream's rules, or the destination could not read, record or write it. Carries its own
    /// registered code and the key, never a URL.
    FileLanding(FileLandingFault),
    /// `protect` stopped the run before the record it could not protect was written.
    Protect(ProtectFault),
    Mapping(MappingError),
}

/// A `protect` refusal at run time. `code` is the registered diagnostic code; `stream` and
/// `field` are the names the Pipeline writes, never a value of a record.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ProtectFault {
    pub code: &'static str,
    pub stream: Option<String>,
    pub field: Option<String>,
}

impl std::fmt::Display for ProtectFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code)?;
        match (&self.stream, &self.field) {
            (Some(stream), Some(field)) => write!(
                f,
                ": stream {stream}, field {field}: a record does not fit the protected path, so nothing was written. Use the name and shape the source sends now."
            ),
            (Some(stream), None) => write!(
                f,
                ": stream {stream}: a row holds a column the table did not name before it was read, so nothing was written. If a column was dropped or renamed, list the columns to read with the stream's `columns`, or reset the stream."
            ),
            _ => f.write_str(
                ": protect_key holds fewer than 32 bytes, so nothing was written. Point it to a random secret of 32 bytes or more.",
            ),
        }
    }
}

/// A raw-file landing refusal that stops the run. `code` is the registered diagnostic code. `key`
/// is the object's name below its stream directory (`<surveyId>/<id>.webm` for survey memos),
/// and it is absent when the refusal concerns the destination as a whole. `reason` is
/// a closed label of the rule or the destination answer that refused. No URL, header or provider
/// text is ever held here.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct FileLandingFault {
    pub code: &'static str,
    pub key: Option<String>,
    pub reason: &'static str,
}

impl std::fmt::Display for FileLandingFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.key {
            Some(key) => write!(f, "{}: key={key} reason={}", self.code, self.reason),
            None => write!(f, "{}: reason={}", self.code, self.reason),
        }
    }
}
impl ExecutionError {
    /// The refusal of a request to `url` by the egress rules, with its host alone.
    pub fn egress_refused(url: &url::Url) -> Self {
        match url.host_str() {
            Some(host) => Self::EgressRefused(host.chars().take(253).collect()),
            None => Self::UnsafeRequest,
        }
    }

    /// The error a run reports when its sink refuses a page: `Sink`, except the dedup spill's own
    /// errors, which name what the operator must change.
    pub(crate) fn from_sink_page(error: Self) -> Self {
        match error {
            Self::DedupSpillUnusable
            | Self::DedupSpillCapExceeded
            | Self::DedupBufferExceeded
            | Self::Protect(_) => error,
            _ => Self::Sink,
        }
    }

    pub fn source_http_diagnostic(&self) -> Option<&SourceHttpDiagnostic> {
        match self {
            Self::SourceHttp(diagnostic) => Some(diagnostic),
            Self::WithHttpContext { diagnostic, .. } => Some(diagnostic),
            _ => None,
        }
    }
    /// The closed kind label of this failure, for the run's persisted failure step.
    pub fn failure_kind(&self) -> FailureKind {
        match self.primary_error() {
            Self::Budget => FailureKind::Budget,
            Self::Cancelled => FailureKind::Cancelled,
            Self::CheckpointCommit
            | Self::CheckpointOutcomeUnknown
            | Self::CheckpointWriteNotApplied
            | Self::CheckpointAppendIdentityMismatch => FailureKind::Checkpoint,
            Self::Configuration
            | Self::AddedValueNotScalar(_)
            | Self::BudgetGroupMismatch
            | Self::SourceRefused(_) => FailureKind::Configuration,
            Self::Deadline => FailureKind::Deadline,
            Self::DedupSpillCapExceeded => FailureKind::DedupSpillCapExceeded,
            Self::DedupSpillUnusable => FailureKind::DedupSpillUnusable,
            Self::Lease => FailureKind::Lease,
            Self::Mapping(_) => FailureKind::Mapping,
            Self::NextPageUrlRejected
            | Self::NextPageUrlParameter(_)
            | Self::CursorPathList { .. }
            | Self::RequestWindowSplitNoProgress(_)
            | Self::RequestWindowSplitAfterDelivery => FailureKind::Pagination,
            Self::OAuthTokenEndpoint
            | Self::OAuthTokenMalformed
            | Self::OAuthTokenMissing
            | Self::AsyncTokenExpired
            | Self::JwtSigning
            | Self::SessionLoginEndpoint
            | Self::SessionTokenMalformed
            | Self::SessionTokenMissing
            | Self::TokenPoolExhausted
            | Self::RefreshTokenUpdater => FailureKind::Auth,
            Self::Sink | Self::FileLanding(_) => FailureKind::Sink,
            Self::Protect(_) => FailureKind::Configuration,
            Self::SourceCursorInvalid
            | Self::CursorBeyondCeiling
            | Self::CursorUnreadable { .. } => FailureKind::SourceCursor,
            Self::SourceHttp(_) => FailureKind::Http,
            Self::SourceObjectIntegrity => FailureKind::SourceIntegrity,
            Self::SourceOriginMismatch => FailureKind::SourceOriginMismatch,
            _ => FailureKind::Other,
        }
    }
    /// The registered diagnostic code of this failure, with no value in it. A wrapper reports the
    /// code of its primary error, a mapping or file-landing failure its own registered code.
    pub fn code(&self) -> &'static str {
        match self.primary_error() {
            Self::Mapping(mapping) => mapping.code(),
            Self::FileLanding(fault) => fault.code,
            Self::Protect(fault) => fault.code,
            Self::SourceRefused(refusal) => refusal.code,
            Self::RefreshTokenUpdater => "CLY-AUTH-OAUTH-REFRESH-TOKEN-UPDATER",
            Self::SourceHttp(_) => "CLY-SOURCE-HTTP",
            Self::RequestWindowSplitNoProgress(_) => {
                "CLY-EXECUTION-REQUEST-WINDOW-SPLIT-NO-PROGRESS"
            }
            Self::RequestWindowSplitAfterDelivery => {
                "CLY-EXECUTION-REQUEST-WINDOW-SPLIT-AFTER-DELIVERY"
            }
            Self::RepairCursorMissing => "CLY-REPAIR-CURSOR-MISSING",
            Self::RepairDedupMemory(_) => "CLY-REPAIR-DEDUP-MEMORY",
            Self::RepairDedupRead => "CLY-REPAIR-DEDUP-READ",
            Self::RepairReplaceMemory(_) => "CLY-REPAIR-REPLACE-MEMORY",
            Self::RepairReplaceRead => "CLY-REPAIR-REPLACE-READ",
            Self::RepairReplaceIgnored => "CLY-REPAIR-REPLACE-IGNORED",
            Self::Unsupported => "CLY-EXECUTION-UNSUPPORTED",
            Self::Template => "CLY-EXECUTION-TEMPLATE",
            Self::TemplateUnsupported => "CLY-EXECUTION-TEMPLATE-UNSUPPORTED",
            Self::Configuration | Self::AddedValueNotScalar(_) => "CLY-EXECUTION-CONFIGURATION",
            Self::UnsafeRequest => "CLY-EXECUTION-UNSAFE-REQUEST",
            Self::EgressRefused(_) => "CLY-EXECUTION-EGRESS-REFUSED",
            Self::Collision => "CLY-EXECUTION-COLLISION",
            Self::Budget => "CLY-RUN-BUDGET",
            Self::Deadline => "CLY-EXECUTION-DEADLINE",
            Self::Http => "CLY-SOURCE-HTTP",
            Self::HttpCertificate => "CLY-EXECUTION-HTTP-CERTIFICATE",
            Self::Response => "CLY-EXECUTION-RESPONSE",
            Self::Secret => "CLY-EXECUTION-SECRET",
            Self::Sink => "CLY-EXECUTION-SINK",
            Self::DedupSpillUnusable => "CLY-EXECUTION-DEDUP-SPILL-UNUSABLE",
            Self::DedupSpillCapExceeded => "CLY-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED",
            Self::DedupBufferExceeded => "CLY-EXECUTION-DEDUP-BUFFER-EXCEEDED",
            Self::EmptyOverwriteRejected => "CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED",
            Self::QualityCheckFailed => "CLY-QUALITY-CHECK-FAILED",
            Self::OutputRowsInvalid => CODE_OUTPUT_ROWS_INVALID,
            Self::SingleStreamCommitRequired => "CLY-EXECUTION-SINGLE-STREAM-COMMIT-REQUIRED",
            Self::FullRefreshRequired => "CLY-EXECUTION-FULL-REFRESH-REQUIRED",
            Self::Lease => "CLY-EXECUTION-LEASE",
            Self::SourceJobControl => "CLY-EXECUTION-SOURCE-JOB-CONTROL",
            Self::Cancelled => "CLY-EXECUTION-CANCELLED",
            Self::PageNotText { .. } => "CLY-EXECUTION-TEXT-ENCODING",
            Self::StreamEventTooLarge => "CLY-EXECUTION-STREAM-EVENT-TOO-LARGE",
            Self::StreamEventTooManyRecords => "CLY-EXECUTION-STREAM-EVENT-TOO-MANY-RECORDS",
            Self::StreamReconnectsExhausted => "CLY-EXECUTION-STREAM-RECONNECTS-EXHAUSTED",
            Self::StreamGrpcMethod => "CLY-EXECUTION-STREAM-GRPC-METHOD",
            Self::StreamGrpcDescriptor => "CLY-EXECUTION-STREAM-GRPC-DESCRIPTOR",
            Self::ProtobufDescriptor => "CLY-EXECUTION-PROTOBUF-DESCRIPTOR",
            Self::ProtobufMessage => "CLY-EXECUTION-PROTOBUF-MESSAGE",
            Self::ProtobufBody => "CLY-EXECUTION-PROTOBUF-BODY",
            Self::ProtobufBodyTooLarge => "CLY-EXECUTION-PROTOBUF-BODY-TOO-LARGE",
            Self::XmlNameCollision => "CLY-EXECUTION-XML-NAME-COLLISION",
            Self::Concurrency => "CLY-EXECUTION-CONCURRENCY",
            Self::PageTokenRepeated => "CLY-EXECUTION-PAGE-TOKEN-REPEATED",
            Self::PaginationResetRequested => "CLY-EXECUTION-PAGINATION-RESET-REQUESTED",
            Self::IncompletePagination => "CLY-EXECUTION-INCOMPLETE-PAGINATION",
            Self::ResponseIgnored => "CLY-EXECUTION-RESPONSE-IGNORED",
            Self::PaginationResetNoProgress => "CLY-EXECUTION-PAGINATION-RESET-NO-PROGRESS",
            Self::CheckpointNoProgress => "CLY-EXECUTION-CHECKPOINT-NO-PROGRESS",
            Self::FilePoolMemory => "CLY-FILES-POOL-MEMORY",
            Self::CheckpointCommit => "CLY-EXECUTION-CHECKPOINT-COMMIT",
            Self::CheckpointOutcomeUnknown => "CLY-COMMIT-OUTCOME-UNKNOWN",
            Self::CheckpointWriteNotApplied => "CLY-COMMIT-STORE-FAILURE",
            Self::CheckpointAppendIdentityMismatch => "CLY-COMMIT-APPEND-IDENTITY-MISMATCH",
            Self::RequestWindowSplitRequested => "CLY-EXECUTION-REQUEST-WINDOW-SPLIT-REQUESTED",
            Self::NextPageUrlRejected | Self::NextPageUrlParameter(_) => {
                "CLY-EXECUTION-NEXT-PAGE-URL-REJECTED"
            }
            Self::CursorPathList { .. } => "CLY-EXECUTION-CURSOR-PATH-LIST",
            Self::OAuthTokenEndpoint => "CLY-EXECUTION-OAUTH-TOKEN-ENDPOINT",
            Self::OAuthTokenMalformed => "CLY-EXECUTION-OAUTH-TOKEN-MALFORMED",
            Self::OAuthTokenMissing => "CLY-EXECUTION-OAUTH-TOKEN-MISSING",
            Self::AsyncTokenExpired => "CLY-EXECUTION-ASYNC-TOKEN-EXPIRED",
            Self::DownloadOriginRefused => "CLY-EXECUTION-DOWNLOAD-ORIGIN-REFUSED",
            Self::IdentityHostRefused { .. } => "CLY-EXECUTION-IDENTITY-HOST-REFUSED",
            Self::InsecureHttpRefused => "CLY-EXECUTION-INSECURE-HTTP-REFUSED",
            Self::AsyncJobIgnored => "CLY-EXECUTION-ASYNC-JOB-IGNORED",
            Self::JwtSigning => "CLY-EXECUTION-JWT-SIGNING",
            Self::SessionLoginEndpoint => "CLY-EXECUTION-SESSION-LOGIN-ENDPOINT",
            Self::SessionTokenMalformed => "CLY-EXECUTION-SESSION-TOKEN-MALFORMED",
            Self::SessionTokenMissing => "CLY-EXECUTION-SESSION-TOKEN-MISSING",
            Self::TokenPoolExhausted => "CLY-EXECUTION-TOKEN-POOL-EXHAUSTED",
            Self::WaitExceedsBudget => "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET",
            Self::WaitExceedsMaximum => "CLY-EXECUTION-WAIT-EXCEEDS-MAXIMUM",
            Self::BudgetGroupWaitExceeded => "CLY-EXECUTION-BUDGET-GROUP-WAIT-EXCEEDED",
            Self::BudgetGroupMismatch => "CLY-EXECUTION-BUDGET-GROUP-MISMATCH",
            Self::SourceObjectIntegrity => "CLY-EXECUTION-SOURCE-OBJECT-INTEGRITY",
            Self::CursorBeyondCeiling => "CLY-EXECUTION-CURSOR-BEYOND-CEILING",
            Self::CursorUnreadable { .. } => "CLY-EXECUTION-CURSOR-UNREADABLE",
            Self::SourceCursorInvalid => "CLY-EXECUTION-SOURCE-CURSOR-INVALID",
            Self::SourceOriginMismatch => "CLY-EXECUTION-SOURCE-ORIGIN-MISMATCH",
            // `primary_error` never returns a wrapper.
            Self::HttpResponseBudget { .. } | Self::PageTooLarge { .. } => "CLY-RUN-BUDGET",
            Self::WithHttpContext { .. }
            | Self::WithOriginReadCause { .. }
            | Self::WithOriginDecodeCause { .. }
            | Self::CursorNotPutBack { .. }
            | Self::RetryWaitExceedsDeadline { .. } => "CLY-EXECUTION-UNKNOWN",
        }
    }
    /// The line that names the page of a `decoder: text` failure, through the wrappers around it:
    /// its code alone does not say which page.
    pub(crate) fn page_line(&self) -> Option<String> {
        match self {
            Self::PageNotText { .. } | Self::PageTooLarge { .. } => Some(self.to_string()),
            Self::WithHttpContext { cause, .. } | Self::CursorNotPutBack { cause, .. } => {
                cause.page_line()
            }
            Self::WithOriginReadCause { primary, .. }
            | Self::WithOriginDecodeCause { primary, .. } => primary.page_line(),
            _ => None,
        }
    }
    pub fn primary_error(&self) -> &Self {
        match self {
            Self::WithHttpContext { cause, .. } | Self::CursorNotPutBack { cause, .. } => {
                cause.primary_error()
            }
            Self::WithOriginReadCause { primary, .. }
            | Self::WithOriginDecodeCause { primary, .. } => primary.primary_error(),
            Self::HttpResponseBudget { .. } | Self::PageTooLarge { .. } => &Self::Budget,
            Self::RetryWaitExceedsDeadline { constant, .. } => {
                if *constant {
                    &Self::Deadline
                } else {
                    &Self::WaitExceedsBudget
                }
            }
            _ => self,
        }
    }
    pub(in crate::execution) fn is_deadline_stop(&self, job_deadline: std::time::Duration) -> bool {
        match self {
            Self::WithHttpContext { cause, .. } => cause.is_deadline_stop(job_deadline),
            Self::WithOriginReadCause { primary, .. }
            | Self::WithOriginDecodeCause { primary, .. } => primary.is_deadline_stop(job_deadline),
            Self::RetryWaitExceedsDeadline { wake_at, .. } => *wake_at >= job_deadline,
            Self::Deadline => true,
            _ => false,
        }
    }
    /// Add only bounded context to eligible stop reasons. Never replace a more
    /// recent attached cause, wrap cancellation/lease failures, or nest contexts.
    pub fn with_http_diagnostic(self, mut diagnostic: SourceHttpDiagnostic) -> Self {
        let Some(reason) = SourceHttpStopReason::from_error(&self) else {
            return self;
        };
        diagnostic.stop_reason = Some(reason);
        if !matches!(
            reason,
            SourceHttpStopReason::OAuthTokenEndpoint | SourceHttpStopReason::SessionLoginEndpoint
        ) {
            diagnostic.retry_exhausted = false;
        }
        // The public helper cannot manufacture an error rejected by durable
        // finalization. Invalid external evidence leaves the original error intact.
        if !diagnostic.is_valid() {
            return self;
        }
        Self::WithHttpContext {
            cause: Box::new(self),
            diagnostic,
        }
    }
}
impl std::fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Mapping(error) => error.fmt(f),
            Self::SourceHttp(diagnostic) => write!(f, "{}: {diagnostic}", self.code()),
            Self::FileLanding(fault) => fault.fmt(f),
            Self::Protect(fault) => fault.fmt(f),
            Self::SourceRefused(refusal) => refusal.fmt(f),
            Self::AddedValueNotScalar(field) => write!(
                f,
                "{}: add_fields `{field}` got a list or an object, and `value_type: string` takes one value. Join a list into one text in the template (`{{{{ record.tags | join(',') }}}}`), or remove value_type to keep the value as it is.",
                self.code()
            ),
            Self::PaginationResetNoProgress => write!(
                f,
                "{}: starting over at the first page would read the same records again, so the read stops. `pagination.reset` works only when `after_records` is more than one window holds: raise it, or remove `reset` from the stream.",
                self.code()
            ),
            Self::NextPageUrlParameter(name) => write!(
                f,
                "{}: the next-page URL gives `{name}` another value than the request sends, so it would read something else. Send `{name}` as the API writes it back (a date in the same format), or stop sending it.",
                self.code()
            ),
            Self::EgressRefused(host) => write!(
                f,
                "{}: the egress rules refuse the host {host}. A private, loopback, link-local or local-name host is reached only when network.allow_hosts of the source lists it, and a cloud metadata address never.",
                self.code()
            ),
            Self::IdentityHostRefused {
                host,
                provider,
                instead,
            } => write!(
                f,
                "{}: this machine's {provider} login is not sent to {host}. Give {instead}, or set {}={host}.",
                self.code(),
                crate::product::env::IDENTITY_HOSTS
            ),
            Self::PageNotText { page, charset } => {
                write!(f, "{}: ", self.code())?;
                match charset {
                    Some(charset) => write!(f, "the page {page} is not {charset} text")?,
                    None => write!(
                        f,
                        "the page {page} names in Content-Type a charset that is not known"
                    )?,
                }
                f.write_str(". `decoder: text` reads the charset of Content-Type, else that of the page's `<meta>` tag, else UTF-8. Take the page out of the stream's list, or have the server name its charset.")
            }
            Self::PageTooLarge {
                page,
                max_response_bytes,
            } => write!(
                f,
                "{}: the page {page} is larger than limits.max_response_bytes ({max_response_bytes} bytes). Raise it in the pipeline, to at most {MAXIMUM_RESPONSE_BYTES}.",
                self.code()
            ),
            Self::WithHttpContext { cause, diagnostic } => write!(f, "{cause}: {diagnostic}"),
            Self::WithOriginReadCause { primary, cause } => write!(f, "{primary}: {cause}"),
            Self::WithOriginDecodeCause { primary, cause } => write!(f, "{primary}: {cause}"),
            Self::CursorNotPutBack {
                stream,
                remedy,
                cause,
            } => write!(
                f,
                "{cause}: the cursor of {stream} may be past unread records. Run `{remedy}`"
            ),
            Self::RequestWindowSplitNoProgress(Some(message)) => {
                write!(f, "{}: {message}", self.code())
            }
            Self::RequestWindowSplitAfterDelivery => write!(
                f,
                "{}: the source refused a request window after a page of it was delivered, and splitting it now would deliver that page twice. Narrow the request window in the manifest (`incremental.step`) or in the pipeline's start and end; the run fails again on every retry until the window is narrower.",
                self.code()
            ),
            Self::RepairDedupMemory(folder) => write!(
                f,
                "{}: the keys of {folder} do not fit the run's memory budget. Nothing of the window was committed. Raise --memory-limit-bytes, or repair that range with --dedup replace, which keeps no keys in memory.",
                self.code()
            ),
            Self::RepairReplaceMemory(stream) => write!(
                f,
                "{}: the objects of {stream} that hold rows of the window do not fit the run's memory budget to be rewritten without them. Nothing of the window was committed and nothing was deleted. Raise --memory-limit-bytes and run the repair again.",
                self.code()
            ),
            Self::RepairReplaceRead => write!(
                f,
                "{}: the objects that hold rows of the window could not be read, so the window was not replaced and nothing of it was committed or deleted. Run the repair again.",
                self.code()
            ),
            Self::RepairReplaceIgnored => write!(
                f,
                "{}: a partition or parent answered with an error that the manifest ignores, so its rows cannot be replaced; nothing of this window was committed or deleted. Run the repair again when the source answers, or use --dedup skip_existing or when_changed. If it never answers, leave it out of the stream's list: replace then deletes its rows of the period.",
                self.code()
            ),
            Self::RepairDedupRead => write!(
                f,
                "{}: the committed rows of a folder could not be read, so the window was not deduplicated and nothing of it was committed. Run the repair again.",
                self.code()
            ),
            Self::CursorPathList { list, name } => write!(
                f,
                "{}: `{list}` is a list in the response, so `{name}` reads nothing there and the pages after the first would be lost. In `cursor_path`, put the position of the item after `{}` (\"0\" is the first).",
                self.code(),
                list.rsplit('.').next().unwrap_or(list)
            ),
            Self::CursorUnreadable { stream, field } => write!(
                f,
                "{}: the records of stream `{stream}` hold values in `{field}`, and not one is in a form the run reads. Add the form the source sends to incremental.read_formats.",
                self.code()
            ),
            Self::RepairCursorMissing => write!(
                f,
                "{}: a record has no cursor value inside the repair's date format, so the repair cannot place it in a window. Nothing of that window was committed; the windows before it were. Run the repair again after the source's data is fixed, or abandon it.",
                self.code()
            ),
            _ => f.write_str(self.code()),
        }
    }
}
impl std::error::Error for ExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::WithHttpContext { cause, .. } | Self::WithOriginDecodeCause { cause, .. } => {
                Some(cause.as_ref())
            }
            Self::WithOriginReadCause { cause, .. } => Some(cause),
            _ => None,
        }
    }
}
pub(super) type Result<T> = std::result::Result<T, ExecutionError>;

/// The code of [`ExecutionError::OutputRowsInvalid`], the outcome code of the run it fails.
pub const CODE_OUTPUT_ROWS_INVALID: &str = "ENR-OUTPUT-INVALID";

/// Whether a failed run can end differently when it runs again, as a closed class for schedulers
/// and monitors: `transient` (the network, a server error, a rate limit, a budget or a deadline),
/// `config` (a refused or missing credential or secret), `input` (a request the API rejects, or a
/// manifest or configuration that is invalid) and `unknown`. A failure with an HTTP diagnostic is
/// judged by [`SourceHttpDiagnostic::retry_class`]; any other by its code.
pub fn retry_class(
    http_error: Option<&SourceHttpDiagnostic>,
    error_code: Option<&str>,
) -> &'static str {
    if let Some(diagnostic) = http_error {
        return diagnostic.retry_class();
    }
    match error_code {
        Some(
            "deadline_exceeded"
            | "budget_exceeded"
            | "storage_failed"
            | "commit_concurrent_modification"
            | "commit_outcome_unknown"
            | "cancelled"
            | "CLY-COMMIT-STORE-FAILURE"
            | "CLY-COMMIT-OUTCOME-UNKNOWN",
        ) => "transient",
        Some("configuration_invalid" | CODE_OUTPUT_ROWS_INVALID) => "input",
        // The column, its rows or a server setting stays until somebody changes it.
        Some(
            super::CURSOR_NEEDS_DATETIME_CODE
            | super::CURSOR_NEEDS_INCREMENTING_CODE
            | super::CURSOR_NULL_CODE
            | super::CURSOR_TYPE_CODE
            // The table and the limits stay, so another attempt meets the same limit.
            | crate::sources::VALUE_OVER_LIMIT_CODE
            | crate::sources::READ_OVER_LIMIT_CODE
            | crate::sources::columns::CODE_UNKNOWN
            // A position of change capture stays unusable until the stream is reset.
            | "CLY-SOURCE-CDC-COLUMNS-CHANGED"
            | "CLY-SOURCE-CDC-LOG-UNREADABLE",
        ) => "input",
        Some("CLY-MYSQL-CDC-SETTINGS" | "CLY-MYSQL-CDC-PRIVILEGE") => "config",
        Some(code) if code.starts_with("CLY-MANIFEST-") => "input",
        // The manifest names the path until somebody changes it.
        Some("CLY-EXECUTION-CURSOR-PATH-LIST") => "input",
        Some("CLY-PROTECT-KEY-INVALID") => "config",
        // The data is of another contract until the program or the place is another.
        Some(crate::commit::VERSION_MISSING | crate::commit::VERSION_NEWER) => "config",
        Some("CLY-PROTECT-FIELD-MISMATCH") => "input",
        // The SQL names what it names until somebody writes it another way.
        Some(
            "CLY-QUERY-SQL-INVALID" | "CLY-QUERY-TABLE-AMBIGUOUS" | "CLY-QUERY-TABLE-UNKNOWN",
        ) => "input",
        // A secret that has no value, or a store that cannot be opened, stays so until it is set.
        Some(
            "CLY-EXECUTION-SECRET"
            | "CLY-SECRET-BACKEND-UNAVAILABLE"
            | "CLY-EXECUTION-EGRESS-REFUSED"
            | "CLY-EXECUTION-IDENTITY-HOST-REFUSED",
        ) => "config",
        // The model's name, the form of the request or the key stays until somebody changes it.
        Some("ENR-MODEL-AUTH-FAILED" | "ENR-MODEL-NOT-FOUND" | "ENR-MODEL-REQUEST-REFUSED") => {
            "config"
        }
        // The server may be started again.
        Some("ENR-MODEL-UNREACHABLE") => "transient",
        // No row was answered: the same rows get the same answers.
        Some("ENR-ROWS-ALL-FAILED") => "input",
        // The stage's refusals: a deadline or a cancellation may pass the next time; a limit or a
        // destination setting stays until it is changed; the SQL and the rows stay until fixed.
        // A replacement a stage refused reads the same committed rows again. An extraction's own
        // empty overwrite is stored as `empty_overwrite_rejected` and is not listed: its source
        // may answer with rows the next time.
        Some(
            "CLY-TRANSFORM-DEADLINE-EXCEEDED"
            | "CLY-TRANSFORM-STAGE-TIMEOUT"
            | "CLY-TRANSFORM-CANCELLED",
        ) => "transient",
        Some(
            "CLY-TRANSFORM-LIMIT-EXCEEDED"
            | "CLY-TRANSFORM-TARGET-MISSING"
            | "CLY-TRANSFORM-FIELD-ID-INVALID"
            | "CLY-TRANSFORM-OUTPUT-PIPELINE-IN-USE"
            | "CLY-TRANSFORM-OUTPUT-PIPELINE-INVALID"
            | "CLY-TRANSFORM-OUTPUT-RAW-FOLDER-OWNED",
        ) => "config",
        Some(
            "CLY-TRANSFORM-INPUT-INVALID"
            | "CLY-TRANSFORM-INPUT-SCHEMA-UNDECLARED"
            | "CLY-TRANSFORM-SCHEMA-MISMATCH"
            | "CLY-TRANSFORM-NON-FINITE-NUMBER"
            | "CLY-TRANSFORM-COLUMN-TYPE-UNSUPPORTED"
            | "CLY-TRANSFORM-RESERVED-COLUMN"
            | "CLY-TRANSFORM-REPLACE-INCOMPLETE"
            | "CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED"
            // What an output's SQL, primary key or order column is refused for.
            | "CLY-TRANSFORM-SQL-INVALID"
            | "CLY-TRANSFORM-SQL-PATH-INVALID"
            | "CLY-TRANSFORM-SQL-PLAN"
            | "CLY-TRANSFORM-SQL-SYNTAX"
            | "CLY-TRANSFORM-SQL-UNREADABLE"
            | "CLY-TRANSFORM-PRIMARY-KEY-INVALID"
            | "CLY-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT"
            | "CLY-TRANSFORM-PRIMARY-KEY-NULL"
            | "CLY-TRANSFORM-PRIMARY-KEY-REQUIRED"
            | "CLY-TRANSFORM-ORDER-INVALID"
            | "CLY-TRANSFORM-ORDER-NOT-IN-OUTPUT"
            | "CLY-TRANSFORM-ORDER-TYPE-INVALID",
        ) => "input",
        _ => "unknown",
    }
}

/// False only when running the same input again cannot succeed: the `config` and `input`
/// classes. An `unknown` failure stays retryable, as every failed run was before the class
/// existed.
pub fn is_retryable(class: &str) -> bool {
    !matches!(class, "config" | "input")
}

#[cfg(test)]
#[path = "../../tests/unit/execution/error/tests.rs"]
mod tests;

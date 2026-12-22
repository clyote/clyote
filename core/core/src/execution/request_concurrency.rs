//! `parallel`: the requests a run makes to its source at once, one number in place of the
//! manifest's own defaults. It is a total: the selected streams read at once, or else the windows,
//! partitions or file downloads of the stream being read, never one number times another. It
//! changes how fast a run reads, never what it commits: budgets, the request rate, run limits,
//! memory and the one publication are those of the run.
use super::ExecutionPlan;
use super::auth::RequestAuth;
use super::concurrency::MAX_RUN_CONCURRENCY;
use super::cursor::Partition;
use super::plan::Stream;
use super::request::QueryParameter;

/// Why fewer requests are made at once than were asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConcurrencyHold {
    /// The manifest declares a lower maximum.
    ManifestMaximum,
    /// The memory limit holds the buffers of no more downloads.
    Memory,
    /// A source type other than `api`: a database, its change feed, a view or files.
    SourceType,
    /// A webhook or another streaming read.
    Streaming,
    /// A refresh token the source rotates, which keeps one history.
    RotatingToken,
    /// `resume_full_refresh`, which saves its pages in order.
    Resume,
    /// A stream that reads a parent stream first.
    ParentStream,
    /// A stream whose schema or properties are resolved at run time.
    DynamicSchema,
    /// A stream that signs in with a session, which a second sign-in may end.
    SessionLogin,
    /// Nothing is left to read at once: the pages of a stream are read one after another.
    Pages,
}

impl ConcurrencyHold {
    /// The closed token of the reason, as an event names it.
    #[must_use]
    pub fn code(self) -> &'static str {
        match self {
            Self::ManifestMaximum => "manifest_maximum",
            Self::Memory => "memory",
            Self::SourceType => "source_type",
            Self::Streaming => "streaming",
            Self::RotatingToken => "rotating_token",
            Self::Resume => "resume_full_refresh",
            Self::ParentStream => "parent_stream",
            Self::DynamicSchema => "dynamic_schema",
            Self::SessionLogin => "session_login",
            Self::Pages => "pages",
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Self::ManifestMaximum => "the manifest allows no more",
            Self::Memory => "the memory limit holds no more",
            Self::SourceType => "this source type is read in turn",
            Self::Streaming => "a selected stream is a webhook or another streaming read",
            Self::RotatingToken => "the source rotates its refresh token",
            Self::Resume => "resume_full_refresh saves its pages in order",
            Self::ParentStream => "a selected stream reads a parent stream first",
            Self::DynamicSchema => {
                "a selected stream resolves its schema or properties at run time"
            }
            Self::SessionLogin => "a selected stream signs in with a session",
            Self::Pages => "the pages of a stream are read one after another",
        }
    }
}

/// What a number of requests to make at once comes to for a plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestConcurrency {
    /// The number asked for.
    pub asked: usize,
    /// How many of the selected streams are read at once: 1 is one after another.
    pub streams_at_once: usize,
    /// The most requests the run has at the source at once.
    pub at_once: usize,
    /// Why `at_once` is less than was asked.
    pub hold: Option<ConcurrencyHold>,
}

impl RequestConcurrency {
    /// What the run says about its reads when it makes fewer requests at once than asked: a
    /// clause for the one notice that also covers its writes.
    #[must_use]
    pub fn held(&self) -> Option<String> {
        let hold = self.hold?;
        Some(if self.at_once > 1 {
            format!(
                "at most {} requests are made to the source at once: {}",
                self.at_once,
                hold.reason()
            )
        } else {
            format!(
                "the source is read one request at a time: {}",
                hold.reason()
            )
        })
    }
}

impl ExecutionPlan {
    /// Make up to `asked` requests to the source at once, in place of the manifest's
    /// `concurrency`, `partitions.concurrency` and `files.concurrency`, never above its declared
    /// maximum. Set after the load and after the run's resources: the plan's digests do not hold
    /// it, and the downloads of a stream that lands files are lowered to what the memory holds.
    pub fn set_request_concurrency(&mut self, asked: usize) -> RequestConcurrency {
        let asked = asked.clamp(1, MAX_RUN_CONCURRENCY);
        let maximum = self.concurrency_maximum.max(1);
        let capped = asked.min(maximum);
        let blocker = self.streams_blocker();
        let level = match blocker {
            Some(ConcurrencyHold::SourceType | ConcurrencyHold::Streaming) => 1,
            _ => capped,
        };
        self.concurrency_level = level;
        self.parallel_reads = Some(level);

        let lands_files = self.file_landing.contains_any(&self.selected);
        let mut downloads = capped;
        if lands_files {
            loop {
                self.file_landing.set_downloads(Some(downloads));
                self.refresh_file_pools();
                if downloads == 1 || self.files_fit_memory() {
                    break;
                }
                downloads -= 1;
            }
        }

        let streams_at_once = if blocker.is_some() || lands_files || self.partitions_first() {
            1
        } else {
            level.min(self.selected.len()).max(1)
        };
        let within = self.most_within_one_stream(level);
        let at_once = streams_at_once
            .max(within)
            .max(if lands_files { downloads } else { 1 });
        let hold = if asked == 1 {
            None
        } else if lands_files && downloads < capped {
            Some(ConcurrencyHold::Memory)
        } else if at_once == 1 {
            Some(blocker.unwrap_or_else(|| self.one_at_a_time_reason(capped)))
        } else if asked > maximum {
            Some(ConcurrencyHold::ManifestMaximum)
        } else {
            None
        };
        RequestConcurrency {
            asked,
            streams_at_once,
            at_once,
            hold,
        }
    }

    /// Under `parallel`, whether the partitions of one stream gain more than the streams do: its
    /// own `partitions.concurrency` is above the number of streams that would be read at once, so
    /// the streams are read in turn and no run is slower for asking.
    pub(super) fn partitions_first(&self) -> bool {
        self.parallel_reads.is_some_and(|level| {
            let streams = level.min(self.selected.len());
            self.selected.iter().any(|&index| {
                self.streams.get(index).is_some_and(|stream| {
                    stream.partition_concurrency > streams && self.partition_pool(index, stream) > 1
                })
            })
        })
    }

    /// The most requests the windows or partitions of one selected stream are read with at once.
    fn most_within_one_stream(&self, level: usize) -> usize {
        self.selected
            .iter()
            .flat_map(|&index| {
                self.streams
                    .get(index)
                    .into_iter()
                    .chain(
                        self.delegated_incremental
                            .get(&index)
                            .map(|delegation| &*delegation.incremental),
                    )
                    .map(move |stream| {
                        let windows = if self.windows_can_pool(index, stream, true) {
                            level
                        } else {
                            1
                        };
                        windows.max(self.partition_pool(index, stream))
                    })
            })
            .max()
            .unwrap_or(1)
    }

    /// What keeps the selected streams of this plan from being read at once, apart from landing
    /// files.
    fn streams_blocker(&self) -> Option<ConcurrencyHold> {
        if self.source_document_plan.is_some() {
            return Some(ConcurrencyHold::SourceType);
        }
        let any = |found: fn(&Stream) -> bool| self.selected_stream_plans().any(found);
        if any(|stream| stream.streaming.is_some()) {
            Some(ConcurrencyHold::Streaming)
        } else if !self.rotating_keys.is_empty() {
            Some(ConcurrencyHold::RotatingToken)
        } else if self.continuation.is_some() {
            Some(ConcurrencyHold::Resume)
        } else if any(|stream| stream.partition.as_ref().is_some_and(Partition::has_parent)) {
            Some(ConcurrencyHold::ParentStream)
        } else if any(|stream| {
            stream.dynamic_schema.is_some()
                || stream.query.iter().any(|(_, parameter)| {
                    matches!(parameter, QueryParameter::DynamicProperties { .. })
                })
        }) {
            Some(ConcurrencyHold::DynamicSchema)
        } else {
            None
        }
    }

    /// Why a plan with nothing that keeps its streams in turn still reads one request at a time.
    fn one_at_a_time_reason(&self, capped: usize) -> ConcurrencyHold {
        if capped == 1 {
            ConcurrencyHold::ManifestMaximum
        } else if self
            .selected_stream_plans()
            .any(|stream| matches!(stream.auth, Some(RequestAuth::Session(_))))
        {
            ConcurrencyHold::SessionLogin
        } else {
            ConcurrencyHold::Pages
        }
    }

    /// Each selected stream, with the incremental branch of one that switches on its state.
    fn selected_stream_plans(&self) -> impl Iterator<Item = &Stream> + '_ {
        self.selected.iter().flat_map(move |index| {
            self.streams.get(*index).into_iter().chain(
                self.delegated_incremental
                    .get(index)
                    .map(|delegation| &*delegation.incremental),
            )
        })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/request_concurrency/tests.rs"]
mod tests;

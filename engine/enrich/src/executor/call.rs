//! Model calls, retries, billing and durable result settlement.

use super::estimate::{backoff, item_seed};
use super::*;
use crate::budget::{GlobalError, GlobalTokens, Refused};
use crate::cache::CacheError;
use crate::model::{Charge, ModelErrorKind, ModelRequest, ModelResponse};
use crate::prompt::CODE_INVALID_REQUEST;

/// How often a worker that waits for another looks for a cancellation.
const CANCEL_POLL: Duration = Duration::from_millis(100);

impl Shared<'_, '_> {
    /// The input check, the budget reservation, the call and the settlement of one request.
    pub(super) fn priced(
        &self,
        model: &mut dyn Model,
        task: &Task,
        request: &ModelRequest,
        audio: Option<&AudioInput>,
        max_output: u64,
        sink: &Sink<'_>,
    ) -> Option<OpOutcome> {
        let exec = self.exec;
        let budget = exec.block.budget.as_ref();
        let input = self.input_tokens(model, request, audio)?;
        if budget
            .and_then(|b| b.max_input_tokens_per_item)
            .is_some_and(|cap| input.total_tokens > cap)
        {
            return Some(OpOutcome::TooLarge(KEY_MAX_INPUT));
        }
        let estimate = Estimate::of(input, max_output, exec.block.model.pricing.as_ref());
        self.call(model, task, request, estimate, sink)
    }

    /// Checks the call against the stage's limits and then the installation's, in that order, and
    /// reserves its estimate at each level. A call reserves the most it may cost, so one that a
    /// total has no room for waits while other calls of this run are in flight, which give back
    /// what they do not use. One over the number of calls waits while the installation has not
    /// answered for another, which it may refuse. `false` means the run stopped, and then
    /// nothing is left reserved.
    fn reserve(&self, estimate: Estimate, task: &Task) -> bool {
        loop {
            let Some(settled) = self.reserve_in_stage(estimate, task) else {
                return false;
            };
            let Some(global) = self.exec.options.global.as_ref() else {
                return true;
            };
            // The ledger is read and written outside the lock: its latency must not hold the
            // workers that are settling their calls.
            let Err(error) = global.reserve(estimate.tokens) else {
                return self.granted_by_installation(estimate, task, global.as_ref());
            };
            if !self.refused_by_installation(estimate, task, error, settled) {
                return false;
            }
        }
    }

    /// Counts the installation's answer, and takes both reservations back when the run was
    /// cancelled while it was asked.
    fn granted_by_installation(
        &self,
        estimate: Estimate,
        task: &Task,
        global: &dyn GlobalTokens,
    ) -> bool {
        let cancelled = {
            let mut state = locked(&self.state);
            state.asking -= 1;
            let cancelled = self.context.cancel.load(Ordering::SeqCst);
            if cancelled {
                state.stop(StopReason::Cancelled);
                self.take_back(&mut state, estimate, task);
            }
            self.wake.notify_all();
            cancelled
        };
        if cancelled && let Err(message) = global.settle(estimate.tokens, 0) {
            self.stop(StopReason::Ledger(message));
        }
        !cancelled
    }

    /// Takes the stage's reservation of a call that will not be made back.
    fn take_back(&self, state: &mut State<'_>, estimate: Estimate, task: &Task) {
        state.spend.release(estimate);
        state.stats.provider_calls -= 1;
        state.operations[task.plan].provider_calls -= 1;
    }

    /// Reserves `estimate` against the stage's limits and returns how many calls were settled by
    /// then. `None` means the run stopped: it was cancelled, or the call does not fit and nothing
    /// that is waited for can make room.
    fn reserve_in_stage(&self, estimate: Estimate, task: &Task) -> Option<u64> {
        let mut state = locked(&self.state);
        loop {
            if self.stop_if_cancelled(&mut state) {
                return None;
            }
            let Err(refused) = state.spend.reserve(estimate) else {
                break;
            };
            let may_fit_later = match refused {
                Refused::Calls(_) => state.asking > 0,
                Refused::Limit(_) => state.spend.reserved() > 0,
            };
            if may_fit_later {
                state = self.await_a_call(state);
                continue;
            }
            state.stop(match refused {
                Refused::Calls(cap) => StopReason::CallsExhausted(cap),
                Refused::Limit(reached) => StopReason::TokenLimit(reached),
            });
            self.wake.notify_all();
            return None;
        }
        state.stats.provider_calls += 1;
        state.operations[task.plan].provider_calls += 1;
        if self.exec.options.global.is_some() {
            state.asking += 1;
        }
        Some(state.settled)
    }

    /// Takes the stage's reservation back after the installation refused it. `true` asks again: a
    /// call was settled since `settled`, or one in flight can still give back.
    fn refused_by_installation(
        &self,
        estimate: Estimate,
        task: &Task,
        error: GlobalError,
        settled: u64,
    ) -> bool {
        let mut state = locked(&self.state);
        state.asking -= 1;
        self.take_back(&mut state, estimate, task);
        self.wake.notify_all();
        let stop = match error {
            GlobalError::Over(reached) => {
                while !self.stop_if_cancelled(&mut state)
                    && state.settled == settled
                    && state.spend.reserved() > 0
                {
                    state = self.await_a_call(state);
                }
                if state.stop.is_none() && state.settled != settled {
                    return true;
                }
                StopReason::TokenLimit(reached)
            }
            GlobalError::Unreachable(message) => StopReason::Ledger(message),
        };
        state.stop(stop);
        self.wake.notify_all();
        false
    }

    /// Waits until a worker has something to tell, such as a call that was settled, or for
    /// [`CANCEL_POLL`], so that the caller looks at the cancel flag, which wakes nobody.
    fn await_a_call<'guard, 'run>(
        &self,
        state: MutexGuard<'guard, State<'run>>,
    ) -> MutexGuard<'guard, State<'run>> {
        self.wake
            .wait_timeout(state, CANCEL_POLL)
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .0
    }

    fn settle(&self, task: &Task, estimate: Estimate, charged: u64, charge: Option<Charge>) {
        let actual = charge.map(Estimate::actual);
        if let Some(global) = self.exec.options.global.as_ref()
            && let Err(message) = global.settle(estimate.tokens, actual.map_or(0, |a| a.tokens))
        {
            // The answer of this call is still kept; no further call is made.
            self.stop(StopReason::Ledger(message));
        }
        self.tpm.settle(
            actual.map_or(0, |a| a.tokens) as i64 - charged as i64,
            self.context.clock,
        );
        self.with(|state| {
            state.spend.settle(estimate, actual);
            state.settled += 1;
            if let Some(charge) = charge {
                let input = charge.usage.input_tokens;
                let output = charge.usage.billed_output_tokens().unwrap_or(0);
                state.stats.cost_usd += charge.cost_usd;
                state.stats.input_tokens += input;
                state.stats.output_tokens += output;
                let paid = &mut state.operations[task.plan];
                paid.cost_usd += charge.cost_usd;
                paid.input_tokens += input;
                paid.output_tokens += output;
            }
        });
        // A call that waits for room in a total asks again.
        self.wake.notify_all();
    }

    fn record_charge(&self, charge: Option<Charge>) -> bool {
        match self.context.spend.zip(charge) {
            Some((recorder, charge)) => match recorder.record(charge) {
                Ok(()) => true,
                Err(error) => {
                    self.stop(StopReason::Spend(error));
                    false
                }
            },
            None => true,
        }
    }

    /// The input size of `request`: `countTokens` when an item cap needs the real figure, an estimate
    /// from the text and the audio length otherwise. `None` means the run stopped.
    fn input_tokens(
        &self,
        model: &mut dyn Model,
        request: &ModelRequest,
        audio: Option<&AudioInput>,
    ) -> Option<crate::model::TokenCount> {
        let exec = self.exec;
        let needs_count = exec
            .block
            .budget
            .as_ref()
            .is_some_and(|b| b.max_input_tokens_per_item.is_some());
        if needs_count && !self.stopped() {
            self.rpm.acquire(1, self.context.clock);
            self.with(|state| state.stats.count_token_calls += 1);
            match model.count_tokens(request) {
                Ok(count) => return Some(count),
                Err(error) if error.kind == ModelErrorKind::Auth => {
                    self.stop(StopReason::Auth);
                    return None;
                }
                // Any other failure falls back to the estimate.
                Err(_) => {}
            }
        }
        Some(estimate_tokens(request, audio))
    }

    /// The call with its retries. `None` means the run stopped.
    fn call(
        &self,
        model: &mut dyn Model,
        task: &Task,
        request: &ModelRequest,
        estimate: Estimate,
        sink: &Sink<'_>,
    ) -> Option<OpOutcome> {
        let exec = self.exec;
        let clock = self.context.clock;
        let max_attempts = exec.block.rate.max_attempts.max(1);
        let mut attempts = 0u32;
        let mut recitations = 0u32;
        let mut invalid_answers = 0u32;
        loop {
            self.rpm.acquire(1, clock);
            let charged = self.tpm.acquire(estimate.tokens, clock);
            let permit = self.aimd.acquire();
            if self.stopped() || !self.reserve(estimate, task) {
                self.aimd.finished(permit);
                self.tpm.settle(-(charged as i64), clock);
                return None;
            }
            let response = model.generate(request);
            let charge = match &response {
                Ok(response) => Some(response.charge()),
                Err(error) => error.charge,
            };
            self.settle(task, estimate, charged, charge);
            let error = match response {
                Ok(response) => {
                    self.aimd.succeeded(permit);
                    self.with(|state| state.consecutive_failures = 0);
                    let accepted = sink.accept(&response);
                    let entries = if accepted.is_ok() {
                        sink.entries(self.context.cache, &response)
                    } else {
                        Ok(Vec::new())
                    };
                    let persisted = match entries {
                        Ok(entries) => match self.context.spend {
                            Some(recorder) => recorder.record_with_results(
                                response.charge(),
                                self.context.cache,
                                &entries,
                            ),
                            None => self
                                .context
                                .cache
                                .put_many(&entries)
                                .map_err(|error| StopReason::Cache(error.0)),
                        },
                        Err(error) => {
                            if !self.record_charge(charge) {
                                return None;
                            }
                            Err(StopReason::Cache(error.0))
                        }
                    };
                    if let Err(stop) = persisted {
                        self.stop(stop);
                        return None;
                    }
                    match accepted {
                        Ok(done) => {
                            return Some(OpOutcome::Done(Box::new(done)));
                        }
                        Err(error) => {
                            if invalid_answers < SPECIAL_RETRIES {
                                invalid_answers += 1;
                                self.with(|state| {
                                    state.stats.note_retry(RetryReason::InvalidOutput);
                                });
                                continue;
                            }
                            return Some(OpOutcome::Failed(error));
                        }
                    }
                }
                Err(error) => error,
            };
            if error.kind == ModelErrorKind::RateLimited {
                self.aimd.rate_limited(permit);
            } else {
                self.aimd.finished(permit);
            }
            if !self.record_charge(charge) {
                return None;
            }
            // An answer that every other row would get too: no further call is made.
            let every_row = match error.kind {
                ModelErrorKind::Auth => Some(StopReason::Auth),
                ModelErrorKind::KeyUnreadable => Some(StopReason::KeyUnreadable),
                ModelErrorKind::ModelNotFound => {
                    Some(StopReason::ModelNotFound(request.model.clone()))
                }
                ModelErrorKind::RequestRejected => {
                    Some(StopReason::RequestRejected(request.model.clone()))
                }
                _ => None,
            };
            if let Some(stop) = every_row {
                self.stop(stop);
                return None;
            }
            if error.retryable() {
                let tripped = self.with(|state| {
                    state.consecutive_failures += 1;
                    state.consecutive_failures >= exec.options.breaker_threshold
                });
                if tripped {
                    self.stop(match error.kind {
                        ModelErrorKind::Unreachable => StopReason::Unreachable,
                        _ => StopReason::CircuitOpen,
                    });
                    return None;
                }
                attempts += 1;
                if attempts >= max_attempts {
                    return Some(OpOutcome::Failed(ItemError {
                        code: error.code(),
                        retryable: true,
                    }));
                }
                let reason = RetryReason::of_kind(error.kind).unwrap_or(RetryReason::Transport);
                self.with(|state| state.stats.note_retry(reason));
                let wait = backoff(&item_seed(task, exec), attempts, error.retry_after);
                clock.sleep(wait);
                continue;
            }
            // The provider answered: it is up.
            self.with(|state| state.consecutive_failures = 0);
            let special = match error.kind {
                ModelErrorKind::Recitation => Some(&mut recitations),
                ModelErrorKind::InvalidOutput => Some(&mut invalid_answers),
                _ => None,
            };
            if let Some(count) = special
                && *count < SPECIAL_RETRIES
            {
                *count += 1;
                let reason = RetryReason::of_kind(error.kind).unwrap_or(RetryReason::InvalidOutput);
                self.with(|state| state.stats.note_retry(reason));
                continue;
            }
            let code = match error.kind {
                ModelErrorKind::InvalidRequest => CODE_INVALID_REQUEST,
                _ => error.code(),
            };
            return Some(OpOutcome::Failed(ItemError::permanent(code)));
        }
    }
}

/// Where the answer of a call goes: a whole operation under one key, or the units of an analysis,
/// each under its own key.
pub(super) enum Sink<'a> {
    Operation {
        plan: &'a PlannedOperation,
        key: &'a CacheKey,
    },
    Units {
        plan: &'a PlannedOperation,
        units: &'a [PlannedUnit],
        asked: &'a [usize],
        input: &'a str,
        stored_at: &'a str,
        /// The values the cache already had for the units that are not asked again.
        known: &'a Map<String, Value>,
    },
}

impl Sink<'_> {
    /// The row part of an answer that fits its schema; the error when it does not.
    fn accept(&self, response: &ModelResponse) -> Result<Done, ItemError> {
        match self {
            Self::Operation { plan, .. } => Ok(Done {
                output: response.output.clone(),
                columns: prompt::columns(plan, &response.output)?,
                model_version: response.model_version.clone(),
                usage: response.usage,
                cost_usd: response.cost_usd,
            }),
            Self::Units {
                plan,
                units,
                asked,
                known,
                ..
            } => {
                let fresh = analysis::check(units, asked, &response.output)?;
                let mut merged = (*known).clone();
                for (name, value) in fresh {
                    merged.entry(name).or_insert(value);
                }
                Ok(Done {
                    columns: analysis::columns(&plan.operation.name, units, &merged),
                    output: Value::Object(merged),
                    model_version: response.model_version.clone(),
                    usage: response.usage,
                    cost_usd: response.cost_usd,
                })
            }
        }
    }

    /// Keeps the answer: one entry for an operation; one per asked unit that the cache lacks.
    fn entries(
        &self,
        cache: &dyn ResultCache,
        response: &ModelResponse,
    ) -> Result<Vec<(CacheKey, CachedResult)>, CacheError> {
        match self {
            Self::Operation { key, .. } => Ok(vec![(
                (*key).clone(),
                CachedResult::from_response(response),
            )]),
            Self::Units {
                units,
                asked,
                input,
                stored_at,
                ..
            } => {
                let values = analysis::check(units, asked, &response.output).map_err(|_| {
                    CacheError("an answer that was checked is not checkable".to_owned())
                })?;
                let mut entries = Vec::new();
                for &index in *asked {
                    let unit = &units[index];
                    let key = analysis::field_key(&unit.digest, input);
                    if cache.get(&key)?.is_none() {
                        entries.push((key, analysis::stored(unit, &values, response, stored_at)));
                    }
                }
                Ok(entries)
            }
        }
    }
}

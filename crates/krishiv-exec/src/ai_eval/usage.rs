// SPDX-License-Identifier: Apache-2.0

//! What the AI requests of a query used, and the limits on it.
//!
//! With a limit set, a request sets its largest possible use aside before it
//! is sent, so requests in flight cannot pass the limit together. An answer
//! that reports its tokens gives the rest back. A request that failed, or that
//! the query stopped waiting for, keeps all of it: the provider may charge it.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use krishiv_ai_sdk::TokenUsage;
use krishiv_common::config::{AI_QUERY_MAX_COST, AI_QUERY_MAX_TOKENS};
use krishiv_common::error::{KrishivAiBudgetExceeded, KrishivError};
use krishiv_common::token_price::{Cost, TokenPrice};
use krishiv_plan::AiFunction;

/// The most output tokens of a completion that names no `max_tokens`, while
/// the query has a limit. It is sent to the provider, so it holds.
pub const LIMITED_MAX_TOKENS: u32 = 4096;

/// What the AI requests of one query used. Every task of the query gets the
/// same one.
#[derive(Debug, Default)]
pub struct QueryUsage {
    max_tokens: Option<u64>,
    max_cost: Option<Cost>,
    sink: Option<Arc<dyn CallSink>>,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// Used or set aside, compared with the limits.
    held: Amount,
    totals: UsageTotals,
}

/// Tokens and what they cost.
#[derive(Clone, Copy, Debug, Default)]
struct Amount {
    tokens: u64,
    cost: Cost,
}

/// The sums over the requests of a query that ended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct UsageTotals {
    /// Requests sent, the ones sent again included.
    pub calls: u64,
    /// Inputs answered from the log of answers, without a request.
    pub cache_hits: u64,
    /// Input tokens the providers reported.
    pub tokens_in: u64,
    /// Output tokens the providers reported.
    pub tokens_out: u64,
    /// The cost of the reported tokens of models with a declared price.
    pub cost: Cost,
}

/// Receives a record of every request that ended.
pub trait CallSink: Send + Sync + fmt::Debug {
    /// Keeps `record`. Called on an I/O thread: it must not block.
    fn record(&self, record: CallRecord);
}

/// One request, or the inputs of one batch that the log of answers held. It
/// holds no input, no answer and no option of the call.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CallRecord {
    /// The name of the function in the query.
    pub function: &'static str,
    /// The declared name of the model.
    pub model: Arc<str>,
    /// The id of the provider.
    pub provider: Arc<str>,
    /// The version of the prompt template of the function.
    pub template_version: u32,
    /// When the request was sent.
    pub started: SystemTime,
    /// How long the provider took.
    pub latency: Duration,
    /// The inputs of the request.
    pub rows: usize,
    /// Input tokens, when the provider reported them.
    pub tokens_in: Option<u64>,
    /// Output tokens, when the provider reported them.
    pub tokens_out: Option<u64>,
    /// Whether the answers came from the log, without a request.
    pub cached: bool,
    /// The cost, when the tokens were reported and the model has a price.
    pub cost: Option<Cost>,
    /// Why the request, or the first of its rows that failed, failed.
    pub error: Option<String>,
}

/// Who asks: the parts of a call its records and errors name.
#[derive(Clone, Debug)]
pub(super) struct Caller {
    pub(super) function: AiFunction,
    pub(super) name: &'static str,
    pub(super) model: Arc<str>,
    pub(super) provider: Arc<str>,
    pub(super) price: Option<TokenPrice>,
    pub(super) template_version: u32,
}

impl Caller {
    fn record(&self, rows: usize, cached: bool) -> CallRecord {
        CallRecord {
            function: self.name,
            model: Arc::clone(&self.model),
            provider: Arc::clone(&self.provider),
            template_version: self.template_version,
            started: SystemTime::now(),
            latency: Duration::ZERO,
            rows,
            tokens_in: None,
            tokens_out: None,
            cached,
            cost: None,
            error: None,
        }
    }

    fn cost(&self, tokens_in: u64, tokens_out: u64) -> Option<Cost> {
        self.price?.cost(tokens_in, tokens_out)
    }
}

/// Why a request may not be sent.
#[derive(Debug)]
pub(super) enum Refused {
    /// The error that ends the query.
    Budget(KrishivError),
    /// A cost limit is set, and the model has no price for the request.
    NoPrice,
}

impl QueryUsage {
    /// The usage of a query that may use `max_tokens` tokens and `max_cost`.
    #[must_use]
    pub fn new(
        max_tokens: Option<u64>,
        max_cost: Option<Cost>,
        sink: Option<Arc<dyn CallSink>>,
    ) -> Self {
        Self {
            max_tokens,
            max_cost,
            sink,
            state: Mutex::default(),
        }
    }

    /// What the requests used so far.
    #[must_use]
    pub fn totals(&self) -> UsageTotals {
        self.lock().totals
    }

    /// Whether the query has a limit, so that a request needs an estimate.
    pub(super) fn is_limited(&self) -> bool {
        self.max_tokens.is_some() || self.max_cost.is_some()
    }

    /// Counts `rows` inputs answered from the log.
    pub(super) fn cached(&self, caller: &Caller, rows: usize) {
        if rows == 0 {
            return;
        }
        let hits = u64::try_from(rows).unwrap_or(u64::MAX);
        let mut state = self.lock();
        state.totals.cache_hits = state.totals.cache_hits.saturating_add(hits);
        drop(state);
        if let Some(sink) = &self.sink {
            sink.record(caller.record(rows, true));
        }
    }

    /// Sets the largest use of a request of `rows` inputs aside, just before
    /// it is sent: `tokens_in` input tokens and `tokens_out` output tokens.
    /// Both count only while the query has a limit.
    pub(super) fn reserve(
        self: &Arc<Self>,
        caller: &Caller,
        rows: usize,
        tokens_in: u64,
        tokens_out: u64,
    ) -> std::result::Result<InFlight, Refused> {
        let mut most = Amount::default();
        if self.is_limited() && caller.function != AiFunction::CountTokens {
            most.tokens = tokens_in.saturating_add(tokens_out);
            if self.max_cost.is_some() {
                most.cost = caller.cost(tokens_in, tokens_out).ok_or(Refused::NoPrice)?;
            }
            let mut state = self.lock();
            let tokens = state.held.tokens.saturating_add(most.tokens);
            let cost = state.held.cost + most.cost;
            if let Some(max) = self.max_tokens.filter(|max| tokens > *max) {
                return Err(exceeded(caller, AI_QUERY_MAX_TOKENS.key, max.to_string()));
            }
            if let Some(max) = self.max_cost.filter(|max| cost > *max) {
                return Err(exceeded(caller, AI_QUERY_MAX_COST.key, max.to_string()));
            }
            state.held = Amount { tokens, cost };
        }
        Ok(InFlight {
            usage: Arc::clone(self),
            caller: caller.clone(),
            most,
            begun: Instant::now(),
            record: Some(caller.record(rows, false)),
        })
    }

    /// Books a request that ended.
    fn end(&self, most: Amount, used: Option<Amount>, record: CallRecord) {
        let mut state = self.lock();
        if let Some(used) = used {
            state.held = Amount {
                tokens: (state.held.tokens.saturating_sub(most.tokens)).saturating_add(used.tokens),
                cost: state.held.cost.saturating_sub(most.cost) + used.cost,
            };
        }
        let totals = &mut state.totals;
        totals.calls = totals.calls.saturating_add(1);
        totals.tokens_in = totals
            .tokens_in
            .saturating_add(record.tokens_in.unwrap_or(0));
        totals.tokens_out = totals
            .tokens_out
            .saturating_add(record.tokens_out.unwrap_or(0));
        totals.cost = totals.cost + record.cost.unwrap_or_default();
        drop(state);
        if let Some(sink) = &self.sink {
            sink.record(record);
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // The state is whole after every statement that changes it.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn exceeded(caller: &Caller, config: &str, limit: String) -> Refused {
    Refused::Budget(
        KrishivAiBudgetExceeded {
            config: config.to_owned(),
            limit,
            function_name: format!("`{}`", caller.name),
        }
        .into(),
    )
}

/// A request that was sent. Dropped before its end, as when the query is
/// cancelled, it counts in full.
#[derive(Debug)]
pub(super) struct InFlight {
    usage: Arc<QueryUsage>,
    caller: Caller,
    most: Amount,
    begun: Instant,
    /// Taken at the end.
    record: Option<CallRecord>,
}

impl InFlight {
    /// The request ended with the reported `tokens`. With an `error`, of the
    /// request or of one of its rows, it counts for at least what it set aside.
    pub(super) fn end(mut self, tokens: TokenUsage, error: Option<String>) {
        self.finish(tokens, error);
    }

    fn finish(&mut self, tokens: TokenUsage, error: Option<String>) {
        let Some(mut record) = self.record.take() else {
            return;
        };
        record.latency = self.begun.elapsed();
        record.tokens_in = tokens.input;
        record.tokens_out = tokens.output;
        // An embedding has no output tokens to report.
        let output = match self.caller.function {
            f if f.is_completion() => tokens.output,
            _ => Some(tokens.output.unwrap_or(0)),
        };
        let mut used = None;
        if let (Some(input), Some(output)) = (tokens.input, output) {
            record.cost = self.caller.cost(input, output);
            let reported = Amount {
                tokens: input.saturating_add(output),
                cost: record.cost.unwrap_or_default(),
            };
            used = Some(match error {
                None => reported,
                // The rows that failed report nothing.
                Some(_) => Amount {
                    tokens: reported.tokens.max(self.most.tokens),
                    cost: reported.cost.max(self.most.cost),
                },
            });
        }
        record.error = error;
        self.usage.end(self.most, used, record);
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.finish(TokenUsage::default(), Some("cancelled".to_owned()));
    }
}

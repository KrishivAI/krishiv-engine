// SPDX-License-Identifier: Apache-2.0

//! The requests of one AI call over one input batch: grouping inputs into
//! requests, limits, retries and the memory answers take. Knows no Arrow.

use std::future::Future;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::Waker;
use std::time::Duration;

use futures::stream::{self, StreamExt};
use futures::task::AtomicWaker;
use krishiv_ai_sdk::{
    CallContext, CompleteBatch, CompleteParams, EmbedBatch, Outcome, ProviderError,
    ProviderErrorKind, TokenBatch, check_embeddings, check_rows,
};
use krishiv_common::error::{
    KrishivAiFunctionCallFailed, KrishivAiProviderUnavailable, KrishivError,
};
use krishiv_memory::{ConsumerHandle, Reservation};
use krishiv_plan::AiFunction;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

use super::runtime::{AiLimits, Answer, CallKey, CallLog, ResolvedModel};
use crate::error::{Result, internal};

/// The first retry waits up to this long, each further one up to twice as
/// long as the one before.
const BACKOFF_BASE: Duration = Duration::from_millis(500);
/// No retry waits longer than this, unless the provider asks for it.
const BACKOFF_CAP: Duration = Duration::from_secs(30);

/// One AI call of the operator, ready to send.
pub(super) struct CallSpec {
    pub(super) function: AiFunction,
    /// The name the query used, for messages.
    pub(super) name: &'static str,
    /// Whether a failed row is a value instead of the end of the query.
    pub(super) is_try: bool,
    pub(super) identity: Arc<str>,
    pub(super) resolved: ResolvedModel,
    pub(super) params: CompleteParams,
}

/// What all calls of one task share.
pub(super) struct RequestEnv {
    pub(super) query: String,
    pub(super) limits: AiLimits,
    pub(super) task: Semaphore,
    pub(super) session: Arc<Semaphore>,
    pub(super) deadline: Option<Instant>,
    pub(super) log: Option<Arc<dyn CallLog>>,
    pub(super) memory: Arc<ConsumerHandle>,
}

/// The requests of one input batch that wait for a permit of the task. The
/// task takes more input only when there are none, so its permits stay in use
/// without queueing work it cannot start.
pub(super) struct Queue {
    unsent: AtomicUsize,
    waker: AtomicWaker,
}

impl Queue {
    /// A queue for `calls` calls that have not grouped their inputs yet; each
    /// counts as one waiting request until then.
    pub(super) fn new(calls: usize) -> Self {
        Self {
            unsent: AtomicUsize::new(calls),
            waker: AtomicWaker::new(),
        }
    }

    /// Whether a request still waits. When one does, `waker` is woken once the
    /// last of them got its permit.
    pub(super) fn waits(&self, waker: &Waker) -> bool {
        self.waker.register(waker);
        self.unsent.load(Ordering::Acquire) > 0
    }

    fn add(&self, requests: usize) {
        self.unsent.fetch_add(requests, Ordering::AcqRel);
    }

    fn started(&self) {
        if self.unsent.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.waker.wake();
        }
    }
}

/// The answers of one call over one batch, in the order of its inputs. An
/// error is the value of a `try_` call.
pub(super) struct Answers {
    pub(super) rows: Vec<Result<Answer>>,
    /// Covers the answers.
    pub(super) reservation: Reservation,
}

/// An input and its place among the inputs of the batch.
type Row = (usize, Arc<str>);
/// The answered rows of one request, and the memory they hold.
type Answered = (Vec<(usize, Result<Answer>)>, Reservation);

/// Answers `inputs`, which the caller made distinct.
pub(super) async fn answer_all(
    call: Arc<CallSpec>,
    env: Arc<RequestEnv>,
    queue: Arc<Queue>,
    inputs: Vec<Arc<str>>,
) -> Result<Answers> {
    // Every input is held twice at most: here, and in the request in flight.
    let mut texts = env.memory.reservation();
    let bytes = inputs.iter().map(|i| 2 * i.len() + 64).sum();
    match before(env.deadline, grow(&mut texts, bytes)).await {
        Some(grown) => grown?,
        None => {
            queue.started();
            let error = call.unavailable(0, &out_of_time());
            if !call.is_try {
                return Err(error);
            }
            return Ok(Answers {
                rows: inputs.iter().map(|_| Err(error.clone())).collect(),
                reservation: env.memory.reservation(),
            });
        }
    }
    let mut held = env.memory.reservation();

    let mut rows: Vec<Option<Result<Answer>>> = Vec::with_capacity(inputs.len());
    let mut open: Vec<Row> = Vec::new();
    for (i, input) in inputs.into_iter().enumerate() {
        let logged = env.log.as_ref().and_then(|l| l.get(&call.key(&input)));
        match logged {
            Some(answer) => match before(env.deadline, grow(&mut held, answer.bytes())).await {
                Some(grown) => {
                    grown?;
                    rows.push(Some(Ok(answer)));
                }
                None => {
                    let error = call.unavailable(0, &out_of_time());
                    if !call.is_try {
                        return Err(error);
                    }
                    rows.push(Some(Err(error)));
                }
            },
            None => {
                rows.push(None);
                open.push((i, input));
            }
        }
    }

    let chunks: Vec<Vec<Row>> = open
        .chunks(call.rows_per_request(&env.limits))
        .map(<[Row]>::to_vec)
        .collect();
    drop(open);
    queue.add(chunks.len());
    queue.started();

    let requests = chunks.into_iter().map(|chunk| {
        request(
            Arc::clone(&call),
            Arc::clone(&env),
            Arc::clone(&queue),
            chunk,
        )
    });
    let mut requests = stream::iter(requests).buffer_unordered(env.limits.per_task.max(1));
    while let Some(done) = requests.next().await {
        let (answered, reservation) = done?;
        held.absorb(reservation).map_err(KrishivError::from)?;
        for (i, answer) in answered {
            if let Some(row) = rows.get_mut(i) {
                *row = Some(answer);
            }
        }
    }
    let rows = rows
        .into_iter()
        .map(|r| {
            r.ok_or_else(|| internal("an AI request left an input without an answer".to_owned()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Answers {
        rows,
        reservation: held,
    })
}

/// Sends one request until every row has an answer or a final failure.
async fn request(
    call: Arc<CallSpec>,
    env: Arc<RequestEnv>,
    queue: Arc<Queue>,
    mut open: Vec<Row>,
) -> Result<Answered> {
    // Held through the retries: a provider that fails gets fewer requests.
    let task = before(env.deadline, permit(&env.task)).await.transpose()?;
    queue.started();

    let mut kept = env.memory.reservation();
    let mut answered = Vec::with_capacity(open.len());
    let mut attempt = 0;
    loop {
        // Reserved before the session permit is taken, so that a task short of
        // memory does not hold up the other tasks.
        let mut headroom = env.memory.reservation();
        let fits = match &task {
            Some(_) => {
                let grown = grow(&mut headroom, env.limits.max_response_bytes);
                before(env.deadline, grown).await.transpose()?.is_some()
            }
            None => false,
        };
        let sent = if fits {
            attempt += 1;
            send(&call, &env, &open).await?
        } else {
            Err(out_of_time())
        };

        let mut bytes = 0;
        let mut fatal = None;
        let mut again = Vec::new();
        let mut passing: Option<ProviderError> = None;
        let outcomes = match sent {
            Ok(outcomes) => outcomes,
            Err(e) => vec![Err(e); open.len()],
        };
        // No await in this loop: once a response is here, all its answers
        // reach the log, whatever happens to the query.
        for ((i, input), outcome) in std::mem::take(&mut open).into_iter().zip(outcomes) {
            match outcome {
                Ok(answer) => {
                    if let Some(log) = &env.log {
                        log.put(&call.key(&input), &answer);
                    }
                    bytes += answer.bytes();
                    answered.push((i, Ok(answer)));
                }
                Err(e) if e.is_retryable() => {
                    let longest = passing.as_ref().and_then(ProviderError::retry_after);
                    if passing.is_none() || e.retry_after() > longest {
                        passing = Some(e);
                    }
                    again.push((i, input));
                }
                Err(e) => {
                    let error = call.failed(&e);
                    if call.is_try {
                        answered.push((i, Err(error)));
                    } else {
                        fatal.get_or_insert(error);
                    }
                }
            }
        }
        if let Some(error) = fatal {
            return Err(error);
        }
        let part = headroom.split(bytes);
        let missing = bytes - part.size();
        kept.absorb(part).map_err(KrishivError::from)?;
        drop(headroom);
        match before(env.deadline, grow(&mut kept, missing)).await {
            Some(grown) => grown?,
            None => {
                // The answers are in the log; there is no memory to hold them here.
                let error = call.unavailable(attempt, &out_of_time());
                if !call.is_try {
                    return Err(error);
                }
                let rows = answered.into_iter().map(|(i, _)| i);
                let rows = rows.chain(again.into_iter().map(|(i, _)| i));
                let failed = rows.map(|i| (i, Err(error.clone()))).collect();
                return Ok((failed, env.memory.reservation()));
            }
        }

        let Some(error) = passing else {
            return Ok((answered, kept));
        };
        let wait = backoff(attempt, error.retry_after());
        let too_late = env.deadline.is_some_and(|d| Instant::now() + wait >= d);
        if attempt > env.limits.max_retries || too_late {
            let error = call.unavailable(attempt, &error);
            if !call.is_try {
                return Err(error);
            }
            answered.extend(again.into_iter().map(|(i, _)| (i, Err(error.clone()))));
            return Ok((answered, kept));
        }
        open = again;
        tokio::time::sleep(wait).await;
    }
}

/// Sends `rows` once, within the session's limit and the query's deadline.
/// The outer error ends the query, the inner one is the provider's.
async fn send(
    call: &CallSpec,
    env: &RequestEnv,
    rows: &[Row],
) -> Result<std::result::Result<Vec<Outcome<Answer>>, ProviderError>> {
    let sent = async {
        let _session = permit(&env.session).await?;
        // `before` polls the work ahead of its timer, so a permit freed at the
        // deadline is still handed over. Nothing may be sent then.
        if env.deadline.is_some_and(|d| Instant::now() >= d) {
            return Ok(Err(out_of_time()));
        }
        Ok(call.send(env, rows).await)
    };
    before(env.deadline, sent)
        .await
        .unwrap_or_else(|| Ok(Err(out_of_time())))
}

fn out_of_time() -> ProviderError {
    ProviderError::new(
        ProviderErrorKind::Timeout,
        "the query reached its deadline",
        &[],
    )
}

/// The output of `work`, or `None` when `deadline` comes first.
async fn before<T>(deadline: Option<Instant>, work: impl Future<Output = T>) -> Option<T> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, work).await.ok(),
        None => Some(work.await),
    }
}

async fn permit(permits: &Semaphore) -> Result<SemaphorePermit<'_>> {
    permits
        .acquire()
        .await
        .map_err(|_| internal("the permits of the AI requests were closed".to_owned()))
}

async fn grow(reservation: &mut Reservation, bytes: usize) -> Result<()> {
    if bytes == 0 {
        return Ok(());
    }
    reservation.grow(bytes).await.map_err(KrishivError::from)
}

/// How long to wait after attempt number `attempt` failed: a random part of a
/// time that doubles, and at least what the provider asked for.
pub(super) fn backoff(attempt: u32, retry_after: Option<Duration>) -> Duration {
    static CALLS: AtomicU64 = AtomicU64::new(0);
    let doubled = BACKOFF_BASE.saturating_mul(1 << attempt.saturating_sub(1).min(16));
    let most = u64::try_from(doubled.min(BACKOFF_CAP).as_millis()).unwrap_or(u64::MAX);
    let random = std::collections::hash_map::RandomState::new()
        .hash_one(CALLS.fetch_add(1, Ordering::Relaxed));
    Duration::from_millis(random % most.saturating_add(1)).max(retry_after.unwrap_or_default())
}

impl CallSpec {
    fn rows_per_request(&self, limits: &AiLimits) -> usize {
        if self.function == AiFunction::Complete {
            return 1;
        }
        let provider = &self.resolved.provider;
        let most = provider.capabilities(&self.resolved.model).max_rows;
        limits.max_inputs.min(most.unwrap_or(usize::MAX)).max(1)
    }

    fn key(&self, input: &Arc<str>) -> CallKey {
        let model = &self.resolved.model;
        CallKey {
            provider: self.resolved.provider.id().into(),
            model: model.model.as_str().into(),
            version: model.version.as_deref().map(Into::into),
            dimension: model.dimension,
            function: self.function,
            identity: Arc::clone(&self.identity),
            input: Arc::clone(input),
        }
    }

    async fn send(
        &self,
        env: &RequestEnv,
        rows: &[Row],
    ) -> std::result::Result<Vec<Outcome<Answer>>, ProviderError> {
        let mut context = CallContext::new(env.query.as_str(), env.limits.max_response_bytes);
        if let Some(deadline) = env.deadline {
            context = context.with_deadline(deadline.into_std());
        }
        let texts = rows.iter().map(|(_, input)| input.to_string()).collect();
        let model = self.resolved.model.clone();
        let provider = &self.resolved.provider;
        match self.function {
            AiFunction::Complete => {
                let batch = CompleteBatch::new(model, texts, self.params.clone());
                let answers = check_rows(rows.len(), provider.complete(batch, &context).await?)?;
                Ok(answers.into_iter().map(|a| a.map(Answer::Text)).collect())
            }
            AiFunction::Embed => {
                let dimension = model.dimension;
                let batch = EmbedBatch::new(model, texts);
                let answers = provider.embed(batch, &context).await?;
                let answers = match dimension {
                    Some(dimension) => check_embeddings(rows.len(), dimension, answers)?,
                    None => check_rows(rows.len(), answers)?,
                };
                let finite = |a: Outcome<krishiv_ai_sdk::Embedding>| match a {
                    Ok(e) if e.values.is_empty() || !e.values.iter().all(|v| v.is_finite()) => {
                        Err(ProviderError::new(
                            ProviderErrorKind::InvalidResponse,
                            "the embedding is empty or holds a value that is not a finite number",
                            &[],
                        ))
                    }
                    other => other.map(Answer::Embedding),
                };
                Ok(answers.into_iter().map(finite).collect())
            }
            AiFunction::CountTokens => {
                let batch = TokenBatch::new(model, texts);
                let counts = check_rows(rows.len(), provider.count_tokens(batch, &context).await?)?;
                // The column is an INT: a count it cannot hold is no answer.
                let fits = |n| match i32::try_from(n) {
                    Ok(_) => Ok(Answer::Tokens(n)),
                    Err(_) => Err(ProviderError::new(
                        ProviderErrorKind::InvalidResponse,
                        "the token count is too large",
                        &[],
                    )),
                };
                Ok(counts.into_iter().map(fits).collect())
            }
            _ => Err(ProviderError::new(
                ProviderErrorKind::Unsupported,
                "this version of Krishiv cannot send the function",
                &[],
            )),
        }
    }

    /// The provider refused the row, or its answer cannot be used.
    pub(super) fn failed(&self, error: &ProviderError) -> KrishivError {
        KrishivAiFunctionCallFailed {
            function_name: format!("`{}`", self.name),
            model: self.resolved.model.name.clone(),
            reason: reason(error),
        }
        .into()
    }

    fn unavailable(&self, attempts: u32, error: &ProviderError) -> KrishivError {
        KrishivAiProviderUnavailable {
            function_name: format!("`{}`", self.name),
            model: self.resolved.model.name.clone(),
            attempts: attempts.to_string(),
            reason: reason(error),
        }
        .into()
    }
}

/// The provider's message without its full stop: the error text adds one.
fn reason(error: &ProviderError) -> String {
    error.message().trim_end_matches('.').to_owned()
}

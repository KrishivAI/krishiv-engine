// SPDX-License-Identifier: Apache-2.0

//! The requests of one AI call over one input batch: grouping inputs into
//! requests, limits, retries and the memory answers take. Knows no Arrow.

use std::collections::HashMap;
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
    ProviderErrorKind, TokenBatch, TokenUsage, check_embeddings, check_rows,
};
use krishiv_common::error::{
    KrishivAiFunctionCallFailed, KrishivAiProviderUnavailable, KrishivError,
};
use krishiv_functions::ai_tasks;
use krishiv_memory::{ConsumerHandle, Reservation};
use krishiv_plan::AiFunction;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

use super::runtime::{AiLimits, Answer, CallKey, CallLog, ResolvedModel};
use super::typed::TypedAnswer;
use super::usage::{Caller, InFlight, LIMITED_MAX_TOKENS, QueryUsage, Refused};
use crate::error::{Result, internal};

/// The first retry waits up to this long, each further one up to twice as
/// long as the one before.
const BACKOFF_BASE: Duration = Duration::from_millis(500);
/// No retry waits longer than this, unless the provider asks for it.
const BACKOFF_CAP: Duration = Duration::from_secs(30);
/// Input tokens a request may have for each row besides its texts: the marks
/// of the roles and of the turns.
const ROW_OVERHEAD: u64 = 16;

/// One AI call of the operator, ready to send.
pub(super) struct CallSpec {
    pub(super) function: AiFunction,
    /// The name the query used, for messages.
    pub(super) name: &'static str,
    /// Whether a failed row is a value instead of the end of the query.
    pub(super) is_try: bool,
    pub(super) identity: Arc<str>,
    pub(super) template_version: u32,
    pub(super) resolved: ResolvedModel,
    pub(super) params: CompleteParams,
    /// The type the answers must have.
    pub(super) typed: Option<TypedAnswer>,
    pub(super) labels: Option<Vec<String>>,
}

/// What all calls of one task share.
pub(super) struct RequestEnv {
    pub(super) query: String,
    pub(super) limits: AiLimits,
    pub(super) task: Semaphore,
    pub(super) session: Arc<Semaphore>,
    pub(super) deadline: Option<Instant>,
    pub(super) log: Option<Arc<dyn CallLog>>,
    pub(super) usage: Option<Arc<QueryUsage>>,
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
    let mut hits = 0;
    for (i, input) in inputs.into_iter().enumerate() {
        let logged = env.log.as_ref().and_then(|l| l.get(&call.key(&input)));
        match logged {
            Some(answer) => match before(env.deadline, grow(&mut held, answer.bytes())).await {
                Some(grown) => {
                    grown?;
                    hits += 1;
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

    if let Some(usage) = &env.usage {
        usage.cached(&call.caller(), hits);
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
    let mut estimates = HashMap::new();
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
            send(&call, &env, &open, &mut estimates).await?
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
    estimates: &mut HashMap<usize, u64>,
) -> Result<std::result::Result<Vec<Outcome<Answer>>, ProviderError>> {
    let sent = async {
        let _session = permit(&env.session).await?;
        // `before` polls the work ahead of its timer, so a permit freed at the
        // deadline is still handed over. Nothing may be sent then.
        if env.deadline.is_some_and(|d| Instant::now() >= d) {
            return Ok(Err(out_of_time()));
        }
        let in_flight = reserve(call, env, rows, estimates).await?;
        // The reservation may have waited: nothing is sent past the deadline.
        if env.deadline.is_some_and(|d| Instant::now() >= d) {
            return Ok(Err(out_of_time()));
        }
        let sent = call.send(env, rows).await;
        // An answer of another type is refused, and its tokens still count.
        let (tokens, _) = used(&sent);
        let sent = sent.map(|answers| {
            let checked = answers.into_iter().map(|a| a.and_then(|a| call.checked(a)));
            checked.collect::<Vec<_>>()
        });
        if let Some(in_flight) = in_flight {
            in_flight.end(tokens, used(&sent).1);
        }
        Ok(sent)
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

/// Counts the request that is about to be sent and sets its largest use aside,
/// or ends the query when a limit does not allow it. `estimates` keeps the
/// input tokens of each row for the times the request is sent again.
async fn reserve(
    call: &CallSpec,
    env: &RequestEnv,
    rows: &[Row],
    estimates: &mut HashMap<usize, u64>,
) -> Result<Option<InFlight>> {
    let Some(usage) = &env.usage else {
        return Ok(None);
    };
    let (mut tokens_in, mut tokens_out) = (0_u64, 0);
    if usage.is_limited() && call.function != AiFunction::CountTokens {
        if estimates.is_empty() {
            let counted = call.estimate(env, rows).await;
            estimates.extend(rows.iter().map(|(i, _)| *i).zip(counted));
        }
        for (i, _) in rows {
            tokens_in = tokens_in.saturating_add(estimates.get(i).copied().unwrap_or(0));
        }
        if call.function.is_completion() {
            let most = call.params.max_tokens.unwrap_or(LIMITED_MAX_TOKENS);
            tokens_out = u64::from(most).saturating_mul(length(rows.len()));
        }
    }
    match usage.reserve(&call.caller(), rows.len(), tokens_in, tokens_out) {
        Ok(in_flight) => Ok(Some(in_flight)),
        Err(Refused::Budget(error)) => Err(error),
        Err(Refused::NoPrice) => Err(call.failed(&ProviderError::new(
            ProviderErrorKind::InvalidRequest,
            "krishiv.ai.query.maxCost is set, and the model has no declared price",
            &[],
        ))),
    }
}

/// The tokens a request reported and the first failure in it. The tokens are
/// unknown when an answer came without them.
fn used(
    sent: &std::result::Result<Vec<Outcome<Answer>>, ProviderError>,
) -> (TokenUsage, Option<String>) {
    let outcomes = match sent {
        Ok(outcomes) => outcomes,
        Err(e) => return (TokenUsage::default(), Some(recorded(e))),
    };
    let answers = || {
        outcomes.iter().flatten().map(|answer| match answer {
            Answer::Text(text) => text.usage,
            Answer::Embedding(embedding) => embedding.usage,
            Answer::Tokens(_) => TokenUsage::default(),
        })
    };
    let mut tokens = TokenUsage::default();
    if answers().next().is_some() {
        tokens.input = total(answers().map(|usage| usage.input));
        tokens.output = total(answers().map(|usage| usage.output));
    }
    let error = outcomes.iter().find_map(|o| o.as_ref().err());
    (tokens, error.map(recorded))
}

/// What the record of a request says about a failure: a fixed text for its kind. A provider's own message can
/// quote the input, and no record holds one.
fn recorded(error: &ProviderError) -> String {
    let text = match error.kind() {
        ProviderErrorKind::Unavailable => "the provider was unavailable",
        ProviderErrorKind::RateLimited => "the provider's rate limit was reached",
        ProviderErrorKind::Timeout => "the time limit passed",
        ProviderErrorKind::Authentication => "the provider refused the credential",
        ProviderErrorKind::InvalidRequest => "the request was refused",
        ProviderErrorKind::InvalidResponse => "the answer could not be used",
        ProviderErrorKind::ResponseTooLarge => "the answer was too large",
        ProviderErrorKind::Unsupported => "the provider does not support the request",
        _ => "the request failed",
    };
    text.to_owned()
}

/// The sum of what is known, `None` when nothing is: a provider that reports one total for several rows
/// puts it on the first of them.
fn total(of: impl Iterator<Item = Option<u64>>) -> Option<u64> {
    of.flatten().reduce(u64::saturating_add)
}

fn length(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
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

impl RequestEnv {
    fn context(&self) -> CallContext {
        let context = CallContext::new(self.query.as_str(), self.limits.max_response_bytes);
        match self.deadline {
            Some(deadline) => context.with_deadline(deadline.into_std()),
            None => context,
        }
    }
}

fn bad_vector() -> ProviderError {
    ProviderError::new(
        ProviderErrorKind::InvalidResponse,
        "the embedding is empty or holds a value that is not a finite number",
        &[],
    )
}

impl CallSpec {
    /// Gives a completion without a limit on its answer one, so that the most
    /// it can use is known before it is sent.
    pub(super) fn limit_output(&mut self) {
        if self.function.is_completion() && self.params.max_tokens.is_none() {
            self.params.max_tokens = Some(LIMITED_MAX_TOKENS);
            // An answer cut at this length is not the answer without a limit.
            self.identity = format!("{}|max_tokens={LIMITED_MAX_TOKENS}", self.identity).into();
        }
    }

    fn caller(&self) -> Caller {
        Caller {
            function: self.function,
            name: self.name,
            model: self.resolved.model.name.as_str().into(),
            provider: self.resolved.provider.id().into(),
            price: self.resolved.price,
            template_version: self.template_version,
        }
    }

    /// The input tokens of each row: the provider's count when it has one,
    /// else a token for each byte, which no tokenizer passes.
    async fn estimate(&self, env: &RequestEnv, rows: &[Row]) -> Vec<u64> {
        let model = &self.resolved.model;
        let provider = &self.resolved.provider;
        let mut counted = None;
        if provider.capabilities(model).count_tokens {
            let texts = rows.iter().map(|(_, input)| input.to_string()).collect();
            let batch = TokenBatch::new(model.clone(), texts);
            let counts = provider.count_tokens(batch, &env.context()).await;
            counted = counts.and_then(|c| check_rows(rows.len(), c)).ok();
        }
        let texts: Vec<u64> = match counted {
            Some(counts) => counts.into_iter().map(u64::from).collect(),
            None => rows.iter().map(|(_, input)| length(input.len())).collect(),
        };
        let fixed = [&self.params.system, &self.params.json_schema]
            .into_iter()
            .flatten()
            .fold(ROW_OVERHEAD, |sum, text| {
                sum.saturating_add(length(text.len()))
            });
        texts.into_iter().map(|n| n.saturating_add(fixed)).collect()
    }

    fn rows_per_request(&self, limits: &AiLimits) -> usize {
        if self.function.is_completion() {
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

    /// The answer, if it has the type the call asks for. The error does not
    /// quote the answer: it may hold data of the row.
    /// A label outside the set is not an error: its row is NULL.
    fn checked(&self, answer: Answer) -> Outcome<Answer> {
        let answer = match answer {
            Answer::Embedding(e) => return self.checked_vector(e),
            other => other,
        };
        if let Answer::Text(c) = &answer
            && let Some(why) = c.unusable
        {
            return Err(ProviderError::new(
                ProviderErrorKind::InvalidResponse,
                why,
                &[],
            ));
        }
        let fits = match (&answer, &self.typed) {
            (Answer::Text(c), Some(typed)) => typed.fits(&c.text),
            (Answer::Text(c), None) if self.function == AiFunction::Filter => {
                ai_tasks::read_boolean(&c.text).is_some()
            }
            _ => true,
        };
        if fits {
            return Ok(answer);
        }
        Err(ProviderError::new(
            ProviderErrorKind::InvalidResponse,
            "the answer does not match the response_format",
            &[],
        ))
    }

    /// A vector of the model's dimension, holding finite numbers only.
    fn checked_vector(&self, embedding: krishiv_ai_sdk::Embedding) -> Outcome<Answer> {
        let embedding = match self.resolved.model.dimension {
            Some(dimension) => check_embeddings(1, dimension, vec![Ok(embedding)])
                .and_then(|mut one| one.pop().unwrap_or_else(|| Err(bad_vector())))?,
            None => embedding,
        };
        if embedding.values.is_empty() || !embedding.values.iter().all(|v| v.is_finite()) {
            return Err(bad_vector());
        }
        Ok(Answer::Embedding(embedding))
    }

    async fn send(
        &self,
        env: &RequestEnv,
        rows: &[Row],
    ) -> std::result::Result<Vec<Outcome<Answer>>, ProviderError> {
        let context = env.context();
        let texts = rows.iter().map(|(_, input)| input.to_string()).collect();
        let model = self.resolved.model.clone();
        let provider = &self.resolved.provider;
        match self.function {
            f if f.is_completion() => {
                let batch = CompleteBatch::new(model, texts, self.params.clone());
                let answers = check_rows(rows.len(), provider.complete(batch, &context).await?)?;
                Ok(answers.into_iter().map(|a| a.map(Answer::Text)).collect())
            }
            AiFunction::Embed => {
                let batch = EmbedBatch::new(model, texts);
                let answers = check_rows(rows.len(), provider.embed(batch, &context).await?)?;
                // The vectors are checked in `checked`, after their tokens are counted.
                let wrap = |a: Outcome<krishiv_ai_sdk::Embedding>| a.map(Answer::Embedding);
                Ok(answers.into_iter().map(wrap).collect())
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

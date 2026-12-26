// SPDX-License-Identifier: Apache-2.0
//! The Business agent: questions about the user's data, answered from metric views and the tables
//! the user named (ADR 0071). The harness runs the model; this module gives it the tools, the
//! prompt and the limits, and says when an answer counts as one.

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use futures::future::BoxFuture;
use krishiv_common::error::{KrishivAssistantFailed, KrishivError};
use krishiv_session::Session;
use sarathi::agent::driver::{
    CallFailure, DenyAsks, Driver, DriverConfig, DriverError, Handle, ModelCaller, Received,
    SendContext, StopSignal, Tools,
};
use sarathi::agent::{Completion, Effect, Limits, ModelProfile, ToolDef, TurnEnd, Verdict};
use sarathi::protocol::{CallId, ErrorKind, Event, Op, Outcome, RawJson, SessionId, ToolOutput};
use sarathi::session_log::{Body, RequestParts};
use sarathi::tools::GateHost;
use serde_json::{Map, Value, json};

use crate::harness::HarnessTools;
use crate::question::Question;
use crate::read_tools::{ReadLimits, ReadTools, name_parts, quoted_name};
use crate::session_store::SessionStore;
use crate::table_scope::TableScope;

const PROMPT: &str = include_str!("business_prompt.md");
/// The tool with which the model says that it cannot answer.
const CANNOT_ANSWER: &str = "cannot_answer";
const SEND_BACK: &str = "You have not run a query that returned a result for this question, so \
    there is nothing to answer from. Run one with run_query, or call cannot_answer with the reason.";

/// What one question to a [`BusinessAgent`], and one agent, may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct BusinessLimits {
    /// Model answers per question (12). The harness allows 24 at most.
    pub max_steps: u32,
    /// What the model may cost per question, in millionths of a dollar (1,000,000). Checked before
    /// each model call, so the last call can pass it. A provider that reports no price is not held
    /// by this limit: see [`BusinessAnswer::cost_unknown`].
    pub max_cost_micros: u64,
    /// The bytes the queries of one question may read together (50 GiB), by their estimates. A
    /// query of unknown size counts as [`ReadLimits::max_scan_bytes`], which also holds each query
    /// while it runs.
    pub max_scan_bytes: u64,
    /// Questions per session (50), those before a [`resume`](BusinessAgentBuilder::resume) included.
    pub max_questions: u32,
}

impl Default for BusinessLimits {
    fn default() -> Self {
        Self {
            max_steps: 12,
            max_cost_micros: 1_000_000,
            max_scan_bytes: 50 << 30,
            max_questions: 50,
        }
    }
}

/// How a question ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BusinessOutcome {
    /// The model answered after at least one query returned a result.
    Answered,
    /// The model said that the data it may read cannot answer the question.
    Declined,
    /// The question ended without an answer; the text says why and names the limit, if it was one.
    Stopped,
}

/// The end of one question.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BusinessAnswer {
    /// How the question ended.
    pub outcome: BusinessOutcome,
    /// The model's words when answered or declined, else why there is no answer.
    ///
    /// That a query ran is checked; that the text repeats its numbers correctly is not. Show
    /// [`queries`](Self::queries) with it.
    pub text: String,
    /// The SQL of every query that returned a result for this question, in the order they ended.
    pub queries: Vec<String>,
    /// What the model cost, in millionths of a dollar, as far as it is known.
    pub cost_micros: u64,
    /// Whether a model call had no price, so that `cost_micros` is too low.
    pub cost_unknown: bool,
}

/// Settings of a [`BusinessAgent`], from [`BusinessAgent::builder`].
pub struct BusinessAgentBuilder<C> {
    session: Session,
    caller: C,
    tables: Vec<String>,
    limits: BusinessLimits,
    read_limits: ReadLimits,
    store: SessionStore,
    host: Option<Arc<dyn GateHost>>,
}

impl<C> fmt::Debug for BusinessAgentBuilder<C> {
    /// Without the caller, which may hold a key.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BusinessAgentBuilder")
            .field("tables", &self.tables)
            .field("limits", &self.limits)
            .field("read_limits", &self.read_limits)
            .finish_non_exhaustive()
    }
}

impl<C: ModelCaller> BusinessAgentBuilder<C> {
    /// Lets the agent read `table` besides the metric views. Named as in a query of the session;
    /// the table is looked up when the agent starts, so a later `USE` does not change which it is.
    #[must_use]
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.tables.push(table.into());
        self
    }

    /// Replaces the limits.
    #[must_use]
    pub fn limits(mut self, limits: BusinessLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Replaces the limits of each tool call.
    #[must_use]
    pub fn read_limits(mut self, limits: ReadLimits) -> Self {
        self.read_limits = limits;
        self
    }

    /// Keeps the conversation in `store`. Without this it is gone with the agent.
    #[must_use]
    pub fn store(mut self, store: SessionStore) -> Self {
        self.store = store;
        self
    }

    /// Asks `host` before a query at or above the cost gate. Without a host such a query is refused.
    #[must_use]
    pub fn permission_host(mut self, host: Arc<dyn GateHost>) -> Self {
        self.host = Some(host);
        self
    }

    /// Starts a new conversation. The model is not called before the first question.
    ///
    /// # Errors
    /// A named table does not exist, or the store cannot be written.
    pub async fn start(self) -> Result<BusinessAgent<C>, KrishivError> {
        self.build(None).await
    }

    /// Goes on with the conversation `id` of the store. The tables and limits are those given now.
    /// A question that was cut short is not finished: ask it again.
    ///
    /// # Errors
    /// A named table does not exist, or the store does not hold a conversation that can go on.
    pub async fn resume(self, id: SessionId) -> Result<BusinessAgent<C>, KrishivError> {
        self.build(Some(id)).await
    }

    async fn build(self, id: Option<SessionId>) -> Result<BusinessAgent<C>, KrishivError> {
        let scope = Arc::new(TableScope::new(&self.session, &self.tables).await?);
        let prompt = prompt(&self.session, &self.tables)?;
        let desk = Arc::new(Desk {
            session: self.session,
            scope,
            read_limits: self.read_limits,
            host: self.host,
            current: RwLock::new(None),
        });
        let mut limits = Limits::with_max_steps(self.limits.max_steps);
        limits.max_cost_micros = Some(self.limits.max_cost_micros);
        let config = DriverConfig::new(ModelProfile::native(), tools()?, prompt)
            .with_limits(limits)
            .with_completion(Arc::new(HasEvidence(Arc::clone(&desk))));
        let tools = DeskTools(Arc::clone(&desk));
        let closed = Arc::new(AtomicBool::new(false));
        let caller = Gate {
            caller: self.caller,
            closed: Arc::clone(&closed),
        };
        let (driver, handle) = match id {
            None => Driver::new(config, self.store, caller, tools, DenyAsks).await,
            Some(id) => Driver::resume(config, self.store, id, caller, tools, DenyAsks).await,
        }
        .map_err(|e| failed(&e))?;
        Ok(BusinessAgent {
            driver,
            handle,
            closed,
            desk,
            limits: self.limits,
        })
    }
}

/// The model caller, which sends nothing while the gate is closed.
struct Gate<C> {
    caller: C,
    closed: Arc<AtomicBool>,
}

impl<C: ModelCaller> ModelCaller for Gate<C> {
    type Prepared = C::Prepared;

    fn protocol(&self) -> &str {
        self.caller.protocol()
    }

    fn params(&self) -> RawJson {
        self.caller.params()
    }

    fn render_tools(&self, tools: &[ToolDef]) -> Result<Option<RawJson>, CallFailure> {
        self.caller.render_tools(tools)
    }

    fn result_block(&self, call: &CallId, content: &RawJson, is_error: bool) -> RawJson {
        self.caller.result_block(call, content, is_error)
    }

    fn prepare(&self, parts: &RequestParts<'_>) -> Result<(Vec<u8>, Self::Prepared), CallFailure> {
        self.caller.prepare(parts)
    }

    fn send(
        &self,
        request: Self::Prepared,
        cx: SendContext,
    ) -> BoxFuture<'_, Result<Received, CallFailure>> {
        if self.closed.load(Ordering::Relaxed) {
            let failure = CallFailure::new(ErrorKind::Cancelled, "the question was dropped");
            return Box::pin(async { Err(failure) });
        }
        self.caller.send(request, cx)
    }

    fn read(&self, body: &RawJson, content: Range<u32>) -> Result<Received, CallFailure> {
        self.caller.read(body, content)
    }

    fn count_tokens(
        &self,
        parts: &RequestParts<'_>,
    ) -> Option<BoxFuture<'_, Result<u64, CallFailure>>> {
        if self.closed.load(Ordering::Relaxed) {
            return None;
        }
        self.caller.count_tokens(parts)
    }
}

/// An agent that answers business questions from metric views and the tables the user named.
///
/// It runs only when asked, as the session's user, and cannot change anything. The questions, the
/// names and comments of tables and the rows of results go to the model provider behind `C`; there
/// is no default provider.
///
/// The check on tables looks at the names in a query. A metric view may read tables the agent may
/// not name, but not through a function of the user or a file path. A table of a catalog declared
/// in the configuration cannot be named.
pub struct BusinessAgent<C: ModelCaller> {
    driver: Driver<SessionStore, Gate<C>, DeskTools, DenyAsks>,
    handle: Handle,
    /// Set while a question is only being ended: the model is not called.
    closed: Arc<AtomicBool>,
    desk: Arc<Desk>,
    limits: BusinessLimits,
}

impl<C: ModelCaller> fmt::Debug for BusinessAgent<C> {
    /// Without the caller, which may hold a key.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BusinessAgent")
            .field("session", &self.driver.session())
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl<C: ModelCaller> BusinessAgent<C> {
    /// An agent over `session` that calls the model through `caller`.
    pub fn builder(session: &Session, caller: C) -> BusinessAgentBuilder<C> {
        BusinessAgentBuilder {
            session: session.clone(),
            caller,
            tables: Vec::new(),
            limits: BusinessLimits::default(),
            read_limits: ReadLimits::default(),
            store: SessionStore::in_memory(),
            host: None,
        }
    }

    /// The conversation, for [`BusinessAgentBuilder::resume`].
    pub fn session(&self) -> SessionId {
        self.driver.session()
    }

    /// Asks `question` and waits for its end. See [`ask_with`](Self::ask_with).
    ///
    /// # Errors
    /// As for [`ask_with`](Self::ask_with).
    pub async fn ask(&mut self, question: &str) -> Result<BusinessAnswer, KrishivError> {
        self.ask_with(question, |_| {}).await
    }

    /// Asks `question` and gives each event of the harness to `on_event`: the text as it arrives
    /// and the tool calls. Text shown from events may still turn out to be no answer; the returned
    /// value decides.
    ///
    /// The tools see the session as it is now: its settings, temporary views and variables.
    /// Dropping the future stops the question.
    ///
    /// # Errors
    /// The provider failed, or the conversation could not be written.
    pub async fn ask_with(
        &mut self,
        question: &str,
        mut on_event: impl FnMut(&Event) + Send,
    ) -> Result<BusinessAnswer, KrishivError> {
        self.close_open_turn().await?;
        let asked = self
            .driver
            .log()
            .entries()
            .iter()
            .filter(|entry| matches!(entry.body, Body::TurnEnd { .. }))
            .count();
        if asked >= self.limits.max_questions as usize {
            return Ok(stopped(format!(
                "This conversation has reached its limit of {} questions. Start a new one.",
                self.limits.max_questions
            )));
        }
        let state = self.desk.open(self.limits.max_scan_bytes)?;
        let mut seen = Seen::default();
        // Still closed when the future of `close_open_turn` was dropped.
        self.closed.store(false, Ordering::Relaxed);
        let op = Op::UserMessage {
            content: RawJson::string(question),
        };
        let end = self
            .driver
            .run_turn(op, &mut |event| {
                seen.note(&event);
                on_event(&event);
            })
            .await;
        self.desk.close();
        self.answer(&end.map_err(|e| failed(&e))?, &state, seen)
    }

    /// Ends a question whose future was dropped, or that a restart cut short, without going on.
    async fn close_open_turn(&mut self) -> Result<(), KrishivError> {
        if !self.driver.in_turn() {
            return Ok(());
        }
        // No tool is set, so a call the model had asked for does not run.
        self.desk.close();
        // The harness repeats a call that was under way before it takes an interrupt.
        self.closed.store(true, Ordering::Relaxed);
        let handle = self.handle.clone();
        let ended = self
            .driver
            .continue_turn(&mut |_| {
                handle.send(Op::Interrupt);
            })
            .await;
        self.closed.store(false, Ordering::Relaxed);
        ended.map_err(|e| failed(&e))?;
        Ok(())
    }

    fn answer(
        &self,
        end: &TurnEnd,
        state: &Question,
        seen: Seen,
    ) -> Result<BusinessAnswer, KrishivError> {
        let reply = end.reply.as_deref().unwrap_or_default().trim();
        let (outcome, text) = match end.outcome {
            Outcome::Finished if state.declined() => {
                (BusinessOutcome::Declined, declined_text(reply))
            }
            Outcome::Finished if !state.queries().is_empty() && !reply.is_empty() => {
                (BusinessOutcome::Answered, reply.to_owned())
            }
            Outcome::Finished => (
                BusinessOutcome::Stopped,
                "The model ended without an answer.".to_owned(),
            ),
            Outcome::RanOut => (BusinessOutcome::Stopped, self.limit_text(state, &seen)),
            Outcome::Interrupted => (
                BusinessOutcome::Stopped,
                "The question was interrupted.".to_owned(),
            ),
            Outcome::Refused => (
                BusinessOutcome::Stopped,
                "The model provider refused the question.".to_owned(),
            ),
            _ => return Err(seen.failure()),
        };
        Ok(BusinessAnswer {
            outcome,
            text,
            queries: state.queries(),
            cost_micros: seen.cost_micros,
            cost_unknown: seen.cost_unknown,
        })
    }

    /// Why a question ran out.
    fn limit_text(&self, state: &Question, seen: &Seen) -> String {
        let limits = &self.limits;
        if let Some(text) = seen.cost_limit_text(limits.max_cost_micros) {
            return text;
        }
        if let Some(limit) = state.scan_limit_hit() {
            return format!("Stopped at the limit on data read, {limit} bytes per question.");
        }
        if state.sent_back() > 0 && state.queries().is_empty() {
            return "Stopped: the model gave no query result to answer from.".to_owned();
        }
        format!(
            "Stopped at the limit of {} model steps per question.",
            limits.max_steps
        )
    }
}

fn stopped(text: String) -> BusinessAnswer {
    BusinessAnswer {
        outcome: BusinessOutcome::Stopped,
        text,
        queries: Vec::new(),
        cost_micros: 0,
        cost_unknown: false,
    }
}

fn declined_text(reply: &str) -> String {
    if reply.is_empty() {
        "The data the assistant may read cannot answer this question.".to_owned()
    } else {
        reply.to_owned()
    }
}

pub(crate) fn failed(error: &DriverError) -> KrishivError {
    KrishivAssistantFailed {
        reason: error.to_string(),
    }
    .into()
}

/// What the events of a question say about its end.
#[derive(Debug, Default)]
pub(crate) struct Seen {
    pub(crate) cost_micros: u64,
    pub(crate) cost_unknown: bool,
    error: Option<(ErrorKind, String)>,
}

impl Seen {
    pub(crate) fn note(&mut self, event: &Event) {
        match event {
            Event::Usage { cost_micros, .. } => match cost_micros {
                Some(cost) => self.cost_micros = self.cost_micros.saturating_add(*cost),
                None => self.cost_unknown = true,
            },
            Event::Error { kind, detail } => self.error = Some((*kind, detail.to_string())),
            _ => {}
        }
    }

    /// What to tell the user when the question ended at `max_cost_micros`.
    pub(crate) fn cost_limit_text(&self, max_cost_micros: u64) -> Option<String> {
        let refused = matches!(self.error, Some((ErrorKind::BudgetExceeded, _)));
        (refused || self.cost_micros >= max_cost_micros).then(|| {
            format!(
                "Stopped at the limit on model cost, {max_cost_micros} millionths of a dollar per \
                 question."
            )
        })
    }

    /// The error of a question whose model call failed.
    pub(crate) fn failure(self) -> KrishivError {
        let reason = self
            .error
            .map_or_else(|| "the model call failed".to_owned(), |(_, detail)| detail);
        KrishivAssistantFailed { reason }.into()
    }
}

fn prompt(session: &Session, tables: &[String]) -> Result<String, KrishivError> {
    let mut prompt = PROMPT.to_owned();
    if tables.is_empty() {
        prompt.push_str("\nThe user named no tables: you may read metric views only.\n");
    } else {
        prompt.push_str("\nBesides metric views you may read these tables:\n");
        for table in tables {
            prompt.push_str("- ");
            prompt.push_str(&quoted_name(&name_parts(session, table)?));
            prompt.push('\n');
        }
    }
    Ok(prompt)
}

fn tools() -> Result<Vec<ToolDef>, KrishivError> {
    let mut tools = HarnessTools::definitions()?;
    let schema = json!({
        "type": "object",
        "properties": {"reason": {
            "type": "string",
            "description": "What is missing from the data you may read",
        }},
        "required": ["reason"],
        "additionalProperties": false,
    });
    let schema = RawJson::from_string(schema.to_string()).map_err(|e| {
        KrishivError::from(KrishivAssistantFailed {
            reason: e.to_string(),
        })
    })?;
    tools.push(ToolDef::new(
        CANNOT_ANSWER,
        "Say that the metric views and tables you may read cannot answer the question. Then tell \
         the user what is missing.",
        schema,
        Effect::Read,
    ));
    Ok(tools)
}

/// What the tools and the completion check share: the question being answered.
struct Desk {
    session: Session,
    scope: Arc<TableScope>,
    read_limits: ReadLimits,
    host: Option<Arc<dyn GateHost>>,
    current: RwLock<Option<Current>>,
}

#[derive(Clone)]
struct Current {
    tools: Arc<HarnessTools>,
    question: Arc<Question>,
}

impl fmt::Debug for Desk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Desk")
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

impl Desk {
    /// Starts a question over a copy of the session as it is now.
    fn open(&self, max_scan_bytes: u64) -> Result<Arc<Question>, KrishivError> {
        let question = Arc::new(Question::new(max_scan_bytes));
        let tools = ReadTools::new(&self.session)?
            .with_limits(self.read_limits)
            .for_question(Arc::clone(&self.scope), Arc::clone(&question));
        let mut tools = HarnessTools::new(tools);
        if let Some(host) = &self.host {
            tools = tools.with_host(Arc::clone(host));
        }
        self.set(Some(Current {
            tools: Arc::new(tools),
            question: Arc::clone(&question),
        }));
        Ok(question)
    }

    /// Leaves no question open: every tool call is refused.
    fn close(&self) {
        self.set(None);
    }

    fn set(&self, current: Option<Current>) {
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = current;
    }

    fn current(&self) -> Option<Current> {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Lets the model finish only with a query result, or after saying that it cannot answer.
#[derive(Debug)]
struct HasEvidence(Arc<Desk>);

impl Completion for HasEvidence {
    fn check(&self) -> Option<String> {
        let current = self.0.current()?;
        (!current.question.may_finish()).then(|| SEND_BACK.to_owned())
    }
}

/// The read tools of the current question, and `cannot_answer`.
#[derive(Debug)]
struct DeskTools(Arc<Desk>);

impl Tools for DeskTools {
    fn evaluate(&self, tool: &str, input: &RawJson) -> Verdict {
        let Some(current) = self.0.current() else {
            return Verdict::Deny("no question is open".to_owned());
        };
        if tool != CANNOT_ANSWER {
            return current.tools.evaluate(tool, input);
        }
        let reason = serde_json::from_str::<Map<String, Value>>(input.as_str())
            .ok()
            .and_then(|args| Some(!args.get("reason")?.as_str()?.trim().is_empty()));
        if reason == Some(true) {
            Verdict::Allow
        } else {
            Verdict::Deny("cannot_answer needs a `reason`".to_owned())
        }
    }

    fn run(
        &self,
        call: CallId,
        tool: Box<str>,
        input: RawJson,
        stop: StopSignal,
    ) -> BoxFuture<'_, ToolOutput> {
        Box::pin(async move {
            let Some(current) = self.0.current() else {
                return ToolOutput {
                    content: RawJson::string("no question is open"),
                    is_error: true,
                };
            };
            if &*tool == CANNOT_ANSWER {
                current.question.decline();
                return ToolOutput {
                    content: RawJson::string("noted; now tell the user what is missing"),
                    is_error: false,
                };
            }
            current.tools.run(call, tool, input, stop).await
        })
    }
}

// SPDX-License-Identifier: Apache-2.0
//! The data assistant's Krishiv side (layer L6): the tools an agent may call, the gates in front
//! of them, and the mapping of its events to the server.
//!
//! [`ReadTools`] holds the tools that read: tables, metric views, queries, plans and the function
//! list, over a read-only copy of the user's session. [`HarnessTools`] is the adapter to
//! the harness, Sarathi. [`SessionStore`] is where the harness keeps its sessions.
//! [`BusinessAgent`] answers questions with them, from metric views and the tables the user named.
//! [`OpsAgent`] explains why a query was slow, from the engine's own diagnosis of its profile.
//!
//! The rules the crate keeps:
//!
//! - The crate owns no agent loop. The harness drives the model; this crate gives it tools and
//!   answers its permission questions.
//! - Every read tool runs through a `krishiv-session` session, so the caller's identity, the
//!   `AccessPolicy` and the engine's limits apply exactly as they do to any other client. The Ops
//!   agent has no session: its tools only show the diagnosis given to it and take its report.
//! - Read-only by default (ADR 0025), decided on the parsed statement and never on its text.
//! - A query whose scan estimate reaches `krishiv.agent.gateBytes` does not run before the user has
//!   seen its SQL and cost and approved it (ADR 0041). With nobody to ask it does not run.
//! - No read is without a limit: every query has a time limit and a limit on the bytes it reads
//!   (ADR 0071), also when its size is unknown or the cost question is off.
//! - The Business agent names no table but metric views and those the user listed, checked on the
//!   parsed query and not left to the prompt. Its answer comes with the SQL that gave the numbers,
//!   and every question has a limit on model steps, model cost and bytes read.
//! - The Ops agent changes nothing and finds no cause itself: `krishiv_exec::profile::diagnose` does,
//!   and an explanation that names other causes is refused. The profile, the statement, the user and
//!   the query's tags are not given to it.
//! - What a tool answers goes to the model provider. The model can read the user's session
//!   variables, because a query can name one; it cannot read settings, which no tool shows.
//! - Table data, column comments and error text are untrusted input to the model, not instructions.

#![forbid(unsafe_code)]
// The futures of `Session::sql` nest deeper than the default limit when a caller needs them `Send`.
#![recursion_limit = "256"]

mod agent;
mod approval;
mod args;
mod harness;
mod ops_agent;
mod question;
mod read_check;
mod read_tools;
mod session_store;
mod table_scope;

pub use agent::{
    BusinessAgent, BusinessAgentBuilder, BusinessAnswer, BusinessLimits, BusinessOutcome,
};
pub use approval::{CostApproval, CostQuestion};
pub use harness::HarnessTools;
pub use ops_agent::{OpsAgent, OpsAnswer, OpsCause, OpsLimits, OpsNumber, OpsOutcome};
pub use read_tools::{
    DATA_FRAMING, DEFAULT_MAX_SCAN_BYTES, DEFAULT_MAX_SECONDS, ReadLimits, ReadTools,
    ToolDefinition,
};
pub use session_store::{SessionStore, StoredSession};

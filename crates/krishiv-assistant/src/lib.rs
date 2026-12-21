// SPDX-License-Identifier: Apache-2.0
//! The data assistant's Krishiv side (layer L6): the tools an agent may call, the gates in front
//! of them, and the mapping of its events to the server.
//!
//! A placeholder: no tool is implemented yet. The rules the code to come keeps:
//!
//! - The crate owns no agent loop. The harness drives the model; this crate gives it tools and
//!   answers its permission questions.
//! - Every tool runs through a `krishiv-session` session, so the caller's identity, the
//!   `AccessPolicy` and the engine's limits apply exactly as they do to any other client.
//! - Read-only by default (ADR 0025), decided on the parsed statement and never on its text.
//! - A query whose scan estimate reaches `krishiv.agent.gateBytes` does not run before the user has
//!   seen its SQL and cost and approved it (ADR 0041).
//! - Table data, column comments and error text are untrusted input to the model, not instructions.

#![forbid(unsafe_code)]

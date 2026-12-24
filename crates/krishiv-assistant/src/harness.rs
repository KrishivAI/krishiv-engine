// SPDX-License-Identifier: Apache-2.0
//! The read tools as the harness calls them, and the cost question as the harness asks it.
//!
//! The harness decides about a call before it runs, from its name and input alone. A query's cost
//! is known only after planning, so that question is asked from inside the call, with the estimate.

use std::fmt;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_session::agent::escape_text;
use sarathi::agent::driver::{StopSignal, Tools};
use sarathi::agent::{Effect, ToolDef, Verdict};
use sarathi::protocol::{CallId, Decision, RawJson, ToolOutput};
use sarathi::tools::{AskRequest, PermissionHost};
use serde_json::{Map, Value, json};

use crate::approval::{CostApproval, CostQuestion};
use crate::read_tools::ReadTools;

/// [`ReadTools`] behind the harness's [`Tools`].
///
/// A query at or above the cost gate is put to the [`PermissionHost`]: the [`AskRequest`] has the
/// SQL as its `subject`, and the call's arguments plus an `estimate` object (`scan_bytes`,
/// `gate_bytes`, `rows`, `plan`) as its `input`. A yes, "always" included, covers that one call.
/// The harness does not log this question or its answer; a host that needs a record keeps one.
///
/// The host is the only one to ask: a [`CostApproval`] given to the [`ReadTools`] is not used.
pub struct HarnessTools {
    tools: ReadTools,
    host: Option<Arc<dyn PermissionHost>>,
}

impl fmt::Debug for HarnessTools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HarnessTools")
            .field("tools", &self.tools)
            .field("host", &self.host.is_some())
            .finish()
    }
}

impl HarnessTools {
    /// The tools with nobody to ask: a query at or above the cost gate does not run.
    #[must_use]
    pub fn new(tools: ReadTools) -> Self {
        Self { tools, host: None }
    }

    /// The same tools with a host that answers the cost question.
    #[must_use]
    pub fn with_host(mut self, host: Arc<dyn PermissionHost>) -> Self {
        self.host = Some(host);
        self
    }

    /// The tools as the harness describes them to the model. All of them only read.
    ///
    /// # Errors
    /// A schema is not valid JSON, which is a defect of this crate.
    pub fn definitions() -> Result<Vec<ToolDef>, KrishivError> {
        ReadTools::definitions()
            .into_iter()
            .map(|tool| {
                let schema = RawJson::render(&tool.input_schema).map_err(|e| InternalError {
                    message: format!("the schema of the tool `{}`: {e}", tool.name),
                })?;
                Ok(ToolDef::new(
                    tool.name,
                    tool.description,
                    schema,
                    Effect::Read,
                ))
            })
            .collect()
    }

    async fn answer(&self, call: CallId, tool: &str, input: &RawJson) -> Result<String, String> {
        let args = arguments(input)?;
        let Some(host) = &self.host else {
            return self.tools.for_call(None).call(tool, &args).await;
        };
        let approval = Arc::new(HostApproval {
            host: Arc::clone(host),
            call,
            tool: tool.to_owned(),
            args: args.clone(),
            reason: OnceLock::new(),
        });
        let asker: Arc<dyn CostApproval> = Arc::<HostApproval>::clone(&approval);
        let mut answer = self.tools.for_call(Some(asker)).call(tool, &args).await;
        if let (Ok(text), Some(reason)) = (&mut answer, approval.reason.get()) {
            text.push_str("-- their reason: ");
            text.push_str(&escape_text(reason));
            text.push('\n');
        }
        answer
    }
}

impl Tools for HarnessTools {
    /// Allows every tool there is: what a call may read, and at what cost, is decided on its parsed
    /// statement while it runs.
    fn evaluate(&self, tool: &str, input: &RawJson) -> Verdict {
        if !ReadTools::definitions().iter().any(|t| t.name == tool) {
            return Verdict::Deny(format!("there is no tool `{tool}`"));
        }
        match arguments(input) {
            Ok(_) => Verdict::Allow,
            Err(message) => Verdict::Deny(message),
        }
    }

    /// The stop signal is not read: the harness drops a reading call at once, which cancels its query.
    fn run(
        &self,
        call: CallId,
        tool: Box<str>,
        input: RawJson,
        _stop: StopSignal,
    ) -> BoxFuture<'_, ToolOutput> {
        Box::pin(async move {
            let (text, is_error) = match self.answer(call, &tool, &input).await {
                Ok(text) => (text, false),
                Err(text) => (text, true),
            };
            ToolOutput {
                content: RawJson::string(&text),
                is_error,
            }
        })
    }
}

fn arguments(input: &RawJson) -> Result<Map<String, Value>, String> {
    serde_json::from_str(input.as_str())
        .map_err(|_| "the input must be a JSON object with the tool's arguments\n".to_owned())
}

/// The cost question of one call, put to the harness's host.
struct HostApproval {
    host: Arc<dyn PermissionHost>,
    call: CallId,
    tool: String,
    args: Map<String, Value>,
    /// Why the host said no.
    reason: OnceLock<Box<str>>,
}

impl fmt::Debug for HostApproval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostApproval")
            .field("call", &self.call)
            .field("tool", &self.tool)
            .finish_non_exhaustive()
    }
}

impl CostApproval for HostApproval {
    fn approve<'a>(&'a self, question: &'a CostQuestion) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let mut input = self.args.clone();
            // The model cannot send this key itself: the tool refuses arguments it does not know.
            input.insert(
                "estimate".to_owned(),
                json!({
                    "scan_bytes": question.scan_bytes,
                    "gate_bytes": question.gate_bytes,
                    "rows": question.rows,
                    "plan": question.plan,
                }),
            );
            let request = AskRequest {
                call: self.call.clone(),
                tool: self.tool.clone(),
                input: Value::Object(input),
                subject: Some(question.sql.clone()),
            };
            match self.host.ask(&request).await {
                Decision::AllowOnce | Decision::AllowAlways => true,
                Decision::Deny { reason } => {
                    if !reason.trim().is_empty() {
                        let _ = self.reason.set(reason);
                    }
                    false
                }
                // An answer this version does not know is not a yes.
                _ => false,
            }
        })
    }
}

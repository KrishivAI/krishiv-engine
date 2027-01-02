// SPDX-License-Identifier: Apache-2.0
//! A model that gives answers from a script and keeps the requests it got.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use sarathi::agent::ToolDef;
use sarathi::agent::anthropic;
use sarathi::agent::driver::{BoxFuture, CallFailure, ModelCaller, Received, SendContext};
use sarathi::protocol::{CallId, ErrorKind, RawJson};
use sarathi::provider::Endpoint;
use sarathi::session_log::RequestParts;
use serde_json::{Value, json};

/// What one scripted answer costs, in millionths of a dollar.
pub(crate) const COST: u64 = 10;

/// Numbers the tool calls: no two in a session may have the same id.
static CALLS: AtomicU32 = AtomicU32::new(0);

/// One answer of the model: its content blocks.
pub(crate) struct Step(Value);

pub(crate) fn text(text: &str) -> Step {
    Step(json!([{"type": "text", "text": text}]))
}

pub(crate) fn tool(name: &str, input: &Value) -> Step {
    let id = format!("toolu_{name}_{}", CALLS.fetch_add(1, Ordering::Relaxed));
    Step(json!([{"type": "tool_use", "id": id, "name": name, "input": input}]))
}

/// One answer that holds the calls of all `steps`.
pub(crate) fn together(steps: Vec<Step>) -> Step {
    let blocks = steps.into_iter().flat_map(|Step(content)| match content {
        Value::Array(blocks) => blocks,
        other => vec![other],
    });
    Step(blocks.collect())
}

/// The requests the model got, as text.
pub(crate) type Sent = Arc<Mutex<Vec<String>>>;

pub(crate) struct Scripted {
    steps: Mutex<VecDeque<Step>>,
    sent: Sent,
}

impl Scripted {
    pub(crate) fn new(steps: impl IntoIterator<Item = Step>) -> (Self, Sent) {
        let sent = Sent::default();
        let model = Self {
            steps: Mutex::new(steps.into_iter().collect()),
            sent: Arc::clone(&sent),
        };
        (model, sent)
    }
}

impl ModelCaller for Scripted {
    type Prepared = Vec<u8>;

    fn protocol(&self) -> &str {
        anthropic::PROTOCOL
    }

    fn params(&self) -> RawJson {
        RawJson::from_string(json!({"model": "scripted", "max_tokens": 1024}).to_string()).unwrap()
    }

    fn render_tools(&self, tools: &[ToolDef]) -> Result<Option<RawJson>, CallFailure> {
        anthropic::render_tools(tools)
    }

    fn result_block(&self, call: &CallId, content: &RawJson, is_error: bool) -> RawJson {
        anthropic::result_block(call, content, is_error)
    }

    fn prepare(&self, parts: &RequestParts<'_>) -> Result<(Vec<u8>, Vec<u8>), CallFailure> {
        let request =
            anthropic::request(parts).map_err(|e| CallFailure::new(ErrorKind::Upstream, e))?;
        let body = request.body(Endpoint::Messages);
        Ok((body.clone(), body))
    }

    fn send(&self, body: Vec<u8>, _: SendContext) -> BoxFuture<'_, Result<Received, CallFailure>> {
        let sent = String::from_utf8(body).unwrap();
        self.sent.lock().unwrap().push(sent);
        let step = self.steps.lock().unwrap().pop_front();
        Box::pin(async move {
            let Some(Step(content)) = step else {
                return Err(CallFailure::new(ErrorKind::Upstream, "the script is over"));
            };
            let calls = content[0]["type"] == "tool_use";
            let body = json!({
                "id": "msg_01",
                "type": "message",
                "role": "assistant",
                "model": "scripted",
                "content": content,
                "stop_reason": if calls { "tool_use" } else { "end_turn" },
                "usage": {"input_tokens": 10, "output_tokens": 5},
            });
            let answer = anthropic::answer(&RawJson::from_string(body.to_string()).unwrap())?;
            Ok(answer.with_cost(COST))
        })
    }

    fn read(&self, body: &RawJson, content: Range<u32>) -> Result<Received, CallFailure> {
        let mut received = anthropic::answer(body)?;
        received.content = content;
        Ok(received)
    }
}

/// The tools the model called and the diagnosis it was given, read from its last request.
pub(crate) fn transcript(sent: &Sent) -> (Vec<String>, Value) {
    let sent = sent.lock().unwrap();
    let request: Value = serde_json::from_str(sent.last().unwrap()).unwrap();
    let mut calls = Vec::new();
    let mut diagnosis = Value::Null;
    let messages = request["messages"].as_array().unwrap();
    for block in messages
        .iter()
        .filter_map(|m| m["content"].as_array())
        .flatten()
    {
        if block["type"] == "tool_use" {
            calls.push(block["name"].as_str().unwrap().to_owned());
        }
        let of_diagnosis = block["tool_use_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("toolu_query_diagnosis_"));
        if block["type"] == "tool_result" && of_diagnosis {
            let content = &block["content"];
            let result = content.as_str().or_else(|| content[0]["text"].as_str());
            diagnosis = serde_json::from_str(result.unwrap()).unwrap();
        }
    }
    (calls, diagnosis)
}

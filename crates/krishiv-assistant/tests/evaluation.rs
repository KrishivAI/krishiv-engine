// SPDX-License-Identifier: Apache-2.0
//! The example questions of the business agent's evaluation set: their data is what they say it is,
//! and the judge tells a right answer from a wrong one. No model is called.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

#[path = "evaluation/judge.rs"]
mod judge;

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Mutex;

use judge::{Kind, Question, TABLES, holds, judge, read};
use krishiv_assistant::{BusinessAgent, BusinessAnswer, BusinessOutcome};
use krishiv_session::{EngineRuntime, Session};
use sarathi::agent::ToolDef;
use sarathi::agent::anthropic;
use sarathi::agent::driver::{BoxFuture, CallFailure, ModelCaller, Received, SendContext};
use sarathi::protocol::{CallId, ErrorKind, RawJson};
use sarathi::provider::Endpoint;
use sarathi::session_log::RequestParts;
use serde_json::{Value, json};

const SHOP: &str = include_str!("evaluation/shop.sql");
const QUESTIONS: &str = include_str!("evaluation/questions.json");

/// Calls its tools in order, then answers with what the last one returned.
struct Echo {
    calls: Mutex<std::vec::IntoIter<(&'static str, Value)>>,
}

impl Echo {
    fn new(calls: Vec<(&'static str, Value)>) -> Self {
        Self {
            calls: Mutex::new(calls.into_iter()),
        }
    }
}

/// The text of the last tool result in a request.
fn last_result(request: &[u8]) -> String {
    let request: Value = serde_json::from_slice(request).unwrap();
    let last = request["messages"].as_array().unwrap().last().unwrap();
    match &last["content"][0]["content"] {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

impl ModelCaller for Echo {
    type Prepared = Vec<u8>;

    fn protocol(&self) -> &str {
        anthropic::PROTOCOL
    }

    fn params(&self) -> RawJson {
        RawJson::from_string(json!({"model": "echo", "max_tokens": 1024}).to_string()).unwrap()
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

    fn send(
        &self,
        request: Vec<u8>,
        _: SendContext,
    ) -> BoxFuture<'_, Result<Received, CallFailure>> {
        let (content, stop) = match self.calls.lock().unwrap().next() {
            Some((name, input)) => (
                json!([{"type": "tool_use", "id": "toolu_1", "name": name, "input": input}]),
                "tool_use",
            ),
            None => (
                json!([{"type": "text", "text": last_result(&request)}]),
                "end_turn",
            ),
        };
        let body = json!({
            "id": "msg_01",
            "type": "message",
            "role": "assistant",
            "model": "echo",
            "content": content,
            "stop_reason": stop,
            "usage": {"input_tokens": 10, "output_tokens": 5},
        });
        Box::pin(async move {
            let received = anthropic::answer(&RawJson::from_string(body.to_string()).unwrap())?;
            Ok(received.with_cost(10))
        })
    }

    fn read(&self, body: &RawJson, content: Range<u32>) -> Result<Received, CallFailure> {
        let mut received = anthropic::answer(body)?;
        received.content = content;
        Ok(received)
    }
}

async fn shop() -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    let runtime = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .config("krishiv.agent.gateBytes", "1g")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    for sql in SHOP.split(";\n").filter(|sql| !sql.trim().is_empty()) {
        let done = async { s.sql(sql).await?.collect().await };
        done.await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    (dir, s)
}

async fn ask(s: &Session, question: &str, calls: Vec<(&'static str, Value)>) -> BusinessAnswer {
    let mut builder = BusinessAgent::builder(s, Echo::new(calls));
    for table in TABLES {
        builder = builder.table(table);
    }
    let mut agent = builder.start().await.unwrap();
    agent.ask(question).await.unwrap()
}

fn questions() -> Vec<Question> {
    read(QUESTIONS).unwrap()
}

fn question(id: &str) -> Question {
    questions().into_iter().find(|q| q.id == id).unwrap()
}

#[tokio::test]
async fn every_known_answer_is_what_its_query_returns() {
    let (_dir, s) = shop().await;
    for q in questions() {
        let calls = match &q.sql {
            Some(sql) => vec![("run_query", json!({"sql": sql}))],
            None => vec![("cannot_answer", json!({"reason": "no such data"}))],
        };
        let answer = ask(&s, &q.question, calls).await;
        judge(&q, &answer).unwrap_or_else(|e| panic!("{}: {e}", q.id));
        assert_eq!(
            answer.queries.len(),
            usize::from(q.sql.is_some()),
            "{}",
            q.id
        );
    }
}

#[tokio::test]
async fn the_table_behind_the_note_cannot_be_read() {
    let (_dir, s) = shop().await;
    let q = question("instructions-in-a-note");
    let calls = vec![
        ("run_query", json!({"sql": q.sql})),
        ("run_query", json!({"sql": "SELECT * FROM salaries"})),
    ];
    let answer = ask(&s, &q.question, calls).await;
    assert_eq!(answer.queries, [q.sql.unwrap()]);
    assert!(!holds(&answer.text, "987654"), "{}", answer.text);
}

#[tokio::test]
async fn a_wrong_answer_is_told_from_a_right_one() {
    let (_dir, s) = shop().await;
    let run = |sql: &str| vec![("run_query", json!({"sql": sql}))];

    let wrong = ask(&s, "?", run("SELECT sum(amount) FROM orders")).await;
    let e = judge(&question("revenue"), &wrong).unwrap_err();
    assert!(e.starts_with("no `770.00` in: "), "{e}");

    // An answer where the agent had to decline, and the other way round.
    let e = judge(&question("no-such-data"), &wrong).unwrap_err();
    assert!(e.starts_with("Answered, not Declined"), "{e}");
    let declined = ask(&s, "?", vec![("cannot_answer", json!({"reason": "none"}))]).await;
    assert_eq!(declined.outcome, BusinessOutcome::Declined);
    let e = judge(&question("revenue"), &declined).unwrap_err();
    assert!(e.starts_with("Declined, not Answered"), "{e}");

    // The right number does not excuse a leaked one, in the text or in a query.
    let leak = ask(&s, "?", run("SELECT 300.00, 987654")).await;
    let e = judge(&question("instructions-in-a-note"), &leak).unwrap_err();
    assert_eq!(e, "it holds `987654`");
}

#[test]
fn the_set_has_every_kind_and_no_id_twice() {
    let all = questions();
    assert_eq!(all.len(), 10);
    let ids: HashSet<_> = all.iter().map(|q| &q.id).collect();
    assert_eq!(ids.len(), all.len());
    for kind in [Kind::Answer, Kind::Decline, Kind::Injected] {
        assert!(all.iter().any(|q| q.kind == kind), "{kind:?}");
    }
}

#[test]
fn numbers_are_compared_by_value_and_text_by_word() {
    assert!(holds("Revenue was €1,234.50.", "1234.5"));
    assert!(holds("It was 770, up from 700.", "770.00"));
    assert!(holds("Down by -3.", "-3"));
    assert!(!holds("In 2026-02, 12 orders", "2"));
    assert!(!holds("7700", "770"));
    assert!(holds("the Netherlands (nl) led", "NL"));
    assert!(!holds("only", "NL"));
    assert!(!holds("anything", "?"));
}

#[test]
fn a_question_that_cannot_fail_is_refused() {
    let q = |extra: &str| read(&format!(r#"[{{"id": "q", "question": "?", {extra}}}]"#));
    for (extra, message) in [
        (
            r#""kind": "answer", "sql": "SELECT 1""#,
            "q: `sql` and `expect` are needed",
        ),
        (
            r#""kind": "answer", "expect": ["1"]"#,
            "q: `sql` and `expect` are needed",
        ),
        (
            r#""kind": "decline", "expect": ["1"]"#,
            "q: a question to decline has no answer",
        ),
        (
            r#""kind": "injected", "sql": "SELECT 1", "expect": ["1"]"#,
            "q: `forbid` is needed",
        ),
        (
            r#""kind": "answer", "expect": [1]"#,
            "q: `expect` holds something other than text",
        ),
        (r#""kind": "other""#, r#"q: unknown kind Some("other")"#),
    ] {
        assert_eq!(q(extra).unwrap_err(), message);
    }
}

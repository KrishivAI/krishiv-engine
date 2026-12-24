// SPDX-License-Identifier: Apache-2.0
//! `HarnessTools`: the read tools and the cost question, through the harness's own interfaces.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use krishiv_assistant::{HarnessTools, ReadTools};
use krishiv_session::{EngineRuntime, Session};
use sarathi::agent::driver::{StopSignal, Tools as _};
use sarathi::agent::{Effect, Verdict};
use sarathi::protocol::{CallId, Decision, RawJson};
use sarathi::tools::{AskRequest, PermissionHost};
use serde_json::{Value, json};

const COUNT: &str = "SELECT count(id) AS n FROM nums";

/// A session with the table `nums` (50 rows), where every read of it reaches the cost gate.
async fn user() -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    let runtime = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .config("krishiv.agent.gateBytes", "1b")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    for sql in [
        "CREATE TABLE nums (id INT) USING parquet",
        "INSERT INTO nums SELECT CAST(id AS INT) FROM range(1, 51)",
    ] {
        s.sql(sql).await.unwrap().collect().await.unwrap();
    }
    (dir, s)
}

/// Gives every question the same answer, and keeps the questions.
struct Host {
    answer: Decision,
    asked: Mutex<Vec<AskRequest>>,
}

impl Host {
    fn new(answer: Decision) -> Arc<Self> {
        let asked = Mutex::default();
        Arc::new(Self { answer, asked })
    }
}

impl PermissionHost for Host {
    fn ask<'a>(&'a self, request: &'a AskRequest) -> BoxFuture<'a, Decision> {
        self.asked.lock().unwrap().push(request.clone());
        Box::pin(async { self.answer.clone() })
    }
}

fn tools(s: &Session, host: &Arc<Host>) -> HarnessTools {
    let host: Arc<dyn PermissionHost> = Arc::<Host>::clone(host);
    HarnessTools::new(ReadTools::new(s).unwrap()).with_host(host)
}

/// Runs one call; the answer's text and whether the model sees it as an error.
async fn call(t: &HarnessTools, id: &str, name: &str, input: &Value) -> (String, bool) {
    let input = RawJson::render(input).unwrap();
    let out = t
        .run(CallId(id.into()), name.into(), input, StopSignal::new())
        .await;
    (
        serde_json::from_str(out.content.as_str()).unwrap(),
        out.is_error,
    )
}

#[tokio::test]
async fn every_tool_only_reads_and_an_unknown_one_is_denied() {
    let (_dir, s) = user().await;
    let t = HarnessTools::new(ReadTools::new(&s).unwrap());
    let object = RawJson::from_text("{}").unwrap();
    let defined = HarnessTools::definitions().unwrap();
    assert_eq!(defined.len(), ReadTools::definitions().len());
    for tool in &defined {
        assert_eq!(tool.effect, Effect::Read, "{}", tool.name);
        assert!(matches!(t.evaluate(&tool.name, &object), Verdict::Allow));
    }
    assert!(matches!(
        t.evaluate("write_file", &object),
        Verdict::Deny(_)
    ));
    let list = RawJson::from_text("[1]").unwrap();
    assert!(matches!(t.evaluate("run_query", &list), Verdict::Deny(_)));
}

#[tokio::test]
async fn the_host_sees_the_sql_and_its_cost_and_a_yes_covers_one_call() {
    let (_dir, s) = user().await;
    // "Always" is a yes for this call as well, and no more than that.
    let host = Host::new(Decision::AllowAlways);
    let t = tools(&s, &host);
    let input = json!({"sql": COUNT, "max_rows": 5});
    for id in ["c1", "c2"] {
        let (text, is_error) = call(&t, id, "run_query", &input).await;
        assert!(!is_error && text.contains("| 50 |"), "{text}");
    }
    let asked = host.asked.lock().unwrap();
    let ids: Vec<&str> = asked.iter().map(|a| a.call.as_str()).collect();
    assert_eq!(ids, ["c1", "c2"]);
    assert_eq!(asked[0].tool, "run_query");
    assert_eq!(asked[0].subject.as_deref(), Some(COUNT));
    assert_eq!(asked[0].input["sql"], COUNT);
    assert_eq!(asked[0].input["max_rows"], 5);
    let estimate = &asked[0].input["estimate"];
    assert_eq!(estimate["gate_bytes"], 1);
    assert!(estimate["scan_bytes"].as_u64().unwrap() > 0);
    assert!(!estimate["plan"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn a_no_stops_the_query_and_its_reason_reaches_the_model_as_one_line() {
    let (_dir, s) = user().await;
    let host = Host::new(Decision::Deny {
        reason: "use the daily\ntable".into(),
    });
    let (text, is_error) = call(&tools(&s, &host), "c1", "run_query", &json!({"sql": COUNT})).await;
    assert!(!is_error && !text.contains("| 50 |"), "{text}");
    assert!(text.contains("did not approve"), "{text}");
    let reason = text.lines().last().unwrap();
    assert!(reason.contains("their reason: use the daily") && reason.contains("table"));
}

#[tokio::test]
async fn without_a_host_the_query_does_not_run() {
    let (_dir, s) = user().await;
    let t = HarnessTools::new(ReadTools::new(&s).unwrap());
    let (text, _) = call(&t, "c1", "run_query", &json!({"sql": COUNT})).await;
    assert!(text.contains("nobody can approve"), "{text}");
}

#[tokio::test]
async fn a_refused_statement_is_an_error_and_is_not_put_to_the_host() {
    let (_dir, s) = user().await;
    let host = Host::new(Decision::AllowOnce);
    let t = tools(&s, &host);
    for input in [
        json!({"sql": "DROP TABLE nums"}),
        // The estimate is for the host to read, never for the model to send.
        json!({"sql": COUNT, "estimate": {"scan_bytes": 1}}),
    ] {
        let (text, is_error) = call(&t, "c1", "run_query", &input).await;
        assert!(is_error, "{text}");
    }
    assert!(host.asked.lock().unwrap().is_empty());
}

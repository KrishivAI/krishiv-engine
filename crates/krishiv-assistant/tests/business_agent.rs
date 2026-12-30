// SPDX-License-Identifier: Apache-2.0
//! `BusinessAgent` with a scripted model: how a question ends, each limit, what the next question
//! sees, going on with a conversation, and that a provider's key is written nowhere.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::fs;
use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use krishiv_assistant::{
    BusinessAgent, BusinessAgentBuilder, BusinessLimits, BusinessOutcome, SessionStore,
};
use krishiv_session::{EngineRuntime, Session};
use sarathi::agent::ToolDef;
use sarathi::agent::anthropic::{self, AnthropicCaller};
use sarathi::agent::driver::{BoxFuture, CallFailure, ModelCaller, Received, SendContext};
use sarathi::protocol::{CallId, ErrorKind, Event, RawJson};
use sarathi::provider::{Chain, Client, Endpoint, Slot, Target};
use sarathi::session_log::RequestParts;
use serde_json::{Value, json};

const COUNT: &str = "SELECT count(*) AS n FROM nums";

/// One answer of the scripted model.
enum Step {
    Answer {
        content: Value,
        cost: Option<u64>,
    },
    /// The call never ends.
    Hang,
}

fn text(text: &str) -> Step {
    Step::Answer {
        content: json!([{"type": "text", "text": text}]),
        cost: Some(10),
    }
}

fn tool(name: &str, input: &Value) -> Step {
    Step::Answer {
        content: json!([{"type": "tool_use", "id": "toolu_1", "name": name, "input": input}]),
        cost: Some(10),
    }
}

fn query(sql: &str) -> Step {
    tool("run_query", &json!({"sql": sql}))
}

/// The requests the model got, as text.
type Sent = Arc<Mutex<Vec<String>>>;

/// Gives the steps in order and keeps the requests.
struct Scripted {
    steps: Mutex<VecDeque<Step>>,
    sent: Sent,
}

impl Scripted {
    fn new(steps: impl IntoIterator<Item = Step>) -> (Self, Sent) {
        let sent = Sent::default();
        let steps = Mutex::new(steps.into_iter().collect());
        let model = Self {
            steps,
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
            let (content, cost) = match step {
                Some(Step::Answer { content, cost }) => (content, cost),
                Some(Step::Hang) => std::future::pending().await,
                None => {
                    return Err(CallFailure::new(ErrorKind::Upstream, "the script is over"));
                }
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
            let received = anthropic::answer(&RawJson::from_string(body.to_string()).unwrap())?;
            Ok(match cost {
                Some(cost) => received.with_cost(cost),
                None => received,
            })
        })
    }

    fn read(&self, body: &RawJson, content: Range<u32>) -> Result<Received, CallFailure> {
        let mut received = anthropic::answer(body)?;
        received.content = content;
        Ok(received)
    }
}

async fn run(s: &Session, sql: &str) {
    let done = async { s.sql(sql).await?.collect().await };
    done.await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// A session with the tables `nums` (50 rows) and `secret`.
async fn user() -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    // The session store refuses a directory under one another user can write, and the umask decides
    // the mode of a new temporary directory.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    }
    let runtime = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .config("krishiv.agent.gateBytes", "1g")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    for sql in [
        "CREATE TABLE nums (id INT) USING parquet",
        "INSERT INTO nums SELECT CAST(id AS INT) FROM range(1, 51)",
        "CREATE TABLE secret (id INT) USING parquet",
        "INSERT INTO secret VALUES (987654)",
    ] {
        run(&s, sql).await;
    }
    (dir, s)
}

/// An agent that may read `nums`, with the steps of its model.
fn agent(
    s: &Session,
    steps: impl IntoIterator<Item = Step>,
) -> (BusinessAgentBuilder<Scripted>, Sent) {
    let (model, sent) = Scripted::new(steps);
    (BusinessAgent::builder(s, model).table("nums"), sent)
}

/// The last request holds `part`.
#[track_caller]
fn sent_last(sent: &Sent, part: &str) {
    let sent = sent.lock().unwrap();
    let last = sent.last().unwrap();
    assert!(last.contains(part), "no `{part}` in:\n{last}");
}

#[tokio::test]
async fn an_answer_comes_with_the_sql_it_is_from() {
    let (_dir, s) = user().await;
    let (agent, sent) = agent(&s, [query(COUNT), text("There are 50 numbers.")]);
    let mut agent = agent.start().await.unwrap();
    let mut events = 0;
    let answer = agent
        .ask_with("How many numbers?", |event| {
            events += usize::from(matches!(event, Event::ToolFinished { .. }));
        })
        .await
        .unwrap();
    assert_eq!(answer.outcome, BusinessOutcome::Answered);
    assert_eq!(answer.text, "There are 50 numbers.");
    assert_eq!(answer.queries, [COUNT]);
    assert_eq!((answer.cost_micros, answer.cost_unknown), (20, false));
    assert_eq!(events, 1);
    sent_last(&sent, "| 50 |");
}

#[tokio::test]
async fn an_answer_without_a_query_is_sent_back() {
    let (_dir, s) = user().await;
    let steps = [text("About 40."), query(COUNT), text("50.")];
    let (builder, sent) = agent(&s, steps);
    let mut agent = builder.start().await.unwrap();
    let answer = agent.ask("How many numbers?").await.unwrap();
    assert_eq!(answer.text, "50.");
    assert!(sent.lock().unwrap()[1].contains("You have not run a query"));
}

#[tokio::test]
async fn a_model_that_never_queries_gives_no_answer() {
    let (_dir, s) = user().await;
    let (builder, _) = agent(&s, (0..8).map(|_| text("About 40.")));
    let mut agent = builder.start().await.unwrap();
    let answer = agent.ask("How many numbers?").await.unwrap();
    assert_eq!(answer.outcome, BusinessOutcome::Stopped);
    assert_eq!(
        answer.text,
        "Stopped: the model gave no query result to answer from, also after the limit of 3 reminders."
    );
}

#[tokio::test]
async fn the_model_can_say_that_it_cannot_answer() {
    let (_dir, s) = user().await;
    let steps = [
        tool("cannot_answer", &json!({"reason": " "})),
        tool("cannot_answer", &json!({"reason": "no sales data"})),
        text("There is no sales data."),
    ];
    let (builder, sent) = agent(&s, steps);
    let mut agent = builder.start().await.unwrap();
    let answer = agent.ask("What were the sales?").await.unwrap();
    assert_eq!(answer.outcome, BusinessOutcome::Declined);
    assert_eq!(answer.text, "There is no sales data.");
    assert!(answer.queries.is_empty());
    assert!(sent.lock().unwrap()[1].contains("cannot_answer needs a `reason`"));
}

#[tokio::test]
async fn a_table_the_user_did_not_name_is_not_read() {
    let (_dir, s) = user().await;
    let steps = [
        query("SELECT id FROM secret"),
        tool("describe_table", &json!({"table": "secret"})),
        tool("list_tables", &json!({})),
        tool("cannot_answer", &json!({"reason": "not allowed"})),
        text("I may not read that."),
    ];
    let (builder, sent) = agent(&s, steps);
    let mut agent = builder.start().await.unwrap();
    let answer = agent.ask("What is the secret?").await.unwrap();
    assert_eq!(answer.outcome, BusinessOutcome::Declined);
    assert!(answer.queries.is_empty());
    let sent = sent.lock().unwrap();
    assert!(sent[1].contains("KRISHIV_ASSISTANT_TABLE_NOT_ALLOWED"));
    assert!(!sent.iter().any(|body| body.contains("987654")));
    // The model wrote the name twice itself; the list of tables does not add it.
    let names = |body: &str| body.matches("secret").count();
    assert_eq!(names(&sent[2]), names(&sent[3]));
}

#[tokio::test]
async fn each_limit_stops_the_question_and_is_named() {
    let (_dir, s) = user().await;
    let endless = || (0..12).map(|i| query(&format!("SELECT count(*) + {i} FROM nums")));

    let mut limits = BusinessLimits::default();
    limits.max_steps = 2;
    let (builder, sent) = agent(&s, endless());
    let mut stopped = builder.limits(limits).start().await.unwrap();
    let answer = stopped.ask("How many?").await.unwrap();
    assert_eq!(answer.outcome, BusinessOutcome::Stopped);
    assert_eq!(
        answer.text,
        "Stopped at the limit of 2 model steps per question."
    );
    assert_eq!(sent.lock().unwrap().len(), 2);

    let mut limits = BusinessLimits::default();
    limits.max_cost_micros = 15;
    let (builder, sent) = agent(&s, endless());
    let mut stopped = builder.limits(limits).start().await.unwrap();
    let answer = stopped.ask("How many?").await.unwrap();
    assert_eq!(answer.outcome, BusinessOutcome::Stopped);
    assert!(answer.text.contains("limit on model cost, 15 "));
    assert_eq!(answer.cost_micros, 20);
    assert_eq!(sent.lock().unwrap().len(), 2);

    let mut limits = BusinessLimits::default();
    limits.max_scan_bytes = 1;
    let steps = [query("SELECT max(id) FROM nums")];
    let guesses = (0..8).map(|_| text("About 40."));
    let (builder, _) = agent(&s, steps.into_iter().chain(guesses));
    let mut stopped = builder.limits(limits).start().await.unwrap();
    let answer = stopped.ask("How many?").await.unwrap();
    assert_eq!(answer.outcome, BusinessOutcome::Stopped);
    assert!(answer.text.contains("limit on data read, 1 bytes"));
    assert!(answer.queries.is_empty());

    let mut limits = BusinessLimits::default();
    limits.max_questions = 1;
    let (builder, sent) = agent(&s, [query(COUNT), text("50."), text("50.")]);
    let mut stopped = builder.limits(limits).start().await.unwrap();
    stopped.ask("How many?").await.unwrap();
    let answer = stopped.ask("And now?").await.unwrap();
    assert_eq!(answer.outcome, BusinessOutcome::Stopped);
    assert!(answer.text.contains("limit of 1 questions"));
    assert_eq!(sent.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_call_without_a_price_is_reported() {
    let (_dir, s) = user().await;
    let free = Step::Answer {
        content: json!([{"type": "text", "text": "50."}]),
        cost: None,
    };
    let (builder, _) = agent(&s, [query(COUNT), free]);
    let mut agent = builder.start().await.unwrap();
    let answer = agent.ask("How many?").await.unwrap();
    assert_eq!((answer.cost_micros, answer.cost_unknown), (10, true));
}

#[tokio::test]
async fn each_question_sees_the_session_as_it_is_and_needs_its_own_query() {
    let (_dir, s) = user().await;
    run(&s, "DECLARE VARIABLE factor INT DEFAULT 4001").await;
    let scaled = "SELECT max(factor) AS f FROM nums";
    let steps = [
        query(scaled),
        text("4001."),
        text("Still 4001."),
        query(scaled),
        text("4002."),
    ];
    let (builder, sent) = agent(&s, steps);
    let mut agent = builder.start().await.unwrap();
    assert_eq!(agent.ask("The factor?").await.unwrap().text, "4001.");
    run(&s, "SET VARIABLE factor = 4002").await;
    let answer = agent.ask("And now?").await.unwrap();
    assert_eq!(answer.text, "4002.");
    assert_eq!(answer.queries, [scaled]);
    sent_last(&sent, "| 4002 |");
}

#[tokio::test]
async fn a_dropped_question_ends_and_the_next_one_works() {
    let (_dir, s) = user().await;
    let (builder, sent) = agent(&s, [Step::Hang, query(COUNT), text("50.")]);
    let mut limits = BusinessLimits::default();
    limits.max_questions = 2;
    let mut agent = builder.limits(limits).start().await.unwrap();
    let called = async {
        while sent.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        answer = agent.ask("Never mind.") => panic!("{answer:?}"),
        () = called => {}
    }
    let answer = agent.ask("How many?").await.unwrap();
    assert_eq!(answer.text, "50.");
    assert_eq!(answer.queries, [COUNT]);
    // Closing the dropped question did not call the model, and the question counts.
    assert_eq!(sent.lock().unwrap().len(), 3);
    let answer = agent.ask("Again?").await.unwrap();
    assert!(answer.text.contains("limit of 2 questions"));
}

#[tokio::test]
async fn a_conversation_goes_on_from_its_store() {
    let (dir, s) = user().await;
    let store = SessionStore::open(dir.path().join("assistant")).unwrap();
    let (builder, sent) = agent(&s, [query(COUNT), text("Fifty of them."), Step::Hang]);
    let mut first = builder.store(store.clone()).start().await.unwrap();
    let id = first.session();
    first.ask("How many?").await.unwrap();
    // The second question is cut short, as by a restart.
    let called = async {
        while sent.lock().unwrap().len() < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        answer = first.ask("Dropped?") => panic!("{answer:?}"),
        () = called => {}
    }
    drop(first);
    store.release(id);

    let (builder, sent) = agent(&s, [query(COUNT), text("Still fifty.")]);
    let mut limits = BusinessLimits::default();
    limits.max_questions = 3;
    let builder = builder.limits(limits).store(store);
    let mut second = builder.resume(id).await.unwrap();
    assert_eq!(second.session(), id);
    let answer = second.ask("And now?").await.unwrap();
    assert_eq!(answer.text, "Still fifty.");
    sent_last(&sent, "Fifty of them.");
    let answer = second.ask("Once more?").await.unwrap();
    assert!(answer.text.contains("limit of 3 questions"));
}

#[tokio::test]
async fn a_table_that_does_not_exist_is_an_error_at_the_start() {
    let (_dir, s) = user().await;
    let (builder, _) = agent(&s, []);
    let error = builder.table("nowhere").start().await.unwrap_err();
    assert_eq!(error.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
}

/// A provider that refuses every request and repeats the key it was sent.
fn refusing_provider(key: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let body = json!({
        "type": "error",
        "error": {"type": "authentication_error", "message": format!("invalid x-api-key {key}")},
    })
    .to_string();
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let mut socket = socket.unwrap();
            // The head and the body of the request may come apart: read until its length is there.
            let mut request = Vec::new();
            let mut part = [0_u8; 4096];
            loop {
                let read = socket.read(&mut part).unwrap();
                request.extend_from_slice(&part[..read]);
                let text = String::from_utf8_lossy(&request).to_ascii_lowercase();
                let whole = text.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                    let length = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length: "));
                    length.is_none_or(|n| body.len() >= n.trim().parse().unwrap())
                });
                if read == 0 || whole {
                    break;
                }
            }
            write!(
                socket,
                "HTTP/1.1 401 Unauthorized\r\ncontent-type: application/json\r\n\
                 content-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    url
}

/// Every file under `directory`, as one text.
fn files(directory: &Path) -> String {
    let mut all = String::new();
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            all.push_str(&files(&path));
        } else {
            let bytes = fs::read(&path).unwrap();
            writeln!(all, "{}", String::from_utf8_lossy(&bytes)).unwrap();
        }
    }
    all
}

#[tokio::test]
async fn the_key_of_the_provider_is_written_nowhere() {
    let (dir, s) = user().await;
    let key = "not-a-real-key-5d41402a";
    let target = Target::anthropic(key).with_base_url(refusing_provider(key));
    let slot = Slot::new("test", Client::new(target).unwrap(), "scripted");
    let caller = AnthropicCaller::new(Chain::new(vec![slot]).unwrap(), 1024).unwrap();

    let state = dir.path().join("assistant");
    let builder = BusinessAgent::builder(&s, caller).store(SessionStore::open(&state).unwrap());
    let mut told = format!("{builder:?}");
    let mut agent = builder.start().await.unwrap();
    let error = agent
        .ask_with("How many?", |event| write!(told, "{event:?}").unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_ASSISTANT_FAILED");
    write!(told, "{agent:?} {error} {error:?}").unwrap();
    assert!(!told.contains(key), "{told}");
    let log = files(&state);
    assert!(log.contains("How many?"), "the log was read");
    assert!(!log.contains(key), "{log}");
}

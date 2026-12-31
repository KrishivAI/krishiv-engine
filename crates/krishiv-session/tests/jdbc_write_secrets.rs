// SPDX-License-Identifier: Apache-2.0
//! The password of a JDBC write's URL is in no error, log record, query event or EXPLAIN text
//! (design 0.4-jdbc, section 9 item 4).
//!
//! A test binary of its own: it installs the process's one global log subscriber, because actions run
//! on the session's executor threads.
#![cfg(all(test, feature = "postgres"))]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::io::Write;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_session::events::{EngineEvent, EventSink, QueryEvent, QueryEventKind};
use krishiv_session::{EngineRuntime, ExplainMode, Session};

const PASSWORD: &str = "hunter2-secret";

#[derive(Clone, Default)]
struct Buf(Arc<Mutex<Vec<u8>>>);

impl Write for Buf {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Buf {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

#[derive(Default)]
struct Collect(Mutex<Vec<QueryEvent>>);

impl EventSink for Collect {
    fn name(&self) -> &str {
        "collect"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        let mut all = self.0.lock().unwrap();
        for event in batch {
            if let EngineEvent::Query(query) = &**event {
                all.push(query.clone());
            }
        }
    }
}

impl Collect {
    /// The events so far, once the query whose text contains `text` has ended.
    fn after_end_of(&self, text: &str) -> Vec<QueryEvent> {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let all = self.0.lock().unwrap().clone();
            let ended = all.iter().any(|start| {
                matches!(&start.kind, QueryEventKind::Submitted { text: Some(sql), .. } if sql.contains(text))
                    && all.iter().any(|end| {
                        end.query.query_id == start.query.query_id
                            && matches!(end.kind, QueryEventKind::Finished(_))
                    })
            });
            if ended {
                return all;
            }
            assert!(Instant::now() < until, "no end event of {text}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

/// A server that takes a connection and closes it at once; returns its port and its connection count.
fn hanging_up() -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let dialled = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&dialled);
    std::thread::spawn(move || {
        for connection in listener.incoming() {
            count.fetch_add(1, Ordering::SeqCst);
            drop(connection);
        }
    });
    (port, dialled)
}

#[test]
fn the_password_of_a_write_is_in_no_error_log_event_or_plan() {
    let logs = Buf::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let sink = Arc::new(Collect::default());
    let runtime = EngineRuntime::builder()
        .event_sink(Arc::clone(&sink) as Arc<dyn EventSink>)
        .build()
        .unwrap();
    let session = Session::builder().runtime(runtime).build().unwrap();
    let (port, dialled) = hanging_up();
    let url = format!("jdbc:postgresql://127.0.0.1:{port}/d?user=u&password={PASSWORD}");
    let mut seen: Vec<(String, String)> = Vec::new();

    let df = block_on(session.sql("SELECT 1 AS a")).unwrap();
    let write = || {
        df.write()
            .format("jdbc")
            .mode("append")
            .option("url", &url)
            .option("dbtable", "t")
    };
    let error = block_on(write().save("")).unwrap_err();
    assert!(
        dialled.load(Ordering::SeqCst) > 0,
        "never dialled: {}",
        error.error_class().name()
    );
    seen.push(("the failed write".into(), format!("{error} {error:?}")));
    let error = block_on(write().partition_by(["a"]).save("")).unwrap_err();
    seen.push(("the refused write".into(), format!("{error} {error:?}")));

    for (what, columns) in [("TABLE", " (a INT)"), ("TEMPORARY VIEW", "")] {
        let create =
            format!("CREATE {what} t2{columns} USING jdbc OPTIONS (url '{url}', dbtable 't2')");
        for sql in [create.clone(), format!("EXPLAIN EXTENDED {create}")] {
            let name = sql.replace(PASSWORD, "***");
            match block_on(async { session.sql(&sql).await?.collect().await }) {
                Ok(rows) => seen.push((name, format!("{rows:?}"))),
                Err(error) => seen.push((name, format!("{error} {error:?}"))),
            }
        }
    }
    let plan = block_on(df.explain(ExplainMode::Extended)).unwrap();
    seen.push(("EXPLAIN of the source".into(), plan));

    // A query that ends well, so that the last end event is one this test knows of.
    block_on(async { session.sql("SELECT 2 AS last_one").await?.collect().await }).unwrap();
    let events = sink.after_end_of("last_one");
    for event in &events {
        seen.push(("a query event".into(), event.to_json().to_string()));
    }
    let logs = logs.text();
    assert!(
        logs.contains("query finished"),
        "no log record was captured"
    );
    seen.extend(
        logs.lines()
            .map(|line| ("a log record".into(), line.to_owned())),
    );

    let leaks: Vec<String> = seen
        .iter()
        .filter(|(_, text)| text.contains(PASSWORD))
        .map(|(place, text)| format!("{place}: {}", text.chars().take(400).collect::<String>()))
        .collect();
    assert!(
        leaks.is_empty(),
        "the password is in:\n{}",
        leaks.join("\n")
    );
}

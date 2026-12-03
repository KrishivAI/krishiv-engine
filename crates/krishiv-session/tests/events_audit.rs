// SPDX-License-Identifier: Apache-2.0
//! SN3 (design `P3-E9-query-events.md` §3.2): the `reads` and `writes` of a finished query, and the audit
//! event of a refused check, on the runtime's event bus.
#![cfg(test)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_session::events::{
    AuditEvent, AuditEventKind, EngineEvent, EventSink, FinishedEvent, QueryEventKind,
};
use krishiv_session::{DenyAll, EngineRuntime, Principal, PrincipalKind, Session};

#[derive(Default)]
struct Collect {
    finished: Mutex<Vec<(String, FinishedEvent)>>,
    audit: Mutex<Vec<AuditEvent>>,
}

impl EventSink for Collect {
    fn name(&self) -> &str {
        "collect"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        for e in batch {
            match &**e {
                EngineEvent::Query(q) => {
                    if let QueryEventKind::Finished(f) = &q.kind {
                        self.finished
                            .lock()
                            .unwrap()
                            .push((q.query.query_id.clone(), (**f).clone()));
                    }
                }
                EngineEvent::Audit(a) => self.audit.lock().unwrap().push(a.clone()),
                _ => {}
            }
        }
    }
}

impl Collect {
    /// Waits until `n` finished events arrived.
    fn finished(&self, n: usize) -> Vec<FinishedEvent> {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let all = self.finished.lock().unwrap().clone();
            if all.len() >= n || Instant::now() > until {
                return all.into_iter().map(|(_, f)| f).collect();
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits until an audit event arrived.
    fn audit(&self) -> Vec<AuditEvent> {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let all = self.audit.lock().unwrap().clone();
            if !all.is_empty() || Instant::now() > until {
                return all;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn runtime(warehouse: &std::path::Path) -> (Arc<EngineRuntime>, Arc<Collect>) {
    let sink = Arc::new(Collect::default());
    let rt = EngineRuntime::builder()
        .event_sink(Arc::clone(&sink) as Arc<dyn EventSink>)
        .config("spark.sql.warehouse.dir", warehouse.to_str().unwrap())
        .build()
        .unwrap();
    (rt, sink)
}

fn run(s: &Session, sql: &str) {
    block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
}

#[test]
fn a_finished_query_names_what_it_read_and_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    run(&s, "CREATE TABLE t (a INT, b INT) USING parquet");
    run(&s, "INSERT INTO t SELECT id, id FROM range(3)");
    run(&s, "SELECT a FROM t WHERE a > 0");
    let ends = sink.finished(3);
    let insert = ends
        .iter()
        .find(|f| f.statement_class.as_deref() == Some("WRITE"))
        .unwrap_or_else(|| panic!("{ends:#?}"));
    assert!(
        insert
            .writes
            .iter()
            .any(|w| w.kind == "table" && w.name.ends_with("`t`") && w.privilege == "MODIFY"),
        "{insert:#?}"
    );
    let select = ends
        .iter()
        .rfind(|f| f.statement_class.as_deref() == Some("READ"))
        .unwrap_or_else(|| panic!("{ends:#?}"));
    assert!(select.writes.is_empty(), "{select:#?}");
    let read = select
        .reads
        .iter()
        .find(|r| r.kind == "table" && r.name.ends_with("`t`"))
        .unwrap_or_else(|| panic!("{select:#?}"));
    assert_eq!(read.privilege, "SELECT");
    // The columns the query referenced, never the whole table's.
    assert_eq!(read.columns, ["a"]);
    // `range()` is no securable: nothing else is listed.
    assert_eq!(select.reads.len(), 1, "{select:#?}");
}

#[test]
fn a_refused_read_is_an_access_denied_audit_event() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let owner = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    run(&owner, "CREATE TABLE t (a INT) USING parquet");
    let s = Session::builder()
        .runtime(Arc::clone(&rt))
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(DenyAll))
        .build()
        .unwrap();
    assert!(block_on(s.sql("SELECT a FROM t")).is_err());
    let audit = sink.audit();
    let [event] = audit.as_slice() else {
        panic!("{audit:#?}");
    };
    let AuditEventKind::AccessDenied {
        principal,
        acting_as,
        securable,
        privilege,
        provider,
        session_id,
        ..
    } = &event.kind
    else {
        panic!("{event:#?}");
    };
    assert_eq!(principal, "ana");
    assert_eq!(*acting_as, None);
    assert!(
        securable.starts_with("table ") && securable.ends_with("`t`"),
        "{securable}"
    );
    assert_eq!(privilege, "SELECT");
    assert_eq!(provider, "roles");
    assert!(session_id.is_some());
    assert_eq!(event.compute_id, rt.compute_id());
}

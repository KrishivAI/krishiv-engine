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
    /// Waits until `n` finished events of statement class `class` arrived (a statement may run more
    /// queries than one, with other classes or none: an `INSERT`'s bookkeeping), and returns every
    /// finished event so far.
    fn finished(&self, class: &str, n: usize) -> Vec<FinishedEvent> {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let all: Vec<FinishedEvent> = self
                .finished
                .lock()
                .unwrap()
                .iter()
                .map(|(_, f)| f.clone())
                .collect();
            let of_class = all
                .iter()
                .filter(|f| f.statement_class.as_deref() == Some(class))
                .count();
            if of_class >= n || Instant::now() > until {
                return all;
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
    let ends = sink.finished("READ", 1);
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
fn a_write_lists_its_table_once_however_the_name_is_spelled() {
    // The checks ask for the name as written and folded; the event names the one table.
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    run(&s, "CREATE TABLE t (a INT) USING parquet");
    run(&s, "INSERT INTO T SELECT 1");
    let ends = sink.finished("WRITE", 1);
    let insert = ends
        .iter()
        .find(|f| f.statement_class.as_deref() == Some("WRITE"))
        .unwrap_or_else(|| panic!("{ends:#?}"));
    let [write] = insert.writes.as_slice() else {
        panic!("{insert:#?}");
    };
    assert!(write.name.ends_with("`t`"), "{write:?}");
    assert_eq!(write.privilege, "MODIFY");
}

/// The tables named in a finished query's `reads`, in order.
fn read_names(f: &FinishedEvent) -> Vec<String> {
    f.reads.iter().map(|r| r.name.clone()).collect()
}

#[test]
fn a_query_reads_only_what_its_own_analysis_read() {
    // Review finding 1: a derived frame shares its source's statement, but not its reads.
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    run(&s, "CREATE TABLE a (x INT) USING parquet");
    run(&s, "CREATE TABLE b (y INT) USING parquet");
    let df = block_on(s.sql("SELECT * FROM a")).unwrap();
    let joined = df.cross_join(&s.table("b"));
    block_on(joined.collect()).unwrap();
    // An analysis that never runs (a derived frame's schema) lists nothing either.
    let other = df.cross_join(&s.table("b")).limit(1);
    block_on(other.schema()).unwrap();
    block_on(df.collect()).unwrap();
    let ends: Vec<_> = sink
        .finished("READ", 2)
        .into_iter()
        .filter(|f| f.statement_class.as_deref() == Some("READ"))
        .collect();
    assert_eq!(ends.len(), 2, "{ends:#?}");
    // Told apart by their reads, not by delivery order.
    let mut reads: Vec<_> = ends.iter().map(read_names).collect();
    reads.sort_by_key(Vec::len);
    let [last, join] = reads.as_slice() else {
        panic!("{ends:#?}");
    };
    assert_eq!(join.len(), 2, "{join:?}");
    assert!(
        join[0].ends_with("`a`") && join[1].ends_with("`b`"),
        "{join:?}"
    );
    assert_eq!(last.len(), 1, "{last:?}");
    assert!(last[0].ends_with("`a`"), "{last:?}");
}

#[test]
fn an_answer_from_the_result_cache_names_what_it_read() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
    run(&s, "CREATE TABLE t (a INT, b INT) USING parquet");
    run(&s, "INSERT INTO t SELECT 1, 2");
    run(&s, "SELECT a FROM t");
    run(&s, "SELECT a FROM t");
    let ends: Vec<_> = sink
        .finished("READ", 2)
        .into_iter()
        .filter(|f| f.statement_class.as_deref() == Some("READ"))
        .collect();
    let (hits, runs): (Vec<_>, Vec<_>) = ends.iter().partition(|f| f.result_cache_hit);
    let ([hit], [ran]) = (hits.as_slice(), runs.as_slice()) else {
        panic!("{ends:#?}");
    };
    assert_eq!(read_names(ran).len(), 1, "{ran:#?}");
    assert_eq!(hit.reads, ran.reads);
    assert_eq!(hit.reads[0].columns, ["a"]);
    assert!(hit.writes.is_empty(), "{hit:#?}");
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
        error_class,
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
    assert_eq!(error_class, "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert!(session_id.is_some());
    assert_eq!(event.compute_id, rt.compute_id());
}

#[test]
fn a_read_through_a_definer_view_names_the_view_only() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let session = |name: &str| {
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .build()
            .unwrap()
    };
    let carl = session("carl");
    run(&carl, "CREATE TABLE t (a INT, b INT) USING parquet");
    run(&carl, "INSERT INTO t SELECT 1, 2");
    run(
        &carl,
        "CREATE VIEW v SQL SECURITY DEFINER AS SELECT a FROM t",
    );
    run(&session("ana"), "SELECT a FROM v");
    let ends = sink.finished("READ", 1);
    let read = ends
        .iter()
        .rfind(|f| f.statement_class.as_deref() == Some("READ"))
        .unwrap_or_else(|| panic!("{ends:#?}"));
    let [view] = &read.reads[..] else {
        panic!("{read:#?}");
    };
    assert_eq!(view.kind, "view");
    assert!(view.name.ends_with("`v`"), "{view:#?}");
    assert_eq!(view.privilege, "SELECT");
    // A view is read whole.
    assert!(view.columns.is_empty(), "{view:#?}");
}

#[test]
fn a_read_through_a_view_names_the_view_and_its_table() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    run(&s, "CREATE TABLE t (a INT, b INT) USING parquet");
    run(&s, "INSERT INTO t SELECT 1, 2");
    run(&s, "CREATE VIEW v SQL SECURITY INVOKER AS SELECT a FROM t");
    run(&s, "SELECT a FROM v");
    let ends = sink.finished("READ", 1);
    let read = ends
        .iter()
        .rfind(|f| f.statement_class.as_deref() == Some("READ"))
        .unwrap_or_else(|| panic!("{ends:#?}"));
    let mut kinds: Vec<_> = read.reads.iter().map(|r| r.kind.as_str()).collect();
    kinds.sort_unstable();
    assert_eq!(kinds, ["table", "view"], "{read:#?}");
    for r in &read.reads {
        let name = if r.kind == "view" { "`v`" } else { "`t`" };
        assert!(r.name.ends_with(name), "{read:#?}");
        assert_eq!(r.privilege, "SELECT");
    }
}

#[test]
fn a_count_of_all_rows_names_no_column() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    run(&s, "CREATE TABLE t (a INT, b INT) USING parquet");
    run(&s, "INSERT INTO t SELECT 1, 2");
    run(&s, "SELECT count(*) FROM t");
    let ends = sink.finished("READ", 1);
    let read = ends
        .iter()
        .rfind(|f| f.statement_class.as_deref() == Some("READ"))
        .unwrap_or_else(|| panic!("{ends:#?}"));
    let [table] = &read.reads[..] else {
        panic!("{read:#?}");
    };
    assert_eq!(table.kind, "table");
    assert!(table.name.ends_with("`t`"), "{table:#?}");
    assert!(table.columns.is_empty(), "{table:#?}");
}

/// The identities of a read (FEB-4 PR 2): which version of which Delta table a query read.
fn outcomes(f: &FinishedEvent) -> Vec<Option<&str>> {
    f.writes.iter().map(|w| w.outcome.as_deref()).collect()
}

/// The finished events of class `WRITE` once `n` arrived, in order.
fn writes(sink: &Collect, n: usize) -> Vec<FinishedEvent> {
    let mut all = sink.finished("WRITE", n);
    all.retain(|f| f.statement_class.as_deref() == Some("WRITE"));
    assert_eq!(all.len(), n, "{all:#?}");
    all
}

/// Files are committed after the query that wrote them ended: the first event says `pending`, the last
/// one what became of them.
#[test]
fn an_insert_of_files_is_pending_and_then_committed() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    run(&s, "CREATE TABLE t (a INT) USING parquet");
    run(&s, "INSERT INTO t SELECT 1");
    let ends = writes(&sink, 2);
    assert_eq!(outcomes(&ends[0]), [Some("pending")], "{ends:#?}");
    assert_eq!(outcomes(&ends[1]), [Some("committed")], "{ends:#?}");
    for f in &ends {
        assert_eq!(f.state, "finished");
        assert_eq!(f.writes[0].table.as_deref(), Some("t"));
        assert_eq!(f.writes[0].snapshot_id, None);
    }
}

#[test]
fn a_frame_saved_to_a_path_lists_the_path_and_its_next_action_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, sink) = runtime(dir.path());
    let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    let out = dir.path().join("out");
    let df = block_on(s.sql("SELECT 1 AS a")).unwrap();
    block_on(df.write().parquet(out.to_str().unwrap())).unwrap();
    block_on(df.collect()).unwrap();
    let until = Instant::now() + Duration::from_secs(20);
    let ends = loop {
        let all: Vec<FinishedEvent> = sink
            .finished
            .lock()
            .unwrap()
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        if all.len() >= 3 || Instant::now() > until {
            break all;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let of_write: Vec<_> = ends.iter().filter(|f| !f.writes.is_empty()).collect();
    assert_eq!(of_write.len(), 2, "{ends:#?}");
    assert_eq!(of_write[0].writes[0].kind, "path");
    assert_eq!(outcomes(of_write[0]), [Some("pending")]);
    assert_eq!(outcomes(of_write[1]), [Some("committed")]);
    assert!(ends.last().unwrap().writes.is_empty(), "{ends:#?}");
}

#[cfg(feature = "delta")]
mod identities {
    use super::*;

    fn delta_table(s: &Session, dir: &std::path::Path, name: &str) {
        run(
            s,
            &format!(
                "CREATE TABLE {name} (a INT) USING delta LOCATION '{}'",
                dir.join(name).display()
            ),
        );
        run(s, &format!("INSERT INTO {name} SELECT 1"));
    }

    fn reads(sink: &Collect, n: usize) -> Vec<FinishedEvent> {
        let mut all = sink.finished("READ", n);
        all.retain(|f| f.statement_class.as_deref() == Some("READ"));
        assert_eq!(all.len(), n, "{all:#?}");
        all
    }

    fn versions(f: &FinishedEvent) -> Vec<Option<&str>> {
        f.reads.iter().map(|r| r.snapshot_id.as_deref()).collect()
    }

    #[test]
    fn a_read_names_the_table_id_and_version_and_no_location() {
        let dir = tempfile::tempdir().unwrap();
        let (rt, sink) = runtime(dir.path());
        let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
        delta_table(&s, dir.path(), "d");
        run(&s, "SELECT l.a FROM d l JOIN d r ON l.a = r.a");
        run(&s, "INSERT INTO d SELECT 2");
        run(&s, "SELECT a FROM d");
        let ends = reads(&sink, 2);
        for f in &ends {
            // A self-join at one version is one read.
            assert_eq!(f.reads.len(), 1, "{f:#?}");
            let r = &f.reads[0];
            assert_eq!(r.format.as_deref(), Some("delta"));
            assert_eq!(r.catalog.as_deref(), Some("spark_catalog"));
            assert_eq!(r.schema.as_deref(), Some("default"));
            assert_eq!(r.table.as_deref(), Some("d"));
            assert!(r.table_uuid.is_some(), "{r:#?}");
            assert_eq!(r.table_uuid, ends[0].reads[0].table_uuid);
            let json = r.to_json().to_string();
            assert!(!json.contains("location"), "{json}");
            assert!(!json.contains(dir.path().to_str().unwrap()), "{json}");
        }
        let mut seen: Vec<_> = ends.iter().flat_map(versions).collect();
        seen.sort_unstable();
        assert_eq!(seen, [Some("1"), Some("2")]);
    }

    #[test]
    fn a_read_through_a_view_gives_the_table_its_identity() {
        let dir = tempfile::tempdir().unwrap();
        let (rt, sink) = runtime(dir.path());
        let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
        delta_table(&s, dir.path(), "d");
        run(&s, "CREATE VIEW v AS SELECT a FROM d");
        run(&s, "SELECT a FROM v");
        let ends = reads(&sink, 1);
        let view = ends[0].reads.iter().find(|r| r.kind == "view").unwrap();
        assert_eq!(view.table_uuid, None);
        let table = ends[0].reads.iter().find(|r| r.kind == "table").unwrap();
        assert_eq!(table.snapshot_id.as_deref(), Some("1"), "{table:#?}");
    }

    #[test]
    fn a_cached_read_names_the_version_that_filled_the_cache() {
        let dir = tempfile::tempdir().unwrap();
        let (rt, sink) = runtime(dir.path());
        let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
        delta_table(&s, dir.path(), "d");
        run(&s, "CACHE LAZY TABLE d");
        run(&s, "SELECT a FROM d");
        run(&s, "SELECT a FROM d");
        for f in reads(&sink, 2) {
            assert_eq!(versions(&f), [Some("1")], "{f:#?}");
        }
        run(&s, "INSERT INTO d SELECT 2");
        run(&s, "SELECT a FROM d");
        let ends = reads(&sink, 3);
        let newest = ends.iter().filter(|f| versions(f) == [Some("2")]).count();
        assert_eq!(newest, 1, "{ends:#?}");
    }

    #[test]
    fn an_insert_names_the_version_it_read() {
        let dir = tempfile::tempdir().unwrap();
        let (rt, sink) = runtime(dir.path());
        let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
        delta_table(&s, dir.path(), "d");
        run(&s, "CREATE TABLE p (a INT) USING parquet");
        run(&s, "INSERT INTO p SELECT a FROM d");
        let ends = sink.finished("WRITE", 2);
        let insert = ends.iter().find(|f| !f.reads.is_empty()).unwrap();
        assert_eq!(versions(insert), [Some("1")], "{insert:#?}");
    }

    #[test]
    fn a_delta_insert_names_its_commit_and_a_retry_says_it_wrote_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (rt, sink) = runtime(dir.path());
        let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
        run(
            &s,
            &format!(
                "CREATE TABLE d (a INT) USING delta LOCATION '{}'",
                dir.path().join("d").display()
            ),
        );
        s.conf()
            .set("krishiv.write.idempotencyKey", "job-1")
            .unwrap();
        run(&s, "INSERT INTO d SELECT 1");
        run(&s, "INSERT INTO d SELECT 1");
        // A commit inside the query needs no second event.
        let ends = writes(&sink, 2);
        assert_eq!(outcomes(&ends[0]), [Some("committed")], "{ends:#?}");
        let first = &ends[0].writes[0];
        assert_eq!(first.format.as_deref(), Some("delta"));
        assert_eq!(first.snapshot_id.as_deref(), Some("1"));
        assert!(first.table_uuid.is_some(), "{first:#?}");
        assert_eq!(outcomes(&ends[1]), [Some("deduplicated")], "{ends:#?}");
        let retry = &ends[1].writes[0];
        assert_eq!(retry.snapshot_id, None);
        assert_eq!(retry.table_uuid, first.table_uuid);
    }
}

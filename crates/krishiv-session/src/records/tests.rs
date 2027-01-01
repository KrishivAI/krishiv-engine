// SPDX-License-Identifier: Apache-2.0
//! Tests of the record store.

use super::*;
use crate::events::{FinishedEvent, SCHEMA_VERSION, UsageKind, UsageRecord, UsageRecordId};
use crate::system::Kind;

/// An event of the statement `q` of session `s` of `owner`, emitted at `at_ms`.
fn event(owner: &str, q: &str, at_ms: i64, kind: QueryEventKind) -> Arc<EngineEvent> {
    Arc::new(EngineEvent::Query(QueryEvent {
        version: SCHEMA_VERSION,
        seq: 0,
        emitted_at_ms: at_ms,
        query: QueryRef {
            query_id: q.into(),
            session_id: "s".into(),
            principal: owner.into(),
            delegated_by: None,
            actor: None,
            acting_app: None,
            compute_id: "c".into(),
            trace_id: None,
            client_trace_id: None,
            client_span_id: None,
            tags: vec![("team".into(), "a".into())],
            stage_id: None,
            task_id: None,
            attempt: None,
            worker_id: None,
            owner: owner.into(),
        },
        kind,
    }))
}

fn submitted(owner: &str, q: &str, at_ms: i64) -> Arc<EngineEvent> {
    let kind = QueryEventKind::Submitted {
        statement_class: Some("READ".into()),
        text: Some(format!("SELECT {q}")),
    };
    event(owner, q, at_ms, kind)
}

fn started(owner: &str, q: &str, at_ms: i64) -> Arc<EngineEvent> {
    let kind = QueryEventKind::Started {
        resource_group: None,
        queued_ns: 0,
    };
    event(owner, q, at_ms, kind)
}

fn usage(from_ms: i64, to_ms: i64) -> UsageRecord {
    UsageRecord {
        record_id: UsageRecordId::new("s".into(), "q".into(), 0),
        kind: UsageKind::Final,
        principal: "p".into(),
        delegated_by: None,
        actor: None,
        acting_app: None,
        session_id: "s".into(),
        compute_id: "c".into(),
        workload_class: None,
        resource_group: None,
        statement_class: None,
        window_start_ms: from_ms,
        window_end_ms: to_ms,
        wall_ns: Some(5),
        queued_ns: None,
        planning_ns: Some(3),
        cpu_ns: None,
        bytes_scanned: None,
        bytes_by_location: Vec::new(),
        rows_read: Some(7),
        files_read: None,
        bytes_written: None,
        rows_written: None,
        files_written: None,
        spill_bytes: None,
        spill_files: None,
        peak_memory_bytes: None,
        result_cache_hit: false,
        ai_calls: None,
        ai_tokens_in: None,
        ai_tokens_out: None,
        ai_cost: None,
        ai_cache_hits: None,
    }
}

/// The end of an execution that ran from `from_ms` to `to_ms`.
fn ended(owner: &str, q: &str, state: &str, from_ms: i64, to_ms: i64) -> Arc<EngineEvent> {
    let kind = QueryEventKind::Finished(Box::new(FinishedEvent {
        state: state.into(),
        usage: usage(from_ms, to_ms),
        error_class: (state == "failed").then(|| "DIVIDE_BY_ZERO".into()),
        statement_class: Some("READ".into()),
        reads: Vec::new(),
        writes: Vec::new(),
        result_cache_hit: false,
        plan_shape: None,
        refused: false,
    }));
    event(owner, q, to_ms, kind)
}

fn store(batch: &[Arc<EngineEvent>]) -> RecordStore {
    let store = RecordStore::default();
    store.deliver(batch);
    store
}

#[test]
fn a_statement_gets_its_row_when_it_ends() {
    let store = store(&[submitted("p", "q", 10), started("p", "q", 12)]);
    assert!(store.history(None).is_empty());
    store.deliver(&[ended("p", "q", "finished", 12, 20)]);
    let rows = store.history(None);
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!(r.outcome, "finished");
    assert_eq!(r.statement_class.as_deref(), Some("READ"));
    assert_eq!(r.statement_text.as_deref(), Some("SELECT q"));
    assert_eq!(
        (r.submitted_ms, r.started_ms, r.ended_ms),
        (10, Some(12), 20)
    );
    assert_eq!(
        (r.wall_ns, r.cpu_ns, r.rows_read),
        (Some(5), None, Some(7)),
        "what was not measured stays NULL"
    );
    assert_eq!(r.tags, [("team".to_owned(), "a".to_owned())]);
    assert!(store.state.lock().unwrap().live.rows.is_empty());
}

#[test]
fn a_statement_that_never_ran_has_no_start_time() {
    let store = store(&[submitted("p", "q", 10), ended("p", "q", "denied", 10, 11)]);
    let rows = store.history(None);
    assert_eq!((rows[0].submitted_ms, rows[0].started_ms), (10, None));
    assert_eq!(rows[0].outcome, "denied");
}

#[test]
fn a_cancelled_statement_keeps_its_reason() {
    let kind = QueryEventKind::Cancelled {
        reason: Some("timeout".into()),
        usage: usage(10, 15),
        reads: Vec::new(),
        writes: Vec::new(),
        started: true,
    };
    let store = store(&[submitted("p", "q", 10), event("p", "q", 15, kind)]);
    let rows = store.history(None);
    assert_eq!(rows[0].outcome, "cancelled");
    assert_eq!(rows[0].cancel_reason.as_deref(), Some("timeout"));
}

#[test]
fn a_corrected_outcome_replaces_the_row() {
    let store = store(&[
        submitted("p", "q", 10),
        started("p", "q", 12),
        ended("p", "q", "finished", 12, 20),
        ended("p", "q", "failed", 12, 25),
    ]);
    let rows = store.history(None);
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!(r.outcome, "failed");
    assert_eq!(r.error_class.as_deref(), Some("DIVIDE_BY_ZERO"));
    assert_eq!(r.statement_text.as_deref(), Some("SELECT q"));
    assert_eq!(
        (r.submitted_ms, r.started_ms, r.ended_ms),
        (10, Some(12), 25)
    );
}

#[test]
fn a_reused_id_gets_a_row_per_execution() {
    // Both executions fall in one millisecond: only the second submission tells them apart.
    let store = store(&[
        submitted("p", "q", 10),
        ended("p", "q", "finished", 10, 10),
        submitted("p", "q", 10),
        ended("p", "q", "failed", 10, 10),
    ]);
    let outcomes: Vec<_> = store
        .history(None)
        .iter()
        .map(|r| r.outcome.clone())
        .collect();
    assert_eq!(outcomes, ["finished", "failed"]);
}

#[test]
fn a_statement_whose_submission_was_dropped_still_gets_a_row() {
    let store = store(&[ended("p", "q", "finished", 12, 20)]);
    let rows = store.history(None);
    assert_eq!(rows[0].statement_text, None);
    assert_eq!((rows[0].submitted_ms, rows[0].started_ms), (20, None));
}

#[test]
fn an_owner_neither_sees_nor_replaces_the_rows_of_another() {
    // The same session and statement id: a Spark Connect client chooses both.
    let store = store(&[
        submitted("ana", "q", 10),
        submitted("bob", "q", 10),
        ended("ana", "q", "finished", 10, 20),
        ended("bob", "q", "failed", 10, 20),
    ]);
    for (owner, outcome) in [("ana", "finished"), ("bob", "failed")] {
        let rows = store.history(Some(owner));
        assert_eq!(rows.len(), 1, "{owner}");
        assert_eq!(rows[0].principal, owner);
        assert_eq!(rows[0].outcome, outcome);
    }
    assert!(store.history(Some("eve")).is_empty());
    assert_eq!(store.history(None).len(), 2);
}

#[test]
fn the_oldest_rows_go_first() {
    let by_rows = RecordStore::with_bounds(2, usize::MAX);
    let ids = |s: &RecordStore| -> Vec<String> {
        s.history(None).iter().map(|r| r.query_id.clone()).collect()
    };
    for q in ["a", "b", "c"] {
        by_rows.deliver(&[submitted("p", q, 1), ended("p", q, "finished", 1, 2)]);
    }
    assert_eq!(ids(&by_rows), ["b", "c"]);

    assert_eq!(by_rows.usage(None).len(), 2);

    // Room for about three statements in the two tables together.
    let bound = by_rows.state.lock().unwrap().bytes() / 2 * 3;
    let by_bytes = RecordStore::with_bounds(100, bound);
    for q in ["a", "b", "c", "d", "e", "f", "g", "h"] {
        by_bytes.deliver(&[submitted("p", q, 1), ended("p", q, "finished", 1, 2)]);
        assert!(by_bytes.state.lock().unwrap().bytes() <= bound);
    }
    let kept = ids(&by_bytes);
    assert!((2..=4).contains(&kept.len()), "{kept:?}");
    assert_eq!(kept.last().unwrap(), "h");
    let used = by_bytes.usage(None).len();
    assert!(
        (2..=4).contains(&used),
        "neither table takes all the room: {used}"
    );
}

#[test]
fn live_statements_are_bounded_and_the_sizes_add_up() {
    let store = RecordStore::with_bounds(2, usize::MAX);
    for q in ["a", "b", "c"] {
        store.deliver(&[submitted("p", q, 1)]);
    }
    assert_eq!(store.state.lock().unwrap().live.rows.len(), 2);
    let tiny = RecordStore::with_bounds(100, 1);
    tiny.deliver(&[submitted("p", "a", 1), ended("p", "a", "finished", 1, 2)]);
    let state = tiny.state.lock().unwrap();
    assert!(state.live.rows.is_empty() && state.history.rows.is_empty());
    assert!(state.usage.rows.is_empty() && state.usage.newest.is_empty());
    assert_eq!(state.bytes(), 0);
    assert!(state.live.newest.is_empty() && state.history.newest.is_empty());
}

#[test]
fn only_the_events_the_rows_need_are_accepted() {
    let store = RecordStore::default();
    assert!(!store.accept(EventKindTag::Queued));
    for kind in [
        EventKindTag::Submitted,
        EventKindTag::Started,
        EventKindTag::Progress,
        EventKindTag::Finished,
        EventKindTag::Cancelled,
    ] {
        assert!(store.accept(kind), "{kind:?}");
    }
}

/// The schema is part of what a reader depends on: a column is only ever added at the end.
#[test]
fn the_columns_of_query_history_are_pinned() {
    use Kind::{Flag, Labels, Long, Objects, Text, Time};
    let names: Vec<_> = query_history::layout().iter().map(|c| c.0).collect();
    assert_eq!(
        names.join(" "),
        "compute_id session_id query_id principal delegated_by actor trace_id tags statement_class statement_text \
         outcome error_class cancel_reason submitted_at started_at ended_at queued_ns planning_ns wall_ns cpu_ns rows_read \
         bytes_scanned rows_written bytes_written result_cache_hit reads writes"
    );
    for (name, kind, nullable) in query_history::layout() {
        let expected = match name {
            "tags" => Labels,
            "result_cache_hit" => Flag,
            "reads" | "writes" => Objects,
            n if n.ends_with("_at") => Time,
            n if n.ends_with("_ns") || n.starts_with("rows_") || n.starts_with("bytes_") => Long,
            _ => Text,
        };
        assert_eq!(
            std::mem::discriminant(&kind),
            std::mem::discriminant(&expected),
            "{name}"
        );
        let required = [
            "compute_id",
            "session_id",
            "query_id",
            "principal",
            "tags",
            "outcome",
            "submitted_at",
            "ended_at",
            "result_cache_hit",
        ];
        assert_eq!(nullable, !required.contains(&name), "{name}");
    }
}

/// A progress record of `worker` with sequence number `seq`, for the execution that started at `from_ms`.
fn progress(worker: Option<&str>, seq: u64, from_ms: i64, to_ms: i64) -> Arc<EngineEvent> {
    let mut record = usage(from_ms, to_ms);
    record.kind = UsageKind::Progress;
    record.record_id.seq = seq;
    record.record_id.worker_id = worker.map(str::to_owned);
    event("p", "q", to_ms, QueryEventKind::Progress(record))
}

/// The end of an execution, with sequence number `seq`.
fn last(seq: u64, from_ms: i64, to_ms: i64) -> Arc<EngineEvent> {
    let mut record = usage(from_ms, to_ms);
    record.record_id.seq = seq;
    let kind = QueryEventKind::Cancelled {
        reason: None,
        usage: record,
        reads: Vec::new(),
        writes: Vec::new(),
        started: true,
    };
    event("p", "q", to_ms, kind)
}

/// Each usage row's worker, `seq` and `is_latest`.
fn usage_rows(store: &RecordStore) -> Vec<(Option<String>, u64, bool)> {
    let rows = store.usage(None);
    let latest = usage::latest(&rows);
    rows.iter()
        .zip(latest)
        .map(|(r, latest)| {
            let id = &r.record.record_id;
            (id.worker_id.clone(), id.seq, latest)
        })
        .collect()
}

const HOUR: i64 = 3_600_000;

#[test]
fn an_ended_statement_leaves_its_usage() {
    let store = store(&[submitted("p", "q", 10), ended("p", "q", "finished", 12, 20)]);
    let rows = store.usage(None);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].record, usage(12, 20));
    assert_eq!(rows[0].compute_id, "c");
    assert_eq!(rows[0].tags, [("team".to_owned(), "a".to_owned())]);
}

#[test]
fn one_progress_record_is_kept_per_hour_and_the_final_one_is_the_latest() {
    let store = store(&[
        submitted("p", "q", 0),
        progress(None, 0, 0, 1),
        progress(None, 1, 0, HOUR - 1),
        progress(None, 2, 0, HOUR),
        progress(None, 3, 0, HOUR + 5),
    ]);
    assert_eq!(usage_rows(&store), [(None, 1, false), (None, 3, true)]);
    store.deliver(&[last(4, 0, HOUR + 6)]);
    assert_eq!(
        usage_rows(&store),
        [(None, 1, false), (None, 3, false), (None, 4, true)],
        "a final record never replaces a sample"
    );
}

#[test]
fn a_corrected_final_record_is_the_only_latest_one() {
    let store = store(&[submitted("p", "q", 0), last(0, 0, 5), last(1, 0, 6)]);
    assert_eq!(usage_rows(&store), [(None, 0, false), (None, 1, true)]);
}

#[test]
fn a_reused_id_has_a_latest_record_per_execution() {
    // Both executions start in one millisecond: only the second submission tells them apart.
    let store = store(&[
        submitted("p", "q", 0),
        last(0, 0, 5),
        submitted("p", "q", 0),
        progress(None, 0, 0, 6),
        last(1, 0, 7),
    ]);
    assert_eq!(
        usage_rows(&store),
        [(None, 0, true), (None, 0, false), (None, 1, true)]
    );
    // Without the submitted events, the start tells them apart.
    let dropped = RecordStore::default();
    dropped.deliver(&[last(0, 0, 5), last(1, 0, 6), last(0, 9, 12)]);
    assert_eq!(
        usage_rows(&dropped),
        [(None, 0, false), (None, 1, true), (None, 0, true)]
    );
}

#[test]
fn each_worker_has_its_own_latest_record() {
    let (a, b) = (Some("a"), Some("b"));
    let store = store(&[
        submitted("p", "q", 0),
        progress(a, 0, 0, 1),
        progress(b, 0, 0, 2),
        progress(a, 1, 0, 3),
        // Late: it counts less than what is already there.
        progress(b, 1, 0, HOUR + 1),
        progress(a, 0, 0, HOUR + 1),
    ]);
    let (a, b) = (a.map(str::to_owned), b.map(str::to_owned));
    assert_eq!(
        usage_rows(&store),
        [
            (b.clone(), 0, false),
            (a.clone(), 1, true),
            (b, 1, true),
            (a, 0, false)
        ]
    );
}

#[test]
fn an_owner_sees_only_its_own_usage() {
    let store = store(&[
        submitted("ana", "q", 10),
        submitted("bob", "q", 10),
        ended("ana", "q", "finished", 10, 20),
        ended("bob", "q", "finished", 10, 21),
    ]);
    let ends = |owner| -> Vec<i64> {
        let rows = store.usage(owner);
        assert_eq!(usage::latest(&rows), vec![true; rows.len()]);
        rows.iter().map(|r| r.record.window_end_ms).collect()
    };
    assert_eq!(ends(Some("ana")), [20]);
    assert_eq!(ends(Some("bob")), [21]);
    assert!(ends(Some("eve")).is_empty());
    assert_eq!(ends(None), [20, 21]);
}

/// The schema is part of what a reader depends on: a column is only ever added at the end.
#[test]
fn the_columns_of_usage_are_pinned() {
    use Kind::{Flag, Labels, Long, Text, Time};
    let names: Vec<_> = usage::layout().iter().map(|c| c.0).collect();
    assert_eq!(
        names.join(" "),
        "compute_id session_id query_id worker_id seq record_kind is_latest principal delegated_by actor \
         tags statement_class workload_class resource_group window_start window_end wall_ns queued_ns planning_ns cpu_ns \
         bytes_scanned rows_read files_read bytes_written rows_written files_written spill_bytes spill_files \
         peak_memory_bytes result_cache_hit fidelity"
    );
    let figures = names.iter().position(|n| *n == "wall_ns").unwrap()
        ..=names
            .iter()
            .position(|n| *n == "peak_memory_bytes")
            .unwrap();
    for (i, (name, kind, nullable)) in usage::layout().into_iter().enumerate() {
        let expected = match name {
            "tags" => Labels,
            "is_latest" | "result_cache_hit" => Flag,
            "window_start" | "window_end" => Time,
            "seq" => Long,
            _ if figures.contains(&i) => Long,
            _ => Text,
        };
        assert_eq!(
            std::mem::discriminant(&kind),
            std::mem::discriminant(&expected),
            "{name}"
        );
        let optional = [
            "worker_id",
            "delegated_by",
            "actor",
            "statement_class",
            "workload_class",
            "resource_group",
        ];
        assert_eq!(
            nullable,
            figures.contains(&i) || optional.contains(&name),
            "{name}"
        );
    }
}

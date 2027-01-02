// SPDX-License-Identifier: Apache-2.0
//! The queries of one statement are planned with one query start, so a clock in a condition holds
//! for the same rows in the find and in the rewrite.

use super::merge::{clause, statement, try_merge};
use super::*;
use crate::session::planning::PLAN_STARTS;
use crate::table_commands::merge::{ClauseAction, ClauseKind, MergeSourceFrame};

const SOURCE: &str = "SELECT CAST(id AS BIGINT) AS id, 'n' AS s FROM VALUES (1), (2), (4) AS v(id)";

/// The query starts recorded for `session`'s plans since the last call.
fn starts(session: &Session) -> Vec<i64> {
    let own = Arc::as_ptr(&session.state) as usize;
    let mut all = PLAN_STARTS.lock().unwrap_or_else(PoisonError::into_inner);
    let (mine, others) = all.drain(..).partition(|(state, _)| *state == own);
    *all = others;
    mine.into_iter().map(|(_, start)| start).collect()
}

/// `change` plans `queries` or more queries, all with one start: now, or the one the session has.
/// `modes`: with merge-on-read or not.
fn one_start(what: &str, modes: &[bool], queries: usize, change: impl Fn(&Session, &Session)) {
    for (mor, fixed) in modes.iter().flat_map(|mor| [(*mor, None), (*mor, Some(7))]) {
        let files = Files::new();
        files.mor.store(mor, Ordering::Relaxed);
        let (plain, _) = session(&files);
        let mut handle = plain.clone();
        handle.query_start = fixed;
        starts(&plain);
        change(&handle, &plain);
        let got = starts(&plain);
        let what = format!("{what}, merge-on-read {mor}, start {fixed:?}: {got:?}");
        assert!(got.len() >= queries, "{what}");
        let want = fixed.unwrap_or(got[0]);
        assert!(got.iter().all(|s| *s == want), "{what}");
    }
}

#[test]
fn an_update_and_a_delete_find_and_rewrite_with_one_query_start() {
    for op in [RowLevelOperation::Update, RowLevelOperation::Delete] {
        one_start(&format!("{op:?}"), &[false, true], 2, |handle, _| {
            let set = match op {
                RowLevelOperation::Update => vec![set("s", "'new'")],
                _ => Vec::new(),
            };
            try_run(handle, "t", op, "t", Some("t.id = 1"), set).unwrap();
        });
    }
}

/// The source of a `MERGE`, a query or a DataFrame of a session without a fixed start, is read
/// with the same start: in its spill, or in the one query of an insert-only `MERGE`.
#[test]
fn a_merge_reads_its_source_finds_and_rewrites_with_one_query_start() {
    for frame in [false, true] {
        for (kind, queries) in [(ClauseKind::Matched, 3), (ClauseKind::NotMatched, 1)] {
            let what = format!("MERGE {kind:?}, DataFrame source {frame}");
            // The test table's merge-on-read sink takes no `MERGE`.
            one_start(&what, &[false], queries, |handle, plain| {
                let action = match kind {
                    ClauseKind::NotMatched => ClauseAction::InsertStar,
                    _ => ClauseAction::Update(vec![super::merge::set("s", "'new'")]),
                };
                let mut m = statement(SOURCE, vec![clause(kind, None, action)]);
                if frame {
                    let source = block_on(plain.sql(SOURCE)).unwrap();
                    m.source = MergeSourceFrame::Frame(Box::new(source));
                }
                try_merge(handle, m).unwrap();
            });
        }
    }
}

/// The frame a statement returns is the caller's: a later query on it reads its own clock and the
/// session's configuration as it is then.
#[test]
fn the_returned_frame_keeps_the_callers_clock_and_settings() {
    let (session, name) = session(&Files::new());
    let op = RowLevelOperation::Delete;
    let done = try_run(&session, &name, op, "t", Some("id = 1"), Vec::new());
    let frame = done.unwrap().unwrap();
    assert_eq!(frame.session.query_start, None);
    assert!(frame.session.settings.is_none());
}

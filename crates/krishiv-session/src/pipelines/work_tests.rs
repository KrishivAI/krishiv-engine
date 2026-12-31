// SPDX-License-Identifier: Apache-2.0
//! Whether a run is still at work: open work, work dropped part-way, and runs of other processes.

use super::super::RunStatus;
use super::super::store::runs::tests::{abandon_in, finish_in, run_in, run_now};
use super::*;
use crate::Session;

fn at_work(session: &Session) -> AtWork {
    let runs = &session.state.runtime.pipeline_runs;
    runs.work.of(&run_now(session), &runs.instance)
}

fn begin(session: &Session) -> OpenWork {
    let mut work = OpenWork::begin(&session.state.runtime, &run_now(session)).unwrap();
    work.start();
    work
}

#[test]
fn a_run_is_at_work_until_its_last_work_has_stopped() {
    let session = Session::new().unwrap();
    run_in(&session, None);
    let (first, second) = (begin(&session), begin(&session));
    assert_eq!(at_work(&session), AtWork::Yes);
    finish_in(&session, RunStatus::Cancelled);
    first.settle();
    assert_eq!(at_work(&session), AtWork::Yes);
    assert_eq!(run_now(&session).ended_by, None);
    second.settle();
    assert_eq!(at_work(&session), AtWork::No);
    assert_eq!(run_now(&session).ended_by, Some(EndedBy::Run));
}

#[test]
fn a_run_without_open_work_is_over_when_it_ends() {
    let session = Session::new().unwrap();
    run_in(&session, None);
    begin(&session).settle();
    assert_eq!(at_work(&session), AtWork::Yes, "the run itself is open");
    finish_in(&session, RunStatus::Succeeded);
    assert_eq!(at_work(&session), AtWork::No);
}

#[test]
fn work_dropped_part_way_leaves_a_doubt() {
    // Before the run's end and after it.
    for before in [true, false] {
        let session = Session::new().unwrap();
        run_in(&session, None);
        let work = begin(&session);
        if before {
            drop(work);
            finish_in(&session, RunStatus::Cancelled);
        } else {
            finish_in(&session, RunStatus::Cancelled);
            drop(work);
        }
        assert_eq!(at_work(&session), AtWork::Unknown, "before: {before}");
    }
}

#[test]
fn work_that_never_started_leaves_no_doubt() {
    let session = Session::new().unwrap();
    let run = run_in(&session, None);
    drop(OpenWork::begin(&session.state.runtime, &run).unwrap());
    finish_in(&session, RunStatus::Failed);
    assert_eq!(at_work(&session), AtWork::No);
}

#[test]
fn an_ended_run_begins_no_work() {
    let session = Session::new().unwrap();
    let run = run_in(&session, None);
    finish_in(&session, RunStatus::Cancelled);
    let error = OpenWork::begin(&session.state.runtime, &run).unwrap_err();
    assert_eq!(error.error_class().name(), "OPERATION_CANCELED");
    assert_eq!(at_work(&session), AtWork::No);
}

/// Between an end that is on its way to the record and the record itself.
#[test]
fn a_run_that_is_about_to_end_begins_no_work() {
    let session = Session::new().unwrap();
    let run = run_in(&session, None);
    let runtime = &session.state.runtime;
    let end = RunEnd {
        status: RunStatus::Cancelled,
        error: None,
        epoch: None,
        at: 9,
    };
    let mut next = runtime.catalog_store.pipelines(Clone::clone);
    let work = &runtime.pipeline_runs.work;
    work.finish(&mut next, &run.pipeline_id, &run.run_id, end);
    assert!(run_now(&session).is_open());
    let error = OpenWork::begin(runtime, &run).unwrap_err();
    assert_eq!(error.error_class().name(), "OPERATION_CANCELED");
}

#[test]
fn an_abandoned_run_stays_unknown() {
    let session = Session::new().unwrap();
    run_in(&session, None);
    let work = begin(&session);
    abandon_in(&session);
    work.settle();
    assert_eq!(at_work(&session), AtWork::Unknown);
    assert_eq!(run_now(&session).ended_by, Some(EndedBy::Abandoned));
}

#[test]
fn another_processs_run_is_unknown() {
    let session = Session::new().unwrap();
    run_in(&session, None);
    let work = &session.state.runtime.pipeline_runs.work;
    assert_eq!(work.of(&run_now(&session), "i-2"), AtWork::Unknown);
}

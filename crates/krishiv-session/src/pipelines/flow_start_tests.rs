// SPDX-License-Identifier: Apache-2.0
//! What a run's record says of a flow's start at each moment, without a query.

use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_stream::recovery::{StartEntry, StateFormatUpgrade};

use super::super::run_record::EndedBy;
use super::super::store::runs::tests::{finish_in, run_in, run_now};
use super::super::{RunStatus, RunWriter};
use super::*;

fn writer() -> RunWriter {
    RunWriter {
        token: 2,
        scope: "p".to_owned(),
        request_id: "q1".to_owned(),
    }
}

fn begin(session: &Session) -> FlowRecorder {
    let start = FlowStart::new(session, &run_now(session), "f".to_owned()).unwrap();
    block_on(start.begin("query".to_owned(), "file:///c".to_owned())).unwrap()
}

fn tell(flow: &FlowRecorder, entry: StartEntry) -> Result<(), KrishivError> {
    block_on(flow.start_ended(StartOutcome {
        entry,
        report: None,
    }))
}

fn recorded(session: &Session) -> (EntryWrite, Option<u64>) {
    let run = run_now(session);
    assert_eq!(run.flows.len(), 1);
    (run.flows[0].entry, run.flows[0].start_slot)
}

/// What a session's own settings claim for a query outside a pipeline.
fn of_the_session() -> WriterClaim {
    WriterClaim {
        token: Some(9),
        update_id: Some("other".to_owned()),
        state_format_upgrade: Some(StateFormatUpgrade::Allow),
        ..WriterClaim::default()
    }
}

#[test]
fn a_flow_claims_the_runs_token_and_keeps_the_sessions_format_choice() {
    let session = Session::new().unwrap();
    let run = run_in(&session, Some(writer()));
    let start = FlowStart::new(&session, &run, "f".to_owned()).unwrap();
    assert_eq!(
        start.claim(&of_the_session()),
        WriterClaim {
            token: Some(2),
            update_id: Some("q1".to_owned()),
            state_format_upgrade: Some(StateFormatUpgrade::Allow),
            ..WriterClaim::default()
        }
    );
}

#[test]
fn a_flow_of_a_run_without_a_writer_claims_no_token() {
    let session = Session::new().unwrap();
    let run = run_in(&session, None);
    let claim = FlowStart::new(&session, &run, "f".to_owned())
        .unwrap()
        .claim(&of_the_session());
    assert_eq!((claim.token, claim.update_id), (None, None));
}

/// A process that dies between the start's entry and its record leaves the record as it is before the answer.
#[test]
fn the_record_admits_an_entry_from_before_the_start_until_its_answer() {
    let session = Session::new().unwrap();
    run_in(&session, Some(writer()));
    let flow = begin(&session);
    assert_eq!(recorded(&session), (EntryWrite::Unknown, None));
    tell(&flow, StartEntry::Written { slot: 4 }).unwrap();
    assert_eq!(recorded(&session), (EntryWrite::Written, Some(4)));
    flow.ended();
    assert_eq!(recorded(&session), (EntryWrite::Written, Some(4)));
}

#[test]
fn a_refused_start_and_a_query_without_a_start_wrote_no_entry() {
    for refused in [true, false] {
        let session = Session::new().unwrap();
        run_in(&session, Some(writer()));
        let flow = begin(&session);
        if refused {
            tell(&flow, StartEntry::NotWritten).unwrap();
        }
        flow.ended();
        assert_eq!(recorded(&session), (EntryWrite::NotWritten, None));
    }
}

#[test]
fn a_second_start_within_the_run_keeps_the_first_ones_entry() {
    let session = Session::new().unwrap();
    run_in(&session, Some(writer()));
    let first = begin(&session);
    tell(&first, StartEntry::Written { slot: 4 }).unwrap();
    first.ended();
    let again = begin(&session);
    assert_eq!(recorded(&session), (EntryWrite::Written, Some(4)));
    tell(&again, StartEntry::NotWritten).unwrap();
    again.ended();
    assert_eq!(recorded(&session), (EntryWrite::Written, Some(4)));
}

#[test]
fn a_flow_whose_run_has_ended_does_not_go_on() {
    let session = Session::new().unwrap();
    run_in(&session, Some(writer()));
    let not_begun = FlowStart::new(&session, &run_now(&session), "g".to_owned()).unwrap();
    let flow = begin(&session);
    finish_in(&session, RunStatus::Cancelled);
    let error = tell(&flow, StartEntry::Written { slot: 4 }).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::OperationCanceled);
    // The entry is there all the same.
    assert_eq!(run_now(&session).flows[0].entry, EntryWrite::Written);
    let begun = not_begun.begin("query".to_owned(), "file:///g".to_owned());
    let error = block_on(begun).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::OperationCanceled);
    // The run is over once the flow that did start has ended.
    assert_eq!(run_now(&session).ended_by, None);
    flow.ended();
    assert_eq!(run_now(&session).ended_by, Some(EndedBy::Run));
}

#[test]
fn a_flow_dropped_while_its_query_runs_leaves_a_doubt() {
    let session = Session::new().unwrap();
    run_in(&session, Some(writer()));
    drop(begin(&session));
    finish_in(&session, RunStatus::Failed);
    assert_eq!(run_now(&session).ended_by, None);
    assert_eq!(recorded(&session), (EntryWrite::Unknown, None));
}

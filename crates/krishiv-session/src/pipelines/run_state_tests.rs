// SPDX-License-Identifier: Apache-2.0
//! Tests of what a stored run says about its writer and its work.

use super::super::RunStatus;
use super::super::run_record::tests::finished;
use super::*;

fn flow(sinks: &[(&str, bool)]) -> FlowRun {
    FlowRun {
        flow: "f".to_owned(),
        query_id: "q-1".to_owned(),
        checkpoint_root: "file:///tmp/c".to_owned(),
        start_slot: Some(4),
        entry: EntryWrite::Written,
        checkpoint_enforced: true,
        sinks: sinks.iter().map(|(s, on)| ((*s).to_owned(), *on)).collect(),
    }
}

fn started_for(request_id: &str) -> StoredRun {
    StoredRun {
        writer: Some(RunWriter {
            token: 7,
            scope: "p-1".to_owned(),
            request_id: request_id.to_owned(),
        }),
        ..finished()
    }
}

#[test]
fn a_run_is_named_by_its_id_or_its_writers_request() {
    let run = started_for("req-1");
    assert!(RunRef::Id("r-1".to_owned()).names(&run));
    assert!(!RunRef::Id("req-1".to_owned()).names(&run));
    assert!(RunRef::Request("req-1".to_owned()).names(&run));
    assert!(!RunRef::Request("r-1".to_owned()).names(&run));
    // A run without a writer has no request, not an empty one.
    assert!(!RunRef::Request(String::new()).names(&finished()));
}

#[test]
fn only_an_open_run_of_this_process_is_known_to_be_at_work() {
    let open = |status| StoredRun {
        status,
        ended_at: None,
        ..finished()
    };
    for status in [RunStatus::Queued, RunStatus::Running] {
        assert_eq!(AtWork::of(&open(status), "i-1"), AtWork::Yes);
        assert_eq!(AtWork::of(&open(status), "i-2"), AtWork::Unknown);
    }
    for ended_by in [None, Some(EndedBy::Run), Some(EndedBy::Abandoned)] {
        let ended = StoredRun {
            ended_by,
            ..finished()
        };
        assert_eq!(AtWork::of(&ended, "i-1"), AtWork::Unknown, "{ended_by:?}");
    }
}

#[test]
fn the_state_has_the_writer_and_every_flow() {
    let run = StoredRun {
        flows: vec![
            flow(&[("delta", true)]),
            flow(&[("delta", true), ("console", false)]),
        ],
        ended_by: Some(EndedBy::Run),
        ..started_for("req-1")
    };
    let state = RunState::of(&run, "i-1");
    assert_eq!(state.writer, run.writer);
    assert_eq!(state.instance, "i-1");
    assert_eq!(state.ended_by, Some(EndedBy::Run));
    let enforced: Vec<bool> = state.flows.iter().map(|flow| flow.enforced).collect();
    assert_eq!(enforced, [true, false]);
    assert!(!state.enforced, "one flow is not");
    assert!(!RunState::of(&finished(), "i-1").enforced, "no flow");
}

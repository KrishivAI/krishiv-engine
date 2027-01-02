// SPDX-License-Identifier: Apache-2.0
//! Tests of what a stored run says about its writer and its work.

use super::super::RunStatus;
use super::super::record::tests::sample;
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
fn the_state_has_the_writer_and_every_flow() {
    let run = StoredRun {
        flows: vec![
            flow(&[("delta", true)]),
            flow(&[("delta", true), ("console", false)]),
        ],
        ended_by: Some(EndedBy::Run),
        ..started_for("req-1")
    };
    let state = RunState::of(&run, None, AtWork::No);
    assert_eq!(state.writer, run.writer);
    assert_eq!(state.instance, "i-1");
    assert_eq!(state.ended_by, Some(EndedBy::Run));
    assert_eq!(state.at_work, AtWork::No);
    let enforced: Vec<bool> = state.flows.iter().map(|flow| flow.enforced).collect();
    assert_eq!(enforced, [true, false]);
    assert!(!state.enforced, "one flow is not");
    let without = RunState::of(&finished(), None, AtWork::No);
    assert!(!without.enforced, "no flow");
}

#[test]
fn an_open_run_is_enforced_once_every_flow_of_its_version_started() {
    let mut deployment = sample();
    let first = flow_names(&deployment);
    assert_eq!(first, ["`spark_catalog`.`sales`.`raw`"]);
    let mut run = StoredRun {
        status: RunStatus::Running,
        flows: vec![FlowRun {
            flow: first[0].clone(),
            ..flow(&[("delta", true)])
        }],
        ..started_for("req-1")
    };
    let enforced = |run: &StoredRun, deployment: Option<&PipelineDeployment>| {
        RunState::of(run, deployment, AtWork::Yes).enforced
    };
    assert!(enforced(&run, Some(&deployment)));
    assert!(!enforced(&run, None), "its flows are not known");

    let member = deployment.members.last_mut().unwrap();
    let mut second = member.flows[0].clone();
    second.name = vec!["later".to_owned()];
    member.flows.push(second);
    assert!(!enforced(&run, Some(&deployment)), "one has not started");
    run.status = RunStatus::Succeeded;
    assert!(enforced(&run, Some(&deployment)), "it ended without it");
}

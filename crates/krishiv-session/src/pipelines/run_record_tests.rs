// SPDX-License-Identifier: Apache-2.0
//! The stored form of a run record.

use super::*;
use crate::pipelines::record::tests::{ann, name};

const GOLDEN_V1: &str = include_str!("golden/run-v1.json");

/// A finished run with one member of each outcome a record tells apart.
pub(crate) fn finished() -> RunRecord {
    RunRecord {
        run_id: "r-1".to_owned(),
        pipeline_id: "p-1".to_owned(),
        version: 3,
        trigger: RunTrigger::Admin,
        triggered_by: ann(),
        run_as: ann(),
        selections: Selections {
            refresh: BTreeSet::from([name("db.daily")]),
            full_refresh: BTreeSet::new(),
            full_refresh_all: false,
        },
        started_at: 1_766_000_000_000,
        ended_at: Some(1_766_000_005_000),
        status: RunStatus::Failed,
        error: Some(RunError {
            class: "DIVIDE_BY_ZERO".to_owned(),
            sqlstate: Some("22012".to_owned()),
        }),
        epoch: None,
        members: vec![
            MemberOutcome {
                member: name("db.orders"),
                status: RunStatus::Succeeded,
                refresh_id: Some("h-7".to_owned()),
                error: None,
                kind: Some(RefreshKind::Incremental),
                reasons: Vec::new(),
            },
            MemberOutcome {
                member: name("db.daily"),
                status: RunStatus::Failed,
                refresh_id: None,
                error: Some(RunError {
                    class: "DIVIDE_BY_ZERO".to_owned(),
                    sqlstate: Some("22012".to_owned()),
                }),
                kind: Some(RefreshKind::Full),
                reasons: vec!["definition_changed".to_owned()],
            },
        ],
        instance: "i-1".to_owned(),
        writer: None,
        continuous: false,
        vouched: false,
        flows: Vec::new(),
        ended_by: None,
    }
}

#[test]
fn the_golden_reads_and_writes_the_same_bytes() {
    let golden = GOLDEN_V1.trim_end();
    assert_eq!(decode(golden.as_bytes()).unwrap(), finished());
    assert_eq!(
        String::from_utf8(encode(&finished()).unwrap()).unwrap(),
        golden
    );
}

/// The record says that a run was vouched for, and only such a run has a name for its catalogs.
#[test]
fn a_vouched_run_keeps_its_catalog_name() {
    let mut run = finished();
    run.vouched = true;
    assert_eq!(run.catalog_name(), None, "no writer");
    run.writer = Some(RunWriter {
        token: 1,
        scope: "p-1".to_owned(),
        request_id: "req-1".to_owned(),
    });
    let read = decode(&encode(&run).unwrap()).unwrap();
    assert_eq!(read, run);
    assert_eq!(read.catalog_name(), Some("req-1"));

    run.vouched = false;
    let bytes = encode(&run).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("vouched"));
    assert_eq!(decode(&bytes).unwrap().catalog_name(), None);
}

#[test]
fn a_record_without_refresh_kind_and_reasons_reads() {
    let old = GOLDEN_V1
        .trim_end()
        .replace(",\"kind\":\"incremental\",\"reasons\":[]", "")
        .replace(
            ",\"kind\":\"full\",\"reasons\":[\"definition_changed\"]",
            "",
        );
    assert!(!old.contains("\"reasons\""));
    let mut expected = finished();
    for member in &mut expected.members {
        member.kind = None;
        member.reasons.clear();
    }
    assert_eq!(decode(old.as_bytes()).unwrap(), expected);
}

#[test]
fn unknown_field_other_version_and_cut_document_are_refused() {
    let golden = GOLDEN_V1.trim_end();
    let cases = [
        golden.replacen("\"run_id\"", "\"surprise\":1,\"run_id\"", 1),
        golden.replacen(
            "\"entry_format_version\":1",
            "\"entry_format_version\":2",
            1,
        ),
        golden[..golden.len() - 2].to_owned(),
    ];
    for document in cases {
        let error = decode(document.as_bytes()).unwrap_err().to_string();
        assert!(
            error.contains("KRISHIV_PIPELINE_RECORD_UNREADABLE"),
            "{error}"
        );
        assert!(
            !error.contains("DIVIDE_BY_ZERO"),
            "the error quotes the document: {error}"
        );
    }
}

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

fn flows(flows: Vec<FlowRun>) -> RunRecord {
    RunRecord {
        writer: Some(RunWriter {
            token: 2,
            scope: "p-1".to_owned(),
            request_id: "r".to_owned(),
        }),
        flows,
        ended_by: Some(EndedBy::Abandoned),
        ..finished()
    }
}

#[test]
fn the_writer_and_the_flows_are_stored() {
    let run = flows(vec![flow(&[("delta", true), ("console", false)])]);
    assert_eq!(decode(&encode(&run).unwrap()).unwrap(), run);
}

#[test]
fn a_run_is_enforced_when_each_flow_and_each_sink_is() {
    let on = || flow(&[("delta", true)]);
    assert!(flows(vec![on(), on()]).is_enforced([]));
    assert!(!flows(Vec::new()).is_enforced([]), "no flow");
    assert!(!flows(vec![on(), flow(&[])]).is_enforced([]), "no sink");
    let console = flow(&[("delta", true), ("console", false)]);
    assert!(
        !flows(vec![on(), console]).is_enforced([]),
        "a console sink"
    );
    let open = FlowRun {
        checkpoint_enforced: false,
        ..on()
    };
    assert!(!flows(vec![open]).is_enforced([]), "the checkpoint");
}

#[test]
fn an_open_run_is_enforced_once_every_flow_of_its_version_started() {
    let mut run = flows(vec![flow(&[("delta", true)])]);
    let name = run.flows[0].flow.clone();
    let both = [name.as_str(), "later"];
    assert!(run.is_enforced(both), "it ended without the other");
    run.status = RunStatus::Running;
    assert!(!run.is_enforced(both));
    assert!(run.is_enforced([name.as_str()]));
}

#[test]
fn a_record_says_that_a_run_is_continuous_and_nothing_when_it_is_not() {
    let text = |run: &RunRecord| String::from_utf8_lossy(&encode(run).unwrap()).into_owned();
    let mut run = finished();
    assert!(!text(&run).contains("continuous"));
    run.continuous = true;
    assert!(text(&run).contains("continuous"));
    assert_eq!(decode(&encode(&run).unwrap()).unwrap(), run);
}

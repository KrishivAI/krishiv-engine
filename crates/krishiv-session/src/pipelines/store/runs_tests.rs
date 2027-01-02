// SPDX-License-Identifier: Apache-2.0
//! Tests of a pipeline's runs and lifecycle in the catalog.

use std::sync::Arc;

use super::super::super::record::Fp128;
use super::super::super::record::tests::{ann, name, sample, view};
use super::super::super::run_record::tests::finished;
use super::super::super::run_record::{EntryWrite, FlowRun};
use super::super::{DeployNames, DeployWrite, MAX_UNCHANGED_DEPLOY_IDS, Retention};
use super::*;

pub(crate) fn bob() -> OwnerIdentity {
    OwnerIdentity {
        name: "bob".to_owned(),
        ..ann()
    }
}

/// Deploys `version` of pipeline `p` with the members `c.s.a` and `c.s.b`, which run no client code, keeping one
/// version.
pub(crate) fn deploy(catalog: &mut PipelineCatalog, version: u64) {
    let mut deployment = sample();
    deployment.pipeline_id = "p".to_owned();
    deployment.version = version;
    deployment.parent_version = (version > 1).then(|| version - 1);
    deployment.owner = catalog.row("p").map_or_else(ann, |row| row.owner.clone());
    deployment.members = ["c.s.a", "c.s.b"]
        .map(|ident| {
            let mut member = view();
            member.ident = name(ident);
            member.client_code.clear();
            member
        })
        .into();
    catalog
        .deploy(DeployWrite {
            expected: deployment.parent_version,
            deployment: Arc::new(deployment),
            name: None,
            alias: None,
            storage: None,
            retention: Retention {
                keep: 1,
                ..Retention::default()
            },
            first_sent: None,
        })
        .unwrap();
}

fn flow_run(name: &str) -> FlowRun {
    FlowRun {
        flow: name.to_owned(),
        query_id: "q".to_owned(),
        checkpoint_root: format!("file:///c/{name}"),
        start_slot: None,
        entry: EntryWrite::Written,
        checkpoint_enforced: true,
        sinks: BTreeMap::new(),
    }
}

fn deployed() -> PipelineCatalog {
    let mut catalog = PipelineCatalog::default();
    deploy(&mut catalog, 1);
    catalog
}

/// A request for a run of `p` that selects `refresh`; version, owner and status are the catalog's to fill in.
fn request(id: &str, refresh: &[&str]) -> RunRecord {
    RunRecord {
        run_id: id.to_owned(),
        pipeline_id: "p".to_owned(),
        version: 0,
        run_as: bob(),
        selections: Selections {
            refresh: refresh.iter().map(|ident| name(ident)).collect(),
            ..Selections::default()
        },
        ended_at: None,
        error: None,
        members: Vec::new(),
        ..finished()
    }
}

fn end(status: RunStatus) -> RunEnd {
    RunEnd {
        status,
        error: None,
        epoch: Some(4),
        at: 9,
    }
}

fn abandoned() -> RunError {
    RunError {
        class: "KRISHIV_PIPELINE_RUN_ABANDONED".to_owned(),
        sqlstate: None,
    }
}

fn change(
    catalog: &mut PipelineCatalog,
    caller: &OwnerIdentity,
    change: StateChange,
) -> Result<(), LifecycleRefused> {
    catalog.change_state("p", caller, change, |_, _| Vec::new(), 7)
}

/// A running run of a pipeline deployed in `session`'s catalog, held by its process.
pub(crate) fn run_in(session: &crate::Session, writer: Option<RunWriter>) -> RunRecord {
    let runtime = &session.state.runtime;
    runtime.catalog_store.change_pipelines(|catalog| {
        deploy(catalog, 1);
        let run = RunRecord {
            instance: runtime.pipeline_runs.instance.clone(),
            writer,
            ..request("r1", &[])
        };
        catalog.queue_run(run, 100, |_| false).unwrap();
        catalog.start_run("p", "r1", 5).unwrap().unwrap()
    })
}

/// The run of [`run_in`] as the catalog has it now.
pub(crate) fn run_now(session: &crate::Session) -> RunRecord {
    let store = &session.state.runtime.catalog_store;
    store.pipelines(|catalog| catalog.run("p", "r1").unwrap().clone())
}

/// Ends the run of [`run_in`] as its process does.
pub(crate) fn finish_in(session: &crate::Session, status: RunStatus) {
    let runtime = &session.state.runtime;
    runtime.catalog_store.change_pipelines(|catalog| {
        let work = &runtime.pipeline_runs.work;
        work.finish(catalog, "p", "r1", end(status));
    });
}

/// Closes the run of [`run_in`] as another process does.
pub(crate) fn abandon_in(session: &crate::Session) {
    let runtime = &session.state.runtime;
    let instance = &runtime.pipeline_runs.instance;
    let closed = runtime.catalog_store.change_pipelines(|catalog| {
        catalog.abandon_runs(instance, |_, _| abandoned(), |_, _| BTreeSet::new(), 9)
    });
    assert_eq!(closed, 1);
}

fn status(catalog: &PipelineCatalog, id: &str) -> RunStatus {
    catalog.run("p", id).unwrap().status
}

/// Queues and starts run `id`.
fn running(catalog: &mut PipelineCatalog, id: &str) -> RunRecord {
    catalog.queue_run(request(id, &[]), 100, |_| false).unwrap();
    catalog.start_run("p", id, 5).unwrap().unwrap()
}

#[test]
fn a_run_takes_the_version_and_owner_of_its_start() {
    let mut catalog = deployed();
    assert_eq!(
        catalog
            .queue_run(request("r1", &[]), 100, |_| false)
            .unwrap(),
        "r1"
    );
    let queued = catalog.run("p", "r1").unwrap();
    assert_eq!(
        (queued.status, queued.version, &queued.run_as),
        (RunStatus::Queued, 1, &ann())
    );
    deploy(&mut catalog, 2);
    let run = catalog.start_run("p", "r1", 5).unwrap().unwrap();
    assert_eq!(
        (run.status, run.version, run.started_at),
        (RunStatus::Running, 2, 5)
    );
    // A run starts once.
    assert_eq!(catalog.start_run("p", "r1", 6), Ok(None));
}

#[test]
fn a_second_trigger_joins_the_waiting_run_and_not_the_running_one() {
    let mut catalog = deployed();
    running(&mut catalog, "r1");
    assert_eq!(
        catalog
            .queue_run(request("r2", &["c.s.a"]), 100, |_| false)
            .unwrap(),
        "r2"
    );
    assert_eq!(
        catalog
            .queue_run(request("r3", &["c.s.b"]), 100, |_| false)
            .unwrap(),
        "r2"
    );
    assert!(catalog.run("p", "r3").is_none());
    let waiting = &catalog.run("p", "r2").unwrap().selections;
    assert_eq!(
        waiting.refresh,
        BTreeSet::from([name("c.s.a"), name("c.s.b")])
    );
}

#[test]
fn joined_selections_do_the_work_of_both() {
    let members = BTreeSet::from([name("a"), name("b")]);
    let some = |refresh: &[&str], full: &[&str]| Selections {
        refresh: refresh.iter().map(|ident| name(ident)).collect(),
        full_refresh: full.iter().map(|ident| name(ident)).collect(),
        full_refresh_all: false,
    };
    let every = Selections::default();
    let all_full = Selections {
        full_refresh_all: true,
        ..Selections::default()
    };
    for (one, other, expected) in [
        (&every, &every, every.clone()),
        (&every, &some(&["a"], &[]), some(&["a", "b"], &[])),
        // A full refresh of a member covers its plain refresh.
        (&every, &some(&[], &["a"]), some(&["b"], &["a"])),
        (
            &some(&["a"], &[]),
            &some(&["b"], &["a"]),
            some(&["b"], &["a"]),
        ),
        (&some(&["a"], &["b"]), &all_full, all_full.clone()),
    ] {
        assert_eq!(joined(one, other, &members), expected);
        assert_eq!(joined(other, one, &members), expected);
    }
}

#[test]
fn a_run_ends_once() {
    let mut catalog = deployed();
    let run = running(&mut catalog, "r1");
    assert!(catalog.run_may_continue(&run));
    let outcome = finished().members[0].clone();
    catalog.record_member("p", "r1", outcome.clone());
    assert!(catalog.finish_run("p", "r1", end(RunStatus::Succeeded)));
    assert!(!catalog.finish_run("p", "r1", end(RunStatus::Failed)));
    // A late member outcome does not change an ended run.
    catalog.record_member("p", "r1", outcome);
    let ended = catalog.run("p", "r1").unwrap();
    assert_eq!(
        (
            ended.status,
            ended.epoch,
            ended.ended_at,
            ended.members.len()
        ),
        (RunStatus::Succeeded, Some(4), Some(9), 1)
    );
    assert!(!catalog.run_may_continue(&run));
}

#[test]
fn history_drops_the_oldest_ended_runs_and_never_an_open_one() {
    let mut catalog = deployed();
    running(&mut catalog, "open");
    for id in ["r1", "r2", "r3"] {
        running(&mut catalog, id);
        catalog.finish_run("p", id, end(RunStatus::Succeeded));
    }
    catalog.queue_run(request("r4", &[]), 2, |_| false).unwrap();
    let kept: Vec<_> = catalog.runs_of("p").iter().map(|run| &run.run_id).collect();
    assert_eq!(kept, ["open", "r4"]);
}

#[test]
fn history_keeps_the_newest_run_of_each_flow() {
    let mut catalog = deployed();
    for (id, flows) in [
        ("both", &["f", "g"][..]),
        ("f only", &["f"]),
        ("f again", &["f"]),
        ("none", &[]),
    ] {
        catalog.queue_run(request(id, &[]), 100, |_| false).unwrap();
        let run = catalog.run_mut("p", id).unwrap();
        run.flows = flows.iter().map(|name| flow_run(name)).collect();
        catalog.start_run("p", id, 5).unwrap().unwrap();
        catalog.finish_run("p", id, end(RunStatus::Succeeded));
    }
    catalog.queue_run(request("r", &[]), 1, |_| false).unwrap();
    let kept: Vec<_> = catalog.runs_of("p").iter().map(|run| &run.run_id).collect();
    // `both` is the newest run of `g`, `f again` that of `f`.
    assert_eq!(kept, ["both", "f again", "r"]);
}

#[test]
fn only_the_open_runs_of_a_gone_instance_are_abandoned() {
    let mut catalog = deployed();
    running(&mut catalog, "ended");
    catalog.finish_run("p", "ended", end(RunStatus::Succeeded));
    running(&mut catalog, "left");
    catalog
        .queue_run(request("waits", &[]), 100, |_| false)
        .unwrap();
    let elsewhere = RunRecord {
        instance: "i-2".to_owned(),
        ..request("live", &[])
    };
    catalog.queue_run(elsewhere, 100, |_| false).unwrap();
    catalog.start_run("p", "live", 5).unwrap().unwrap();

    // What the running one may have refreshed and did not say; a name the pipeline does not have is left out.
    let [member, ..] = catalog.deployment("p", 1).unwrap().members.as_slice() else {
        panic!("the pipeline has a member");
    };
    let member = member.ident.clone();
    let reached = |_: &PipelineImage, run: &RunRecord| {
        assert_eq!(run.run_id, "left");
        BTreeSet::from([member.clone(), vec!["gone".to_owned()]])
    };
    let closed = catalog.abandon_runs("i-1", |_, _| abandoned(), reached, 8);
    assert_eq!(closed, 2);
    assert_eq!(catalog.out_of_step("p"), BTreeSet::from([member]));
    assert_eq!(status(&catalog, "waits"), RunStatus::Failed);
    let left = catalog.run("p", "left").unwrap();
    assert_eq!(
        (left.status, left.ended_at, &left.error),
        (RunStatus::Failed, Some(8), &Some(abandoned()))
    );
    assert_eq!(left.ended_by, Some(EndedBy::Abandoned));
    let ended_by = |id| catalog.run("p", id).unwrap().ended_by;
    assert_eq!(ended_by("ended"), Some(EndedBy::Run));
    assert_eq!(ended_by("live"), None);
    assert_eq!(status(&catalog, "ended"), RunStatus::Succeeded);
    assert_eq!(status(&catalog, "live"), RunStatus::Running);
}

#[test]
fn a_pause_refuses_new_runs_and_lets_the_running_one_finish() {
    let mut catalog = deployed();
    let run = running(&mut catalog, "r1");
    catalog
        .queue_run(request("r2", &[]), 100, |_| false)
        .unwrap();
    change(&mut catalog, &ann(), StateChange::Pause).unwrap();
    let paused = LifecycleRefused::NotActive(PipelineState::Paused);
    assert!(catalog.run_may_continue(&run));
    assert_eq!(
        catalog.queue_run(request("r3", &[]), 100, |_| false),
        Err(paused.clone())
    );
    assert_eq!(catalog.start_run("p", "r2", 6), Err(paused));
    assert_eq!(status(&catalog, "r2"), RunStatus::Cancelled);
    change(&mut catalog, &ann(), StateChange::Resume).unwrap();
    assert!(
        catalog
            .queue_run(request("r4", &[]), 100, |_| false)
            .is_ok()
    );
}

#[test]
fn a_stop_cancels_the_waiting_run_and_ends_the_running_one() {
    let mut catalog = deployed();
    let run = running(&mut catalog, "r1");
    catalog
        .queue_run(request("r2", &[]), 100, |_| false)
        .unwrap();
    change(&mut catalog, &ann(), StateChange::Stop).unwrap();
    assert!(!catalog.run_may_continue(&run));
    assert_eq!(status(&catalog, "r1"), RunStatus::Running);
    assert_eq!(catalog.run("p", "r2").unwrap().ended_at, Some(7));
    assert_eq!(status(&catalog, "r2"), RunStatus::Cancelled);
    // A pause does not loosen a stop.
    change(&mut catalog, &ann(), StateChange::Pause).unwrap();
    assert_eq!(catalog.row("p").unwrap().state, PipelineState::Stopped);
}

#[test]
fn after_a_transfer_only_the_new_owner_resumes() {
    let mut catalog = deployed();
    let run = running(&mut catalog, "r1");
    let row = catalog.row_mut("p");
    row.owner = bob();
    row.awaiting_owner = Some(bob());
    assert!(!catalog.run_may_continue(&run));
    assert_eq!(
        catalog.queue_run(request("r2", &[]), 100, |_| false),
        Err(LifecycleRefused::AwaitingOwner)
    );
    assert_eq!(
        change(&mut catalog, &ann(), StateChange::Resume),
        Err(LifecycleRefused::AwaitingOwner)
    );
    let foreign = catalog.change_state(
        "p",
        &bob(),
        StateChange::Resume,
        |_, _| vec![name("c.s.a")],
        7,
    );
    assert_eq!(
        foreign,
        Err(LifecycleRefused::ForeignCode(vec![name("c.s.a")]))
    );
    assert_eq!(catalog.row("p").unwrap().awaiting_owner, Some(bob()));
    change(&mut catalog, &bob(), StateChange::Resume).unwrap();
    assert_eq!(catalog.row("p").unwrap().awaiting_owner, None);
    catalog
        .queue_run(request("r2", &[]), 100, |_| false)
        .unwrap();
    assert_eq!(catalog.run("p", "r2").unwrap().run_as, bob());
}

#[test]
fn a_deploy_keeps_the_version_a_run_reads() {
    let mut catalog = deployed();
    running(&mut catalog, "r1");
    deploy(&mut catalog, 2);
    assert_eq!(catalog.versions("p").collect::<Vec<_>>(), [1, 2]);
    catalog.finish_run("p", "r1", end(RunStatus::Succeeded));
    deploy(&mut catalog, 3);
    assert_eq!(catalog.versions("p").collect::<Vec<_>>(), [3]);
}

#[test]
fn a_member_keeps_the_version_of_its_last_refresh() {
    let mut catalog = deployed();
    let def = DefFp {
        version: 1,
        plan_fp: Fp128([0; 16]),
        key_fp: Fp128([0; 16]),
    };
    assert!(catalog.refreshed_versions("p").is_empty());
    catalog.mark_refreshed("p", &name("c.s.a"), 1, def);
    catalog.mark_refreshed("p", &name("c.s.a"), 2, def);
    assert_eq!(
        catalog.refreshed_versions("p"),
        BTreeMap::from([(name("c.s.a"), 2)])
    );
}

#[test]
fn an_unknown_pipeline_is_not_found() {
    let mut catalog = PipelineCatalog::default();
    assert_eq!(
        catalog.queue_run(request("r1", &[]), 100, |_| false),
        Err(LifecycleRefused::NotFound)
    );
    assert_eq!(
        catalog.start_run("p", "r1", 5),
        Err(LifecycleRefused::NotFound)
    );
    assert_eq!(
        change(&mut catalog, &ann(), StateChange::Pause),
        Err(LifecycleRefused::NotFound)
    );
}

/// A request for a run of `p` by the writer `token` in the request `request_id`.
pub(crate) fn written(id: &str, token: u64, request_id: &str) -> RunRecord {
    RunRecord {
        writer: Some(RunWriter {
            token,
            scope: "p".to_owned(),
            request_id: request_id.to_owned(),
        }),
        ..request(id, &[])
    }
}

#[test]
fn a_repeated_request_gets_its_run_in_every_state() {
    let mut catalog = deployed();
    let queue = |catalog: &mut PipelineCatalog, run| catalog.queue_run(run, 100, |_| false);
    assert_eq!(queue(&mut catalog, written("r1", 1, "q1")).unwrap(), "r1");
    assert_eq!(queue(&mut catalog, written("r2", 1, "q1")).unwrap(), "r1");
    catalog.start_run("p", "r1", 5).unwrap().unwrap();
    assert_eq!(queue(&mut catalog, written("r3", 1, "q1")).unwrap(), "r1");
    catalog.finish_run("p", "r1", end(RunStatus::Succeeded));
    assert_eq!(queue(&mut catalog, written("r4", 1, "q1")).unwrap(), "r1");
    assert_eq!(status(&catalog, "r1"), RunStatus::Succeeded);
    assert_eq!(catalog.runs_of("p").len(), 1, "a repeat records nothing");

    // Another token is another start, whatever became of the first one.
    let refused = queue(&mut catalog, written("r5", 2, "q1")).unwrap_err();
    assert!(
        matches!(&refused, LifecycleRefused::RequestInUse(id) if id == "q1"),
        "{refused:?}"
    );
    assert_eq!(catalog.runs_of("p").len(), 1);
}

#[test]
fn the_request_of_a_dropped_run_starts_no_other() {
    let mut catalog = deployed();
    let run = |catalog: &mut PipelineCatalog, index: usize| {
        let (id, request_id) = (format!("r{index}"), format!("q{index}"));
        let queued = catalog.queue_run(written(&id, 1, &request_id), 1, |_| false);
        catalog.start_run("p", &id, 5).unwrap().unwrap();
        catalog.finish_run("p", &id, end(RunStatus::Succeeded));
        queued.unwrap()
    };
    for index in 0..=MAX_DROPPED_REQUESTS {
        run(&mut catalog, index);
    }
    let refused = catalog.queue_run(written("again", 1, "q0"), 1, |_| false);
    assert!(
        matches!(&refused, Err(LifecycleRefused::RequestExpired(id)) if id == "q0"),
        "{refused:?}"
    );
    assert_eq!(catalog.runs_of("p").len(), 1);

    // Only so many are kept: the oldest is forgotten first.
    run(&mut catalog, MAX_DROPPED_REQUESTS + 1);
    let dropped = catalog.image("p").unwrap().dropped_requests;
    assert_eq!(dropped.len(), MAX_DROPPED_REQUESTS);
    assert!(!dropped.contains(&"q0".to_owned()));
    // And it is known how many were forgotten; the run still in the history has its id there.
    let all = MAX_DROPPED_REQUESTS as u64 + 1;
    assert_eq!(catalog.requests_dropped("p"), (all, 1));
    assert_eq!(catalog.requests_dropped("other"), (0, 0));
}

#[test]
fn runs_of_different_writers_do_not_join() {
    let mut catalog = deployed();
    let mut queue = |run| catalog.queue_run(run, 100, |_| true).unwrap();
    assert_eq!(queue(written("r1", 1, "q1")), "r1");
    assert_eq!(queue(written("r2", 1, "q2")), "r2");
    assert_eq!(queue(written("r3", 2, "q3")), "r3");
    assert_eq!(queue(request("r4", &[])), "r4");
    assert_eq!(queue(request("r5", &[])), "r4", "neither names a writer");
}

#[test]
fn a_flow_replaces_what_its_run_said_of_it_before() {
    let mut catalog = deployed();
    running(&mut catalog, "r1");
    let flow = |name: &str, slot| FlowRun {
        flow: name.to_owned(),
        query_id: "q".to_owned(),
        checkpoint_root: "file:///c".to_owned(),
        start_slot: slot,
        entry: EntryWrite::Unknown,
        checkpoint_enforced: false,
        sinks: BTreeMap::new(),
    };
    assert!(catalog.record_flow("p", "r1", flow("a", None)));
    assert!(catalog.record_flow("p", "r1", flow("b", None)));
    assert!(catalog.record_flow("p", "r1", flow("a", Some(3))));
    let run = catalog.run("p", "r1").unwrap();
    assert_eq!(run.flows, [flow("a", Some(3)), flow("b", None)]);

    // A closed run keeps the news of its flow, and says that the flow must not go on.
    catalog.finish_run("p", "r1", end(RunStatus::Cancelled));
    assert!(!catalog.record_flow("p", "r1", flow("b", Some(4))));
    let run = catalog.run("p", "r1").unwrap();
    assert_eq!(run.flows[1].start_slot, Some(4));
    assert!(!catalog.record_flow("p", "unknown", flow("a", None)));
}

/// A continuous run ends only when it is told to, so a newer writer's run would wait for it for ever.
#[test]
fn a_continuous_run_makes_way_for_a_waiting_run_with_a_newer_writer_only() {
    let mut catalog = PipelineCatalog::default();
    deploy(&mut catalog, 1);
    let old = RunRecord {
        continuous: true,
        ..written("r1", 2, "q1")
    };
    catalog.queue_run(old, 100, |_| false).unwrap();
    let old = catalog.start_run("p", "r1", 5).unwrap().unwrap();
    let triggered = RunRecord {
        continuous: false,
        ..old.clone()
    };
    for (waiting, goes_on) in [
        (request("r2", &[]), true),
        (written("r3", 1, "q3"), true),
        (written("r4", 3, "q4"), false),
    ] {
        catalog.queue_run(waiting, 100, |_| false).unwrap();
        assert_eq!(catalog.run_may_continue(&old), goes_on);
        assert!(catalog.run_may_continue(&triggered), "it ends by itself");
    }
}

#[test]
fn a_continuous_request_does_not_join_a_waiting_triggered_run() {
    let mut catalog = PipelineCatalog::default();
    deploy(&mut catalog, 1);
    let mut queue = |id: &str, continuous| {
        let run = RunRecord {
            continuous,
            ..request(id, &[])
        };
        catalog.queue_run(run, 100, |_| false).unwrap()
    };
    assert_eq!(queue("r1", false), "r1");
    assert_eq!(queue("r2", true), "r2");
    assert_eq!(queue("r3", true), "r2");
}

#[test]
fn the_newest_record_of_a_flow_is_the_one_of_the_newest_run_that_came_to_it() {
    let mut catalog = PipelineCatalog::default();
    deploy(&mut catalog, 1);
    let flow = |name: &str, root: &str| FlowRun {
        flow: name.to_owned(),
        query_id: "q".to_owned(),
        checkpoint_root: root.to_owned(),
        start_slot: None,
        entry: EntryWrite::NotWritten,
        checkpoint_enforced: false,
        sinks: BTreeMap::new(),
    };
    for (id, names) in [("r1", vec!["f", "g"]), ("r2", vec!["f"])] {
        catalog.queue_run(request(id, &[]), 100, |_| false).unwrap();
        catalog.start_run("p", id, 5).unwrap().unwrap();
        for name in names {
            assert!(catalog.record_flow("p", id, flow(name, id)));
        }
        catalog.finish_run("p", id, end(RunStatus::Succeeded));
    }
    let root = |name: &str| Some(catalog.newest_flow("p", name)?.checkpoint_root.clone());
    assert_eq!(root("f").as_deref(), Some("r2"));
    assert_eq!(root("g").as_deref(), Some("r1"));
    assert_eq!(root("h"), None);
}

#[test]
fn a_queued_run_keeps_the_graph_its_request_deployed() {
    let mut catalog = deployed();
    let start = written("r1", 1, "q1");
    let names = |writer| DeployNames {
        deploy_id: None,
        writer,
    };
    catalog.record_unchanged_deploy("p", &names(start.writer.clone()), 1);
    catalog.queue_run(start, 100, |_| false).unwrap();
    catalog
        .queue_run(written("r2", 1, "q2"), 100, |_| false)
        .unwrap();
    // As many later deploys as the catalog remembers: the one of the waiting run stays.
    for index in 0..=MAX_UNCHANGED_DEPLOY_IDS {
        let later = written("none", 1, &format!("later{index}")).writer;
        catalog.record_unchanged_deploy("p", &names(later), 1);
    }
    assert_eq!(
        catalog.image("p").unwrap().unchanged_deploys.len(),
        MAX_UNCHANGED_DEPLOY_IDS + 1
    );
    deploy(&mut catalog, 2);
    assert_eq!(
        catalog.start_run("p", "r1", 5),
        Err(LifecycleRefused::Redeployed(2))
    );
    assert_eq!(status(&catalog, "r1"), RunStatus::Cancelled);
    assert_eq!(catalog.start_run("p", "r1", 6), Ok(None));
    // A start that deployed no graph runs the current one.
    assert_eq!(catalog.start_run("p", "r2", 7).unwrap().unwrap().version, 2);
}

/// The unchanged deploys named `names`, each with a deploy id and the writer of a request of that name.
fn unchanged(catalog: &mut PipelineCatalog, names: impl Iterator<Item = String>) {
    for name in names {
        let names = DeployNames {
            deploy_id: Some(format!("d-{name}")),
            writer: written("none", 1, &name).writer,
        };
        catalog.record_unchanged_deploy("p", &names, 1);
    }
}

fn knows_deploy(catalog: &PipelineCatalog, name: &str) -> bool {
    let names = DeployNames {
        deploy_id: Some(format!("d-{name}")),
        writer: None,
    };
    catalog.version_of_deploy("p", &names).is_some()
}

#[test]
fn a_waiting_start_takes_no_place_of_a_newer_deploy_id() {
    let mut catalog = deployed();
    unchanged(
        &mut catalog,
        ["waits", "next"].map(str::to_owned).into_iter(),
    );
    catalog
        .queue_run(written("r1", 1, "waits"), 100, |_| false)
        .unwrap();
    let later = |from, to| (from..to).map(|index| format!("later{index}"));
    unchanged(&mut catalog, later(0, MAX_UNCHANGED_DEPLOY_IDS - 1));
    assert!(knows_deploy(&catalog, "next"), "one of the newest");
    unchanged(
        &mut catalog,
        later(MAX_UNCHANGED_DEPLOY_IDS, MAX_UNCHANGED_DEPLOY_IDS + 1),
    );
    assert!(!knows_deploy(&catalog, "next"));
    assert!(knows_deploy(&catalog, "waits"));

    // Once its run started, its entry goes like any other.
    catalog.start_run("p", "r1", 5).unwrap().unwrap();
    unchanged(&mut catalog, ["last".to_owned()].into_iter());
    assert!(!knows_deploy(&catalog, "waits"));
    assert_eq!(
        catalog.image("p").unwrap().unchanged_deploys.len(),
        MAX_UNCHANGED_DEPLOY_IDS
    );
}

#[test]
fn a_new_start_is_queued_when_every_remembered_one_waits() {
    let mut catalog = deployed();
    for index in 0..=MAX_UNCHANGED_DEPLOY_IDS {
        let name = format!("q{index}");
        unchanged(&mut catalog, [name.clone()].into_iter());
        let run = written(&format!("r{index}"), 1, &name);
        let queued = catalog.queue_run(run, 10, |_| false);
        assert_eq!(queued, Ok(format!("r{index}")));
    }
    assert!(knows_deploy(&catalog, "q0"));
}

#[test]
fn starts_without_a_deploy_id_take_no_place_of_one() {
    let mut catalog = deployed();
    unchanged(&mut catalog, ["first".to_owned()].into_iter());
    for index in 0..=MAX_UNCHANGED_DEPLOY_IDS {
        let start = DeployNames {
            deploy_id: None,
            writer: written("none", 1, &format!("start{index}")).writer,
        };
        catalog.record_unchanged_deploy("p", &start, 1);
    }
    assert!(knows_deploy(&catalog, "first"), "no later deploy id");
    assert_eq!(
        catalog.image("p").unwrap().unchanged_deploys.len(),
        MAX_UNCHANGED_DEPLOY_IDS + 1,
        "the starts have a limit of their own"
    );
}

#[test]
fn a_forgotten_request_is_counted_once() {
    let mut catalog = deployed();
    let starts = 2 * MAX_UNCHANGED_DEPLOY_IDS;
    for index in 0..=starts {
        let name = format!("q{index}");
        unchanged(&mut catalog, [name.clone()].into_iter());
        let run = written(&format!("r{index}"), 1, &name);
        catalog.queue_run(run, 1, |_| false).unwrap();
    }
    for index in 0..=starts {
        let id = format!("r{index}");
        catalog.start_run("p", &id, 5).unwrap().unwrap();
        catalog.finish_run("p", &id, end(RunStatus::Succeeded));
    }
    // One write drops all the runs, and forgets the requests over the limit.
    catalog
        .queue_run(request("plain", &[]), 1, |_| false)
        .unwrap();
    let all = starts as u64 + 1;
    let forgotten = all - MAX_DROPPED_REQUESTS as u64;
    assert_eq!(catalog.requests_dropped("p"), (all, forgotten));
    // The deploy of the oldest is remembered, so its request is still known as used.
    let again = catalog.queue_run(written("again", 1, "q0"), 1, |_| false);
    assert_eq!(
        again,
        Err(LifecycleRefused::RequestExpired("q0".to_owned()))
    );

    // The next start gives up the deploys of the ended runs. Their requests are forgotten already, so it is not late.
    let first = FirstSent::default();
    let fresh = written("fresh", 1, "fresh");
    let writer = fresh.writer.unwrap();
    assert_eq!(catalog.run_of_start("p", &writer, Some(&first)), Ok(None));
    unchanged(&mut catalog, ["fresh".to_owned()].into_iter());
    assert_eq!(catalog.requests_dropped("p"), (all, forgotten));
    assert_eq!(catalog.run_of_start("p", &writer, Some(&first)), Ok(None));
    assert!(!knows_deploy(&catalog, "q0"));
    assert_eq!(
        catalog.image("p").unwrap().forgotten_but_named.len(),
        0,
        "no deploy names them"
    );
}

#[test]
fn a_start_first_sent_after_its_request_was_dropped_stays_refused() {
    for deployed_by_start in [false, true] {
        let mut catalog = deployed();
        let run = |catalog: &mut PipelineCatalog, index: usize| {
            let id = format!("r{index}");
            let start = written(&id, 1, &format!("q{index}"));
            catalog.queue_run(start, 1, |_| false).unwrap();
            catalog.start_run("p", &id, 5).unwrap().unwrap();
            catalog.finish_run("p", &id, end(RunStatus::Succeeded));
        };
        if deployed_by_start {
            unchanged(&mut catalog, ["q0".to_owned()].into_iter());
        }
        run(&mut catalog, 0);
        run(&mut catalog, 1);
        let writer = written("again", 1, "q0").writer.unwrap();
        let first = FirstSent::default();
        let expired = Err(LifecycleRefused::RequestExpired("q0".to_owned()));
        assert_eq!(catalog.run_of_start("p", &writer, Some(&first)), expired);

        // Its request is forgotten, and then the deploy that names it is too.
        for index in 2..=MAX_DROPPED_REQUESTS + 1 {
            run(&mut catalog, index);
        }
        let later = (0..MAX_UNCHANGED_DEPLOY_IDS).map(|index| format!("later{index}"));
        unchanged(&mut catalog, later);
        assert!(!knows_deploy(&catalog, "q0"));
        assert_eq!(catalog.requests_dropped("p").1, 1);
        assert_eq!(catalog.run_of_request("p", &writer), Ok(None));
        assert_eq!(catalog.run_of_start("p", &writer, Some(&first)), expired);
    }
}

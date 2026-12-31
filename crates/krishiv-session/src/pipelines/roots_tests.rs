// SPDX-License-Identifier: Apache-2.0
//! Tests of the checkpoint roots of a pipeline's flows: which run's record counts, and what each log's head says.

use super::super::run_record::EntryWrite;
use super::super::run_record::tests::finished;
use super::*;

fn flow(name: &str, root: &str) -> FlowRun {
    FlowRun {
        flow: name.to_owned(),
        query_id: "q".to_owned(),
        checkpoint_root: root.to_owned(),
        start_slot: None,
        entry: EntryWrite::Written,
        checkpoint_enforced: true,
        sinks: std::collections::BTreeMap::new(),
    }
}

#[test]
fn each_flow_is_told_from_the_newest_run_that_started_it() {
    let run = |id: &str, flows: Vec<FlowRun>| StoredRun {
        run_id: id.to_owned(),
        flows,
        ..finished()
    };
    // Oldest first; `b` is not in the newest run, and the last run started nothing.
    let runs = [
        run("r1", vec![flow("b", "/b1"), flow("a", "/a1")]),
        run("r2", vec![flow("a", "/a2")]),
        run("r3", Vec::new()),
    ];
    let newest: Vec<_> = newest_flows(&runs)
        .into_iter()
        .map(|(id, flow)| (id, flow.flow, flow.checkpoint_root))
        .collect();
    let row = |id: &str, flow: &str, root: &str| (id.to_owned(), flow.to_owned(), root.to_owned());
    assert_eq!(newest, [row("r2", "a", "/a2"), row("r1", "b", "/b1")]);
}

#[cfg(feature = "streaming")]
mod heads {
    use std::path::Path;

    use krishiv_stream::CheckpointLog;
    use krishiv_stream::recovery::operator::{fence, seal};

    use super::super::super::flow_start::FlowStart;
    use super::super::super::store::runs::tests::{finish_in, run_in, run_now};
    use super::super::super::{RunStatus, RunWriter};
    use super::*;

    fn location(dir: &Path) -> String {
        format!("file://{}/c", dir.display())
    }

    fn log(session: &Session, dir: &Path) -> CheckpointLog {
        super::super::log::open(session, &location(dir), &session.query_env()).unwrap()
    }

    /// A session whose pipeline `p` has an ended run that recorded the flow `f` at [`location`].
    async fn recorded(dir: &Path) -> Session {
        let session = Session::new().unwrap();
        let writer = RunWriter {
            token: 2,
            scope: "p".to_owned(),
            request_id: "q1".to_owned(),
        };
        run_in(&session, Some(writer));
        let start = FlowStart::new(&session, &run_now(&session), "f".to_owned()).unwrap();
        let flow = start
            .begin("query".to_owned(), location(dir))
            .await
            .unwrap();
        flow.ended();
        finish_in(&session, RunStatus::Succeeded);
        session
    }

    async fn root(session: &Session) -> RootState {
        let key = PipelineKey::Id("p".to_owned());
        let mut roots = session.pipelines().roots(&key).await.unwrap();
        assert_eq!(roots.len(), 1);
        roots.remove(0)
    }

    #[tokio::test]
    async fn a_root_tells_the_newest_slot_the_highest_token_and_the_seal() {
        let dir = tempfile::tempdir().unwrap();
        let session = recorded(dir.path()).await;
        let empty = RootState {
            flow: "f".to_owned(),
            query_id: "query".to_owned(),
            checkpoint_root: location(dir.path()),
            run_id: "r1".to_owned(),
            enforced: false,
            newest_slot: None,
            max_token: None,
            sealed: Some(false),
            error_class: None,
        };
        assert_eq!(root(&session).await, empty);
        assert!(!dir.path().join("c").exists(), "a read makes no folder");

        let log = log(&session, dir.path());
        let fenced = fence(&log, 5, None).await.unwrap();
        let after_fence = RootState {
            newest_slot: Some(fenced.slot),
            max_token: Some(5),
            ..empty
        };
        assert_eq!(root(&session).await, after_fence);

        let sealed = seal(&log, 7, None).await.unwrap();
        assert!(sealed.slot > fenced.slot);
        let after_seal = RootState {
            newest_slot: Some(sealed.slot),
            max_token: Some(7),
            sealed: Some(true),
            ..after_fence
        };
        assert_eq!(root(&session).await, after_seal);
    }

    /// A damaged newest entry is not passed over for the one below it, whose token could be lower.
    #[tokio::test]
    async fn an_unreadable_newest_entry_is_listed_with_its_error() {
        let dir = tempfile::tempdir().unwrap();
        let session = recorded(dir.path()).await;
        let log = log(&session, dir.path());
        fence(&log, 5, None).await.unwrap();
        let newest = fence(&log, 6, None).await.unwrap().slot;
        let entry = krishiv_stream::log_entry::entry_path(newest);
        std::fs::write(dir.path().join("c").join(entry), b"not an entry").unwrap();

        let root = root(&session).await;
        assert_eq!(root.newest_slot, Some(newest));
        assert_eq!((root.max_token, root.sealed), (None, None));
        assert!(root.error_class.is_some());
    }
}

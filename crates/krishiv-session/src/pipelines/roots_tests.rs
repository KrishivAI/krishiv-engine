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
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use krishiv_plan::analyzer::AllowAll;
    use krishiv_stream::checkpoint_root::CheckpointRoot;
    use krishiv_stream::recovery::{fence, seal};
    use krishiv_stream::{CheckpointLog, WriterId};
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    use super::super::super::flow_start::FlowStart;
    use super::super::super::store::runs::tests::{finish_in, run_in, run_now};
    use super::super::super::{RunStatus, RunWriter};
    use super::super::log::{Limits, heads};
    use super::*;
    use crate::PathPrefixPolicy;

    fn location(dir: &Path) -> String {
        format!("file://{}/c", dir.display())
    }

    async fn log(session: &Session, dir: &Path) -> CheckpointLog {
        super::super::log::open(session, &location(dir), &session.query_env())
            .await
            .unwrap()
    }

    /// A session whose pipeline `p` has an ended run that recorded the flow `f` at [`location`].
    async fn recorded(dir: &Path) -> Session {
        recorded_in(Session::new().unwrap(), &location(dir)).await
    }

    /// `session` with that run, which recorded the checkpoint `root`.
    async fn recorded_in(session: Session, root: &str) -> Session {
        let writer = RunWriter {
            token: 2,
            scope: "p".to_owned(),
            request_id: "q1".to_owned(),
        };
        run_in(&session, Some(writer));
        let start = FlowStart::new(&session, &run_now(&session), "f".to_owned()).unwrap();
        let flow = start
            .begin("query".to_owned(), root.to_owned())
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

        let log = log(&session, dir.path()).await;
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
        let log = log(&session, dir.path()).await;
        fence(&log, 5, None).await.unwrap();
        let newest = fence(&log, 6, None).await.unwrap().slot;
        let entry = krishiv_stream::log_entry::entry_path(newest);
        std::fs::write(dir.path().join("c").join(entry), b"not an entry").unwrap();

        let root = root(&session).await;
        assert_eq!(root.newest_slot, Some(newest));
        assert_eq!((root.max_token, root.sealed), (None, None));
        assert!(root.error_class.is_some());
    }

    /// The checkpoint is where a run put it. Whether its caller may read there is the policy's to say.
    #[tokio::test]
    async fn a_root_the_policy_does_not_allow_is_listed_with_the_refusal() {
        let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let none = PathPrefixPolicy::new::<&Path>([], Arc::new(AllowAll)).unwrap();
        let of = |root: &Path| PathPrefixPolicy::new([root], Arc::new(AllowAll)).unwrap();
        let objects = none
            .clone()
            .with_object_prefixes(["s3://bucket/in"])
            .unwrap();
        let local = location(dir.path());
        let mut refused = vec![(none, local.as_str()), (of(other.path()), local.as_str())];
        // A build without `cloud` refuses an object store before the policy is asked.
        if cfg!(feature = "cloud") {
            refused.push((objects, "s3://bucket/out/c"));
        }
        for (policy, at) in refused {
            let session = Session::builder().access_policy(Arc::new(policy));
            let session = recorded_in(session.build().unwrap(), at).await;
            let root = root(&session).await;
            assert_eq!(
                root.error_class.as_deref(),
                Some("KRISHIV_INSUFFICIENT_PERMISSIONS"),
                "{at}"
            );
            assert_eq!((root.newest_slot, root.sealed), (None, None), "{at}");
            assert_eq!(root.checkpoint_root, at);
        }
        let session = Session::builder().access_policy(Arc::new(of(dir.path())));
        let session = recorded_in(session.build().unwrap(), &local).await;
        let root = root(&session).await;
        assert_eq!((root.error_class, root.sealed), (None, Some(false)));
    }

    #[tokio::test]
    async fn a_token_that_does_not_fit_the_answer_is_an_error_and_no_other_number() {
        let highest = i64::MAX.unsigned_abs();
        let dir = tempfile::tempdir().unwrap();
        let session = recorded(dir.path()).await;
        let log = log(&session, dir.path()).await;
        fence(&log, highest, None).await.unwrap();
        let fits = root(&session).await;
        assert_eq!((fits.max_token, fits.error_class), (Some(highest), None));

        let newest = fence(&log, highest + 1, None).await.unwrap().slot;
        let above = root(&session).await;
        assert_eq!((above.newest_slot, above.max_token), (Some(newest), None));
        assert_eq!(
            above.error_class.as_deref(),
            Some("KRISHIV_PIPELINE_WRITER_INVALID.TOKEN_TOO_LARGE")
        );
    }

    /// The log of an empty store, whose answers take `wait`.
    fn slow(wait: Duration) -> (Arc<ThrottledStore<InMemory>>, CheckpointLog) {
        let config = ThrottleConfig {
            wait_get_per_call: wait,
            wait_list_per_call: wait,
            wait_list_with_delimiter_per_call: wait,
            ..ThrottleConfig::default()
        };
        let store = Arc::new(ThrottledStore::new(InMemory::new(), config));
        let root = CheckpointRoot::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "c".into());
        (store, CheckpointLog::new(root, WriterId::random()))
    }

    const HOUR: Duration = Duration::from_secs(3_600);

    #[tokio::test]
    async fn a_store_that_does_not_answer_fails_only_its_own_row() {
        let io = tokio::runtime::Handle::current();
        for (each, all) in [
            (Duration::from_millis(100), HOUR),
            (HOUR, Duration::from_millis(100)),
        ] {
            let logs = vec![
                ("slow".to_owned(), Ok(slow(HOUR).1)),
                ("quick".to_owned(), Ok(slow(Duration::ZERO).1)),
            ];
            let read = heads(&io, logs, Limits { each, all }).await.unwrap();
            let [late, quick] = read.as_slice() else {
                panic!("{read:?}");
            };
            let class = late.error.as_ref().map(|e| e.error_class().name());
            assert_eq!(class, Some("KRISHIV_PIPELINE_CHECKPOINT_TIMEOUT"));
            assert!(quick.error.is_none(), "{quick:?}");
            assert_eq!(quick.sealed, Some(false));
        }
    }

    /// A log that waited for its turn until the time was up is not asked, however quick its store is.
    #[tokio::test]
    async fn a_log_whose_turn_comes_too_late_is_a_timeout() {
        let io = tokio::runtime::Handle::current();
        let limits = Limits {
            each: HOUR,
            all: Duration::ZERO,
        };
        let logs = vec![("c".to_owned(), Ok(slow(Duration::ZERO).1))];
        let read = heads(&io, logs, limits).await.unwrap();
        let class = read[0].error.as_ref().map(|e| e.error_class().name());
        assert_eq!(class, Some("KRISHIV_PIPELINE_CHECKPOINT_TIMEOUT"));
        assert_eq!(read[0].sealed, None);
    }

    #[tokio::test]
    async fn a_timeout_keeps_the_newest_slot_that_was_found() {
        let io = tokio::runtime::Handle::current();
        let (store, log) = slow(Duration::ZERO);
        let newest = fence(&log, 5, None).await.unwrap().slot;
        // The listing answers, the entry does not.
        store.config_mut(|config| config.wait_get_per_call = HOUR);
        let limits = Limits {
            each: Duration::from_millis(500),
            all: HOUR,
        };
        let logs = vec![("c".to_owned(), Ok(log))];
        let read = heads(&io, logs, limits).await.unwrap();
        let class = read[0].error.as_ref().map(|e| e.error_class().name());
        assert_eq!(class, Some("KRISHIV_PIPELINE_CHECKPOINT_TIMEOUT"));
        assert_eq!(
            (read[0].newest_slot, read[0].max_token),
            (Some(newest), None)
        );
    }

    #[tokio::test]
    async fn a_dropped_call_stops_its_reads() {
        let io = tokio::runtime::Handle::current();
        let (store, log) = slow(HOUR);
        let limits = Limits {
            each: HOUR,
            all: HOUR,
        };
        let call = heads(&io, vec![("c".to_owned(), Ok(log))], limits);
        let dropped = tokio::time::timeout(Duration::from_millis(100), call).await;
        assert!(dropped.is_err());
        // The reads hold the store as long as they go on.
        let give_up = Instant::now() + Duration::from_secs(60);
        while Arc::strong_count(&store) > 1 {
            assert!(Instant::now() < give_up, "the reads go on");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

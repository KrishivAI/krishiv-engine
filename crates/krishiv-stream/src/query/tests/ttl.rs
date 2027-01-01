// SPDX-License-Identifier: Apache-2.0
//! A state TTL in whole runs: a deduplication that forgets a key and an aggregate that forgets a group, over restarts
//! and a replay, and what the checkpoint says about it (design S14, T2, T3 and T5).

use std::sync::atomic::AtomicI64;

use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use krishiv_exec::physical::{
    OperatorId, PhysNode, ProjectItemPlan, StreamDedupKey, StreamDedupKind, StreamDedupPlan,
};
use krishiv_plan::AttrId;
use krishiv_types::DataType;

use super::stateful::{Process, newest_manifest};
use super::*;
use crate::lower::tests::{counted, updating};
use crate::manifest::STATE_TTL_FEATURE;
use crate::plan_check::{Matching, OnDefinitionChange};
use crate::recovery::{FallBackFacts, StatePlan, StateStart};
use crate::ttl::{QueryTtl, StateTtl, TtlClock, TtlQuery};

const MINUTE_MS: i64 = 60_000;
const START_MS: i64 = 1_765_000_000_000;

const HOUR: StateTtl = StateTtl {
    duration_us: 3_600_000_000,
    clock: TtlClock::Processing,
};

/// A clock the test sets. A sleep moves it, so that no run waits.
struct Clock(AtomicI64);

impl Clock {
    fn at_minute(minute: i64) -> Self {
        Self(AtomicI64::new(START_MS + minute * MINUTE_MS))
    }
}

impl DriverEnv for Clock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn sleep_until(&self, at_ms: i64) -> BoxFuture<'_, ()> {
        self.0.fetch_max(at_ms, Ordering::SeqCst);
        tokio::task::yield_now().boxed()
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        Vec::new()
    }

    fn progress(&self, _progress: Progress) {}

    fn warn(&self, _message: &str) {}

    fn info(&self, _message: &str) {}
}

fn dedup() -> PhysNode {
    PhysNode::StreamDedup(StreamDedupPlan {
        operator_id: OperatorId(7),
        input: Box::new(leaf()),
        keys: vec![StreamDedupKey {
            column: 0,
            field: None,
            data_type: DataType::Long,
        }],
        time: None,
        kind: StreamDedupKind::Keys,
    })
}

/// The number of rows with each value, without the value.
fn counts() -> PhysNode {
    PhysNode::Project {
        input: Box::new(counted(leaf())),
        layout: vec![AttrId(0), AttrId(1)],
        items: vec![ProjectItemPlan::Column {
            index: 1,
            name: None,
        }],
        nullable: None,
        subqueries: Vec::new(),
    }
}

/// One query with its checkpoint, its state and what its sink got.
struct Stateful {
    root: PhysNode,
    query: Query,
    process: Process,
    calls: Arc<Calls>,
}

impl Stateful {
    fn over(root: PhysNode) -> Self {
        Self {
            root,
            query: Query::new(),
            process: Process::new(),
            calls: Arc::new(Calls::default()),
        }
    }

    /// Reads `values` in one `AvailableNow` run that starts at `minute` with the TTL of `confs`.
    async fn run(
        &self,
        minute: i64,
        values: &[i64],
        confs: &[(&str, &str)],
    ) -> Result<DriveEnd, KrishivError> {
        if !values.is_empty() {
            self.query.source.add(rows(values)).unwrap();
        }
        let mut run = (self.query).run(self.calls.sink(), StreamTrigger::AvailableNow);
        run.parallelism = 1;
        run.key_group_ranges = 1;
        run.start.state_backends = self.process.state.names();
        let source: Arc<dyn StreamSource> = Arc::<MemorySource>::clone(&self.query.source);
        run.lowered = updating(self.root.clone(), source, vec![0]).unwrap();

        let mut config = Config::default();
        for (key, value) in confs {
            config.set(key, value).unwrap();
        }
        // The source has no watermark and no event time; the event clock is only tried in a restart, which must be
        // refused for the checkpoint's clock.
        let facts = TtlQuery {
            has_watermark: true,
            ..TtlQuery::default()
        };
        let mut operators = run.lowered.ttl_operators();
        for op in &mut operators {
            op.event_time = true;
        }
        let ttl = QueryTtl::new(&config, facts, operators)?;
        let plan = StatePlan {
            query: QueryId(7),
            operators: run.lowered.stateful(),
            matching: Matching::Ordinal,
            schema_check: true,
            on_definition_change: OnDefinitionChange::Spark,
            partitions: 1,
            fall_back: FallBackFacts::default(),
            sources: Vec::new(),
            ttl: Some(ttl),
        };
        let checks = StateStart::new(
            self.process.state.clone(),
            plan,
            Arc::clone(&self.process.budget),
            Arc::clone(&self.process.pool),
            None,
        );
        run_query(run, &checks, &Clock::at_minute(minute), |_| {}).await
    }

    /// The rows the sink got since the last call, one list per batch with rows.
    fn taken(&self) -> Vec<Vec<i64>> {
        let seen = std::mem::take(&mut *self.calls.seen.lock().unwrap());
        (seen.into_iter())
            .map(|(_, rows)| rows)
            .filter(|rows| !rows.is_empty())
            .collect()
    }

    /// The TTL of the one operator in the newest manifest, and whether the plan feature is there.
    async fn recorded(&self) -> (Option<StateTtl>, bool) {
        let manifest = newest_manifest(&self.query).await;
        assert_eq!(manifest.operators.len(), 1);
        let ttl = manifest.operators.values().next().unwrap().ttl;
        (ttl, manifest.plan_features.contains(STATE_TTL_FEATURE))
    }
}

const ONE_HOUR: [(&str, &str); 2] = [
    ("krishiv.stream.stateTtl", "1h"),
    ("krishiv.stream.stateTtl.clock", "processing"),
];

#[tokio::test]
async fn a_key_passes_again_once_its_ttl_is_over() {
    let query = Stateful::over(dedup());
    query.run(0, &[1, 2, 1], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1, 2]]);
    assert_eq!(query.recorded().await, (Some(HOUR), true));

    // A dropped duplicate does not extend the key.
    query.run(50, &[1, 3], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[3]]);

    query.run(61, &[1, 2, 3], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1, 2]]);
}

#[tokio::test]
async fn without_the_conf_a_key_is_kept_and_the_checkpoint_says_nothing_of_a_ttl() {
    let query = Stateful::over(dedup());
    query.run(0, &[1], &[]).await.unwrap();
    query.run(100_000, &[1, 2], &[]).await.unwrap();
    assert_eq!(query.taken(), [[1], [2]]);
    assert_eq!(query.recorded().await, (None, false));
}

/// The replay runs hours later, when every key is over its TTL, and gives the rows of the failed epoch: what expires
/// follows the epoch's recorded time.
#[tokio::test]
async fn a_replayed_epoch_expires_what_it_did_the_first_time() {
    let query = Stateful::over(dedup());
    query.run(0, &[1], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1]]);

    query.calls.fail.store(true, Ordering::SeqCst);
    query.run(30, &[1, 2], &ONE_HOUR).await.unwrap_err();
    assert_eq!(query.taken(), [[2]]);

    query.calls.fail.store(false, Ordering::SeqCst);
    query.run(600, &[], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[2]], "1 had not expired in that epoch");

    query.run(601, &[1, 2], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1, 2]]);
}

#[tokio::test]
async fn a_restart_with_the_other_clock_is_refused_and_the_old_one_goes_on() {
    let query = Stateful::over(dedup());
    query.run(0, &[1], &ONE_HOUR).await.unwrap();
    let event = [ONE_HOUR[0], ("krishiv.stream.stateTtl.clock", "event")];
    let error = query.run(10, &[1, 2], &event).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivStateTtlClockChanged,
        "{error}"
    );
    query.run(20, &[], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1], [2]]);
}

/// The state still has stamped values after the TTL is turned off, so the feature that keeps older builds away stays,
/// and a key no longer expires.
#[tokio::test]
async fn a_ttl_can_be_turned_off_and_on_and_its_feature_stays() {
    let query = Stateful::over(dedup());
    query.run(0, &[1], &ONE_HOUR).await.unwrap();
    query.run(10, &[2], &[]).await.unwrap();
    assert_eq!(query.recorded().await, (None, true));
    query.run(500, &[1, 2, 3], &[]).await.unwrap();
    assert_eq!(query.recorded().await, (None, true));
    assert_eq!(query.taken(), [[1], [2], [3]]);

    query.run(510, &[4], &ONE_HOUR).await.unwrap();
    assert_eq!(query.recorded().await, (Some(HOUR), true));
    assert_eq!(query.taken(), [[4]]);
    query.run(571, &[4], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[4]]);
}

/// Every row of a group keeps it for another hour; a group without one starts again from nothing.
#[tokio::test]
async fn a_group_starts_again_once_its_ttl_is_over() {
    let query = Stateful::over(counts());
    query.run(0, &[1, 1, 2], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1, 2]]);
    assert_eq!(query.recorded().await, (Some(HOUR), true));

    query.run(50, &[1], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[3]]);

    query.run(70, &[1, 2], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1, 4]], "2 was last seen 70 minutes ago");

    query.run(131, &[1], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1]]);
}

#[tokio::test]
async fn a_replayed_epoch_counts_the_groups_it_did_the_first_time() {
    let query = Stateful::over(counts());
    query.run(0, &[1], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[1]]);

    query.calls.fail.store(true, Ordering::SeqCst);
    query.run(30, &[1], &ONE_HOUR).await.unwrap_err();
    assert_eq!(query.taken(), [[2]]);

    query.calls.fail.store(false, Ordering::SeqCst);
    query.run(600, &[], &ONE_HOUR).await.unwrap();
    assert_eq!(query.taken(), [[2]], "1 had not expired in that epoch");
}

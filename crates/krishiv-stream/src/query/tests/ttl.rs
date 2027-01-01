// SPDX-License-Identifier: Apache-2.0
//! A state TTL in whole runs: a deduplication that forgets a key, over restarts and a replay, and what the checkpoint
//! says about it (design S14, T2, T3 and T5).

use std::sync::atomic::AtomicI64;

use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use krishiv_exec::physical::{
    OperatorId, PhysNode, StreamDedupKey, StreamDedupKind, StreamDedupPlan,
};
use krishiv_types::DataType;

use super::stateful::{Process, newest_manifest};
use super::*;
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

/// One query with its checkpoint, its state and what its sink got.
struct Dedup {
    query: Query,
    process: Process,
    calls: Arc<Calls>,
}

impl Dedup {
    fn new() -> Self {
        Self {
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
        run.lowered = lowered(dedup(), source, vec![0]).unwrap();

        let mut config = Config::default();
        for (key, value) in confs {
            config.set(key, value).unwrap();
        }
        // The deduplication is over a source without a watermark; the event clock is only tried in a restart, which
        // must be refused for the checkpoint's clock.
        let facts = TtlQuery {
            has_watermark: true,
            ..TtlQuery::default()
        };
        let ttl = QueryTtl::new(&config, facts, run.lowered.ttl_operators())?;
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
    let dedup = Dedup::new();
    dedup.run(0, &[1, 2, 1], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.taken(), [[1, 2]]);
    assert_eq!(dedup.recorded().await, (Some(HOUR), true));

    // A dropped duplicate does not extend the key.
    dedup.run(50, &[1, 3], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.taken(), [[3]]);

    dedup.run(61, &[1, 2, 3], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.taken(), [[1, 2]]);
}

#[tokio::test]
async fn without_the_conf_a_key_is_kept_and_the_checkpoint_says_nothing_of_a_ttl() {
    let dedup = Dedup::new();
    dedup.run(0, &[1], &[]).await.unwrap();
    dedup.run(100_000, &[1, 2], &[]).await.unwrap();
    assert_eq!(dedup.taken(), [[1], [2]]);
    assert_eq!(dedup.recorded().await, (None, false));
}

/// The replay runs hours later, when every key is over its TTL, and gives the rows of the failed epoch: what expires
/// follows the epoch's recorded time.
#[tokio::test]
async fn a_replayed_epoch_expires_what_it_did_the_first_time() {
    let dedup = Dedup::new();
    dedup.run(0, &[1], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.taken(), [[1]]);

    dedup.calls.fail.store(true, Ordering::SeqCst);
    dedup.run(30, &[1, 2], &ONE_HOUR).await.unwrap_err();
    assert_eq!(dedup.taken(), [[2]]);

    dedup.calls.fail.store(false, Ordering::SeqCst);
    dedup.run(600, &[], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.taken(), [[2]], "1 had not expired in that epoch");

    dedup.run(601, &[1, 2], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.taken(), [[1, 2]]);
}

#[tokio::test]
async fn a_restart_with_the_other_clock_is_refused_and_the_old_one_goes_on() {
    let dedup = Dedup::new();
    dedup.run(0, &[1], &ONE_HOUR).await.unwrap();
    let event = [ONE_HOUR[0], ("krishiv.stream.stateTtl.clock", "event")];
    let error = dedup.run(10, &[1, 2], &event).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivStateTtlClockChanged,
        "{error}"
    );
    dedup.run(20, &[], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.taken(), [[1], [2]]);
}

/// The state still has stamped values after the TTL is turned off, so the feature that keeps older builds away stays,
/// and a key no longer expires.
#[tokio::test]
async fn a_ttl_can_be_turned_off_and_on_and_its_feature_stays() {
    let dedup = Dedup::new();
    dedup.run(0, &[1], &ONE_HOUR).await.unwrap();
    dedup.run(10, &[2], &[]).await.unwrap();
    assert_eq!(dedup.recorded().await, (None, true));
    dedup.run(500, &[1, 2, 3], &[]).await.unwrap();
    assert_eq!(dedup.recorded().await, (None, true));
    assert_eq!(dedup.taken(), [[1], [2], [3]]);

    dedup.run(510, &[4], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.recorded().await, (Some(HOUR), true));
    assert_eq!(dedup.taken(), [[4]]);
    dedup.run(571, &[4], &ONE_HOUR).await.unwrap();
    assert_eq!(dedup.taken(), [[4]]);
}

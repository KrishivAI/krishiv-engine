// SPDX-License-Identifier: Apache-2.0
//! Tests of the retry timer. The clock moves only when the code sleeps.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use krishiv_common::error::InternalError;

use super::super::attempt::{History, OnLost, Refused};
use super::super::decide::Node;
use super::super::defer::{Deferred, Files, Skipped};
use super::super::group::Failure;
use super::super::intent::{IntentId, TableIntent};
use super::super::records::{Intents, RecordsError};
use super::super::tables::Newest;
use super::*;

#[derive(Debug, Default)]
struct Clock(AtomicI64);

#[async_trait::async_trait]
impl CommitClock for Clock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }

    async fn sleep(&self, wait: Duration) {
        let ms = i64::try_from(wait.as_millis()).unwrap();
        assert!(ms > 0, "a retry without a pause");
        self.0.fetch_add(ms, Ordering::Relaxed);
    }

    /// The longest wait.
    fn jitter_ms(&self, bound: u64) -> u64 {
        bound - 1
    }
}

fn error(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[derive(Debug, Clone, Default)]
struct Snapshots(Vec<u64>);

impl History for Snapshots {
    fn head(&self) -> Option<i64> {
        (!self.0.is_empty()).then(|| i64::try_from(self.0.len()).unwrap())
    }

    fn node(&self, id: i64) -> Option<Node> {
        Some(Node {
            parent: (id > 1).then_some(id - 1),
            mark: Some(*self.0.get(usize::try_from(id - 1).ok()?)?),
        })
    }
}

/// A table whose first `down` loads fail, or that is gone.
#[derive(Debug, Default)]
struct Remote {
    down: AtomicUsize,
    gone: AtomicBool,
    loads: AtomicUsize,
    marks: Mutex<Snapshots>,
}

#[derive(Debug, Clone, Default)]
struct Fake(Arc<Remote>);

impl Fake {
    fn down(times: usize) -> Self {
        let fake = Self::default();
        fake.0.down.store(times, Ordering::Relaxed);
        fake
    }

    fn loads(&self) -> usize {
        self.0.loads.load(Ordering::Relaxed)
    }

    fn marks(&self) -> Vec<u64> {
        self.0.marks.lock().unwrap().0.clone()
    }
}

impl Table for Fake {
    type File = String;
    type Loaded = Snapshots;
    type Error = KrishivError;

    async fn load(&self) -> Result<Snapshots, Failure<KrishivError>> {
        self.0.loads.fetch_add(1, Ordering::Relaxed);
        if self.0.gone.load(Ordering::Relaxed) {
            return Err(Failure::Lasting(error("no such table")));
        }
        let down = self.0.down.load(Ordering::Relaxed);
        if down > 0 {
            self.0.down.store(down - 1, Ordering::Relaxed);
            return Err(Failure::Passing {
                denied: false,
                error: error("busy"),
            });
        }
        Ok(self.0.marks.lock().unwrap().clone())
    }

    async fn closed(&self, _: u64) -> Result<bool, Failure<KrishivError>> {
        Ok(false)
    }

    async fn check_files(&self, _: &[&Files<String>]) -> Result<(), Failure<KrishivError>> {
        Ok(())
    }

    async fn write_intent(
        &self,
        group: u64,
        _: TableIntent,
    ) -> Result<IntentId, Failure<KrishivError>> {
        Ok(IntentId {
            group,
            generation: 1,
            n: 0,
        })
    }

    async fn append(
        &self,
        _: &Snapshots,
        mark: u64,
        _: &[Files<String>],
    ) -> Result<Snapshots, Refused<KrishivError>> {
        let mut marks = self.0.marks.lock().unwrap();
        marks.0.push(mark);
        Ok(marks.clone())
    }

    async fn wait(&self, _: &Snapshots, _: u32) -> bool {
        false
    }

    fn lost_mark(&self, epochs: &BTreeSet<u64>) -> KrishivError {
        error(&format!("lost: {epochs:?}"))
    }
}

/// Records are of no interest here.
struct NoStore;

impl DeferStore<String> for NoStore {
    async fn write(
        &self,
        _: &str,
        _: u64,
        record: Deferred<String>,
    ) -> Result<Deferred<String>, RecordsError> {
        Ok(record)
    }

    async fn delete(&self, _: &str, _: &[u64]) -> Result<(), RecordsError> {
        Ok(())
    }

    async fn skip(&self, _: &str, _: u64, _: Skipped) -> Result<(), RecordsError> {
        Ok(())
    }

    async fn newest_intent(&self, _: &str, _: &str) -> Result<Newest, RecordsError> {
        Ok(Newest {
            intent: None,
            proven: true,
        })
    }
}

type Tables<'a> = SinkTables<'a, Fake, NoStore>;

/// The sink's tables after a start that found one deferred group of each of `names`.
async fn behind<'a>(names: &[&str], clock: &'a Clock, max_age: Duration) -> Tables<'a> {
    let tables = SinkTables::new(NoStore, clock, max_age);
    let record = |name: &str| Deferred {
        table: format!("db.{name}"),
        branch: "main".to_owned(),
        at_ms: 0,
        denied: false,
        error: "first".to_owned(),
        sections: vec![Files {
            epoch: 3,
            schema_id: 0,
            spec_id: 0,
            rows: 1,
            files: vec!["f".to_owned()],
        }],
    };
    let found = names
        .iter()
        .map(|name| ((*name).to_owned(), BTreeMap::from([(3, record(name))])));
    tables.restore(found.collect(), Intents::default()).await;
    tables
}

fn retrier<'a>(
    tables: &'a Tables<'a>,
    clock: &'a Clock,
    remote: &'a BTreeMap<&str, Fake>,
) -> Retrier<'a, Fake, NoStore, impl Fn(&Waiting) -> Due<Fake> + 'a> {
    Retrier {
        tables,
        open: |waiting: &Waiting| Due {
            table: remote[waiting.uuid.as_str()].clone(),
            name: waiting.table.clone(),
            uuid: waiting.uuid.clone(),
            branch: waiting.branch.clone(),
            group: None,
            floor: None,
            fresh: false,
            on_lost: OnLost::Fail,
        },
        rules: Rules {
            parallel: 4,
            timeout: Duration::from_secs(30),
            defer: true,
            skip: false,
        },
        clock,
    }
}

fn waits(uuid: &str, since_ms: u64) -> Waiting {
    Waiting {
        table: format!("db.{uuid}"),
        uuid: uuid.to_owned(),
        branch: "main".to_owned(),
        since_ms,
        error: "busy".to_owned(),
    }
}

const HOUR: Duration = Duration::from_secs(3600);

#[test]
fn waits_double_up_to_a_minute() {
    let clock = Clock::default();
    let waiting = [waits("a", 0)];
    let mut retries = Retries::default();
    retries.follow(&waiting, &clock);
    let mut pauses = Vec::new();
    for _ in 0..6 {
        let pause = retries.pause(now(&clock)).unwrap();
        pauses.push(pause.as_secs());
        let ms = i64::try_from(pause.as_millis()).unwrap();
        clock.0.fetch_add(ms - 1, Ordering::Relaxed);
        assert!(retries.take_due(&waiting, &clock).is_empty());
        clock.0.fetch_add(1, Ordering::Relaxed);
        assert_eq!(retries.take_due(&waiting, &clock).len(), 1);
    }
    assert_eq!(pauses, [5, 10, 20, 40, 60, 60]);
}

#[test]
fn a_table_is_news_once_for_each_time_it_falls_behind() {
    let clock = Clock::default();
    let mut retries = Retries::restored(&[waits("old", 1)]);
    let both = [waits("old", 1), waits("a", 5)];
    let new = retries.follow(&both, &clock);
    assert_eq!(new, [&both[1]]);
    assert!(retries.follow(&both, &clock).is_empty());
    // It caught up and fell behind again between two looks.
    let again = [waits("a", 9)];
    assert_eq!(retries.follow(&again, &clock), [&again[0]]);
    // It caught up.
    assert!(retries.follow(&[], &clock).is_empty());
    assert_eq!(retries.pause(0), None);
    assert_eq!(retries.follow(&again, &clock).len(), 1);
}

#[test]
fn a_table_that_a_retry_sees_first_is_still_news() {
    let clock = Clock::default();
    let mut retries = Retries::default();
    let waiting = [waits("a", 1)];
    retries.update(&waiting, &clock);
    assert_eq!(retries.follow(&waiting, &clock), [&waiting[0]]);
    assert!(retries.follow(&waiting, &clock).is_empty());
}

#[tokio::test]
async fn tables_of_an_earlier_run_are_tried_at_once() {
    let clock = Clock(AtomicI64::new(1_000));
    let remote = BTreeMap::from([("a", Fake::default()), ("b", Fake::down(1))]);
    let tables = behind(&["a", "b"], &clock, HOUR).await;
    let retrier = retrier(&tables, &clock, &remote);
    let mut retries = Retries::restored(&tables.waiting());
    let report = retrier.tick(&mut retries).await;
    assert_eq!((report.committed, report.deferred.len()), (1, 1));
    assert_eq!(remote["a"].marks(), [3]);
    // Not yet due again.
    let report = retrier.tick(&mut retries).await;
    assert_eq!((report.committed, report.deferred.len()), (0, 0));
    assert_eq!(remote["b"].loads(), 1);
}

#[tokio::test]
async fn a_drain_ends_when_nothing_waits() {
    let clock = Clock::default();
    let remote = BTreeMap::from([("a", Fake::down(3)), ("b", Fake::down(1))]);
    let tables = behind(&["a", "b"], &clock, HOUR).await;
    let mut retries = Retries::restored(&tables.waiting());
    let retrier = retrier(&tables, &clock, &remote);
    retrier.drain(&mut retries).await.unwrap();
    assert!(tables.waiting().is_empty());
    assert_eq!(
        (remote["a"].marks(), remote["b"].marks()),
        (vec![3], vec![3])
    );
    // At 0, 10, 30 and 70 s.
    assert_eq!((remote["a"].loads(), clock.now_ms()), (4, 70_000));
    // Nothing to do: it does not wait.
    retrier.drain(&mut retries).await.unwrap();
    assert_eq!(clock.now_ms(), 70_000);
}

#[tokio::test]
async fn a_drain_ends_with_the_error_of_a_table_that_waits_too_long() {
    let clock = Clock::default();
    let remote = BTreeMap::from([("a", Fake::down(usize::MAX))]);
    let tables = behind(&["a"], &clock, Duration::from_secs(120)).await;
    let mut retries = Retries::restored(&tables.waiting());
    let failed = retrier(&tables, &clock, &remote).drain(&mut retries).await;
    let message = failed.unwrap_err().to_string();
    assert!(
        message.contains("db.a") && message.contains("busy"),
        "{message}"
    );
    // At most one longest pause after the limit.
    assert!(clock.now_ms() <= 180_000);
}

#[tokio::test]
async fn a_table_that_is_gone_ends_the_drain_at_once() {
    let clock = Clock::default();
    let remote = BTreeMap::from([("a", Fake::default())]);
    remote["a"].0.gone.store(true, Ordering::Relaxed);
    let tables = behind(&["a"], &clock, HOUR).await;
    let mut retries = Retries::restored(&tables.waiting());
    let failed = retrier(&tables, &clock, &remote).drain(&mut retries).await;
    assert!(failed.unwrap_err().to_string().contains("no such table"));
    assert_eq!(clock.now_ms(), 0);
}

#[tokio::test]
async fn a_stop_tries_each_table_once_and_names_the_rest() {
    let clock = Clock::default();
    let remote = BTreeMap::from([("a", Fake::default()), ("b", Fake::down(9))]);
    let tables = behind(&["a", "b"], &clock, HOUR).await;
    let (left, report) = retrier(&tables, &clock, &remote).stop().await;
    assert_eq!((report.committed, report.failed.len()), (1, 0));
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].table, "db.b");
    assert!(left[0].error.contains("busy"));
    assert_eq!((remote["b"].loads(), clock.now_ms()), (1, 0));
}

#[test]
fn progress_names_the_oldest_table() {
    let none = metrics(&[]);
    assert_eq!(none, BTreeMap::from([("deferredTables", "0".to_owned())]));
    let two = metrics(&[waits("a", 7), waits("b", 9)]);
    assert_eq!(two["deferredTables"], "2");
    assert_eq!(two["oldestDeferredTable"], "db.a");
    assert_eq!(two["oldestDeferredSinceMs"], "7");
    assert_eq!(two["oldestDeferredError"], "busy");
}

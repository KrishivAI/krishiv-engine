// SPDX-License-Identifier: Apache-2.0
//! Tests of deferring, retrying and skipping, with tables and records in memory.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use krishiv_common::error::InternalError;

use super::super::decide::Node;
use super::super::group::{Rules, commit_group};
use super::super::intent::{Floor, IntentId};
use super::super::shares::{self, Reply};
use super::*;

const MINUTE: i64 = 60_000;

fn error(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// What the catalog does with the next append. Without one it applies it.
#[derive(Debug)]
enum Next {
    Passing,
    Lasting,
    /// Applied, but the answer is lost, and so is the patience of the caller.
    Lost,
    Conflict,
    Hang,
}

/// Snapshots in a row: each one's mark and epochs.
#[derive(Debug, Clone, Default)]
struct Snapshots(Vec<(u64, Vec<u64>)>);

impl History for Snapshots {
    fn head(&self) -> Option<i64> {
        (!self.0.is_empty()).then(|| i64::try_from(self.0.len()).unwrap())
    }

    fn node(&self, id: i64) -> Option<Node> {
        let (mark, _) = self.0.get(usize::try_from(id - 1).ok()?)?;
        Some(Node {
            parent: (id > 1).then_some(id - 1),
            mark: Some(*mark),
        })
    }
}

#[derive(Debug, Default)]
struct Remote {
    snapshots: Mutex<Snapshots>,
    next: Mutex<VecDeque<Next>>,
    gone: Mutex<bool>,
    /// The groups with a marker.
    closed: Mutex<BTreeSet<u64>>,
    /// The intents as the records hold them.
    intents: Mutex<Intents>,
}

impl Remote {
    fn script(&self, next: impl IntoIterator<Item = Next>) {
        self.next.lock().unwrap().extend(next);
    }

    fn snapshots(&self) -> Vec<(u64, Vec<u64>)> {
        self.snapshots.lock().unwrap().0.clone()
    }
}

#[derive(Debug, Clone, Default)]
struct Fake(Arc<Remote>);

impl Table for Fake {
    type File = String;
    type Loaded = Snapshots;
    type Error = KrishivError;

    async fn load(&self) -> Result<Snapshots, Failure<KrishivError>> {
        if *self.0.gone.lock().unwrap() {
            return Err(Failure::Lasting(error("no such table")));
        }
        Ok(self.0.snapshots.lock().unwrap().clone())
    }

    async fn closed(&self, group: u64) -> Result<bool, Failure<KrishivError>> {
        Ok(self.0.closed.lock().unwrap().contains(&group))
    }

    async fn check_files(&self, _: &[&Files<String>]) -> Result<(), Failure<KrishivError>> {
        Ok(())
    }

    async fn write_intent(
        &self,
        group: u64,
        intent: TableIntent,
    ) -> Result<IntentId, Failure<KrishivError>> {
        let id = IntentId {
            group,
            generation: 1,
            n: 0,
        };
        let mut intents = self.0.intents.lock().unwrap();
        intents.records.insert(id, vec![intent]);
        Ok(id)
    }

    async fn append(
        &self,
        _on: &Snapshots,
        mark: u64,
        sections: &[Files<String>],
    ) -> Result<Snapshots, Refused<KrishivError>> {
        let next = self.0.next.lock().unwrap().pop_front();
        match next {
            Some(Next::Passing) => {
                return Err(Refused::Failed(Failure::Passing {
                    denied: false,
                    error: error("busy"),
                }));
            }
            Some(Next::Lasting) => {
                return Err(Refused::Failed(Failure::Lasting(error("wrong format"))));
            }
            Some(Next::Conflict) => return Err(Refused::Conflict(error("moved"))),
            Some(Next::Hang) => std::future::pending().await,
            Some(Next::Lost) | None => {}
        }
        let mut snapshots = self.0.snapshots.lock().unwrap();
        let epochs = sections.iter().map(|s| s.epoch).collect();
        snapshots.0.push((mark, epochs));
        if matches!(next, Some(Next::Lost)) {
            return Err(Refused::Unknown(error("no answer")));
        }
        Ok(snapshots.clone())
    }

    async fn wait(&self, on: &Snapshots, attempts: u32) -> bool {
        // Patient after a conflict; a lost answer ends the attempts.
        attempts < 3 && self.0.snapshots.lock().unwrap().0.len() == on.0.len()
    }

    fn lost_mark(&self, epochs: &BTreeSet<u64>) -> KrishivError {
        error(&format!("lost: {epochs:?}"))
    }
}

#[derive(Debug, Default)]
struct Disk {
    deferred: BTreeMap<(String, u64), Deferred<String>>,
    skipped: BTreeMap<(String, u64), Skipped>,
    /// Fail the next calls.
    broken: bool,
    /// The newest intent of each table that a share wrote.
    intents: BTreeMap<String, (IntentId, TableIntent)>,
    /// Whether a record cannot be read.
    unproven: bool,
}

#[derive(Debug, Clone, Default)]
struct Store(Arc<Mutex<Disk>>);

impl Store {
    fn groups(&self) -> Vec<u64> {
        let disk = self.0.lock().unwrap();
        disk.deferred.keys().map(|(_, group)| *group).collect()
    }

    fn break_it(&self, broken: bool) {
        self.0.lock().unwrap().broken = broken;
    }

    #[expect(
        clippy::unwrap_in_result,
        reason = "a test helper: a poisoned lock fails the test"
    )]
    fn call<R>(&self, f: impl FnOnce(&mut Disk) -> R) -> Result<R, RecordsError> {
        let mut disk = self.0.lock().unwrap();
        if disk.broken {
            return Err(RecordsError::Storage(error("disk")));
        }
        Ok(f(&mut disk))
    }
}

impl DeferStore<String> for Store {
    async fn write(
        &self,
        uuid: &str,
        group: u64,
        record: Deferred<String>,
    ) -> Result<Deferred<String>, RecordsError> {
        self.call(|disk| {
            let key = (uuid.to_owned(), group);
            disk.deferred.entry(key).or_insert(record).clone()
        })
    }

    async fn delete(&self, uuid: &str, groups: &[u64]) -> Result<(), RecordsError> {
        self.call(|disk| {
            disk.deferred
                .retain(|(u, group), _| u != uuid || !groups.contains(group));
        })
    }

    async fn skip(&self, uuid: &str, group: u64, record: Skipped) -> Result<(), RecordsError> {
        self.call(|disk| {
            disk.skipped.insert((uuid.to_owned(), group), record);
        })
    }

    async fn newest_intent(&self, uuid: &str, _: &str) -> Result<Newest, RecordsError> {
        self.call(|disk| Newest {
            intent: disk.intents.get(uuid).cloned(),
            proven: !disk.unproven,
        })
    }
}

#[derive(Debug, Default)]
struct Clock(AtomicI64);

#[async_trait::async_trait]
impl CommitClock for Clock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }

    async fn sleep(&self, _wait: Duration) {}

    fn jitter_ms(&self, _bound: u64) -> u64 {
        0
    }
}

type Tables<'a> = SinkTables<'a, Fake, Store>;

fn tables<'a>(store: &Store, clock: &'a Clock) -> Tables<'a> {
    SinkTables::new(store.clone(), clock, Duration::from_secs(3600))
}

fn section(epoch: u64) -> Files<String> {
    Files {
        epoch,
        schema_id: 0,
        spec_id: 0,
        rows: 10,
        files: vec![format!("f{epoch}")],
    }
}

fn due(table: &Fake, uuid: &str, group: Option<u64>) -> Due<Fake> {
    Due {
        table: table.clone(),
        name: format!("db.{uuid}"),
        uuid: uuid.to_owned(),
        branch: "main".to_owned(),
        group: group.map(|group| (group, vec![section(group)])),
        floor: None,
        fresh: true,
        on_lost: OnLost::Fail,
    }
}

fn rules(skip: bool) -> Rules {
    Rules {
        parallel: 4,
        timeout: Duration::from_millis(200),
        defer: true,
        skip,
    }
}

/// Commits one group (or retries) for one table; the error's text if the query fails.
async fn run(tables: &Tables<'_>, work: Due<Fake>, skip: bool) -> Result<(), String> {
    let report = commit_group(tables, &[work], rules(skip)).await;
    match report.failed.first() {
        Some((_, error)) => Err(error.to_string()),
        None => Ok(()),
    }
}

#[tokio::test]
async fn the_next_group_takes_deferred_sections_along() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table.0.script([Next::Passing, Next::Passing]);
    run(&tables, due(&table, "a", Some(1)), false)
        .await
        .unwrap();
    run(&tables, due(&table, "a", Some(2)), false)
        .await
        .unwrap();
    assert_eq!(store.groups(), [1, 2]);
    assert_eq!(table.0.snapshots(), []);
    let waiting = tables.waiting();
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0].table, "db.a");
    assert!(waiting[0].error.contains("busy"));

    run(&tables, due(&table, "a", Some(3)), false)
        .await
        .unwrap();
    assert_eq!(table.0.snapshots(), [(3, vec![1, 2, 3])]);
    assert!(store.groups().is_empty());
    assert!(tables.waiting().is_empty());
}

#[tokio::test]
async fn a_retry_marks_with_the_newest_deferred_group() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table
        .0
        .script([Next::Passing, Next::Passing, Next::Passing]);
    run(&tables, due(&table, "a", Some(4)), false)
        .await
        .unwrap();
    run(&tables, due(&table, "a", Some(7)), false)
        .await
        .unwrap();
    // A failed retry writes no record.
    run(&tables, due(&table, "a", None), false).await.unwrap();
    assert_eq!(store.groups(), [4, 7]);
    run(&tables, due(&table, "a", None), false).await.unwrap();
    assert_eq!(table.0.snapshots(), [(7, vec![4, 7])]);
    assert!(store.groups().is_empty());
    // Nothing waits any more: no snapshot.
    run(&tables, due(&table, "a", None), false).await.unwrap();
    assert_eq!(table.0.snapshots().len(), 1);
}

#[tokio::test]
async fn sections_that_landed_without_an_answer_go_in_once() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table.0.script([Next::Lost]);
    run(&tables, due(&table, "a", Some(1)), false)
        .await
        .unwrap();
    assert_eq!(store.groups(), [1]);
    run(&tables, due(&table, "a", None), false).await.unwrap();
    assert_eq!(table.0.snapshots(), [(1, vec![1])]);
    assert!(store.groups().is_empty());
}

#[tokio::test]
async fn a_table_that_waits_too_long_fails_the_query() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table
        .0
        .script([Next::Passing, Next::Passing, Next::Passing]);
    run(&tables, due(&table, "a", Some(1)), false)
        .await
        .unwrap();
    clock.0.store(60 * MINUTE, Ordering::Relaxed);
    run(&tables, due(&table, "a", None), false).await.unwrap();
    clock.0.store(61 * MINUTE, Ordering::Relaxed);
    let failed = run(&tables, due(&table, "a", Some(2)), false)
        .await
        .unwrap_err();
    assert!(
        failed.contains("KRISHIV_STREAM_DYNAMIC_TABLE_FAILED")
            && failed.contains("db.a")
            && failed.contains("busy"),
        "{failed}"
    );
    // The group's sections are safe all the same.
    assert_eq!(store.groups(), [1, 2]);
}

#[tokio::test]
async fn a_restart_tries_an_old_deferral_once_more() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    table.0.script([Next::Passing]);
    let first = tables(&store, &clock);
    run(&first, due(&table, "a", Some(1)), false).await.unwrap();
    clock.0.store(300 * MINUTE, Ordering::Relaxed);

    let record = store.0.lock().unwrap().deferred[&(table_key("a", "main"), 1)].clone();
    let found = BTreeMap::from([(table_key("a", "main"), BTreeMap::from([(1, record)]))]);
    let second = tables(&store, &clock);
    second.restore(found, Intents::default()).await;
    assert_eq!(second.waiting()[0].since_ms, 0);
    run(&second, due(&table, "a", None), false).await.unwrap();
    assert_eq!(table.0.snapshots(), [(1, vec![1])]);
    assert!(second.waiting().is_empty());
}

/// A table with the groups 1 and 2, both closed, of which the owner rolled the second one back.
async fn rolled_back(store: &Store, clock: &Clock) -> (Fake, Intents) {
    let table = Fake::default();
    let first = tables(store, clock);
    for group in [1, 2] {
        run(&first, due(&table, "a", Some(group)), false)
            .await
            .unwrap();
    }
    table.0.closed.lock().unwrap().extend([1, 2]);
    table.0.snapshots.lock().unwrap().0.pop();
    let intents = table.0.intents.lock().unwrap().clone();
    (table, intents)
}

fn replayed(table: &Fake, group: u64) -> Due<Fake> {
    Due {
        fresh: false,
        ..due(table, "a", Some(group))
    }
}

#[tokio::test]
async fn a_restart_does_not_write_rolled_back_rows_again() {
    let (store, clock) = (Store::default(), Clock::default());
    let (table, intents) = rolled_back(&store, &clock).await;
    let shares = Shares::new(&table, &store, []);
    for in_shares in [false, true] {
        let mut second = tables(&store, &clock);
        if in_shares {
            second = second.with_shares(&shares);
        }
        second.restore(BTreeMap::new(), intents.clone()).await;
        let failed = run(&second, replayed(&table, 2), false).await;
        assert!(failed.unwrap_err().contains("lost: {2}"), "{in_shares}");
        assert_eq!(table.0.snapshots(), [(1, vec![1])], "{in_shares}");
    }
}

#[tokio::test]
async fn a_new_group_after_a_restart_records_the_rolled_back_one_as_decided() {
    let (store, clock) = (Store::default(), Clock::default());
    let (table, intents) = rolled_back(&store, &clock).await;
    let second = tables(&store, &clock);
    second.restore(BTreeMap::new(), intents).await;
    run(&second, due(&table, "a", Some(3)), false)
        .await
        .unwrap();
    assert_eq!(table.0.snapshots(), [(1, vec![1]), (3, vec![3])]);
    let intents = table.0.intents.lock().unwrap().clone();
    let (_, newest) = intents.records.last_key_value().unwrap();
    assert_eq!(newest[0].landed_through, Landed::Epoch(2));
}

#[tokio::test]
async fn an_earlier_intent_counts_for_its_own_table_and_branch_only() {
    let (store, clock) = (Store::default(), Clock::default());
    let (table, intents) = rolled_back(&store, &clock).await;
    let second = tables(&store, &clock);
    second.restore(BTreeMap::new(), intents).await;
    let work = Due {
        branch: "audit".to_owned(),
        ..replayed(&table, 2)
    };
    run(&second, work, false).await.unwrap();
    assert_eq!(table.0.snapshots(), [(1, vec![1]), (2, vec![2])]);
}

#[tokio::test]
async fn without_a_record_the_group_does_not_count_as_committed() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table.0.script([Next::Passing]);
    store.break_it(true);
    let failed = run(&tables, due(&table, "a", Some(1)), false).await;
    assert!(failed.unwrap_err().contains("disk"));
    assert!(tables.waiting().is_empty());
}

#[tokio::test]
async fn a_record_that_could_not_be_deleted_goes_with_the_next_commit() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table.0.script([Next::Passing]);
    run(&tables, due(&table, "a", Some(1)), false)
        .await
        .unwrap();
    store.break_it(true);
    run(&tables, due(&table, "a", None), false).await.unwrap();
    store.break_it(false);
    assert_eq!(store.groups(), [1]);
    assert!(tables.waiting().is_empty());
    run(&tables, due(&table, "a", Some(2)), false)
        .await
        .unwrap();
    assert!(store.groups().is_empty());
    assert_eq!(table.0.snapshots(), [(1, vec![1]), (2, vec![2])]);
}

#[tokio::test]
async fn a_retry_that_lost_the_race_leaves_no_trace() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    let retry = due(&table, "a", None);
    tables.defer(&retry, false, error("slow")).await.unwrap();
    assert!(tables.waiting().is_empty());
    assert!(store.groups().is_empty());
}

#[tokio::test]
async fn a_failed_retry_does_not_skip_a_group_deferred_after_it_began() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    let first = due(&table, "a", Some(5));
    tables.defer(&first, false, error("slow")).await.unwrap();
    table.0.script([Next::Lasting]);
    let retry = due(&table, "a", None);
    assert!(tables.commit(&retry).await.is_err());
    let second = due(&table, "a", Some(6));
    tables.defer(&second, false, error("slow")).await.unwrap();
    tables.skip(&retry, error("wrong format")).await.unwrap();
    assert_eq!(store.groups().len(), 2);
    assert!(table.0.snapshots().is_empty());
}

#[tokio::test]
async fn a_table_that_hangs_does_not_hold_up_the_others() {
    let (store, clock) = (Store::default(), Clock::default());
    let (slow, quick) = (Fake::default(), Fake::default());
    let tables = tables(&store, &clock);
    slow.0.script([Next::Hang]);
    let work = [due(&slow, "a", Some(1)), due(&quick, "b", Some(1))];
    let report = commit_group(&tables, &work, rules(false)).await;
    assert_eq!((report.committed, report.deferred), (1, vec![0]));
    assert!(tables.waiting()[0].error.contains("200 ms"));
    // Its lock is free again.
    run(&tables, due(&slow, "a", None), false).await.unwrap();
    assert_eq!(slow.0.snapshots(), [(1, vec![1])]);
}

#[tokio::test]
async fn skipped_rows_are_recorded_and_the_mark_goes_in() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table
        .0
        .script([Next::Passing, Next::Lasting, Next::Conflict]);
    run(&tables, due(&table, "a", Some(1)), true).await.unwrap();
    run(&tables, due(&table, "a", Some(2)), true).await.unwrap();
    assert_eq!(table.0.snapshots(), [(2, vec![])]);
    assert!(store.groups().is_empty());
    assert!(tables.waiting().is_empty());
    let disk = store.0.lock().unwrap();
    let skipped = &disk.skipped[&(table_key("a", "main"), 2)];
    assert_eq!(skipped.table, "db.a");
    assert_eq!(skipped.rows, BTreeMap::from([(1, 10), (2, 10)]));
    assert!(skipped.reason.contains("wrong format"));
}

#[tokio::test]
async fn rows_that_landed_are_not_named_as_skipped() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table.0.script([Next::Lost, Next::Lasting]);
    run(&tables, due(&table, "a", Some(1)), true).await.unwrap();
    run(&tables, due(&table, "a", Some(2)), true).await.unwrap();
    assert_eq!(table.0.snapshots(), [(1, vec![1]), (2, vec![])]);
    let disk = store.0.lock().unwrap();
    let skipped = &disk.skipped[&(table_key("a", "main"), 2)];
    assert_eq!(skipped.rows, BTreeMap::from([(2, 10)]));
}

#[tokio::test]
async fn a_table_that_is_gone_gets_no_mark() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let tables = tables(&store, &clock);
    table.0.script([Next::Passing]);
    run(&tables, due(&table, "a", Some(1)), true).await.unwrap();
    *table.0.gone.lock().unwrap() = true;
    // Without the option the query fails, and the record stays.
    run(&tables, due(&table, "a", None), false)
        .await
        .unwrap_err();
    assert_eq!(store.groups(), [1]);
    run(&tables, due(&table, "a", None), true).await.unwrap();
    assert!(store.groups().is_empty());
    assert_eq!(table.0.snapshots(), []);
    assert_eq!(store.0.lock().unwrap().skipped.len(), 1);
}

/// What happens to the next requests on their way.
#[derive(Debug)]
enum Way {
    /// The request does not arrive.
    LostBefore,
    /// The commit runs, but its reply does not arrive.
    LostAfter,
    /// The commit runs, and its reply never comes.
    Silent,
}

/// Runs each request on `table`, as another task does: with its own state, over bytes.
#[derive(Debug)]
struct Shares {
    table: Fake,
    store: Store,
    way: Mutex<VecDeque<Way>>,
    /// The `fresh` and `floor` of each request.
    seen: Mutex<Vec<(bool, Option<Floor>)>>,
}

impl Shares {
    fn new(table: &Fake, store: &Store, way: impl IntoIterator<Item = Way>) -> Self {
        Self {
            table: table.clone(),
            store: store.clone(),
            way: Mutex::new(way.into_iter().collect()),
            seen: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
impl ShareRunner<String> for Shares {
    async fn run(&self, request: Request<String>) -> Result<Reply, KrishivError> {
        let way = self.way.lock().unwrap().pop_front();
        if matches!(way, Some(Way::LostBefore)) {
            return Err(error("no route"));
        }
        let (seen, uuid) = ((request.fresh, request.floor), request.uuid.clone());
        self.seen.lock().unwrap().push(seen);
        let request = shares::decode(&shares::encode(&request).unwrap()).unwrap();
        let reply = shares::run(&self.table, request).await;
        let reply: Reply = shares::decode(&shares::encode(&reply).unwrap()).unwrap();
        // The records hold what the share wrote, whether or not its reply arrives.
        if let (_, Some(intent)) = reply.clone().into_parts() {
            self.store
                .call(|disk| disk.intents.insert(uuid, intent))
                .unwrap();
        }
        match way {
            Some(Way::LostAfter) => Err(error("task died")),
            Some(Way::Silent) => std::future::pending().await,
            _ => Ok(reply),
        }
    }
}

#[tokio::test]
async fn a_share_commits_the_deferred_sections_too() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let shares = Shares::new(&table, &store, []);
    let tables = tables(&store, &clock).with_shares(&shares);
    table.0.script([Next::Passing]);
    run(&tables, due(&table, "a", Some(1)), false)
        .await
        .unwrap();
    assert_eq!(store.groups(), [1]);
    run(&tables, due(&table, "a", Some(2)), false)
        .await
        .unwrap();
    assert_eq!(table.0.snapshots(), [(2, vec![1, 2])]);
    assert!(store.groups().is_empty());
}

#[tokio::test]
async fn sections_go_in_once_when_a_share_is_lost() {
    for (way, landed) in [
        (Way::LostBefore, false),
        (Way::LostAfter, true),
        (Way::Silent, true),
    ] {
        let name = format!("{way:?}");
        let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
        let shares = Shares::new(&table, &store, [way]);
        let tables = tables(&store, &clock).with_shares(&shares);
        run(&tables, due(&table, "a", Some(1)), false)
            .await
            .unwrap();
        assert_eq!(store.groups(), [1], "{name}");
        assert_eq!(table.0.snapshots().len(), usize::from(landed), "{name}");
        run(&tables, due(&table, "a", Some(2)), false)
            .await
            .unwrap();
        let epochs: Vec<_> = table.0.snapshots().into_iter().flat_map(|s| s.1).collect();
        assert_eq!(epochs, [1, 2], "{name}");
        assert!(store.groups().is_empty(), "{name}");
        // The commit after a lost one looks first.
        assert!(!shares.seen.lock().unwrap().last().unwrap().0, "{name}");
        run(&tables, due(&table, "a", Some(3)), false)
            .await
            .unwrap();
        assert!(shares.seen.lock().unwrap().last().unwrap().0, "{name}");
    }
}

#[tokio::test]
async fn a_floor_without_proof_is_not_used_after_a_lost_share() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let shares = Shares::new(&table, &store, [Way::LostAfter]);
    let tables = tables(&store, &clock).with_shares(&shares);
    let work = |group| Due {
        floor: Some(Floor::Group(0)),
        ..due(&table, "a", Some(group))
    };
    run(&tables, work(1), false).await.unwrap();
    store.call(|disk| disk.unproven = true).unwrap();
    run(&tables, work(2), false).await.unwrap();
    assert_eq!(
        *shares.seen.lock().unwrap(),
        [(true, Some(Floor::Group(0))), (false, None)]
    );
}

#[tokio::test]
async fn while_the_intents_cannot_be_read_nothing_is_sent() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let shares = Shares::new(&table, &store, [Way::LostAfter]);
    let tables = tables(&store, &clock).with_shares(&shares);
    run(&tables, due(&table, "a", Some(1)), false)
        .await
        .unwrap();
    store.break_it(true);
    // The group cannot be written down either, so the query fails.
    run(&tables, due(&table, "a", Some(2)), false)
        .await
        .unwrap_err();
    assert_eq!(shares.seen.lock().unwrap().len(), 1);
    assert_eq!(table.0.snapshots(), [(1, vec![1])]);
}

#[tokio::test]
async fn rows_that_a_lost_share_landed_are_not_named_as_skipped() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let shares = Shares::new(&table, &store, [Way::LostAfter]);
    let tables = tables(&store, &clock).with_shares(&shares);
    run(&tables, due(&table, "a", Some(1)), true).await.unwrap();
    table.0.script([Next::Lasting]);
    run(&tables, due(&table, "a", Some(2)), true).await.unwrap();
    let rows = store
        .call(|disk| disk.skipped[&(table_key("a", "main"), 2)].rows.clone())
        .unwrap();
    assert_eq!(rows, BTreeMap::from([(2, 10)]));
}

#[tokio::test]
async fn a_retry_that_fails_in_a_share_counts_for_the_table() {
    let (store, clock, table) = (Store::default(), Clock::default(), Fake::default());
    let shares = Shares::new(&table, &store, []);
    let tables = tables(&store, &clock).with_shares(&shares);
    table.0.script([Next::Passing, Next::Passing]);
    run(&tables, due(&table, "a", Some(1)), true).await.unwrap();
    clock.0.store(61 * MINUTE, Ordering::Relaxed);
    let failed = run(&tables, due(&table, "a", None), true).await;
    assert!(failed.unwrap_err().contains("db.a"));
    // For good: the rows are left out, and the table waits for nothing.
    table.0.script([Next::Lasting]);
    run(&tables, due(&table, "a", None), true).await.unwrap();
    assert!(store.groups().is_empty());
    assert!(tables.waiting().is_empty());
}

// SPDX-License-Identifier: Apache-2.0
//! Tests of joined table requests.

use tokio::sync::Semaphore;

use super::*;

/// Records its calls. Each waits for a permit; rows with two columns named in `clash` conflict.
struct Catalog {
    calls: Mutex<Vec<(String, StructType)>>,
    permits: Semaphore,
    clash: Option<[&'static str; 2]>,
    fail: bool,
}

impl Catalog {
    fn new(permits: usize) -> Self {
        Self {
            calls: Mutex::default(),
            permits: Semaphore::new(permits),
            clash: None,
            fail: false,
        }
    }

    fn calls(&self) -> Vec<Vec<String>> {
        lock(&self.calls)
            .iter()
            .map(|(_, rows)| names(rows))
            .collect()
    }
}

#[async_trait::async_trait]
impl Changer for Arc<Catalog> {
    async fn change(&self, table: &Target, rows: &StructType) -> Answer {
        lock(&self.calls).push((table.table.clone(), rows.clone()));
        self.permits.acquire().await.unwrap().forget();
        let has = |n: &str| rows.fields().iter().any(|f| f.name() == n);
        if self.fail {
            return Err(Refusal::Failed(unreadable("down")));
        }
        match self.clash {
            Some([a, b]) if has(a) && has(b) => Err(Refusal::Conflict(unreadable("clash"))),
            _ => Ok(()),
        }
    }
}

fn names(rows: &StructType) -> Vec<String> {
    rows.fields().iter().map(|f| f.name().to_owned()).collect()
}

fn target(name: &str) -> Target {
    Target {
        namespace: vec!["ns".to_owned()],
        table: name.to_owned(),
    }
}

fn rows(columns: &[(&str, DataType)]) -> StructType {
    let field = |(n, t): &(&str, DataType)| StructField::new(*n, t.clone(), false);
    StructType::new(columns.iter().map(field))
}

fn longs(columns: &[&str]) -> StructType {
    StructType::new(
        columns
            .iter()
            .map(|n| StructField::new(*n, DataType::Long, true)),
    )
}

type Shared = Arc<Combiner<Arc<Catalog>>>;

fn ask(on: &Shared, table: &str, rows: StructType) -> tokio::task::JoinHandle<Answer> {
    let (on, table) = (Arc::clone(on), target(table));
    tokio::spawn(async move { on.change(&table, &rows).await })
}

/// Runs the other tasks until `n` requests wait for a call on `table`.
async fn until_waiting(on: &Shared, table: &str, n: usize) {
    let waiting = || {
        let map = lock(&on.names);
        map.get(&target(table))
            .map_or(0, |s| lock(&s.name.waiting).len())
    };
    while waiting() != n {
        tokio::task::yield_now().await;
    }
}

async fn until_calls(catalog: &Catalog, n: usize) {
    while catalog.calls().len() != n {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn requests_that_arrive_during_a_call_share_the_next_one() {
    let catalog = Arc::new(Catalog::new(0));
    let on = Arc::new(Combiner::new(Arc::clone(&catalog), false));
    let mut all = vec![ask(&on, "t", longs(&["a"]))];
    until_calls(&catalog, 1).await;
    for columns in [&["a", "b"][..], &["a", "c"], &["a", "b"]] {
        all.push(ask(&on, "t", longs(columns)));
    }
    until_waiting(&on, "t", 3).await;
    catalog.permits.add_permits(2);
    for one in all {
        assert_eq!(one.await.unwrap(), Ok(()));
    }
    assert_eq!(catalog.calls(), [vec!["a"], vec!["a", "b", "c"]]);
    assert!(lock(&on.names).is_empty());
}

#[tokio::test]
async fn other_tables_do_not_wait() {
    let catalog = Arc::new(Catalog::new(0));
    let on = Arc::new(Combiner::new(Arc::clone(&catalog), false));
    let one = ask(&on, "t", longs(&["a"]));
    let two = ask(&on, "u", longs(&["a"]));
    until_calls(&catalog, 2).await;
    catalog.permits.add_permits(2);
    assert_eq!(one.await.unwrap(), Ok(()));
    assert_eq!(two.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn a_joined_conflict_is_settled_for_each_request() {
    let catalog = Arc::new(Catalog {
        clash: Some(["x", "y"]),
        ..Catalog::new(0)
    });
    let on = Arc::new(Combiner::new(Arc::clone(&catalog), false));
    let first = ask(&on, "t", longs(&["a"]));
    until_calls(&catalog, 1).await;
    let good = [ask(&on, "t", longs(&["x"])), ask(&on, "t", longs(&["y"]))];
    let bad = ask(&on, "t", longs(&["x", "y"]));
    until_waiting(&on, "t", 3).await;
    catalog.permits.add_permits(5);
    assert_eq!(first.await.unwrap(), Ok(()));
    for one in good {
        assert_eq!(one.await.unwrap(), Ok(()));
    }
    assert!(matches!(bad.await.unwrap(), Err(Refusal::Conflict(_))));
    assert_eq!(catalog.calls().len(), 5);
}

#[tokio::test]
async fn a_catalog_failure_goes_to_all_without_more_calls() {
    let catalog = Arc::new(Catalog {
        fail: true,
        ..Catalog::new(0)
    });
    let on = Arc::new(Combiner::new(Arc::clone(&catalog), false));
    let mut all = vec![ask(&on, "t", longs(&["a"]))];
    until_calls(&catalog, 1).await;
    all.push(ask(&on, "t", longs(&["b"])));
    all.push(ask(&on, "t", longs(&["c"])));
    until_waiting(&on, "t", 2).await;
    catalog.permits.add_permits(2);
    for one in all {
        assert!(matches!(one.await.unwrap(), Err(Refusal::Failed(_))));
    }
    assert_eq!(catalog.calls().len(), 2);
}

#[tokio::test]
async fn a_dropped_caller_does_not_strand_the_others() {
    let catalog = Arc::new(Catalog::new(0));
    let on = Arc::new(Combiner::new(Arc::clone(&catalog), false));
    let first = ask(&on, "t", longs(&["a"]));
    until_calls(&catalog, 1).await;
    let leader = ask(&on, "t", longs(&["b"]));
    until_waiting(&on, "t", 1).await;
    let follower = ask(&on, "t", longs(&["c"]));
    until_waiting(&on, "t", 2).await;
    catalog.permits.add_permits(1);
    assert_eq!(first.await.unwrap(), Ok(()));
    // The leader now makes the call for both, and is dropped in it.
    until_calls(&catalog, 2).await;
    leader.abort();
    assert!(leader.await.unwrap_err().is_cancelled());
    until_calls(&catalog, 3).await;
    catalog.permits.add_permits(1);
    assert_eq!(follower.await.unwrap(), Ok(()));
    assert_eq!(catalog.calls(), [vec!["a"], vec!["b", "c"], vec!["c"]]);
    assert!(lock(&on.names).is_empty());
}

#[test]
fn union_joins_columns_and_struct_fields() {
    let a = rows(&[("Id", DataType::Long), ("s", longs(&["x"]).into())]);
    let b = rows(&[("s", longs(&["y"]).into()), ("id", DataType::Long)]);
    let joined = union(&a, &b, false).unwrap();
    assert_eq!(
        joined,
        rows(&[("Id", DataType::Long), ("s", longs(&["x", "y"]).into())])
    );
    assert_eq!(names(&union(&a, &b, true).unwrap()), ["Id", "s", "id"]);
    // A column that may be NULL in one of them may be NULL in both.
    let optional = union(&rows(&[("a", DataType::Long)]), &longs(&["a"]), false).unwrap();
    assert_eq!(optional, longs(&["a"]));
}

#[test]
fn union_leaves_other_types_to_the_table() {
    let a = rows(&[("a", DataType::Long)]);
    assert_eq!(union(&a, &rows(&[("a", DataType::String)]), false), None);
    let nested = |t| rows(&[("s", rows(&[("a", t)]).into())]);
    assert_eq!(
        union(&nested(DataType::Long), &nested(DataType::String), false),
        None
    );
}

/// The coordinator behind a channel, or one that answers with fixed bytes or never.
enum Wire {
    To(Arc<Catalog>),
    Says(&'static [u8]),
    Lost,
    Hangs,
}

#[async_trait::async_trait]
impl Channel for Wire {
    async fn ask(&self, request: Vec<u8>) -> Result<Vec<u8>, KrishivError> {
        match self {
            Self::To(catalog) => answer(catalog, &request).await,
            Self::Says(reply) => Ok(reply.to_vec()),
            Self::Lost => Err(unreadable("lost")),
            Self::Hangs => std::future::pending().await,
        }
    }
}

/// The calls that a task makes itself, and what it gets.
async fn through(channel: Wire) -> (usize, Answer) {
    let direct = Arc::new(Catalog::new(1));
    let remote = Remote {
        channel,
        direct: Arc::clone(&direct),
        wait: Duration::from_millis(20),
    };
    let answer = remote.change(&target("t"), &longs(&["a"])).await;
    (direct.calls().len(), answer)
}

#[tokio::test]
async fn the_coordinator_changes_the_table_for_a_task() {
    let central = Arc::new(Catalog::new(1));
    assert_eq!(through(Wire::To(Arc::clone(&central))).await, (0, Ok(())));
    assert_eq!(*lock(&central.calls), [("t".to_owned(), longs(&["a"]))]);
}

#[tokio::test]
async fn a_task_asks_the_catalog_when_the_coordinator_does_not_help() {
    let down = Arc::new(Catalog {
        fail: true,
        ..Catalog::new(1)
    });
    let newer: &[u8] = br#"{"version":2,"changed":true}"#;
    for channel in [
        Wire::To(down),
        Wire::Says(newer),
        Wire::Says(b"?"),
        Wire::Lost,
        Wire::Hangs,
    ] {
        assert_eq!(through(channel).await, (1, Ok(())));
    }
}

#[tokio::test]
async fn unreadable_requests_change_nothing() {
    let catalog = Arc::new(Catalog::new(9));
    let of = |version: u32, rows: &str| {
        serde_json::to_vec(&Request {
            version,
            namespace: Vec::new(),
            table: "t".to_owned(),
            rows: rows.to_owned(),
        })
        .unwrap()
    };
    let long = DataType::Long.json();
    let good = DataType::from(longs(&["a"])).json();
    for request in [b"?".to_vec(), of(2, &good), of(1, &long), of(1, "?")] {
        answer(&catalog, &request).await.unwrap_err();
    }
    assert_eq!(catalog.calls().len(), 0);
    answer(&catalog, &of(1, &good)).await.unwrap();
    assert_eq!(catalog.calls().len(), 1);
}

/// 200 tasks with 20 different columns: far fewer calls than requests, and every column arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_needs_few_calls() {
    let catalog = Arc::new(Catalog::new(0));
    let on = Arc::new(Combiner::new(Arc::clone(&catalog), false));
    let first = ask(&on, "t", longs(&["first"]));
    until_calls(&catalog, 1).await;
    let columns: Vec<String> = (0..20).map(|n| format!("c{n}")).collect();
    let tasks: Vec<_> = (0..200)
        .map(|n| ask(&on, "t", longs(&[&columns[n % 20]])))
        .collect();
    until_waiting(&on, "t", 200).await;
    catalog.permits.add_permits(2);
    first.await.unwrap().unwrap();
    for one in tasks {
        assert_eq!(one.await.unwrap(), Ok(()));
    }
    let calls = catalog.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].len(), 20);
}

// SPDX-License-Identifier: Apache-2.0
//! Tests of a group's order and of how its tables end.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

const LONG: Duration = Duration::from_secs(60);

const RULES: Rules = Rules {
    parallel: 8,
    timeout: LONG,
    defer: true,
    skip: true,
};

#[derive(Debug, Clone, Copy)]
enum Table {
    Good,
    Down,
    Denied,
    Gone,
    LostMark,
    Hangs,
    /// Down, and its deferral fails too.
    NoStorage,
    /// Gone, and the record of it fails too.
    NoRecord,
}

#[derive(Default)]
struct Fake {
    running: AtomicUsize,
    most: AtomicUsize,
    denied: AtomicUsize,
}

impl TableCommits for Fake {
    type Work = Table;
    type Error = String;

    async fn commit(&self, table: &Table) -> Result<(), Failure<String>> {
        let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(running, Ordering::SeqCst);
        tokio::task::yield_now().await;
        let passing = |denied, error: &str| Failure::Passing {
            denied,
            error: error.to_owned(),
        };
        let end = match table {
            Table::Good => Ok(()),
            Table::Down | Table::NoStorage => Err(passing(false, "503")),
            Table::Denied => Err(passing(true, "403")),
            Table::Gone | Table::NoRecord => Err(Failure::Lasting("gone".into())),
            Table::LostMark => Err(Failure::Undecided("lost mark".into())),
            Table::Hangs => std::future::pending().await,
        };
        self.running.fetch_sub(1, Ordering::SeqCst);
        end
    }

    fn timed_out(&self, _: &Table, limit: Duration) -> String {
        format!("no answer in {} ms", limit.as_millis())
    }

    async fn defer(&self, table: &Table, denied: bool, error: String) -> Result<(), String> {
        self.denied.fetch_add(denied.into(), Ordering::SeqCst);
        match table {
            Table::NoStorage => Err(format!("not deferred: {error}")),
            _ => Ok(()),
        }
    }

    async fn skip(&self, table: &Table, error: String) -> Result<(), String> {
        match table {
            Table::NoRecord => Err(format!("not recorded: {error}")),
            _ => Ok(()),
        }
    }
}

fn failed(errors: &[(usize, &str)]) -> Vec<(usize, String)> {
    errors.iter().map(|(at, e)| (*at, (*e).into())).collect()
}

#[tokio::test]
async fn each_table_ends_by_its_own_failure() {
    use Table::{Denied, Down, Gone, Good, LostMark, NoRecord, NoStorage};
    let fake = Fake::default();
    let work = [
        Good, Down, Gone, LostMark, NoStorage, Denied, NoRecord, Good,
    ];
    let report = commit_group(&fake, &work, RULES).await;
    let expected = Report {
        committed: 2,
        deferred: vec![1, 5],
        skipped: vec![2],
        failed: failed(&[
            (3, "lost mark"),
            (4, "not deferred: 503"),
            (6, "not recorded: gone"),
        ]),
    };
    assert_eq!(report, expected);
    assert_eq!(fake.denied.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn without_the_options_every_failure_fails_the_query_after_all_tables_ran() {
    let rules = Rules {
        parallel: 1,
        defer: false,
        skip: false,
        ..RULES
    };
    let work = [Table::Down, Table::Gone, Table::Good];
    let report = commit_group(&Fake::default(), &work, rules).await;
    assert_eq!(report.committed, 1);
    assert_eq!(report.failed, failed(&[(0, "503"), (1, "gone")]));
    assert!(report.deferred.is_empty() && report.skipped.is_empty());
}

#[tokio::test]
async fn a_table_that_hangs_is_deferred_and_the_next_one_runs() {
    let rules = Rules {
        parallel: 1,
        timeout: Duration::from_millis(20),
        ..RULES
    };
    let work = [Table::Hangs, Table::Good];
    let report = commit_group(&Fake::default(), &work, rules).await;
    assert_eq!((report.committed, report.deferred), (1, vec![0]));

    let rules = Rules {
        defer: false,
        ..rules
    };
    let report = commit_group(&Fake::default(), &work, rules).await;
    assert_eq!(report.failed, failed(&[(0, "no answer in 20 ms")]));
}

#[tokio::test]
async fn no_more_tables_run_at_once_than_allowed() {
    for (parallel, most) in [(0, 1), (1, 1), (3, 3), (100, 20)] {
        let fake = Fake::default();
        let rules = Rules { parallel, ..RULES };
        let report = commit_group(&fake, &[Table::Good; 20], rules).await;
        assert_eq!(report.committed, 20);
        assert_eq!(fake.most.load(Ordering::SeqCst), most, "{parallel}");
    }
}

#[tokio::test]
async fn an_empty_group_is_closed() {
    let report = commit_group(&Fake::default(), &[], RULES).await;
    assert_eq!(report.committed, 0);
    assert!(report.failed.is_empty());
}

#[tokio::test]
async fn a_lock_holds_one_table_only() {
    let locks = TableLocks::<u32>::default();
    let short = Duration::from_millis(20);
    let mut first = locks.lock("a").await;
    *first = 7;
    assert!(timeout(short, locks.lock("a")).await.is_err());
    assert!(timeout(LONG, locks.lock("b")).await.is_ok());
    drop(first);
    assert_eq!(*timeout(LONG, locks.lock("a")).await.unwrap(), 7);
}

// SPDX-License-Identifier: Apache-2.0
use std::sync::{Arc, Mutex, PoisonError};

use super::super::mark::StagedFor;
use super::*;

/// What the server of a test holds, shared by its sessions.
#[derive(Debug, Default)]
struct Store {
    mark: Option<Vec<Option<String>>>,
    log: Vec<String>,
    /// The statement that fails, by its first word, and the SQLSTATE.
    fails: Option<(&'static str, Option<&'static str>)>,
    /// The update of the mark finds no row.
    update_misses: bool,
}

struct Fake(Arc<Mutex<Store>>);

fn error(state: Option<&str>) -> ServerError {
    ServerError::new("refused".into(), state.map(Into::into), None, "refused")
}

impl Fake {
    fn step(&self, text: &str) -> Result<(), ServerError> {
        let mut store = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let word = text.split(' ').next().unwrap_or_default();
        store.log.push(word.to_owned());
        match store.fails {
            Some((fails, state)) if fails == word => Err(error(state)),
            _ => Ok(()),
        }
    }
}

impl Transactions for Fake {
    fn begin<'a>(&'a mut self, _: &'a Limits) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async { self.step("BEGIN") })
    }

    fn ask<'a>(
        &'a mut self,
        text: &'a str,
        values: &'a [Option<&'a str>],
    ) -> BoxFuture<'a, Result<Texts, ServerError>> {
        Box::pin(async move {
            self.step(text)?;
            let mut store = self.0.lock().unwrap();
            let value = |at: usize| values[at].map(str::to_owned);
            Ok(match text.split(' ').next().unwrap() {
                "INSERT" if store.mark.is_some() => vec![],
                "INSERT" => {
                    let oid = Some("9".to_owned());
                    store.mark = Some(vec![
                        value(2),
                        value(3),
                        value(4),
                        None,
                        value(6),
                        value(7),
                        oid,
                    ]);
                    vec![vec![value(0)]]
                }
                "SELECT" => store.mark.clone().into_iter().collect(),
                "UPDATE" if store.update_misses => vec![],
                _ => vec![vec![value(0)]],
            })
        })
    }

    fn apply<'a>(
        &'a mut self,
        text: &'a str,
        _: &'a [Type],
        _: &'a [Parameter<'a>],
    ) -> BoxFuture<'a, Result<u64, ServerError>> {
        Box::pin(async move { self.step(text).map(|()| 1) })
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        Box::pin(async {
            self.step("COMMIT").map_err(|error| match error.state() {
                Some(_) => CommitError::RolledBack(error),
                None => CommitError::Unknown(error),
            })
        })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        Box::pin(async { self.step("ROLLBACK") })
    }
}

struct Follows(bool);

impl Lineage for Follows {
    fn follows(&self, _: &str) -> bool {
        self.0
    }
}

struct OneStatement;

impl Rows for OneStatement {
    fn write<'a>(
        &'a self,
        session: &'a mut dyn Transactions,
        above: Option<i64>,
    ) -> BoxFuture<'a, Result<(), RowsError>> {
        Box::pin(async move {
            session.apply(&format!("ROWS>{above:?}"), &[], &[]).await?;
            Ok(())
        })
    }
}

const GROUP: Group = Group {
    epoch: 5,
    committed_through: Some(4),
    recovered: false,
    recovered_has_rows: false,
    staged_for: StagedFor::Here,
};

fn mark(epoch: Option<&str>) -> Option<Vec<Option<String>>> {
    let query = "query-a".to_owned();
    let run = "run-1".to_owned();
    let epoch = epoch.map(str::to_owned);
    Some(vec![
        Some("1".into()),
        Some(query),
        Some("7".into()),
        epoch,
        Some(run),
        None,
        Some("9".into()),
    ])
}

fn limits() -> Limits {
    Limits {
        lock: Duration::from_secs(90),
        statement: None,
        idle: Duration::from_secs(60),
        zone: "UTC".into(),
    }
}

fn owner() -> Owner {
    Owner {
        scope: "q".into(),
        sink_id: "sink-0".into(),
        query_id: "query-a".into(),
        target_oid: 7,
        target_name: "public.t".into(),
        writer: "run-2".into(),
        token: None,
    }
}

async fn commit(store: Store, follows: bool) -> (Result<Outcome, Failure>, String) {
    let store = Arc::new(Mutex::new(store));
    let owner = owner();
    let row = MarkRow {
        table: "m",
        oid: 9,
        owner: &owner,
        lineage: &Follows(follows),
    };
    let session = Box::new(Fake(Arc::clone(&store)));
    let limits = limits();
    let done = row
        .commit(session, &limits, GROUP, OnLostMark::Fail, &OneStatement)
        .await
        .map(|(_, outcome)| outcome);
    let log = store.lock().unwrap().log.join(" ");
    (done, log)
}

#[tokio::test]
async fn rows_and_mark_are_written_in_one_transaction() {
    let store = Store {
        mark: mark(Some("4")),
        ..Store::default()
    };
    let (done, log) = commit(store, true).await;
    assert_eq!(done.unwrap(), Outcome::Committed);
    assert_eq!(log, "BEGIN INSERT SELECT ROWS>Some(4) UPDATE COMMIT");
}

#[tokio::test]
async fn a_group_that_is_there_already_writes_nothing() {
    let store = Store {
        mark: mark(Some("5")),
        ..Store::default()
    };
    let (done, log) = commit(store, true).await;
    assert_eq!(done.unwrap(), Outcome::Already);
    assert_eq!(log, "BEGIN INSERT SELECT ROLLBACK");
}

#[tokio::test]
async fn a_missing_row_is_written_first() {
    let (done, log) = commit(Store::default(), true).await;
    assert_eq!(done.unwrap(), Outcome::Committed);
    assert_eq!(log, "BEGIN INSERT SELECT ROWS>None UPDATE COMMIT");
}

#[tokio::test]
async fn a_refused_run_writes_no_row() {
    let store = Store {
        mark: mark(Some("4")),
        ..Store::default()
    };
    let (done, log) = commit(store, false).await;
    let refused = matches!(done, Err(Failure::Refused(Refusal::Writer { .. })));
    assert!(refused, "{done:?}");
    assert_eq!(log, "BEGIN INSERT SELECT");
}

/// The caller tries again after these, so it must know which of them left the outcome open.
#[tokio::test]
async fn a_failure_says_what_is_known() {
    let known = [
        ("BEGIN", false),
        ("SELECT", false),
        ("ROWS>Some(4)", true),
        ("COMMIT", true),
    ];
    for (statement, read) in known {
        let store = Store {
            mark: mark(Some("4")),
            fails: Some((statement, Some("40001"))),
            ..Store::default()
        };
        let (done, _) = commit(store, true).await;
        let Err(Failure::Server { mark_read, .. }) = done else {
            panic!("{statement}: {done:?}");
        };
        assert_eq!(mark_read, read, "{statement}");
    }
    let store = Store {
        mark: mark(Some("4")),
        fails: Some(("COMMIT", None)),
        ..Store::default()
    };
    let (done, _) = commit(store, true).await;
    assert!(matches!(done, Err(Failure::Unknown(_))), "{done:?}");
}

#[tokio::test]
async fn rows_without_their_mark_are_not_committed() {
    let store = Store {
        mark: mark(Some("4")),
        update_misses: true,
        ..Store::default()
    };
    let (done, log) = commit(store, true).await;
    assert!(matches!(done, Err(Failure::Table(_))), "{done:?}");
    assert_eq!(log, "BEGIN INSERT SELECT ROWS>Some(4) UPDATE");
}

#[tokio::test]
async fn a_claim_gives_the_epoch_and_touches_no_row_of_the_target() {
    let store = Arc::new(Mutex::new(Store {
        mark: mark(Some("4")),
        ..Store::default()
    }));
    let owner = owner();
    let row = MarkRow {
        table: "m",
        oid: 9,
        owner: &owner,
        lineage: &Follows(true),
    };
    let limits = limits();
    let session = Box::new(Fake(Arc::clone(&store)));
    let (_, epoch) = row
        .claim(session, &limits, unsaid(Some(4)), OnLostMark::Fail)
        .await
        .unwrap();
    assert_eq!(epoch, Some(4));
    let log = store.lock().unwrap().log.join(" ");
    assert_eq!(log, "BEGIN INSERT SELECT UPDATE COMMIT");
}

fn unsaid(unsaid: Option<i64>) -> Waiting {
    Waiting {
        newest: unsaid,
        unsaid,
    }
}

/// Claims the row of a mark table that the sink checked as `oid`.
async fn claim(
    store: Store,
    oid: u32,
    prove: Option<i64>,
) -> (Result<Option<i64>, Failure>, String) {
    let store = Arc::new(Mutex::new(store));
    let owner = owner();
    let row = MarkRow {
        table: "m",
        oid,
        owner: &owner,
        lineage: &Follows(true),
    };
    let session = Box::new(Fake(Arc::clone(&store)));
    let limits = limits();
    let done = row
        .claim(session, &limits, unsaid(prove), OnLostMark::Fail)
        .await;
    let log = store.lock().unwrap().log.join(" ");
    (done.map(|(_, epoch)| epoch), log)
}

#[tokio::test]
async fn a_claim_that_needs_a_proof_makes_no_row() {
    let (done, log) = claim(Store::default(), 9, Some(4)).await;
    let refused = matches!(done, Err(Failure::Refused(Refusal::Unproven)));
    assert!(refused, "{done:?}");
    assert_eq!(log, "BEGIN INSERT SELECT", "the new row is not committed");

    let (done, _) = claim(Store::default(), 9, None).await;
    assert_eq!(done.unwrap(), None);
    // A row that is there proves only what it holds: it may be a copy from before the commit.
    for (stored, proven) in [(None, false), (Some("3"), false), (Some("4"), true)] {
        let there = Store {
            mark: mark(stored),
            ..Store::default()
        };
        let (done, log) = claim(there, 9, Some(4)).await;
        assert_eq!(done.is_ok(), proven, "{stored:?} {done:?}");
        assert_eq!(log.contains("COMMIT"), proven, "{stored:?} {log}");
    }
}

#[tokio::test]
async fn a_mark_table_made_again_is_not_the_one_that_was_checked() {
    let made_again = || {
        let mut row = mark(None).unwrap();
        row[6] = Some("10".into());
        Store {
            mark: Some(row),
            ..Store::default()
        }
    };
    let (claimed, log) = claim(made_again(), 9, None).await;
    assert!(matches!(claimed, Err(Failure::Table(_))), "{claimed:?}");
    assert_eq!(log, "BEGIN INSERT SELECT");
    let (committed, log) = commit(made_again(), true).await;
    assert!(matches!(committed, Err(Failure::Table(_))), "{committed:?}");
    assert_eq!(log, "BEGIN INSERT SELECT");
}

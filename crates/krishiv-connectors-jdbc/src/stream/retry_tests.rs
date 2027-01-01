// SPDX-License-Identifier: Apache-2.0
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio_postgres::types::Type;

use super::super::group::{RowsError, Texts};
use super::super::mark::{Lineage, Owner, StagedFor};
use super::*;
use crate::write::encode::Parameter;
use crate::write::session::CommitError;

/// What goes wrong in one session of a test.
#[derive(Debug, Clone, Copy)]
enum Fault {
    Nothing,
    /// The connection cannot be opened.
    Dial,
    /// The engine does not allow the connection.
    Forbidden,
    /// Locking the mark row fails with this SQLSTATE.
    Lock(&'static str),
    /// Writing the rows fails with this SQLSTATE.
    Rows(&'static str),
    /// The staged rows cannot be read.
    Staged,
    /// The connection ends at the `COMMIT`; the flag says whether the server stored it.
    Cut(bool),
    /// The `ROLLBACK` gets no answer.
    Rollback,
    /// The `COMMIT` is stored and its answer never comes.
    Silent,
}

/// A database of one mark, with one fault for each session that is opened.
#[derive(Debug, Default)]
struct Database {
    epoch: Option<i64>,
    faults: VecDeque<Fault>,
    writes: u32,
    opened: u32,
}

type Shared = Arc<Mutex<Database>>;

struct Server(Shared);

struct Fake {
    database: Shared,
    fault: Fault,
    epoch: Option<i64>,
}

fn error(state: Option<&str>) -> ServerError {
    ServerError::new("refused".into(), state.map(Into::into), None, "refused")
}

impl Open for Server {
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Transactions>, OpenError>> {
        Box::pin(async {
            let mut database = self.0.lock().unwrap();
            database.opened += 1;
            let fault = database.faults.pop_front().unwrap_or(Fault::Nothing);
            match fault {
                Fault::Dial => Err(error(None).into()),
                Fault::Forbidden => Err(OpenError::Refused("not allowed".into())),
                _ => Ok(Box::new(Fake {
                    database: Arc::clone(&self.0),
                    fault,
                    epoch: None,
                }) as Box<dyn Transactions>),
            }
        })
    }
}

impl Transactions for Fake {
    fn begin<'a>(&'a mut self, _: &'a Limits) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async { Ok(()) })
    }

    fn ask<'a>(
        &'a mut self,
        text: &'a str,
        values: &'a [Option<&'a str>],
    ) -> BoxFuture<'a, Result<Texts, ServerError>> {
        Box::pin(async move {
            if let Fault::Lock(state) = self.fault {
                return Err(error(Some(state)));
            }
            if text.starts_with("INSERT") {
                return Ok(vec![]);
            }
            if text.starts_with("UPDATE") {
                self.epoch = values[2].map(|epoch| epoch.parse().unwrap());
                return Ok(vec![vec![None]]);
            }
            let epoch = self.database.lock().unwrap().epoch;
            Ok(vec![vec![
                Some("1".into()),
                Some("query-a".into()),
                Some("7".into()),
                epoch.map(|epoch| epoch.to_string()),
                Some("run-1".into()),
                None,
                Some("9".into()),
            ]])
        })
    }

    fn apply<'a>(
        &'a mut self,
        _: &'a str,
        _: &'a [Type],
        _: &'a [Parameter<'a>],
    ) -> BoxFuture<'a, Result<u64, ServerError>> {
        Box::pin(async {
            self.database.lock().unwrap().writes += 1;
            match self.fault {
                Fault::Rows(state) => Err(error(Some(state))),
                // `OneRow` turns this state into a failure to read the staged rows.
                Fault::Staged => Err(error(Some("staged"))),
                _ => Ok(1),
            }
        })
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        Box::pin(async {
            if matches!(self.fault, Fault::Silent) {
                self.database.lock().unwrap().epoch = self.epoch;
                std::future::pending::<()>().await;
            }
            let cut = matches!(self.fault, Fault::Cut(_));
            if !matches!(self.fault, Fault::Cut(false)) {
                self.database.lock().unwrap().epoch = self.epoch;
            }
            if cut {
                Err(CommitError::Unknown(error(None)))
            } else {
                Ok(())
            }
        })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        let lost = matches!(self.fault, Fault::Rollback);
        Box::pin(async move { if lost { Err(error(None)) } else { Ok(()) } })
    }
}

struct OneRow;

impl Rows for OneRow {
    fn write<'a>(
        &'a self,
        session: &'a mut dyn Transactions,
        _: Option<i64>,
    ) -> BoxFuture<'a, Result<(), RowsError>> {
        Box::pin(async move {
            match session.apply("ROWS", &[], &[]).await {
                Err(error) if error.state() == Some("staged") => {
                    Err(RowsError::Staged("the file is gone".into()))
                }
                other => Ok(other.map(|_| ())?),
            }
        })
    }
}

struct Follows;

impl Lineage for Follows {
    fn follows(&self, _: &str) -> bool {
        true
    }
}

/// Commits epoch 5 over a mark at 4. Gives the result, the sessions opened, how often the rows were
/// written, and the mark after it.
async fn run(faults: &[Fault]) -> (Result<Done, GiveUp>, u32, u32, Option<i64>) {
    let shared = Arc::new(Mutex::new(Database {
        epoch: Some(4),
        faults: faults.iter().copied().collect(),
        ..Database::default()
    }));
    let owner = Owner {
        scope: "q".into(),
        sink_id: "sink-0".into(),
        query_id: "query-a".into(),
        target_oid: 7,
        target_name: "public.t".into(),
        writer: "run-1".into(),
        token: None,
    };
    let mark = MarkRow {
        table: "m",
        oid: 9,
        owner: &owner,
        lineage: &Follows,
    };
    let limits = Limits {
        lock: Duration::from_secs(90),
        statement: None,
        idle: Duration::from_secs(60),
        zone: "UTC".into(),
    };
    let group = Group {
        epoch: 5,
        committed_through: Some(4),
        recovered: false,
        recovered_has_rows: false,
        staged_for: StagedFor::Here,
    };
    let retries = Retries {
        most: 2,
        backoff: Duration::ZERO,
    };
    let server = Server(Arc::clone(&shared));
    let done = commit(
        &server,
        None,
        &mark,
        &limits,
        group,
        OnLostMark::Fail,
        &OneRow,
        retries,
    )
    .await;
    let database = shared.lock().unwrap();
    (done, database.opened, database.writes, database.epoch)
}

#[tokio::test]
async fn a_transient_failure_is_tried_again_over_a_new_session() {
    for fault in [
        Fault::Dial,
        Fault::Lock("55P03"),
        Fault::Rows("40P01"),
        Fault::Rows("57P01"),
    ] {
        let (done, opened, _, epoch) = run(&[fault]).await;
        let done = done.unwrap();
        assert_eq!(
            (done.outcome, done.retries),
            (Outcome::Committed, 1),
            "{fault:?}"
        );
        assert_eq!((opened, epoch), (2, Some(5)), "{fault:?}");
    }
}

#[tokio::test]
async fn a_permanent_failure_is_not_tried_again() {
    for fault in [
        Fault::Lock("42501"),
        Fault::Rows("23505"),
        Fault::Rows("22003"),
        Fault::Staged,
    ] {
        let (done, opened, _, epoch) = run(&[fault]).await;
        assert!(
            matches!(done, Err(GiveUp::Failed(_))),
            "{fault:?}: {done:?}"
        );
        assert_eq!((opened, epoch), (1, Some(4)), "{fault:?}");
    }
    let (done, opened, ..) = run(&[Fault::Forbidden]).await;
    assert!(matches!(done, Err(GiveUp::Refused(_))), "{done:?}");
    assert_eq!(opened, 1);
}

#[tokio::test]
async fn a_stored_commit_without_an_answer_is_not_written_twice() {
    let (done, _, writes, epoch) = run(&[Fault::Cut(true)]).await;
    assert_eq!(done.unwrap().outcome, Outcome::Committed);
    assert_eq!((writes, epoch), (1, Some(5)));
}

#[tokio::test(start_paused = true)]
async fn a_commit_whose_answer_never_comes_is_given_up_and_settled() {
    let (done, opened, writes, epoch) = run(&[Fault::Silent]).await;
    assert_eq!(done.unwrap().outcome, Outcome::Committed);
    assert_eq!((opened, writes, epoch), (2, 1, Some(5)));
}

#[tokio::test]
async fn a_lost_commit_is_written_again() {
    let (done, _, writes, epoch) = run(&[Fault::Cut(false)]).await;
    assert_eq!(done.unwrap().outcome, Outcome::Committed);
    assert_eq!((writes, epoch), (2, Some(5)));
}

/// Until the mark was read again, the error must not say that the group was not stored.
#[tokio::test]
async fn an_open_outcome_is_reported_as_open() {
    for stored in [true, false] {
        let cut = Fault::Cut(stored);
        for later in [Fault::Dial, Fault::Lock("55P03")] {
            let (done, opened, ..) = run(&[cut, later, later]).await;
            assert!(
                matches!(done, Err(GiveUp::Unknown(_))),
                "{later:?}: {done:?}"
            );
            assert_eq!(opened, 3);
        }
        let (done, ..) = run(&[cut, Fault::Forbidden]).await;
        assert!(matches!(done, Err(GiveUp::RefusedUnknown(_))), "{done:?}");
        let (done, ..) = run(&[cut, Fault::Lock("42501")]).await;
        assert!(matches!(done, Err(GiveUp::Unknown(_))), "{done:?}");
    }
}

/// A mark that holds the group does not settle the outcome as "not stored", whatever fails next.
#[tokio::test]
async fn a_failed_rollback_of_a_stored_group_leaves_it_open() {
    let faults = [Fault::Cut(true), Fault::Rollback, Fault::Lock("42501")];
    let (done, opened, writes, _) = run(&faults).await;
    assert!(matches!(done, Err(GiveUp::Unknown(_))), "{done:?}");
    assert_eq!((opened, writes), (3, 1));
}

/// The rows are written only when the mark, under its lock, was below the group.
#[tokio::test]
async fn reading_the_mark_settles_a_lost_commit() {
    for later in [Fault::Rows("23505"), Fault::Staged] {
        let (done, _, _, epoch) = run(&[Fault::Cut(false), later]).await;
        assert!(
            matches!(done, Err(GiveUp::Failed(_))),
            "{later:?}: {done:?}"
        );
        assert_eq!(epoch, Some(4));
    }
}

#[test]
fn waits_double_up_to_a_limit() {
    let base = Duration::from_millis(200);
    for (tried, full) in [
        (0, 200),
        (1, 400),
        (3, 1600),
        (20, 30_000),
        (u32::MAX, 30_000),
    ] {
        let full = Duration::from_millis(full);
        assert_eq!(wait(base, tried, 0), full / 2);
        let most = wait(base, tried, 1023);
        assert!(most > full / 2 && most < full, "{most:?}");
    }
}

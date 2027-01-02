// SPDX-License-Identifier: Apache-2.0
//! One group commit: the rows of a group and its mark in one transaction, and the claim of a run
//! that takes over from an earlier one.
//!
//! Each function owns its session and gives it back only after a clean end. In every other case,
//! also when its future is dropped, the connection closes and the server rolls back.

use std::fmt;
use std::time::Duration;

use futures::future::BoxFuture;
use tokio_postgres::types::Type;

use super::mark::{
    FORMAT, Group, Lineage, Mark, OnLostMark, Owner, Refusal, Step, Waiting, claim, decide,
    epoch_of,
};
use crate::write::encode::Parameter;
use crate::write::session::{CommitError, ServerError};

/// The longest wait for the answer to a `COMMIT`: without one a lost answer on a connection that
/// stays open is waited for for ever. The next attempt reads the mark, so giving up early is safe.
const COMMIT_WAIT: Duration = Duration::from_secs(300);

/// The settings of one transaction. They end with it, so a pooler may give the connection away.
#[derive(Debug, Clone)]
pub struct Limits {
    /// How long a statement waits for a lock.
    pub lock: Duration,
    /// Nothing leaves the server's own limit.
    pub statement: Option<Duration>,
    /// How long the transaction may sit without a statement.
    pub idle: Duration,
    /// The zone as the server reads it.
    pub zone: String,
}

/// The rows of an answer, each value in its text form.
pub type Texts = Vec<Vec<Option<String>>>;

/// What the sink asks of a signed-in session. No statement is named and no setting outlives its
/// transaction, so this works through a pooler that shares connections between transactions.
pub trait Transactions: Send {
    /// Starts a transaction and applies the limits to it.
    fn begin<'a>(&'a mut self, limits: &'a Limits) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Runs one statement whose parameters and result columns are all `text`.
    fn ask<'a>(
        &'a mut self,
        text: &'a str,
        values: &'a [Option<&'a str>],
    ) -> BoxFuture<'a, Result<Texts, ServerError>>;

    /// Runs one statement with typed parameters, and gives the number of rows it changed.
    fn apply<'a>(
        &'a mut self,
        text: &'a str,
        types: &'a [Type],
        values: &'a [Parameter<'a>],
    ) -> BoxFuture<'a, Result<u64, ServerError>>;

    /// Commits. The request is sent once.
    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>>;

    /// Ends the transaction without its changes.
    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>>;
}

/// The rows of a group. A commit that is tried again asks for them again.
pub trait Rows: Send + Sync {
    /// Writes the rows of the epochs above `above`; of all epochs for `None`.
    fn write<'a>(
        &'a self,
        session: &'a mut dyn Transactions,
        above: Option<i64>,
    ) -> BoxFuture<'a, Result<(), RowsError>>;
}

/// Why the rows of a group were not written.
#[derive(Debug, thiserror::Error)]
pub enum RowsError {
    /// The server refused a statement, or the connection is gone.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// The staged rows cannot be read or sent; the server has no part in it.
    #[error("{0}")]
    Staged(String),
}

/// Why a transaction over the mark did not end well.
#[derive(Debug, thiserror::Error)]
pub enum Failure {
    /// This run may not commit.
    #[error(transparent)]
    Refused(#[from] Refusal),
    /// The server or the connection failed, and nothing of this transaction was stored.
    #[error("{error}")]
    Server {
        /// The server's answer.
        #[source]
        error: ServerError,
        /// Whether the mark was read under its lock and showed that no earlier commit is there.
        /// It is `false` as well when the mark already holds the group.
        mark_read: bool,
    },
    /// No answer to the `COMMIT`: the rows and the mark are both there, or neither is.
    #[error("{0}")]
    Unknown(#[source] ServerError),
    /// The staged rows cannot be read.
    #[error("{0}")]
    Staged(String),
    /// The mark table does not answer as it should.
    #[error("the mark table is not usable: {0}")]
    Table(String),
}

/// What a group commit did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The rows and the mark are stored.
    Committed,
    /// The mark was at the group or above it already.
    Already,
}

/// The one mark row of a sink.
#[derive(Debug)]
pub struct MarkRow<'a> {
    /// The mark table, quoted.
    pub table: &'a str,
    /// The object id it had when the sink checked it.
    pub oid: u32,
    /// What the row belongs to.
    pub owner: &'a Owner,
    /// Whether this run follows the stored one.
    pub lineage: &'a dyn Lineage,
}

impl fmt::Debug for dyn Lineage + '_ {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Lineage")
    }
}

type Session = Box<dyn Transactions>;

fn before(error: ServerError) -> Failure {
    Failure::Server {
        error,
        mark_read: false,
    }
}

fn after(error: ServerError) -> Failure {
    Failure::Server {
        error,
        mark_read: true,
    }
}

/// Reads one value that the table's type says is a number.
fn number<T: std::str::FromStr>(value: Option<&String>, column: &str) -> Result<T, Failure> {
    value
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| Failure::Table(format!("column {column} holds no number")))
}

impl MarkRow<'_> {
    /// Locks the row, which is written first when it is missing, and reads it.
    async fn lock(&self, session: &mut dyn Transactions) -> Result<Mark, Failure> {
        let Self { table, owner, .. } = self;
        let oid = owner.target_oid.to_string();
        let token = owner.token.map(|token| token.to_string());
        let format = FORMAT.to_string();
        // Another run's insert of the same row makes this one wait until that run has ended.
        let insert = format!(
            "INSERT INTO {table} (scope, sink_id, format, query_id, target_oid, target_name, writer, token, epoch) \
             VALUES ($1, $2, $3::smallint, $4::uuid, $5::oid, $6, $7, $8::bigint, NULL) \
             ON CONFLICT (scope, sink_id) DO NOTHING RETURNING scope"
        );
        let values = [
            Some(owner.scope.as_str()),
            Some(owner.sink_id.as_str()),
            Some(format.as_str()),
            Some(owner.query_id.as_str()),
            Some(oid.as_str()),
            Some(owner.target_name.as_str()),
            Some(owner.writer.as_str()),
            token.as_deref(),
        ];
        let made = !session
            .ask(&insert, &values)
            .await
            .map_err(before)?
            .is_empty();
        // The insert holds its lock on the table, so the name means this table until the end.
        let select = format!(
            "SELECT format::text, query_id::text, target_oid::text, epoch::text, writer, token::text, \
             $3::text::pg_catalog.regclass::oid::text \
             FROM {table} WHERE scope = $1 AND sink_id = $2 FOR UPDATE"
        );
        let mut rows = session
            .ask(&select, &[values[0], values[1], Some(table)])
            .await
            .map_err(before)?
            .into_iter();
        let (Some(row), None) = (rows.next(), rows.next()) else {
            return Err(Failure::Table(
                "it does not hold one row for the sink".into(),
            ));
        };
        let [format, query_id, target_oid, epoch, writer, token, oid] = row.as_slice() else {
            return Err(Failure::Table("a mark row has other columns".into()));
        };
        let oid: u32 = number(oid.as_ref(), "oid")?;
        if oid != self.oid {
            // Its rows are gone, and with them what the staged rows of this run are judged by.
            return Err(Failure::Table(format!(
                "{table} was dropped and created again: its object id is {oid} and was {}",
                self.oid
            )));
        }
        let optional = |value: &Option<String>, column| {
            value
                .as_ref()
                .map(|_| number(value.as_ref(), column))
                .transpose()
        };
        Ok(Mark {
            format: number(format.as_ref(), "format")?,
            query_id: query_id.clone().unwrap_or_default(),
            target_oid: number(target_oid.as_ref(), "target_oid")?,
            epoch: optional(epoch, "epoch")?,
            writer: writer.clone(),
            token: optional(token, "token")?,
            made,
        })
    }

    /// Runs an update of the locked row.
    async fn update(
        &self,
        session: &mut dyn Transactions,
        set: &str,
        and: &str,
        values: &[Option<&str>],
    ) -> Result<(), Failure> {
        let text = format!(
            "UPDATE {} SET {set} WHERE scope = $1 AND sink_id = $2 {and} RETURNING scope",
            self.table
        );
        let changed = session.ask(&text, values).await.map_err(after)?.len();
        if changed == 1 {
            Ok(())
        } else {
            // A trigger or a rule on the mark table can do this. Without the mark no row may stay.
            Err(Failure::Table(format!(
                "the update of the mark changed {changed} rows and not one; the target table may \
                 have been dropped and created again"
            )))
        }
    }

    /// Makes this run the owner of the row, and gives the epoch it finds: after this no earlier run
    /// can commit, so the epoch is final.
    ///
    /// `waiting` are the rows that a commit would still write ([`claim`]). When the row cannot answer
    /// for them and `on_lost` leaves them out, it gets their epoch in the same step: no later start
    /// can write them then, also when this one stops before its first commit.
    ///
    /// # Errors
    /// When the row belongs to a run this one did not take over from, it cannot answer for `waiting`,
    /// or the server fails.
    pub async fn claim(
        &self,
        mut session: Session,
        limits: &Limits,
        waiting: Waiting,
        on_lost: OnLostMark,
    ) -> Result<(Session, Option<i64>), Failure> {
        session.begin(limits).await.map_err(before)?;
        let mark = self.lock(&mut *session).await?;
        let owner = self.owner;
        let skipped = claim(&mark, owner, self.lineage, waiting, on_lost)?;
        let skipped_text = skipped.map(|epoch| epoch.to_string());
        let oid = owner.target_oid.to_string();
        let token = owner.token.map(|token| token.to_string());
        // The row of a query that this one replaces becomes this query's in the same step. With the
        // new token beside the old query id, the next commit would refuse its own row. In a SET list
        // the columns on the right still have their old values.
        let mut set = "epoch = CASE WHEN query_id = $3::uuid THEN epoch END, query_id = $3::uuid, writer = $4, \
                       token = $5::bigint";
        let mut values = vec![
            Some(owner.scope.as_str()),
            Some(owner.sink_id.as_str()),
            Some(owner.query_id.as_str()),
            Some(owner.writer.as_str()),
            token.as_deref(),
        ];
        if skipped.is_some() {
            // With the table: an epoch counts only beside the one it is for.
            set = "query_id = $3::uuid, writer = $4, token = $5::bigint, epoch = $6::bigint, \
                   target_oid = $7::oid, target_name = $8";
            values.extend([
                skipped_text.as_deref(),
                Some(oid.as_str()),
                Some(owner.target_name.as_str()),
            ]);
        }
        self.update(&mut *session, set, "", &values).await?;
        end(session)
            .await
            .map(|session| (session, skipped.or_else(|| epoch_of(&mark, owner))))
    }

    /// Commits `group` with its rows, once however often it is asked.
    ///
    /// After [`Failure::Unknown`] the same call over a new session settles the outcome: it waits for
    /// the lock that the lost transaction may still hold, and then finds the mark or does not.
    ///
    /// # Errors
    /// When the mark refuses the commit, or the server, the connection or the staged rows fail.
    pub async fn commit(
        &self,
        mut session: Session,
        limits: &Limits,
        group: Group,
        on_lost: OnLostMark,
        rows: &dyn Rows,
    ) -> Result<(Session, Outcome), Failure> {
        session.begin(limits).await.map_err(before)?;
        let mark = self.lock(&mut *session).await?;
        match decide(&mark, self.owner, self.lineage, group, on_lost)? {
            Step::Done => {
                // `before`: the group is stored, so an unanswered COMMIT of it stays unsettled.
                session.rollback().await.map_err(before)?;
                return Ok((session, Outcome::Already));
            }
            Step::MarkOnly => {}
            Step::Apply { above } => {
                rows.write(&mut *session, above)
                    .await
                    .map_err(|error| match error {
                        RowsError::Server(error) => after(error),
                        RowsError::Staged(text) => Failure::Staged(text),
                    })?;
            }
        }
        let owner = self.owner;
        let epoch = group.epoch.to_string();
        let oid = owner.target_oid.to_string();
        let token = owner.token.map(|token| token.to_string());
        self.update(
            &mut *session,
            "epoch = $3::bigint, query_id = $4::uuid, target_oid = $5::oid, target_name = $6, writer = $7, \
             token = $8::bigint, committed_at = now()",
            // The rows went to the table by name; the write holds its lock until the COMMIT.
            "AND $6::text::pg_catalog.regclass = $5::oid",
            &[
                Some(&owner.scope),
                Some(&owner.sink_id),
                Some(&epoch),
                Some(&owner.query_id),
                Some(&oid),
                Some(&owner.target_name),
                Some(&owner.writer),
                token.as_deref(),
            ],
        )
        .await?;
        end(session)
            .await
            .map(|session| (session, Outcome::Committed))
    }
}

async fn end(mut session: Session) -> Result<Session, Failure> {
    let answer = tokio::time::timeout(COMMIT_WAIT, session.commit())
        .await
        .unwrap_or_else(|_| {
            let text = "the server did not answer the COMMIT";
            Err(CommitError::Unknown(ServerError::new(
                text.to_owned(),
                None,
                None,
                text,
            )))
        });
    match answer {
        Ok(()) => Ok(session),
        Err(CommitError::RolledBack(error)) => Err(after(error)),
        Err(CommitError::Unknown(error)) => Err(Failure::Unknown(error)),
    }
}

#[cfg(test)]
#[path = "group_tests.rs"]
mod tests;

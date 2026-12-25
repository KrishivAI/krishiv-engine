// SPDX-License-Identifier: Apache-2.0
//! The session of the streaming sink: every statement is unnamed and every setting is local to its
//! transaction, so a pooler may share the connection between transactions.

use std::future::Future;
use std::time::Duration;

use futures::TryStreamExt;
use futures::future::BoxFuture;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{ToSql, Type};

use super::{PgSession, failed, server_zone};
use crate::stream::group::{Limits, Texts, Transactions};
use crate::write::commit::{CommitResult, judge};
use crate::write::encode::Parameter;
use crate::write::session::{CommitError, ServerError};

/// Limits that end with the transaction. `synchronous_commit` is raised from `off` only, because
/// a mark that a crash of the server can lose is no mark.
const LOCAL: &str = "SELECT set_config('lock_timeout', $1, true), \
     set_config('idle_in_transaction_session_timeout', $2, true), \
     set_config('TimeZone', $3, true), \
     set_config('statement_timeout', coalesce($4, current_setting('statement_timeout')), true), \
     set_config('synchronous_commit', CASE current_setting('synchronous_commit') \
     WHEN 'off' THEN 'on' ELSE current_setting('synchronous_commit') END, true)";

fn millis(limit: Duration) -> String {
    // Zero would mean no limit.
    format!("{}ms", limit.as_millis().max(1))
}

impl<C, E> Transactions for PgSession<C>
where
    C: Future<Output = Result<(), E>> + Unpin + Send + 'static,
    E: Send + 'static,
{
    fn begin<'a>(&'a mut self, limits: &'a Limits) -> BoxFuture<'a, Result<(), ServerError>> {
        let Self { client, link, .. } = self;
        Box::pin(link.drive(async move {
            client
                .batch_execute("BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE")
                .await
                .map_err(failed)?;
            let (lock, idle) = (millis(limits.lock), millis(limits.idle));
            let zone = server_zone(&limits.zone);
            let statement = limits.statement.map(millis);
            let values: [(&(dyn ToSql + Sync), Type); 4] = [
                (&lock, Type::TEXT),
                (&idle, Type::TEXT),
                (&zone, Type::TEXT),
                (&statement, Type::TEXT),
            ];
            client.query_typed(LOCAL, &values).await.map_err(failed)?;
            Ok(())
        }))
    }

    fn ask<'a>(
        &'a mut self,
        text: &'a str,
        values: &'a [Option<&'a str>],
    ) -> BoxFuture<'a, Result<Texts, ServerError>> {
        let Self { client, link, .. } = self;
        Box::pin(link.drive(async move {
            let values: Vec<(&(dyn ToSql + Sync), Type)> = values
                .iter()
                .map(|value| (value as &(dyn ToSql + Sync), Type::TEXT))
                .collect();
            let rows = client.query_typed(text, &values).await.map_err(failed)?;
            rows.iter()
                .map(|row| (0..row.len()).map(|column| row.try_get(column)).collect())
                .collect::<Result<_, _>>()
                .map_err(failed)
        }))
    }

    fn apply<'a>(
        &'a mut self,
        text: &'a str,
        types: &'a [Type],
        values: &'a [Parameter<'a>],
    ) -> BoxFuture<'a, Result<u64, ServerError>> {
        let Self { client, link, .. } = self;
        Box::pin(link.drive(async move {
            let values = values.iter().zip(types.iter().cycle().cloned());
            let rows = client.query_typed_raw(text, values).await.map_err(failed)?;
            let mut rows = std::pin::pin!(rows);
            while rows.try_next().await.map_err(failed)?.is_some() {}
            Ok(rows.rows_affected().unwrap_or(0))
        }))
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        let Self { client, link, .. } = self;
        Box::pin(link.drive(async move {
            client.batch_execute("COMMIT").await.map_err(|error| {
                match judge(error.code().map(SqlState::code)) {
                    CommitResult::RolledBack => CommitError::RolledBack(failed(error)),
                    CommitResult::Unknown => CommitError::Unknown(failed(error)),
                }
            })
        }))
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        let Self { client, link, .. } = self;
        Box::pin(link.drive(async move { client.batch_execute("ROLLBACK").await.map_err(failed) }))
    }
}

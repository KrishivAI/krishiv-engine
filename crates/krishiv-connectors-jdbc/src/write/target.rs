// SPDX-License-Identifier: Apache-2.0
//! Makes the target table ready, over one session, before the first row is sent.

use tokio_postgres::Client;

use crate::connect::server_message;
use crate::dialect::{ColumnType, Dialect, TypeRules};
use crate::sql::Statement;
use crate::write::columns::{ColumnError, Field, Names, create_list, insert_names};
use crate::write::modes::{AlreadyExists, Plan, SaveMode, plan};
use crate::write::options::WriteOptions;
use crate::write::transaction::set;

/// Why the table is not ready.
#[derive(Debug, thiserror::Error)]
pub enum TargetError {
    /// The save mode does not take a table that exists.
    #[error(transparent)]
    AlreadyExists(#[from] AlreadyExists),
    /// The columns do not fit.
    #[error(transparent)]
    Columns(#[from] ColumnError),
    /// The server or the driver refused.
    #[error("{}", server_message(.0))]
    Server(#[source] tokio_postgres::Error),
}

/// What is written, apart from the rows.
#[derive(Debug, Clone, Copy)]
pub struct Shape<'a> {
    /// The columns of the `DataFrame`.
    pub fields: &'a [Field],
    /// `createTableColumnTypes`, parsed.
    pub given_types: &'a [(String, ColumnType)],
    /// How names are compared.
    pub names: Names,
    /// What the column types depend on.
    pub rules: TypeRules,
}

/// A table that is ready.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ready {
    /// The columns an insert names, or nothing when no row is to be written.
    pub columns: Option<Vec<String>>,
    /// Why the comment was not set. Spark only warns.
    pub comment_failed: Option<String>,
}

async fn run(client: &Client, text: &str) -> Result<(), TargetError> {
    // `execute` prepares the text, so the server takes one statement only.
    client
        .execute(text, &[])
        .await
        .map(|_| ())
        .map_err(TargetError::Server)
}

/// Whether the table exists. Spark 4.0 takes any error for a missing table; as from 4.1 on, only the
/// errors that say so count here.
async fn exists(client: &Client, dialect: &dyn Dialect, table: &str) -> Result<bool, TargetError> {
    // Run and not only prepared, because the server checks the right to read when it runs.
    match client.query(&dialect.exists_text(table), &[]).await {
        Ok(_) => Ok(true),
        Err(error)
            if error
                .code()
                .is_some_and(|state| dialect.is_not_found(state.code())) =>
        {
            Ok(false)
        }
        Err(error) => Err(TargetError::Server(error)),
    }
}

/// The table's column names; nothing when the server refuses to give them, as in Spark.
async fn table_columns(
    client: &Client,
    options: &WriteOptions,
) -> Result<Option<Vec<String>>, TargetError> {
    let text = Statement::schema(&options.common);
    match client.prepare(text.inner()).await {
        Ok(statement) => Ok(Some(
            statement
                .columns()
                .iter()
                .map(|column| column.name().to_owned())
                .collect(),
        )),
        Err(error) if error.as_db_error().is_some() => Ok(None),
        Err(error) => Err(TargetError::Server(error)),
    }
}

/// Does what `mode` asks to the table and gives the columns to insert into. Each statement stands on
/// its own, as in Spark, so a failed write can leave the table empty or gone. The caller has checked
/// the right to change it, and polls the session's connection.
///
/// # Errors
/// [`TargetError`]. The types of a new table are checked before the old one is dropped; Spark drops
/// first.
pub async fn prepare(
    client: &Client,
    dialect: &dyn Dialect,
    options: &WriteOptions,
    mode: SaveMode,
    shape: Shape<'_>,
) -> Result<Ready, TargetError> {
    let table = &options.table;
    let seconds = options.common.query_timeout;
    if seconds > 0 {
        // It also bounds the wait for a lock on the table.
        set(client, "statement_timeout", &format!("{seconds}s"))
            .await
            .map_err(TargetError::Server)?;
    }
    let there = exists(client, dialect, table).await?;
    let plan = plan(mode, there, options.truncate, dialect.truncate_cascades())?;
    let mut comment_failed = None;
    let columns = match plan {
        Plan::Nothing => None,
        Plan::Insert | Plan::Truncate => {
            if plan == Plan::Truncate {
                run(
                    client,
                    &dialect.truncate_text(table, options.cascade_truncate),
                )
                .await?;
            }
            let columns = table_columns(client, options).await?;
            Some(insert_names(shape.fields, columns.as_deref(), shape.names)?)
        }
        Plan::Create | Plan::Recreate => {
            let list = create_list(
                dialect,
                shape.fields,
                shape.given_types,
                shape.names,
                shape.rules,
            )?;
            if plan == Plan::Recreate {
                run(client, &dialect.drop_text(table)).await?;
            }
            let create = dialect.create_text(table, &list, &options.create_table_options);
            run(client, &create).await?;
            if !options.table_comment.is_empty() {
                let comment = dialect.comment_text(table, &options.table_comment);
                comment_failed = run(client, &comment).await.err().map(|e| e.to_string());
            }
            Some(insert_names(shape.fields, None, shape.names)?)
        }
    };
    Ok(Ready {
        columns,
        comment_failed,
    })
}

#[cfg(test)]
#[path = "target_tests.rs"]
mod tests;

// SPDX-License-Identifier: Apache-2.0
//! Makes the target table ready, over one session, before the first row is sent.

use crate::dialect::{ColumnType, Dialect, Failure, TypeRules};
use crate::sql::Statement;
use crate::write::columns::{ColumnError, Field, Names, create_list, insert_names};
use crate::write::modes::{AlreadyExists, Plan, SaveMode, plan};
use crate::write::options::WriteOptions;
use crate::write::session::{ServerError, Session};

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
    #[error("{0}")]
    Server(#[source] ServerError),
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

async fn run(session: &mut dyn Session, text: &str) -> Result<(), TargetError> {
    session.run(text).await.map_err(TargetError::Server)
}

/// Whether the table exists. Spark 4.0 takes any error for a missing table; as from 4.1 on, only the
/// errors that say so count here.
async fn exists(
    session: &mut dyn Session,
    dialect: &dyn Dialect,
    table: &str,
) -> Result<bool, TargetError> {
    // Run and not only prepared, because the server checks the right to read when it runs.
    match session.run(&dialect.exists_text(table)).await {
        Ok(()) => Ok(true),
        Err(error)
            if dialect.is_not_found(Failure {
                state: error.state(),
                number: error.number(),
                message: &error.to_string(),
            }) =>
        {
            Ok(false)
        }
        Err(error) => Err(TargetError::Server(error)),
    }
}

/// The table's column names; nothing when the server refuses to give them, as in Spark.
async fn table_columns(
    session: &mut dyn Session,
    options: &WriteOptions,
) -> Result<Option<Vec<String>>, TargetError> {
    let text = Statement::schema(&options.common);
    match session.columns(text.inner()).await {
        Ok(columns) => Ok(Some(columns)),
        Err(error) if error.state().is_some() => Ok(None),
        Err(error) => Err(TargetError::Server(error)),
    }
}

/// Does what `mode` asks to the table and gives the columns to insert into. Each statement stands on
/// its own, as in Spark, so a failed write can leave the table empty or gone. The caller has checked
/// the right to change it.
///
/// # Errors
/// [`TargetError`]. The types of a new table are checked before the old one is dropped; Spark drops
/// first.
pub async fn prepare(
    session: &mut dyn Session,
    dialect: &dyn Dialect,
    options: &WriteOptions,
    mode: SaveMode,
    shape: Shape<'_>,
) -> Result<Ready, TargetError> {
    let table = &options.table;
    let seconds = options.common.query_timeout;
    if seconds > 0 {
        // It also bounds the wait for a lock on the table.
        session
            .limit(seconds.unsigned_abs().into())
            .await
            .map_err(TargetError::Server)?;
    }
    let there = exists(session, dialect, table).await?;
    let plan = plan(mode, there, options.truncate, dialect.truncate_cascades())?;
    let mut comment_failed = None;
    let columns = match plan {
        Plan::Nothing => None,
        Plan::Insert | Plan::Truncate => {
            if plan == Plan::Truncate {
                run(
                    session,
                    &dialect.truncate_text(table, options.cascade_truncate),
                )
                .await?;
            }
            let columns = table_columns(session, options).await?;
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
                run(session, &dialect.drop_text(table)).await?;
            }
            let create = dialect.create_text(table, &list, &options.create_table_options);
            run(session, &create).await?;
            if !options.table_comment.is_empty() {
                comment_failed = match dialect.comment_text(table, &options.table_comment) {
                    Some(comment) => run(session, &comment).await.err().map(|e| e.to_string()),
                    None => Some("Spark sets no table comment in this database".to_owned()),
                };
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
#[cfg(feature = "postgres")]
#[path = "target_tests.rs"]
mod tests;

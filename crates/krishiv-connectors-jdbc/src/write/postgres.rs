// SPDX-License-Identifier: Apache-2.0
//! A session of PostgreSQL. It holds both halves of the driver, so its futures drive the connection
//! themselves and borrow nothing outside it, and an engine can hold it between batches.

pub mod server;
mod unnamed;
pub mod wire;

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::time::Duration;

use futures::future::BoxFuture;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Statement};

use self::wire::declared;
use super::commit::{CommitResult, judge};
use super::encode::Parameter;
use super::session::{CommitError, ServerError, Session};
use super::transaction::{Insert, Settings};
use crate::connect::server_message;
use crate::dialect::ColumnType;

/// How long a goodbye to the server may take. The server ends the session without it too.
const GOODBYE: Duration = Duration::from_secs(1);

/// The driver's half of a session that moves its bytes.
#[derive(Debug)]
struct Link<C> {
    /// None once it has ended. It holds the channels of the answers that are still due, so only
    /// dropping it makes the driver fail them.
    connection: Option<C>,
}

impl<C, E> Link<C>
where
    C: Future<Output = Result<(), E>> + Unpin,
{
    /// Runs `work` while moving the session's bytes. When the connection ends first, it is
    /// dropped and the driver fails `work` with "connection closed", so nothing waits for ever.
    async fn drive<T>(&mut self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        poll_fn(|cx| {
            // The connection goes first: `work` wakes it when it queues a request.
            if let Some(connection) = &mut self.connection
                && Pin::new(connection).poll(cx).is_ready()
            {
                self.connection = None;
            }
            work.as_mut().poll(cx)
        })
        .await
    }

    /// Lets the driver say goodbye after its client was dropped. Nothing depends on it.
    async fn close(self) {
        if let Some(connection) = self.connection {
            let _ = tokio::time::timeout(GOODBYE, connection).await;
        }
    }
}

/// The zone as the server reads it. It takes `+05:30` for a POSIX offset, which counts the other way,
/// so an offset is spelled out in full.
fn server_zone(zone: &str) -> String {
    let offset = ["UTC", "GMT", "UT"]
        .iter()
        .find_map(|prefix| zone.strip_prefix(prefix))
        .unwrap_or(zone);
    let (sign, inverse, digits) = match (offset.strip_prefix('+'), offset.strip_prefix('-')) {
        (Some(digits), _) => ('+', '-', digits),
        (_, Some(digits)) => ('-', '+', digits),
        _ if zone == "Z" => return "UTC".to_owned(),
        _ => return zone.to_owned(),
    };
    let plain: String = digits.chars().filter(|c| *c != ':').collect();
    if plain.is_empty() || plain.len() > 6 || !plain.bytes().all(|b| b.is_ascii_digit()) {
        return zone.to_owned();
    }
    // `5` is `05`; an odd number of digits happens only there.
    let plain = if plain.len() % 2 == 1 {
        format!("0{plain}")
    } else {
        plain
    };
    let mut parts = plain.as_bytes().chunks(2).map(String::from_utf8_lossy);
    let mut part = || parts.next().unwrap_or_else(|| "00".into());
    let time = format!("{}:{}:{}", part(), part(), part());
    format!("<{sign}{time}>{inverse}{time}")
}

/// Whether a value is sent as a local time that the server reads in the session's zone.
fn needs_zone(column: &ColumnType) -> bool {
    match column {
        ColumnType::Array(element) => {
            matches!(
                **element,
                ColumnType::Timestamp | ColumnType::TimestampNanos(_)
            ) || needs_zone(element)
        }
        _ => false,
    }
}

async fn set(client: &Client, name: &str, value: &str) -> Result<(), tokio_postgres::Error> {
    let text = "SELECT set_config($1, $2, false)";
    let statement = client
        .prepare_typed(text, &[Type::TEXT, Type::TEXT])
        .await?;
    client.execute(&statement, &[&name, &value]).await?;
    Ok(())
}

fn failed(error: tokio_postgres::Error) -> ServerError {
    let state = error.code().map(|state| state.code().to_owned());
    ServerError::new(server_message(&error), state, None, error)
}

/// A signed-in session of PostgreSQL.
#[derive(Debug)]
pub struct PgSession<C> {
    client: Client,
    link: Link<C>,
    declared: Vec<Type>,
    /// The last insert and its number of rows. Most inserts have the same number.
    statement: Option<(usize, Statement)>,
    transactional: bool,
    limited: bool,
}

impl<C> PgSession<C> {
    /// The two halves the driver gives. Nothing else may poll `connection`.
    pub fn new(client: Client, connection: C) -> Self {
        Self {
            client,
            link: Link {
                connection: Some(connection),
            },
            declared: Vec::new(),
            statement: None,
            transactional: false,
            limited: false,
        }
    }
}

impl<C, E> Session for PgSession<C>
where
    C: Future<Output = Result<(), E>> + Unpin + Send + 'static,
    E: Send + 'static,
{
    /// A zone the server does not know is an error only when a column needs it.
    fn begin<'a>(
        &'a mut self,
        insert: &'a Insert,
        settings: Settings<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        let Self {
            client,
            link,
            declared: types,
            transactional,
            limited,
            ..
        } = self;
        Box::pin(link.drive(async move {
            if let Err(error) = set(client, "TimeZone", &server_zone(settings.zone)).await {
                let needed = insert.types.iter().flatten().any(needs_zone);
                if needed || error.as_db_error().is_none() {
                    return Err(failed(error));
                }
            }
            if let Some(timeout) = settings.timeout {
                let limit = format!("{}ms", timeout.as_millis());
                set(client, "statement_timeout", &limit)
                    .await
                    .map_err(failed)?;
            }
            let begin = settings.isolation.begin_text();
            if let Some(begin) = begin {
                client.batch_execute(begin).await.map_err(failed)?;
            }
            *types = insert.types.iter().map(|t| declared(t.as_ref())).collect();
            *transactional = begin.is_some();
            *limited = settings.timeout.is_some();
            Ok(())
        }))
    }

    fn insert<'a>(
        &'a mut self,
        insert: &'a Insert,
        values: &'a [Parameter<'a>],
        rows: usize,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        let Self {
            client,
            link,
            declared,
            statement,
            ..
        } = self;
        Box::pin(link.drive(async move {
            let ready = match statement {
                Some((held, ready)) if *held == rows => ready.clone(),
                _ => {
                    let text = insert
                        .dialect
                        .insert_text(&insert.table, &insert.names, rows);
                    let types = vec![declared.as_slice(); rows].concat();
                    let ready = client.prepare_typed(&text, &types).await.map_err(failed)?;
                    *statement = Some((rows, ready.clone()));
                    ready
                }
            };
            client
                .execute_raw(&ready, values.iter())
                .await
                .map_err(failed)?;
            Ok(())
        }))
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        let Self {
            client,
            link,
            transactional,
            limited,
            ..
        } = self;
        Box::pin(link.drive(async move {
            if !*transactional {
                return Ok(());
            }
            if *limited {
                // `queryTimeout` is for the inserts; the commit may check deferred constraints.
                client
                    .batch_execute("RESET statement_timeout")
                    .await
                    .map_err(|error| CommitError::RolledBack(failed(error)))?;
            }
            client.batch_execute("COMMIT").await.map_err(|error| {
                match judge(error.code().map(SqlState::code)) {
                    CommitResult::RolledBack => CommitError::RolledBack(failed(error)),
                    CommitResult::Unknown => CommitError::Unknown(failed(error)),
                }
            })
        }))
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        let Self {
            client,
            link,
            transactional,
            ..
        } = self;
        Box::pin(link.drive(async move {
            if !*transactional {
                return Ok(());
            }
            client.batch_execute("ROLLBACK").await.map_err(failed)
        }))
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        let Self { client, link, .. } = *self;
        drop(client);
        Box::pin(link.close())
    }

    fn limit(&mut self, seconds: u64) -> BoxFuture<'_, Result<(), ServerError>> {
        let Self { client, link, .. } = self;
        Box::pin(link.drive(async move {
            set(client, "statement_timeout", &format!("{seconds}s"))
                .await
                .map_err(failed)
        }))
    }

    fn run<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        let Self { client, link, .. } = self;
        // `execute` prepares the text, so the server takes one statement only.
        Box::pin(
            link.drive(async move { client.execute(text, &[]).await.map(|_| ()).map_err(failed) }),
        )
    }

    fn columns<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<Vec<String>, ServerError>> {
        let Self { client, link, .. } = self;
        Box::pin(link.drive(async move {
            let statement = client.prepare(text).await.map_err(failed)?;
            let columns = statement.columns().iter();
            Ok(columns.map(|column| column.name().to_owned()).collect())
        }))
    }
}

#[cfg(test)]
#[path = "postgres_tests.rs"]
mod tests;

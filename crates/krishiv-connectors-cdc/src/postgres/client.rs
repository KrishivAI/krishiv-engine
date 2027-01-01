// SPDX-License-Identifier: Apache-2.0
//! A replication connection: sign-in, simple queries and the replication stream.
//!
//! The caller opens the stream (address checks, TLS); nothing here opens a socket. Sign-in is
//! SCRAM-SHA-256 only, and the server must prove that it knows the password too (ADR 0068).

use std::fmt;
use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Buf, Bytes, BytesMut};
use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use postgres_protocol::message::frontend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::frame::{ServerFrame, standby_status};
use super::reader::Reader;
use super::{Lsn, ProtocolError};

/// The largest message taken before sign-in is complete, when the other side is not trusted yet.
const MAX_SIGN_IN_MESSAGE: usize = 64 << 10;
/// The largest message Postgres can build (`MaxAllocSize`).
const MAX_MESSAGE: usize = 1 << 30;
/// The largest answer to [`Client::query`], in memory, and the largest message taken while it is read.
/// Queries are for commands and catalog lookups, not for table data.
const MAX_ANSWER: usize = 16 << 20;
/// 2000-01-01 UTC, where the clock of the replication protocol starts, in seconds after 1970.
const POSTGRES_EPOCH: u64 = 946_684_800;

/// Why a replication connection failed.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The connection broke.
    #[error("the Postgres connection failed: {0}")]
    Io(#[from] io::Error),
    /// The server closed the connection without saying why.
    #[error("the Postgres server closed the connection")]
    Closed,
    /// The server refused the request.
    #[error("Postgres error {code}: {message}")]
    Server {
        /// The SQLSTATE.
        code: String,
        /// The server's text.
        message: String,
    },
    /// The server wants, or accepts, a sign-in that does not prove both sides know the password.
    #[error("the Postgres server did not offer SCRAM-SHA-256 sign-in (it asked for: {0})")]
    NotScram(String),
    /// The SCRAM exchange failed; the server may not know the password.
    #[error("SCRAM-SHA-256 sign-in failed: {0}")]
    Scram(#[source] io::Error),
    /// An earlier request on this connection failed half-way or was abandoned, so the bytes that come next
    /// may belong to it. Only a new connection helps.
    #[error("an earlier request left the Postgres connection unusable")]
    Broken,
    /// A name or query cannot be sent: it holds a zero byte or is too long. Nothing was sent.
    #[error("a name or query cannot be sent to Postgres: {0}")]
    Unsendable(#[source] io::Error),
    /// A message or answer is over the limit.
    #[error("the Postgres server sent {size} bytes where at most {limit} are taken")]
    TooLarge {
        /// The size.
        size: usize,
        /// The limit.
        limit: usize,
    },
    /// A message that does not belong at this point.
    #[error("unexpected Postgres message {tag:?} during {during}")]
    Unexpected {
        /// The message's type byte.
        tag: char,
        /// What the client was doing.
        during: &'static str,
    },
    /// The server's bytes are not the protocol.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
}

/// One row of an answer: each column's text, or `None` for null.
pub type Row = Vec<Option<Bytes>>;

/// Who signs in, and to which database.
#[derive(Clone, Copy)]
pub struct SignIn<'a> {
    /// The role; it needs the `REPLICATION` attribute.
    pub user: &'a str,
    /// Its password. Not kept after sign-in.
    pub password: &'a [u8],
    /// The database that holds the publication.
    pub database: &'a str,
    /// The name shown in `pg_stat_replication`.
    pub application_name: &'a str,
}

/// Leaves the password out.
impl fmt::Debug for SignIn<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignIn")
            .field("user", &self.user)
            .field("database", &self.database)
            .field("application_name", &self.application_name)
            .finish_non_exhaustive()
    }
}

/// A signed-in connection that runs commands.
#[derive(Debug)]
pub struct Client<S> {
    wire: Wire<S>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    /// Signs in over `stream` and asks for a replication session.
    ///
    /// The session prints values the same way whatever the server's or role's defaults are: ISO dates, UTC,
    /// `postgres` intervals, shortest exact floats, hex `bytea`, `C` money, UTF-8. A database whose encoding
    /// is `SQL_ASCII` can still send names that are not UTF-8; those end the stream with an error.
    ///
    /// Dropping the future drops the connection.
    ///
    /// # Errors
    /// The connection fails, the server refuses, or the sign-in is not a complete SCRAM exchange.
    pub async fn sign_in(stream: S, who: SignIn<'_>) -> Result<Self, ClientError> {
        let mut wire = Wire::new(stream, MAX_SIGN_IN_MESSAGE);
        let parameters = [
            ("user", who.user),
            ("database", who.database),
            ("replication", "database"),
            ("application_name", who.application_name),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, YMD"),
            ("TimeZone", "UTC"),
            ("IntervalStyle", "postgres"),
            ("extra_float_digits", "3"),
            ("bytea_output", "hex"),
            ("lc_monetary", "C"),
        ];
        wire.send(|b| frontend::startup_message(parameters, b))
            .await?;

        let mut scram = None;
        let mut verified = false;
        loop {
            let (tag, body) = wire.receive().await?;
            if tag != b'R' {
                return Err(unexpected(tag, "sign-in"));
            }
            let mut r = Reader::new(body);
            match (r.i32()?, scram.as_mut()) {
                (0, _) if verified => {
                    r.end()?;
                    break;
                }
                (10, None) => {
                    let offered = sasl_mechanisms(&mut r)?;
                    if !offered.iter().any(|m| m == SCRAM_SHA_256) {
                        return Err(ClientError::NotScram(offered.join(", ")));
                    }
                    let state = ScramSha256::new(who.password, ChannelBinding::unsupported());
                    wire.send(|b| {
                        frontend::sasl_initial_response(SCRAM_SHA_256, state.message(), b)
                    })
                    .await?;
                    scram = Some(state);
                }
                (11, Some(state)) => {
                    state.update(&r.rest()).map_err(ClientError::Scram)?;
                    wire.send(|b| frontend::sasl_response(state.message(), b))
                        .await?;
                }
                (12, Some(state)) => {
                    state.finish(&r.rest()).map_err(ClientError::Scram)?;
                    verified = true;
                }
                (kind, _) => return Err(ClientError::NotScram(sign_in_name(kind))),
            }
        }
        loop {
            match wire.receive().await? {
                (b'K', _) => {} // the key for cancel requests, which this client does not send
                (b'Z', _) => break,
                (tag, _) => return Err(unexpected(tag, "session start")),
            }
        }
        wire.limit = MAX_ANSWER;
        Ok(Self { wire })
    }

    /// Runs one command and returns its rows. After a [`ClientError::Server`] the connection still works,
    /// unless the server closed it. After any other error, or when the future is dropped before its end, the
    /// rest of the answer is still on its way: every later request gives [`ClientError::Broken`].
    ///
    /// # Errors
    /// The connection fails, the server refuses the command, or the answer takes over 16 MiB.
    pub async fn query(&mut self, sql: &str) -> Result<Vec<Row>, ClientError> {
        self.wire.request(sql).await?;
        let mut rows = Vec::new();
        let mut size = 0;
        let mut refused = None;
        loop {
            match self.wire.receive().await {
                Ok((b'D', body)) => {
                    let len = body.len();
                    // The rows hold slices of their own copy of the message, not of the larger
                    // receive buffer, so both count.
                    let row = row(Bytes::copy_from_slice(&body))?;
                    size += len + size_of::<Row>() + row.len() * size_of::<Option<Bytes>>();
                    if size > MAX_ANSWER {
                        return Err(ClientError::TooLarge {
                            size,
                            limit: MAX_ANSWER,
                        });
                    }
                    rows.push(row);
                }
                // Row description, end of a command, empty query.
                Ok((b'T' | b'C' | b'I', _)) => {}
                Ok((b'Z', _)) => {
                    self.wire.broken = false;
                    return refused.map_or(Ok(rows), Err);
                }
                Ok((tag, _)) => return Err(unexpected(tag, "a query")),
                Err(e @ ClientError::Server { .. }) => refused = Some(e),
                // A fatal error is followed by the end of the connection.
                Err(e) => return Err(refused.unwrap_or(e)),
            }
        }
    }

    /// Runs one `SELECT` whose rows [`Client::next_row`] gives, for an answer of any size. After a
    /// [`ClientError::Server`] the connection still works, unless the server closed it. Until the last row is
    /// taken every other request gives [`ClientError::Broken`].
    pub(super) async fn start_select(&mut self, sql: &str) -> Result<Vec<Field>, ClientError> {
        self.wire.request(sql).await?;
        let mut refused = None;
        loop {
            match self.wire.receive().await {
                Ok((b'T', body)) if refused.is_none() => {
                    let fields = fields(body)?;
                    // A row is table data: only Postgres's own limit holds for it.
                    self.wire.limit = MAX_MESSAGE;
                    return Ok(fields);
                }
                Ok((b'Z', _)) if refused.is_some() => {
                    self.wire.broken = false;
                    return Err(refused.unwrap_or(ClientError::Broken));
                }
                Ok((tag, _)) => return Err(unexpected(tag, "a query")),
                Err(e @ ClientError::Server { .. }) => refused = Some(e),
                Err(e) => return Err(refused.unwrap_or(e)),
            }
        }
    }

    /// The next row of [`Client::start_select`], `None` after the server's own end of the answer. After an
    /// error the connection is of no more use: a part of the rows is never taken for all of them.
    pub(super) async fn next_row(&mut self) -> Result<Option<Row>, ClientError> {
        match self.wire.receive().await? {
            (b'D', body) => Ok(Some(row(body)?)),
            (b'C', _) => match self.wire.receive().await? {
                (b'Z', _) => {
                    self.wire.limit = MAX_ANSWER;
                    self.wire.broken = false;
                    Ok(None)
                }
                (tag, _) => Err(unexpected(tag, "the end of a query")),
            },
            (tag, _) => Err(unexpected(tag, "the rows of a query")),
        }
    }

    /// Starts `slot`'s stream of `publications` with `pgoutput` protocol 1. The server starts at `start` or
    /// at the slot's confirmed position, whichever is later. A refusal or a dropped future ends the
    /// connection.
    ///
    /// # Errors
    /// The connection fails or the server refuses, for example because another client reads the slot.
    pub async fn start_replication(
        mut self,
        slot: &str,
        start: Lsn,
        publications: &[&str],
    ) -> Result<ReplicationStream<S>, ClientError> {
        let sql = start_replication_sql(slot, start, publications);
        self.wire.request(&sql).await?;
        match self.wire.receive().await? {
            (b'W', _) => {
                self.wire.broken = false;
                self.wire.limit = MAX_MESSAGE;
                Ok(ReplicationStream { wire: self.wire })
            }
            (tag, _) => Err(unexpected(tag, "the start of replication")),
        }
    }
}

/// A running replication stream.
#[derive(Debug)]
pub struct ReplicationStream<S> {
    wire: Wire<S>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> ReplicationStream<S> {
    /// A stream that has started, for the tests of what reads it.
    #[cfg(test)]
    pub(super) fn started(stream: S) -> Self {
        Self {
            wire: Wire::new(stream, MAX_MESSAGE),
        }
    }

    /// The next message, or `None` when the server ends the stream (it is shutting down). Dropping the
    /// future loses nothing, so it can wait next to a timer.
    ///
    /// After `None` or an error the stream is over: drop it. No `CopyDone` is sent back, and every later
    /// call gives [`ClientError::Broken`].
    ///
    /// The payload is a slice of the receive buffer, and so are the values decoded from it: keeping one
    /// small value keeps the whole buffer it arrived in. Copy what outlives the message.
    ///
    /// # Errors
    /// The connection fails, the server reports an error, or its bytes are not a replication message.
    pub async fn next(&mut self) -> Result<Option<ServerFrame>, ClientError> {
        if self.wire.broken {
            return Err(ClientError::Broken);
        }
        let next = match self.wire.receive().await {
            Ok((b'd', body)) => ServerFrame::decode(body).map(Some).map_err(Into::into),
            Ok((b'c' | b'C', _)) => Ok(None),
            Ok((tag, _)) => Err(unexpected(tag, "replication")),
            Err(e) => Err(e),
        };
        // Going on after a message that could not be read would lose a change without a trace.
        self.wire.broken = !matches!(next, Ok(Some(_)));
        next
    }

    /// Sends a [`standby_status`]: `received` keeps the connection alive, `durable` lets the server forget
    /// the log before it. The future must run to its end: dropping it can leave a half-sent message, so the
    /// stream then gives [`ClientError::Broken`].
    ///
    /// # Errors
    /// The connection fails.
    pub async fn confirm(&mut self, received: Lsn, durable: Lsn) -> Result<(), ClientError> {
        let status = standby_status(received, durable, postgres_clock());
        self.wire
            .send(|b| {
                frontend::CopyData::new(status)?.write(b);
                Ok(())
            })
            .await
    }
}

/// Whole messages over a byte stream.
#[derive(Debug)]
struct Wire<S> {
    stream: S,
    read: BytesMut,
    /// The largest message taken.
    limit: usize,
    /// A request is in flight, or was left there by an error or a dropped future.
    broken: bool,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Wire<S> {
    fn new(stream: S, limit: usize) -> Self {
        Self {
            stream,
            read: BytesMut::new(),
            limit,
            broken: false,
        }
    }

    /// Sends one message, whole or not at all: after a part of it the connection is broken.
    async fn send(
        &mut self,
        write: impl FnOnce(&mut BytesMut) -> io::Result<()>,
    ) -> Result<(), ClientError> {
        if self.broken {
            return Err(ClientError::Broken);
        }
        let mut b = BytesMut::new();
        write(&mut b).map_err(ClientError::Unsendable)?;
        self.broken = true;
        self.stream.write_all(&b).await?;
        self.stream.flush().await?;
        self.broken = false;
        Ok(())
    }

    /// Sends a query. The connection counts as broken until the caller has read the whole answer.
    async fn request(&mut self, sql: &str) -> Result<(), ClientError> {
        self.send(|b| frontend::query(sql, b)).await?;
        self.broken = true;
        Ok(())
    }

    /// The next message that is not a notice, a parameter report or a notification. An error message is
    /// returned as [`ClientError::Server`]. Cancel-safe: what was read stays in `self.read`.
    async fn receive(&mut self) -> Result<(u8, Bytes), ClientError> {
        loop {
            let Some((tag, body)) = self.buffered()? else {
                // Grows with what arrives, never to a length the server only claims.
                if self.stream.read_buf(&mut self.read).await? == 0 {
                    return Err(ClientError::Closed);
                }
                continue;
            };
            match tag {
                b'E' => return Err(server_error(body)?),
                b'N' | b'S' | b'A' => {}
                _ => return Ok((tag, body)),
            }
        }
    }

    fn buffered(&mut self) -> Result<Option<(u8, Bytes)>, ClientError> {
        let mut head = &self.read[..];
        let (Ok(tag), Ok(len)) = (head.try_get_u8(), head.try_get_u32()) else {
            return Ok(None);
        };
        // The length counts itself.
        let size = usize::try_from(len)
            .ok()
            .and_then(|len| len.checked_sub(4))
            .ok_or(ProtocolError::Truncated)?;
        if size > self.limit {
            return Err(ClientError::TooLarge {
                size,
                limit: self.limit,
            });
        }
        if head.len() < size {
            return Ok(None);
        }
        self.read.advance(5);
        Ok(Some((tag, self.read.split_to(size).freeze())))
    }
}

fn unexpected(tag: u8, during: &'static str) -> ClientError {
    ClientError::Unexpected {
        tag: char::from(tag),
        during,
    }
}

fn server_error(body: Bytes) -> Result<ClientError, ProtocolError> {
    let mut r = Reader::new(body);
    let (mut code, mut message) = (String::new(), String::new());
    loop {
        match r.u8()? {
            0 => break,
            // Before sign-in the text can be in the server's own encoding.
            b'C' => code = r.text()?,
            b'M' => message = r.text()?,
            _ => drop(r.text()?),
        }
    }
    Ok(ClientError::Server { code, message })
}

/// One column of an answer, as the server describes it before the rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Field {
    pub(super) name: String,
    /// The table the column comes from, 0 for an expression.
    pub(super) table: u32,
    /// The column's number in that table, 0 for an expression.
    pub(super) number: u16,
    pub(super) type_id: u32,
    pub(super) type_modifier: i32,
}

fn fields(body: Bytes) -> Result<Vec<Field>, ProtocolError> {
    let mut r = Reader::new(body);
    let count = usize::from(r.u16()?);
    let fields = r.list(count, 19, |r| {
        let (name, table, number, type_id) = (r.text()?, r.u32()?, r.u16()?, r.u32()?);
        // The type's length; the modifier; the format, always text in this kind of query.
        r.u16()?;
        let type_modifier = r.i32()?;
        r.u16()?;
        Ok(Field {
            name,
            table,
            number,
            type_id,
            type_modifier,
        })
    })?;
    r.end()?;
    Ok(fields)
}

fn row(body: Bytes) -> Result<Row, ProtocolError> {
    let mut r = Reader::new(body);
    let count = usize::from(r.u16()?);
    let row = r.list(count, 4, |r| match r.i32()? {
        -1 => Ok(None),
        len => {
            let len = u32::try_from(len).map_err(|_| ProtocolError::Truncated)?;
            r.bytes(len).map(Some)
        }
    })?;
    r.end()?;
    Ok(row)
}

fn sasl_mechanisms(r: &mut Reader) -> Result<Vec<String>, ProtocolError> {
    let mut names = Vec::new();
    loop {
        let name = r.text()?;
        if name.is_empty() {
            return Ok(names);
        }
        names.push(name);
    }
}

fn sign_in_name(kind: i32) -> String {
    match kind {
        0 => "no password check".to_owned(),
        3 => "a clear-text password".to_owned(),
        5 => "an MD5 password".to_owned(),
        7 | 8 => "GSSAPI".to_owned(),
        9 => "SSPI".to_owned(),
        10..=12 => "a SCRAM step out of order".to_owned(),
        other => format!("method {other}"),
    }
}

/// `name` as a quoted SQL identifier.
pub(super) fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn start_replication_sql(slot: &str, start: Lsn, publications: &[&str]) -> String {
    let names: Vec<_> = publications.iter().map(|p| identifier(p)).collect();
    format!(
        "START_REPLICATION SLOT {} LOGICAL {start} (proto_version '1', publication_names '{}')",
        identifier(slot),
        names.join(",").replace('\'', "''")
    )
}

/// Microseconds since 2000-01-01 UTC. The server only reports it, so a wrong clock does no harm.
fn postgres_clock() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|t| i64::try_from(t.as_micros()).ok())
        .map_or(0, |t| t - (POSTGRES_EPOCH * 1_000_000).cast_signed())
}

#[cfg(test)]
#[path = "client_tests.rs"]
pub(super) mod tests;

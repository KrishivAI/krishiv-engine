// SPDX-License-Identifier: Apache-2.0
//! A connection to a MySQL server: the greeting, sign-in, simple queries and the binary log, over a stream that the
//! caller opened. TLS is the caller's too: [`Greeted::into_tls`] gives the stream back at the point where it starts.

use std::io;

use bytes::{Buf, Bytes};
use mysql_common::scramble::{scramble_native, scramble_sha256};
use tokio::io::{AsyncRead, AsyncWrite};

use super::wire::Wire;

/// The most bytes of a message while signing in.
const MAX_SIGN_IN_MESSAGE: usize = 64 << 10;
/// The most bytes of an answer to a query. Ours ask for settings and names.
const MAX_ANSWER: usize = 16 << 20;
/// The length of the server's random bytes for a sign-in.
const NONCE: usize = 20;
/// `utf8mb4_general_ci`, which every supported server knows.
const CHARSET: u8 = 45;
/// `LONG_PASSWORD`, `LONG_FLAG`, `PROTOCOL_41`, `TRANSACTIONS`, `SECURE_CONNECTION` and `PLUGIN_AUTH`.
const CAPABILITIES: u32 = 0x1 | 0x4 | PROTOCOL_41 | 0x2000 | 0x8000 | PLUGIN_AUTH;
const PROTOCOL_41: u32 = 0x200;
const SSL: u32 = 0x800;
const PLUGIN_AUTH: u32 = 0x8_0000;

const OK: u8 = 0x00;
const MORE: u8 = 0x01;
const LOCAL_FILE: u8 = 0xFB;
const NULL: u8 = 0xFB;
const END: u8 = 0xFE;
const ERROR: u8 = 0xFF;
/// An end-of-rows message is shorter than this; a row that starts with the same byte is not.
const END_LENGTH: usize = 9;

/// Why a connection failed.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The connection.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// The server ended the connection.
    #[error("the server closed the connection")]
    Closed,
    /// The server sent something that the protocol does not allow there.
    #[error("the server broke the protocol: {0}")]
    Protocol(&'static str),
    /// A message over the limit.
    #[error("a message of {size} bytes is over the limit of {limit} bytes")]
    TooLarge {
        /// What the server claimed, or what was to be sent.
        size: usize,
        /// The limit.
        limit: usize,
    },
    /// The server refused.
    #[error("the server answered with error {code}: {message}")]
    Server {
        /// MySQL's number of the error.
        code: u16,
        /// Its text.
        message: String,
    },
    /// The user has a sign-in method that is not supported.
    #[error(
        "the user signs in with `{0}`, which is not supported: create the user with `caching_sha2_password` or \
         `mysql_native_password`"
    )]
    Method(String),
    /// The server asks for the password itself, and the connection is not encrypted.
    #[error(
        "the server asks for the password, which is sent only over TLS: turn TLS on for this connection (or use a user \
         with `mysql_native_password`)"
    )]
    NeedsTls,
    /// TLS was asked for, and the server has none.
    #[error("the server does not offer TLS")]
    NoTls,
    /// Not MySQL.
    #[error(
        "this is a MariaDB server (version {0}): its binary log has another format and is not supported"
    )]
    MariaDb(String),
    /// A NUL in a user name or password.
    #[error("a user name or password with a NUL byte cannot be sent")]
    Unsendable,
    /// An earlier answer was not read to its end.
    #[error("the connection cannot be used any more after an earlier failure")]
    Broken,
}

/// Who signs in.
#[derive(Clone)]
pub struct SignIn {
    /// The user.
    pub user: String,
    /// The password.
    pub password: String,
}

impl std::fmt::Debug for SignIn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignIn")
            .field("user", &self.user)
            .finish_non_exhaustive()
    }
}

/// What a server says before anyone signs in.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Greeting {
    version: String,
    capabilities: u32,
    nonce: [u8; NONCE],
    method: String,
}

/// A connection whose server has greeted.
#[derive(Debug)]
pub struct Greeted<S> {
    wire: Wire<S>,
    greeting: Greeting,
    encrypted: bool,
}

/// A connection between the request for TLS and its handshake, without its stream.
#[derive(Debug)]
pub struct Encrypting {
    greeting: Greeting,
    next: u8,
}

impl Encrypting {
    /// Goes on over the encrypted stream.
    pub fn encrypted<T: AsyncRead + AsyncWrite + Unpin>(self, stream: T) -> Greeted<T> {
        let wire = Wire::new(stream, MAX_SIGN_IN_MESSAGE).numbered(self.next);
        Greeted {
            wire,
            greeting: self.greeting,
            encrypted: true,
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Greeted<S> {
    /// Waits for the greeting.
    ///
    /// # Errors
    /// The connection, a server that refuses it, or one that is not MySQL.
    pub async fn new(stream: S) -> Result<Self, ClientError> {
        let mut wire = Wire::new(stream, MAX_SIGN_IN_MESSAGE);
        let greeting = greeting(wire.receive().await?)?;
        if greeting.version.to_ascii_lowercase().contains("mariadb") {
            return Err(ClientError::MariaDb(greeting.version));
        }
        Ok(Self {
            wire,
            greeting,
            encrypted: false,
        })
    }

    /// Asks for TLS and gives the stream back for its handshake; [`Encrypting::encrypted`] goes on.
    ///
    /// # Errors
    /// The connection, or a server without TLS.
    pub async fn into_tls(mut self) -> Result<(S, Encrypting), ClientError> {
        if self.greeting.capabilities & SSL == 0 {
            return Err(ClientError::NoTls);
        }
        self.wire.send(&response_head(CAPABILITIES | SSL)).await?;
        let (stream, next) = self.wire.into_stream()?;
        Ok((
            stream,
            Encrypting {
                greeting: self.greeting,
                next,
            },
        ))
    }

    /// Signs in.
    ///
    /// # Errors
    /// The connection, a refused user, or a method that is not supported here.
    pub async fn sign_in(mut self, who: &SignIn) -> Result<Client<S>, ClientError> {
        if who.user.contains('\0') || who.password.contains('\0') {
            return Err(ClientError::Unsendable);
        }
        // A server's default method need not be the user's: with an unknown one it says which it is.
        let mut method = Method::named(&self.greeting.method).unwrap_or(Method::Sha2);
        let proof = method.proof(&self.greeting.nonce, &who.password);
        let mut response = response_head(CAPABILITIES);
        response.extend_from_slice(who.user.as_bytes());
        response.push(0);
        response.push(u8::try_from(proof.len()).unwrap_or_default());
        response.extend_from_slice(&proof);
        response.extend_from_slice(method.name().as_bytes());
        response.push(0);
        self.wire.send(&response).await?;
        let mut switched = false;
        loop {
            let mut answer = self.wire.receive().await?;
            match (byte(&mut answer)?, method) {
                (OK, _) => break,
                (ERROR, _) => return Err(refusal(answer)),
                (END, _) if !switched => {
                    switched = true;
                    let name = text(&mut answer)?;
                    method = Method::named(&name).ok_or(ClientError::Method(name))?;
                    let nonce = nonce(&answer)?;
                    self.wire.send(&method.proof(&nonce, &who.password)).await?;
                }
                (MORE, Method::Sha2) => match answer[..] {
                    // The server knew the user's proof; its OK follows.
                    [3] => {}
                    [4] if self.encrypted => {
                        let mut password = who.password.clone().into_bytes();
                        password.push(0);
                        self.wire.send(&password).await?;
                    }
                    [4] => return Err(ClientError::NeedsTls),
                    _ => return Err(ClientError::Protocol("an unknown step of the sign-in")),
                },
                _ => return Err(ClientError::Protocol("an unknown answer to the sign-in")),
            }
        }
        self.wire.set_limit(MAX_ANSWER);
        Ok(Client {
            wire: self.wire,
            version: self.greeting.version,
            broken: false,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Method {
    Sha2,
    Native,
}

impl Method {
    fn named(name: &str) -> Option<Self> {
        [Self::Sha2, Self::Native]
            .into_iter()
            .find(|method| method.name() == name)
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Sha2 => "caching_sha2_password",
            Self::Native => "mysql_native_password",
        }
    }

    /// What shows that the password is known; nothing for an empty one.
    fn proof(self, nonce: &[u8; NONCE], password: &str) -> Vec<u8> {
        let password = password.as_bytes();
        match self {
            Self::Sha2 => scramble_sha256(nonce, password).map(|proof| proof.to_vec()),
            Self::Native => scramble_native(nonce, password).map(|proof| proof.to_vec()),
        }
        .unwrap_or_default()
    }
}

/// What a sign-in and a request for TLS have in common.
fn response_head(capabilities: u32) -> Vec<u8> {
    let mut head = capabilities.to_le_bytes().to_vec();
    head.extend_from_slice(&0x0100_0000u32.to_le_bytes());
    head.push(CHARSET);
    head.extend_from_slice(&[0; 23]);
    head
}

fn greeting(mut message: Bytes) -> Result<Greeting, ClientError> {
    match byte(&mut message)? {
        10 => {}
        ERROR => return Err(refusal(message)),
        _ => return Err(ClientError::Protocol("a greeting of another version")),
    }
    let version = text(&mut message)?;
    let mut fixed = take(&mut message, 4 + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10)?;
    fixed.advance(4);
    let mut nonce = [0; NONCE];
    fixed.copy_to_slice(&mut nonce[..8]);
    fixed.advance(1);
    let low = fixed.get_u16_le();
    fixed.advance(3);
    let capabilities = u32::from(fixed.get_u16_le()) << 16 | u32::from(low);
    if capabilities & PROTOCOL_41 == 0 || capabilities & PLUGIN_AUTH == 0 {
        return Err(ClientError::Protocol("a server older than MySQL 5.7"));
    }
    let size = usize::from(fixed.get_u8()).saturating_sub(8).max(13);
    let rest = take(&mut message, size)?;
    nonce[8..].copy_from_slice(rest.get(..NONCE - 8).ok_or(SHORT)?);
    Ok(Greeting {
        version,
        capabilities,
        nonce,
        method: text(&mut message)?,
    })
}

fn nonce(data: &[u8]) -> Result<[u8; NONCE], ClientError> {
    data.first_chunk().copied().ok_or(SHORT)
}

/// A row of an answer, as text. `None` is NULL.
pub type Row = Vec<Option<Bytes>>;

/// A connection that signed in.
#[derive(Debug)]
pub struct Client<S> {
    wire: Wire<S>,
    version: String,
    /// Set while an answer is read, so that a call that ends early leaves it set.
    broken: bool,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    /// The version the server gave.
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Runs one statement and gives its rows, none for a statement without.
    ///
    /// # Errors
    /// The connection, or what the server says against the statement. After the latter the connection may be used on.
    pub async fn query(&mut self, statement: &str) -> Result<Vec<Row>, ClientError> {
        self.command(0x03, statement.as_bytes()).await?;
        let answer = self.answer().await;
        self.broken = !matches!(answer, Ok(_) | Err(ClientError::Server { .. }));
        answer
    }

    /// Runs one statement and gives its first row.
    ///
    /// # Errors
    /// As [`Client::query`].
    pub async fn first(&mut self, statement: &str) -> Result<Option<Row>, ClientError> {
        Ok(self.query(statement).await?.into_iter().next())
    }

    async fn command(&mut self, command: u8, body: &[u8]) -> Result<(), ClientError> {
        if std::mem::replace(&mut self.broken, true) {
            return Err(ClientError::Broken);
        }
        self.wire.restart()?;
        self.wire.send(&[&[command], body].concat()).await
    }

    async fn answer(&mut self) -> Result<Vec<Row>, ClientError> {
        let mut head = self.wire.receive().await?;
        let columns = match *head.first().ok_or(SHORT)? {
            OK => return Ok(Vec::new()),
            ERROR => return Err(refusal(head.slice(1..))),
            LOCAL_FILE => return Err(ClientError::Protocol("a request for a local file")),
            _ => length(&mut head)?,
        };
        // Without columns a row is an empty packet, and rows without end would take no room in the limit.
        if columns == 0 {
            return Err(ClientError::Protocol("an answer without columns"));
        }
        for _ in 0..columns {
            self.wire.receive().await?;
        }
        if !is_end(&self.wire.receive().await?) {
            return Err(ClientError::Protocol("no end of the columns"));
        }
        let (mut rows, mut size) = (Vec::new(), 0);
        loop {
            let mut message = self.wire.receive().await?;
            if is_end(&message) {
                return Ok(rows);
            }
            if message.first() == Some(&ERROR) {
                return Err(refusal(message.slice(1..)));
            }
            size += message.len();
            if size > MAX_ANSWER {
                return Err(ClientError::TooLarge {
                    size,
                    limit: MAX_ANSWER,
                });
            }
            // Without the capacity: `columns` is only what the server claims.
            let mut row = Row::new();
            for _ in 0..columns {
                row.push(value(&mut message)?);
            }
            if !message.is_empty() {
                return Err(ClientError::Protocol(
                    "a row with more columns than it was given",
                ));
            }
            rows.push(row);
        }
    }

    /// Turns the connection into a stream of the binary log's events. The server sends a heartbeat when it had nothing
    /// to send for `heartbeat`; `server_id` must be no one else's, or the server cuts the other one off.
    ///
    /// # Errors
    /// The connection, or a server that refuses the settings. A refused position comes as the first event's error.
    pub async fn binlog(
        mut self,
        server_id: u32,
        file: &str,
        offset: u32,
        heartbeat: std::time::Duration,
        limit: usize,
    ) -> Result<BinlogStream<S>, ClientError> {
        // Servers before 8.0.26 know only the older names; an unknown user variable is no error.
        let period = heartbeat.as_nanos();
        let settings = format!(
            "SET @master_binlog_checksum = @@global.binlog_checksum, \
             @source_binlog_checksum = @@global.binlog_checksum, \
             @master_heartbeat_period = {period}, @source_heartbeat_period = {period}"
        );
        self.query(&settings).await?;
        let mut request = offset.to_le_bytes().to_vec();
        request.extend_from_slice(&[0, 0]);
        request.extend_from_slice(&server_id.to_le_bytes());
        request.extend_from_slice(file.as_bytes());
        self.command(0x12, &request).await?;
        Ok(BinlogStream::started(self.wire, limit))
    }
}

/// The events of the binary log, as the server sends them.
#[derive(Debug)]
pub struct BinlogStream<S> {
    wire: Wire<S>,
    over: bool,
}

impl<S: AsyncRead + AsyncWrite + Unpin> BinlogStream<S> {
    fn started(mut wire: Wire<S>, limit: usize) -> Self {
        wire.set_limit(limit.saturating_add(1));
        Self { wire, over: false }
    }

    /// A stream that has been asked for already.
    #[cfg(test)]
    pub(crate) fn over(stream: S, limit: usize) -> Self {
        Self::started(Wire::new(stream, limit), limit)
    }

    /// The next event with its header and checksum, or `None` when the server ends the stream. May be cancelled.
    ///
    /// # Errors
    /// The connection or what the server says; after that, and after `None`, always [`ClientError::Broken`].
    pub async fn next(&mut self) -> Result<Option<Bytes>, ClientError> {
        if self.over {
            return Err(ClientError::Broken);
        }
        // Not set before the read: a cancelled one loses nothing.
        let message = self.wire.receive().await.and_then(event);
        self.over = !matches!(message, Ok(Some(_)));
        message
    }
}

fn event(mut message: Bytes) -> Result<Option<Bytes>, ClientError> {
    match byte(&mut message)? {
        OK => Ok(Some(message)),
        ERROR => Err(refusal(message)),
        END if message.len() < END_LENGTH => Ok(None),
        _ => Err(ClientError::Protocol("something other than an event")),
    }
}

const SHORT: ClientError = ClientError::Protocol("a message that is cut short");

fn is_end(message: &[u8]) -> bool {
    message.first() == Some(&END) && message.len() < END_LENGTH
}

fn byte(message: &mut Bytes) -> Result<u8, ClientError> {
    message.try_get_u8().map_err(|_| SHORT)
}

fn take(message: &mut Bytes, size: usize) -> Result<Bytes, ClientError> {
    if message.len() < size {
        Err(SHORT)
    } else {
        Ok(message.split_to(size))
    }
}

/// Text up to a NUL.
fn text(message: &mut Bytes) -> Result<String, ClientError> {
    let end = message.iter().position(|&byte| byte == 0).ok_or(SHORT)?;
    let text = message.split_to(end);
    message.advance(1);
    Ok(String::from_utf8_lossy(&text).into_owned())
}

/// A number in MySQL's form of one to nine bytes.
fn length(message: &mut Bytes) -> Result<u64, ClientError> {
    let size = match byte(message)? {
        0xFC => 2,
        0xFD => 3,
        0xFE => 8,
        small @ 0..=0xFA => return Ok(small.into()),
        _ => return Err(ClientError::Protocol("a length that is none")),
    };
    Ok(take(message, size)?.get_uint_le(size))
}

fn value(message: &mut Bytes) -> Result<Option<Bytes>, ClientError> {
    if message.first() == Some(&NULL) {
        message.advance(1);
        return Ok(None);
    }
    let size = usize::try_from(length(message)?).map_err(|_| SHORT)?;
    take(message, size).map(Some)
}

/// The error in a message, after its first byte. The state is there only once the server knows the client's version.
fn refusal(mut message: Bytes) -> ClientError {
    let Ok(code) = message.try_get_u16_le() else {
        return SHORT;
    };
    if message.first() == Some(&b'#') {
        message.advance(message.len().min(6));
    }
    ClientError::Server {
        code,
        message: String::from_utf8_lossy(&message).into_owned(),
    }
}

#[cfg(test)]
#[path = "client_tests.rs"]
pub(super) mod tests;

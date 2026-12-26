// SPDX-License-Identifier: Apache-2.0
//! One connection to a server, shared by everything that talks to it.
//!
//! One task writes and one reads. A request goes into a queue without waiting, so a caller that is dropped never
//! leaves half a request on the wire. When either task ends, everything that waits on the connection gets
//! [`FlussError::Closed`], and the client opens a new one.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::{Buf as _, BufMut as _, Bytes, BytesMut};
use krishiv_common::secret::SecretString;
use prost::Message as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, ReadHalf, WriteHalf};
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;
use tokio::time::timeout;

use crate::connect::{Login, Stream};
use crate::error::FlussError;
use crate::proto::{ApiVersionsRequest, AuthenticateRequest, Call, ErrorResponse};

const CLIENT_NAME: &str = "krishiv";
/// The version of every request this client sends. Version 0 exists on each server since 1.0.0.
const VERSION: i16 = 0;
/// The largest answer this client takes.
pub(crate) const MAX_ANSWER: usize = 256 * 1024 * 1024;
/// So much is read at once, so the announced length of an answer alone does not take memory.
const CHUNK: usize = 1024 * 1024;

const SUCCESS: u8 = 0;
const FAILED: u8 = 1;
const SERVER_FAILED: u8 = 2;

type Answer = Result<Bytes, FlussError>;

#[derive(Default)]
struct State {
    pending: HashMap<i32, oneshot::Sender<Answer>>,
    closed: bool,
}

struct Shared {
    state: Mutex<State>,
    out: mpsc::UnboundedSender<Bytes>,
}

/// An open connection. Dropping it ends both tasks.
pub(crate) struct Connection {
    shared: Arc<Shared>,
    tasks: [AbortHandle; 2],
    ids: AtomicI32,
    /// The keys of the requests the server takes in our version.
    offered: HashSet<i32>,
    timeout: Duration,
}

impl Drop for Connection {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Forgets a request whose caller is gone.
struct Waiting<'a>(&'a Shared, i32);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.state().pending.remove(&self.1);
    }
}

impl Connection {
    /// Asks the server what it can do and logs in.
    pub(crate) async fn start(
        stream: Box<dyn Stream>,
        login: &Login,
        timeout: Duration,
    ) -> Result<Self, FlussError> {
        let (input, output) = tokio::io::split(stream);
        let (out, queue) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            state: Mutex::default(),
            out,
        });
        let tasks = [
            tokio::spawn(read(input, Arc::clone(&shared))).abort_handle(),
            tokio::spawn(write(output, queue, Arc::clone(&shared))).abort_handle(),
        ];
        let mut connection = Self {
            shared,
            tasks,
            ids: AtomicI32::new(0),
            offered: HashSet::new(),
            timeout,
        };
        let versions = connection
            .send(&ApiVersionsRequest {
                client_software_name: CLIENT_NAME.to_owned(),
                client_software_version: env!("CARGO_PKG_VERSION").to_owned(),
            })
            .await?;
        connection.offered = versions
            .api_versions
            .iter()
            .filter(|v| (v.min_version..=v.max_version).contains(&i32::from(VERSION)))
            .map(|v| v.api_key)
            .collect();
        connection.log_in(login).await?;
        Ok(connection)
    }

    async fn log_in(&self, login: &Login) -> Result<(), FlussError> {
        let (protocol, token) = match login {
            Login::Nobody => return Ok(()),
            Login::Plain { username, password } => ("PLAIN", plain_token(username, password)),
            Login::Certificate => ("mTLS", Bytes::new()),
        };
        let request = |token| AuthenticateRequest {
            protocol: protocol.to_owned(),
            token,
        };
        // A challenge goes back once; neither protocol has a second round.
        if let Some(challenge) = self.request(&request(token)).await?.challenge {
            self.request(&request(challenge)).await?;
        }
        Ok(())
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.shared.state().closed
    }

    /// Sends a request and waits for its answer.
    pub(crate) async fn request<C: Call>(&self, call: &C) -> Result<C::Answer, FlussError> {
        if !self.offered.contains(&i32::from(C::API as i16)) {
            return Err(FlussError::Protocol(
                "the server does not support a request this connector needs",
            ));
        }
        self.send(call).await
    }

    async fn send<C: Call>(&self, call: &C) -> Result<C::Answer, FlussError> {
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        let frame = frame(C::API as i16, id, call)?;
        let (sender, answer) = oneshot::channel();
        {
            let mut state = self.shared.state();
            if state.closed {
                return Err(FlussError::Closed);
            }
            state.pending.insert(id, sender);
        }
        let _waiting = Waiting(&self.shared, id);
        self.shared
            .out
            .send(frame)
            .map_err(|_| FlussError::Closed)?;
        let body = timeout(self.timeout, answer)
            .await
            .map_err(|_| FlussError::Timeout)?
            .map_err(|_| FlussError::Closed)??;
        C::Answer::decode(body)
            .map_err(|_| FlussError::Protocol("an answer of the server cannot be decoded"))
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn close(&self) {
        let mut state = self.state();
        state.closed = true;
        // Dropping the senders gives every caller `Closed`.
        state.pending.clear();
    }

    /// Hands an answer to its caller. An answer nobody waits for any more is dropped.
    fn receive(&self, mut message: Bytes) -> Result<(), FlussError> {
        const SHORT: FlussError = FlussError::Protocol("an answer of the server is too short");
        let kind = message.try_get_u8().map_err(|_| SHORT)?;
        if kind == SERVER_FAILED {
            return Err(failure(message)?);
        }
        let id = message.try_get_i32().map_err(|_| SHORT)?;
        let answer = match kind {
            SUCCESS => Ok(message),
            FAILED => Err(failure(message)?),
            _ => {
                return Err(FlussError::Protocol(
                    "the server sent an answer of an unknown kind",
                ));
            }
        };
        if let Some(caller) = self.state().pending.remove(&id) {
            // The caller may have gone in the meantime.
            drop(caller.send(answer));
        }
        Ok(())
    }
}

fn failure(message: Bytes) -> Result<FlussError, FlussError> {
    let error = ErrorResponse::decode(message)
        .map_err(|_| FlussError::Protocol("an error of the server cannot be decoded"))?;
    Ok(FlussError::service(
        error.error_code,
        error.error_message.unwrap_or_default(),
    ))
}

/// The token of SASL PLAIN: no identity to act as, then the name and the password.
fn plain_token(username: &str, password: &SecretString) -> Bytes {
    let password = password.expose_secret();
    let mut token = BytesMut::with_capacity(username.len() + password.len() + 2);
    token.put_u8(0);
    token.put_slice(username.as_bytes());
    token.put_u8(0);
    token.put_slice(password.as_bytes());
    token.freeze()
}

/// The bytes of a request: the length of what follows, key, version, id, message.
fn frame(key: i16, id: i32, call: &impl prost::Message) -> Result<Bytes, FlussError> {
    const HEADER: usize = 8;
    let size = HEADER + call.encoded_len();
    let length = i32::try_from(size)
        .map_err(|_| FlussError::Protocol("a request is larger than the protocol allows"))?;
    let mut out = BytesMut::with_capacity(4 + size);
    out.put_i32(length);
    out.put_i16(key);
    out.put_i16(VERSION);
    out.put_i32(id);
    call.encode(&mut out)
        .map_err(|_| FlussError::Protocol("a request cannot be encoded"))?;
    Ok(out.freeze())
}

async fn write(
    mut output: WriteHalf<Box<dyn Stream>>,
    mut queue: mpsc::UnboundedReceiver<Bytes>,
    shared: Arc<Shared>,
) {
    while let Some(frame) = queue.recv().await {
        let sent = async {
            output.write_all(&frame).await?;
            if queue.is_empty() {
                output.flush().await?;
            }
            Ok::<_, std::io::Error>(())
        };
        if let Err(error) = sent.await {
            tracing::debug!(%error, "writing to a Fluss server failed");
            break;
        }
    }
    shared.close();
}

async fn read(mut input: ReadHalf<Box<dyn Stream>>, shared: Arc<Shared>) {
    let error = loop {
        let message = match next_message(&mut input).await {
            Ok(message) => message,
            Err(error) => break error,
        };
        if let Err(error) = shared.receive(message) {
            break error;
        }
    };
    tracing::debug!(%error, detail = error.log_detail(), "a connection to a Fluss server ended");
    shared.close();
}

/// Reads one message without its length.
pub(crate) async fn next_message(
    input: &mut (impl tokio::io::AsyncRead + Unpin),
) -> Result<Bytes, FlussError> {
    let length = input
        .read_i32()
        .await
        .map_err(|e| FlussError::transport(&e))?;
    let length = usize::try_from(length)
        .ok()
        .filter(|n| *n <= MAX_ANSWER)
        .ok_or(FlussError::Protocol(
            "the server announced a message of an impossible size",
        ))?;
    let mut message = BytesMut::with_capacity(length.min(CHUNK));
    let mut rest = input.take(length as u64);
    while message.len() < length {
        message.reserve((length - message.len()).min(CHUNK));
        let read = rest
            .read_buf(&mut message)
            .await
            .map_err(|e| FlussError::transport(&e))?;
        if read == 0 {
            return Err(FlussError::Closed);
        }
    }
    Ok(message.freeze())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_starts_with_its_length_key_version_and_id() {
        let call = ErrorResponse {
            error_code: 7,
            error_message: None,
        };
        let bytes = frame(1000, 5, &call).unwrap();
        assert_eq!(
            &bytes[..],
            [0, 0, 0, 10, 0x03, 0xE8, 0, 0, 0, 0, 0, 5, 0x08, 7]
        );
    }

    #[test]
    fn the_token_holds_the_name_and_the_password() {
        let token = plain_token("ann", &SecretString::from("pw".to_owned()));
        assert_eq!(&token[..], b"\0ann\0pw");
    }

    #[tokio::test]
    async fn an_impossible_length_is_refused() {
        for length in [-1_i32, i32::MAX] {
            let bytes = length.to_be_bytes();
            let error = next_message(&mut &bytes[..]).await.unwrap_err();
            assert!(matches!(error, FlussError::Protocol(_)), "{error}");
        }
    }

    #[tokio::test]
    async fn a_message_that_ends_early_is_an_error() {
        let bytes = [0, 0, 0, 4, 1, 2];
        let error = next_message(&mut &bytes[..]).await.unwrap_err();
        assert!(matches!(error, FlussError::Closed), "{error}");
    }
}

// SPDX-License-Identifier: Apache-2.0
//! The reader's end of an exchange stream. Stopping early is a message and
//! not a reset: many resets at once, from one cancelled query, can end a
//! connection that other queries use. [`ExchangeStream`] owns the stream from
//! its first request, and does this in its `Drop`, so no error path forgets.

use std::any::Any;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::channel::{mpsc, oneshot};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, SinkExt, StreamExt};
use tonic::Status;
use tonic::transport::Channel;

use super::PooledConnection;

/// How long the other end has to end a cancelled stream.
const CANCEL_GRACE: Duration = Duration::from_secs(5);

/// Requests that wait to be sent.
const REQUESTS: usize = 8;

/// Why a reader stops a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelReason {
    /// It needs no more rows.
    Done,
    /// Its query or task was cancelled.
    Cancelled,
    /// It failed.
    Failed,
}

/// The requests of a stream, as the call takes them.
pub type RequestStream<Q> = mpsc::Receiver<Q>;

/// The answers of a stream.
pub type ResponseStream<R> = BoxStream<'static, Result<R, Status>>;

/// An open stream and what it holds.
struct Open<Q, R> {
    requests: mpsc::Sender<Q>,
    responses: ResponseStream<R>,
    ends: Ends<Q>,
}

/// What ends with a stream.
struct Ends<Q> {
    cancel: fn(CancelReason) -> Q,
    /// The caller's reservation for the credit it granted.
    _held: Box<dyn Any + Send>,
    connection: PooledConnection,
}

/// Runs `end`, the polite end of a stream, for at most the grace period;
/// what it drops after that is reset and counted.
async fn within_grace(connection: &PooledConnection, end: impl Future<Output = ()>) {
    if tokio::time::timeout(CANCEL_GRACE, end).await.is_err() {
        connection
            .pool
            .stream_resets
            .fetch_add(1, Ordering::Relaxed);
    }
}

/// Tells the other end to stop and sends nothing after that.
async fn say_stop<Q>(mut requests: mpsc::Sender<Q>, message: Q) {
    // An error means that the call has ended.
    let _ = requests.send(message).await;
    requests.close_channel();
}

/// Throws away what still arrives, until the end.
async fn discard<R>(responses: &mut ResponseStream<R>) {
    while let Some(Ok(_)) = responses.next().await {}
}

impl<Q, R> Open<Q, R> {
    async fn stop(self, reason: CancelReason) {
        let Self {
            requests,
            mut responses,
            ends,
        } = self;
        within_grace(&ends.connection, async {
            say_stop(requests, (ends.cancel)(reason)).await;
            discard(&mut responses).await;
        })
        .await;
        // The stream goes before its place in the pool and the reservation.
        drop(responses);
        drop(ends);
    }
}

/// The reader's end of one exchange stream. Dropping it before the end tells
/// the other end to stop; the stream then ends in the background, on the
/// pool's runtime, and keeps its connection and reservation until it has.
pub struct ExchangeStream<Q: Send + 'static, R: Send + 'static> {
    open: Option<Open<Q, R>>,
}

impl<Q: Send + 'static, R: Send + 'static> std::fmt::Debug for ExchangeStream<Q, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExchangeStream")
            .field("open", &self.open.is_some())
            .finish()
    }
}

impl<Q: Send + 'static, R: Send + 'static> ExchangeStream<Q, R> {
    /// Opens a stream on `connection` with `first` as its first request.
    /// `call` makes the call; `cancel` makes the message that stops the other
    /// end; `held` is dropped once the stream has ended (the reservation of
    /// the credit granted).
    ///
    /// Giving up while the call has no answer yet also stops it by message.
    ///
    /// # Errors
    /// The call was refused or failed.
    pub async fn open<C>(
        connection: PooledConnection,
        first: Q,
        call: C,
        cancel: fn(CancelReason) -> Q,
        held: Box<dyn Any + Send>,
    ) -> Result<Self, Status>
    where
        C: FnOnce(
            Channel,
            RequestStream<Q>,
        ) -> BoxFuture<'static, Result<ResponseStream<R>, Status>>,
    {
        let (mut requests, receiver) = mpsc::channel(REQUESTS);
        // The channel is new and has room.
        let _ = requests.try_send(first);
        let call = call(connection.channel(), receiver);
        let (mut answer, opened) = oneshot::channel();
        let runtime = connection.pool.runtime.clone();
        let ends = Ends {
            cancel,
            _held: held,
            connection,
        };
        runtime.spawn(async move {
            let mut call = call.fuse();
            let answered = futures::select_biased! {
                result = call => Some(result),
                () = answer.cancellation().fuse() => None,
            };
            match answered {
                Some(result) => {
                    let result = result.map(|responses| Self {
                        open: Some(Open {
                            requests,
                            responses,
                            ends,
                        }),
                    });
                    // Given back when the caller has just gone; dropped here,
                    // it stops the stream by message.
                    let _ = answer.send(result);
                }
                None => {
                    let mut responses = None;
                    within_grace(&ends.connection, async {
                        say_stop(requests, (ends.cancel)(CancelReason::Cancelled)).await;
                        if let Ok(stream) = call.await {
                            discard(responses.insert(stream)).await;
                        }
                    })
                    .await;
                    drop(responses);
                    drop(ends);
                }
            }
        });
        opened
            .await
            .unwrap_or_else(|_| Err(Status::unavailable("the connection pool has stopped")))
    }

    /// Sends a request, for example more credit. After the end of the stream
    /// it is dropped: the end or the error is what [`ExchangeStream::recv`]
    /// gave or gives.
    pub async fn send(&mut self, request: Q) {
        if let Some(open) = &mut self.open {
            let _ = open.requests.send(request).await;
        }
    }

    /// The next answer; `None` after the end. After an error the stream has
    /// ended.
    pub async fn recv(&mut self) -> Option<Result<R, Status>> {
        let next = self.open.as_mut()?.responses.next().await;
        if !matches!(next, Some(Ok(_))) {
            self.open = None;
        }
        next
    }

    /// Stops the stream, for `reason`. Dropping it says `Cancelled`.
    pub fn stop(mut self, reason: CancelReason) {
        self.stop_in_background(reason);
    }

    fn stop_in_background(&mut self, reason: CancelReason) {
        if let Some(open) = self.open.take() {
            let runtime = open.ends.connection.pool.runtime.clone();
            runtime.spawn(open.stop(reason));
        }
    }
}

impl<Q: Send + 'static, R: Send + 'static> Drop for ExchangeStream<Q, R> {
    fn drop(&mut self) {
        self.stop_in_background(CancelReason::Cancelled);
    }
}

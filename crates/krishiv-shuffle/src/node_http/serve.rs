// SPDX-License-Identifier: Apache-2.0
//! The holder's end of an exchange stream. A task of its own reads the
//! reader's messages as they come, also while the answers are blocked on a
//! disk: unread small messages add up, and HTTP/2 ends a connection that has
//! too many. When the reader says stop, the answers are dropped, with the
//! files they hold open, and the stream ends in the normal way.
//!
//! The task reads on after the last answer, until the reader ends its half.
//! Dropping the requests earlier would reset the stream, and what the reader
//! still sends would then count against its connection: after
//! `localErrorResets` such streams HTTP/2 ends it, for every query.

use futures::stream::{self, BoxStream};
use futures::{Stream, StreamExt};
use tokio::sync::watch;
use tonic::Status;

/// A reader's message, as the holder needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderMessage {
    /// It takes this many bytes more.
    Credit(u64),
    /// It wants nothing more.
    Stop,
}

#[derive(Debug, Default)]
struct Said {
    granted: u64,
    stopped: bool,
}

/// The bytes the reader of a stream takes.
#[derive(Debug)]
pub struct Credit {
    said: watch::Receiver<Said>,
    used: u64,
}

impl Credit {
    /// The bytes granted and not used.
    #[must_use]
    pub fn available(&self) -> u64 {
        self.said.borrow().granted.saturating_sub(self.used)
    }

    /// Uses `bytes`, once the reader has granted them; `false` if it never
    /// will, because it stopped or is gone.
    pub async fn take(&mut self, bytes: u64) -> bool {
        let need = self.used.saturating_add(bytes);
        let granted = self
            .said
            .wait_for(|s| s.stopped || s.granted >= need)
            .await
            .is_ok_and(|s| !s.stopped);
        if granted {
            self.used = need;
        }
        granted
    }
}

/// The answers of a stream: those of `answers`, made with the reader's
/// credit, until they end or the reader says stop. `requests` are the
/// messages after the first one, which `read` turns into what the holder
/// needs; one it refuses ends the stream with that error.
///
/// Must be called on a tokio runtime, as a service's method is.
pub fn serve_stream<Q, R, A>(
    requests: impl Stream<Item = Result<Q, Status>> + Send + 'static,
    mut read: impl FnMut(Q) -> Result<ReaderMessage, Status> + Send + 'static,
    answers: impl FnOnce(Credit) -> A,
) -> BoxStream<'static, Result<R, Status>>
where
    Q: Send + 'static,
    R: Send + 'static,
    A: Stream<Item = Result<R, Status>> + Send + 'static,
{
    let (say, said) = watch::channel(Said::default());
    let (refuse, refused) = watch::channel(None);
    // Ends with the reader's half of the stream, or with its connection.
    tokio::spawn(async move {
        let mut requests = std::pin::pin!(requests);
        while let Some(Ok(request)) = requests.next().await {
            match read(request) {
                Ok(ReaderMessage::Credit(bytes)) => {
                    say.send_modify(|s| s.granted = s.granted.saturating_add(bytes));
                }
                Ok(ReaderMessage::Stop) => say.send_modify(|s| s.stopped = true),
                Err(status) => {
                    let _ = refuse.send(Some(status));
                    say.send_modify(|s| s.stopped = true);
                    break;
                }
            }
        }
        // After a refusal the answers end now; the rest is thrown away.
        drop(say);
        while let Some(Ok(_)) = requests.next().await {}
    });
    let mut stop = said.clone();
    let stopped = async move {
        if stop.wait_for(|s| s.stopped).await.is_err() {
            // The reader ended its half without a stop: it takes what it
            // has granted.
            std::future::pending::<()>().await;
        }
    };
    let mut half = said.clone();
    // After a stop the reader ends its half; ending before it would reset
    // the stream.
    let rest = stream::once(async move {
        if half.borrow().stopped {
            while half.changed().await.is_ok() {}
        }
        refused.borrow().clone().map(Err)
    })
    .filter_map(std::future::ready);
    answers(Credit { said, used: 0 })
        .take_until(Box::pin(stopped))
        .chain(rest)
        .boxed()
}

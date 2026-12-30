// SPDX-License-Identifier: Apache-2.0
//! One lane's subscriber: a pull stream, and the acknowledgements of what it gave.
//!
//! A task owns the stream. It extends the deadline of every message it holds until the lane
//! acknowledges it, opens the stream again after a failure that can pass, and gives the messages
//! back when the lane is dropped.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use futures::stream::{self, BoxStream, FuturesUnordered};
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio::time::{MissedTickBehavior, interval};

use crate::client::{Service, method};
use crate::connect::{pause, random};
use crate::error::PubsubError;
use crate::proto::{
    AcknowledgeRequest, Empty, ModifyAckDeadlineRequest, PubsubMessage, ReceivedMessage,
    StreamingPullRequest, StreamingPullResponse,
};

/// How long the server waits for an acknowledgement before it gives a message to another.
const DEADLINE_SECONDS: i32 = 60;
/// Deadlines are extended this often, so two extensions can fail before a message is given again.
const EXTEND_EVERY: Duration = Duration::from_secs(20);
/// A request on the pull stream this often tells the server that the client lives.
const HEARTBEAT: Duration = Duration::from_secs(30);
/// Messages the server may send ahead of their acknowledgement.
const LARGEST_WINDOW: i64 = 20_000;
/// A stream that lived this long, after the time to connect, had worked.
const HEALTHY: Duration = Duration::from_secs(90);
/// How long a dropped lane goes on to acknowledge and to give messages back.
const LAST_WORDS: Duration = Duration::from_secs(5);
/// Most ids in one request, and most bytes of ids (the service takes 512 KiB).
const CHUNK_IDS: usize = 1_000;
const CHUNK_BYTES: usize = 400 << 10;
/// Counted for each message beyond its own bytes.
const MESSAGE_OVERHEAD: usize = 256;

/// Requests in flight above which nothing more is pulled.
const CALLS: usize = 64;

/// What acknowledges a message.
pub(crate) type Ticket = String;

/// A message and what acknowledges it.
#[derive(Debug)]
pub(crate) struct Received {
    pub(crate) message: PubsubMessage,
    /// 0 when the subscription has no dead-letter topic.
    pub(crate) delivery_attempt: i32,
    pub(crate) ticket: Ticket,
}

/// The lane's side of the task.
#[derive(Debug)]
pub(crate) struct Subscriber {
    messages: UnboundedReceiver<Result<Received, PubsubError>>,
    /// Dropping it ends the task.
    acks: UnboundedSender<Vec<Ticket>>,
}

impl Subscriber {
    /// Starts to pull. The task holds at most about `window` bytes of messages that wait for
    /// their acknowledgement.
    pub(crate) fn start(service: Arc<Service>, subscription: String, window: usize) -> Self {
        let (to_lane, messages) = unbounded_channel();
        let (acks, from_lane) = unbounded_channel();
        let task = Task {
            service,
            subscription: Arc::from(subscription),
            client_id: format!("krishiv-{:016x}", random()),
            window,
            to_lane,
            held: HashMap::new(),
            held_bytes: 0,
            calls: FuturesUnordered::new(),
            extending: Arc::new(()),
            opened: Instant::now(),
            failing_since: None,
            attempt: 0,
        };
        tokio::spawn(task.run(from_lane));
        Self { messages, acks }
    }

    /// The next message. Waits while there is none; dropping the future loses nothing.
    pub(crate) async fn next(&mut self) -> Result<Received, PubsubError> {
        self.messages
            .recv()
            .await
            .unwrap_or(Err(PubsubError::Closed))
    }

    /// A message that has already come.
    pub(crate) fn ready(&mut self) -> Option<Result<Received, PubsubError>> {
        self.messages.try_recv().ok()
    }

    /// Acknowledges messages. A failure is not reported: the server gives the message again.
    pub(crate) fn acknowledge(&self, tickets: Vec<Ticket>) {
        // The task ends only after this sender is dropped.
        let _ = self.acks.send(tickets);
    }
}

struct Task {
    service: Arc<Service>,
    subscription: Arc<str>,
    client_id: String,
    window: usize,
    to_lane: UnboundedSender<Result<Received, PubsubError>>,
    /// Messages given to the lane and not acknowledged, with the bytes counted for each.
    held: HashMap<Ticket, usize>,
    held_bytes: usize,
    calls: FuturesUnordered<BoxFuture<'static, ()>>,
    /// Each deadline request in flight holds a clone, so that slow ones are not piled on.
    extending: Arc<()>,
    /// When the current stream was asked for, after its pause.
    opened: Instant,
    /// Since when no stream has worked.
    failing_since: Option<Instant>,
    attempt: u32,
}

impl Task {
    async fn run(mut self, mut from_lane: UnboundedReceiver<Vec<Ticket>>) {
        let mut pulled = self.open(Duration::ZERO);
        let mut extend = interval(EXTEND_EVERY);
        extend.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                tickets = from_lane.recv() => match tickets {
                    Some(tickets) => self.acknowledge(tickets),
                    None => break,
                },
                _ = extend.tick(), if Arc::strong_count(&self.extending) == 1 => {
                    let held = self.held.keys().cloned().collect();
                    self.set_deadline(held, DEADLINE_SECONDS);
                }
                Some(()) = self.calls.next() => {}
                // With many requests unanswered nothing more is pulled, so they stay bounded.
                response = pulled.next(),
                    if self.held_bytes < self.window && self.calls.len() < CALLS =>
                {
                    let ended = match response {
                        Some(Ok(response)) => self.take(response).err(),
                        Some(Err(e)) => Some(e),
                        None => Some(PubsubError::Closed),
                    };
                    if let Some(e) = ended {
                        pulled = self.after(e);
                    }
                }
            }
        }
        drop(pulled);
        let held = self.held.keys().cloned().collect();
        self.set_deadline(held, 0);
        let finish = async { while self.calls.next().await.is_some() {} };
        if tokio::time::timeout(LAST_WORDS, finish).await.is_err() {
            tracing::debug!("a Pub/Sub lane ended before all its acknowledgements were answered");
        }
    }

    /// Gives a response's messages to the lane.
    fn take(&mut self, response: StreamingPullResponse) -> Result<(), PubsubError> {
        self.failing_since = None;
        self.attempt = 0;
        for received in response.received_messages {
            let received = checked(received)?;
            let size = weight(&received.message);
            // Exactly-once subscriptions can repeat an id; count it once.
            if let Some(before) = self.held.insert(received.ticket.clone(), size) {
                self.held_bytes = self.held_bytes.saturating_sub(before);
            }
            self.held_bytes = self.held_bytes.saturating_add(size);
            // A closed channel means the lane is gone; the loop sees that next.
            let _ = self.to_lane.send(Ok(received));
        }
        Ok(())
    }

    /// What to read after the stream ended with `e`: a new stream, or nothing.
    fn after(&mut self, e: PubsubError) -> Pulled {
        let now = Instant::now();
        let settings = self.service.settings();
        if now.saturating_duration_since(self.opened) > settings.timeout + HEALTHY {
            self.failing_since = None;
            self.attempt = 0;
        }
        let since = *self.failing_since.get_or_insert(now);
        if !e.is_transient() || now.saturating_duration_since(since) >= settings.reconnect {
            let _ = self.to_lane.send(Err(e));
            // Messages already given can still be written and acknowledged.
            return stream::pending().boxed();
        }
        self.attempt = self.attempt.saturating_add(1);
        tracing::debug!(
            attempt = self.attempt,
            error = %e,
            detail = e.log_detail(),
            "a Pub/Sub pull stream ended and is opened again"
        );
        self.open(pause(self.attempt))
    }

    /// A stream that opens itself after `wait`.
    fn open(&mut self, wait: Duration) -> Pulled {
        self.opened = Instant::now() + wait;
        let service = Arc::clone(&self.service);
        let subscription = Arc::clone(&self.subscription);
        let first = StreamingPullRequest {
            subscription: self.subscription.to_string(),
            stream_ack_deadline_seconds: DEADLINE_SECONDS,
            client_id: self.client_id.clone(),
            max_outstanding_messages: LARGEST_WINDOW,
            max_outstanding_bytes: i64::try_from(self.window).unwrap_or(i64::MAX),
            protocol_version: 1,
        };
        // Dropped with the answers. The requests end then, which closes the call: heartbeats
        // alone would keep it open, and the server would go on giving it messages.
        let (answers_held, answers_dropped) = oneshot::channel::<()>();
        stream::once(async move {
            tokio::time::sleep(wait).await;
            let requests = requests(first).take_until(answers_dropped);
            let messages = service.pull(&subscription, requests).await?;
            Ok(messages.map_err(|status| PubsubError::status(&status)))
        })
        .try_flatten()
        .inspect(move |_| {
            let _ = &answers_held;
        })
        .boxed()
    }

    fn acknowledge(&mut self, tickets: Vec<Ticket>) {
        for ticket in &tickets {
            if let Some(size) = self.held.remove(ticket) {
                self.held_bytes = self.held_bytes.saturating_sub(size);
            }
        }
        for ack_ids in chunks(tickets) {
            let request = AcknowledgeRequest {
                subscription: self.subscription.to_string(),
                ack_ids,
            };
            let (service, name) = (Arc::clone(&self.service), Arc::clone(&self.subscription));
            self.calls.push(
                async move {
                    let route = ("subscription", &*name);
                    let done: Result<Empty, _> = service
                        .call_until_done(method::ACKNOWLEDGE, route, request)
                        .await;
                    logged(done, "acknowledge messages");
                }
                .boxed(),
            );
        }
    }

    /// Sets the deadline of messages: `seconds` from now, or 0 to give them back.
    fn set_deadline(&mut self, tickets: Vec<Ticket>, seconds: i32) {
        for ack_ids in chunks(tickets) {
            let request = ModifyAckDeadlineRequest {
                subscription: self.subscription.to_string(),
                ack_deadline_seconds: seconds,
                ack_ids,
            };
            let (service, name) = (Arc::clone(&self.service), Arc::clone(&self.subscription));
            let extending = Arc::clone(&self.extending);
            self.calls.push(
                async move {
                    let _extending = extending;
                    // Not sent again: the next extension comes soon, and is about what is held then.
                    let route = ("subscription", &*name);
                    let done: Result<Empty, _> = service
                        .call(method::MODIFY_ACK_DEADLINE, route, request)
                        .await;
                    logged(done, "set message deadlines");
                }
                .boxed(),
            );
        }
    }
}

type Pulled = BoxStream<'static, Result<StreamingPullResponse, PubsubError>>;

/// The requests of one pull stream: the first says what to pull, the others only that the client
/// lives.
fn requests(first: StreamingPullRequest) -> impl Stream<Item = StreamingPullRequest> + Send {
    stream::once(async { first }).chain(stream::unfold((), |()| async {
        tokio::time::sleep(HEARTBEAT).await;
        Some((StreamingPullRequest::default(), ()))
    }))
}

fn checked(received: ReceivedMessage) -> Result<Received, PubsubError> {
    let message = received
        .message
        .filter(|m| m.publish_time.is_some())
        .ok_or(PubsubError::Protocol(
            "a message without its content or time",
        ))?;
    if received.ack_id.is_empty() {
        return Err(PubsubError::Protocol(
            "a message without an acknowledgement id",
        ));
    }
    Ok(Received {
        message,
        delivery_attempt: received.delivery_attempt,
        ticket: received.ack_id,
    })
}

pub(crate) fn weight(message: &PubsubMessage) -> usize {
    let attributes: usize = message
        .attributes
        .iter()
        .map(|(k, v)| k.len() + v.len())
        .sum();
    message.data.len() + message.ordering_key.len() + attributes + MESSAGE_OVERHEAD
}

/// `tickets` in groups that one request can hold.
fn chunks(tickets: Vec<Ticket>) -> Vec<Vec<Ticket>> {
    let mut out = Vec::new();
    let mut chunk = Vec::new();
    let mut bytes = 0;
    for ticket in tickets {
        if chunk.len() == CHUNK_IDS || (!chunk.is_empty() && bytes + ticket.len() > CHUNK_BYTES) {
            out.push(std::mem::take(&mut chunk));
            bytes = 0;
        }
        // Each id also has a tag and a length.
        bytes += ticket.len() + 4;
        chunk.push(ticket);
    }
    if !chunk.is_empty() {
        out.push(chunk);
    }
    out
}

fn logged(done: Result<Empty, PubsubError>, what: &'static str) {
    if let Err(e) = done {
        tracing::warn!(
            error = %e,
            detail = e.log_detail(),
            "Pub/Sub did not {what}; the messages can come again"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acknowledgements_are_split_by_count_and_by_size() {
        let short: Vec<Ticket> = (0..2_500).map(|n| n.to_string()).collect();
        let sizes: Vec<usize> = chunks(short.clone()).iter().map(Vec::len).collect();
        assert_eq!(sizes, [1_000, 1_000, 500]);
        assert_eq!(chunks(short.clone()).concat(), short);
        let long = vec!["x".repeat(150 << 10); 5];
        let sizes: Vec<usize> = chunks(long).iter().map(Vec::len).collect();
        assert_eq!(sizes, [2, 2, 1]);
        assert!(chunks(Vec::new()).is_empty());
    }

    #[test]
    fn a_message_without_content_time_or_id_is_refused() {
        let message = || PubsubMessage {
            publish_time: Some(prost_types::Timestamp::default()),
            ..PubsubMessage::default()
        };
        let received = |message, id: &str| ReceivedMessage {
            ack_id: id.to_owned(),
            message,
            ..ReceivedMessage::default()
        };
        assert!(checked(received(Some(message()), "a")).is_ok());
        assert!(checked(received(Some(message()), "")).is_err());
        assert!(checked(received(None, "a")).is_err());
        assert!(checked(received(Some(PubsubMessage::default()), "a")).is_err());
    }
}

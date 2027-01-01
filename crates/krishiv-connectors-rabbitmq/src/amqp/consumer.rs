// SPDX-License-Identifier: Apache-2.0
//! Takes messages from a queue. A task of its own owns the connection, so that heartbeats go on while a segment is
//! written.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout, timeout_at};

use super::link::{CHANNEL, Link, checked};
use super::{Frame, Header, Method, Properties};
use crate::broker::Broker;
use crate::connect::pause;
use crate::error::RabbitError;

/// Seconds between two heartbeats.
const HEARTBEAT: u16 = 30;
/// How many messages may wait for their ack.
const PREFETCH: u16 = 20_000;
/// The largest message that a broker can hold.
const LARGEST: u64 = 512 << 20;

/// Names a message to the connection that it came over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ticket {
    connection: u64,
    delivery: u64,
}

/// A message of a queue.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Incoming {
    pub(crate) ticket: Ticket,
    pub(crate) redelivered: bool,
    pub(crate) exchange: String,
    pub(crate) routing_key: String,
    pub(crate) properties: Properties,
    pub(crate) body: Bytes,
}

/// The bytes that were read and not taken yet.
struct Held {
    bytes: AtomicUsize,
    taken: Notify,
}

/// The messages of a queue. Those without an ack go back to the queue when it is dropped.
pub(crate) struct Consumer {
    messages: mpsc::UnboundedReceiver<Result<Incoming, RabbitError>>,
    acks: mpsc::UnboundedSender<Ticket>,
    held: Arc<Held>,
}

impl Consumer {
    /// Starts to read `queue`; reading rests while about `window` bytes wait to be taken.
    pub(crate) fn start(broker: Arc<Broker>, queue: String, window: usize) -> Self {
        let (out, messages) = mpsc::unbounded_channel();
        let (acks, taken) = mpsc::unbounded_channel();
        let held = Arc::new(Held {
            bytes: AtomicUsize::new(0),
            taken: Notify::new(),
        });
        let feed = Feed {
            broker,
            queue,
            window,
            held: Arc::clone(&held),
            out,
            acks: taken,
        };
        tokio::spawn(feed.run());
        Self {
            messages,
            acks,
            held,
        }
    }

    /// The next message. Nothing is lost when the future is dropped.
    pub(crate) async fn next(&mut self) -> Result<Incoming, RabbitError> {
        let message = self
            .messages
            .recv()
            .await
            .unwrap_or(Err(RabbitError::Closed))?;
        Ok(self.release(message))
    }

    /// A message that is here already.
    pub(crate) fn ready(&mut self) -> Option<Result<Incoming, RabbitError>> {
        let message = self.messages.try_recv().ok()?;
        Some(message.map(|message| self.release(message)))
    }

    fn release(&self, message: Incoming) -> Incoming {
        self.held
            .bytes
            .fetch_sub(weight(&message), Ordering::AcqRel);
        self.held.taken.notify_one();
        message
    }

    /// Acknowledges the message of `ticket` and all before it. An ack for a connection that is gone does nothing:
    /// the broker delivers those messages again.
    pub(crate) fn acknowledge(&self, ticket: Ticket) {
        let _ = self.acks.send(ticket);
    }
}

fn weight(message: &Incoming) -> usize {
    let properties = &message.properties;
    let texts = [
        &properties.content_type,
        &properties.content_encoding,
        &properties.correlation_id,
        &properties.message_id,
    ];
    let headers: usize = properties
        .headers
        .iter()
        .map(|(name, value)| name.len() + value.held())
        .sum();
    message.body.len()
        + message.exchange.len()
        + message.routing_key.len()
        + texts.into_iter().flatten().map(String::len).sum::<usize>()
        + headers
        + 256
}

struct Feed {
    broker: Arc<Broker>,
    queue: String,
    window: usize,
    held: Arc<Held>,
    out: mpsc::UnboundedSender<Result<Incoming, RabbitError>>,
    acks: mpsc::UnboundedReceiver<Ticket>,
}

impl Feed {
    async fn run(mut self) {
        let out = self.out.clone();
        if let Err(e) = self.serve().await {
            let _ = out.send(Err(e));
        }
    }

    /// Reads until the consumer is dropped, over as many connections as it takes.
    async fn serve(&mut self) -> Result<(), RabbitError> {
        let settings = self.broker.settings.clone();
        let mut deadline = Instant::now() + settings.reconnect;
        let mut attempt = 0;
        let mut connection = 0;
        loop {
            let link = tokio::select! {
                () = self.out.closed() => return Ok(()),
                link = subscribe(&self.broker, &self.queue) => link,
            };
            let e = match link {
                Ok(link) => {
                    connection += 1;
                    let since = Instant::now();
                    let mut seen = false;
                    let Err(e) = self.read(link, connection, &mut seen).await else {
                        return Ok(());
                    };
                    if seen || since.elapsed() > settings.timeout {
                        deadline = Instant::now() + settings.reconnect;
                        attempt = 0;
                    }
                    e
                }
                Err(e) => e,
            };
            // Once it has worked, an error such as "no queue" can mean that the node of the queue is restarting.
            let lasting = matches!(
                e,
                RabbitError::Protocol(_) | RabbitError::Client { .. } | RabbitError::Egress(_)
            );
            attempt += 1;
            let wait = pause(attempt);
            if lasting || (connection == 0 && !e.is_transient()) || Instant::now() + wait > deadline
            {
                return Err(e);
            }
            tracing::debug!(error = %e, detail = e.log_detail(), attempt, "reading from RabbitMQ again");
            tokio::select! {
                () = self.out.closed() => return Ok(()),
                () = tokio::time::sleep(wait) => {}
            }
        }
    }

    /// Reads from one connection until it fails, or until the consumer is dropped.
    async fn read(
        &mut self,
        mut link: Link,
        connection: u64,
        seen: &mut bool,
    ) -> Result<(), RabbitError> {
        let beat = Duration::from_secs(u64::from(HEARTBEAT));
        let mut beats = interval(beat);
        beats.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut heard = Instant::now();
        let mut partial: Option<Partial> = None;
        loop {
            let full = self.held.bytes.load(Ordering::Acquire) >= self.window;
            let Link { reader, writer, .. } = &mut link;
            let frame = tokio::select! {
                ticket = self.acks.recv() => {
                    let Some(ticket) = ticket else { break };
                    if ticket.connection == connection {
                        let ack = Method::Ack { delivery: ticket.delivery, multiple: true };
                        writer.put(&Frame::Method(CHANNEL, ack))?;
                    }
                    continue;
                }
                sent = writer.flush(), if writer.waiting() > 0 => {
                    sent?;
                    continue;
                }
                _ = beats.tick() => {
                    writer.put(&Frame::Heartbeat)?;
                    continue;
                }
                () = self.held.taken.notified(), if full => {
                    // The broker was not listened to, so its silence says nothing.
                    heard = Instant::now();
                    continue;
                }
                frame = timeout_at(heard + 2 * beat, reader.read()), if !full => {
                    frame.map_err(|_| RabbitError::Timeout)??
                }
            };
            heard = Instant::now();
            let Some(frame) = checked(frame)? else {
                continue;
            };
            let message = match (frame, partial.take()) {
                (
                    Frame::Method(
                        _,
                        Method::Deliver {
                            delivery,
                            redelivered,
                            exchange,
                            routing_key,
                        },
                    ),
                    None,
                ) => {
                    let ticket = Ticket {
                        connection,
                        delivery,
                    };
                    partial = Some(Partial {
                        message: Incoming {
                            ticket,
                            redelivered,
                            exchange,
                            routing_key,
                            properties: Properties::default(),
                            body: Bytes::new(),
                        },
                        left: None,
                        body: BytesMut::new(),
                    });
                    continue;
                }
                (Frame::Header(_, header), Some(partial)) if partial.left.is_none() => {
                    partial.header(header)?
                }
                (Frame::Body(_, bytes), Some(partial)) => partial.bytes(&bytes)?,
                // The queue was deleted, or its node went away.
                (Frame::Method(_, Method::Cancel { .. }), None) => return Err(RabbitError::Closed),
                _ => return Err(RabbitError::Protocol("the broker sent an unexpected frame")),
            };
            match message {
                Step::More(more) => partial = Some(more),
                Step::Done(message) => {
                    *seen = true;
                    self.held
                        .bytes
                        .fetch_add(weight(&message), Ordering::AcqRel);
                    let _ = self.out.send(Ok(message));
                }
            }
        }
        // The last acks still go out.
        let _ = timeout(Duration::from_secs(1), link.writer.flush()).await;
        link.close().await;
        Ok(())
    }
}

/// A connection that delivers the messages of `queue`.
async fn subscribe(broker: &Broker, queue: &str) -> Result<Link, RabbitError> {
    let mut link = Link::open(broker, HEARTBEAT).await?;
    let start = async {
        link.ask(Method::Qos { prefetch: PREFETCH }, &Method::QosOk)
            .await?;
        let tag = "krishiv".to_owned();
        let consume = Method::Consume {
            queue: queue.to_owned(),
            tag: tag.clone(),
        };
        link.ask(consume, &Method::ConsumeOk { tag }).await
    };
    timeout(broker.settings.timeout, start)
        .await
        .map_err(|_| RabbitError::Timeout)??;
    Ok(link)
}

/// A message of which the end is still to come.
struct Partial {
    message: Incoming,
    /// How many bytes are missing; None before the header.
    left: Option<u64>,
    body: BytesMut,
}

enum Step {
    More(Partial),
    Done(Incoming),
}

impl Partial {
    fn header(mut self, header: Header) -> Result<Step, RabbitError> {
        if header.size > LARGEST {
            return Err(RabbitError::Protocol(
                "the broker sent a message that is too large",
            ));
        }
        self.message.properties = header.properties;
        self.left = Some(header.size);
        self.bytes(&[])
    }

    fn bytes(mut self, bytes: &[u8]) -> Result<Step, RabbitError> {
        let left = self
            .left
            .and_then(|left| left.checked_sub(u64::try_from(bytes.len()).ok()?))
            .ok_or(RabbitError::Protocol(
                "the broker sent more of a message than it announced",
            ))?;
        self.body.extend_from_slice(bytes);
        self.left = Some(left);
        if left > 0 {
            return Ok(Step::More(self));
        }
        self.message.body = self.body.freeze();
        Ok(Step::Done(self.message))
    }
}

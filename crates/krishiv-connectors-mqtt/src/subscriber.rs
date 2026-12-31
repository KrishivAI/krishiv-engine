// SPDX-License-Identifier: Apache-2.0
//! The subscriber of one lane. A background task owns the connection, so that keep-alives and acknowledgements go on
//! while the lane writes a segment; it ends when the [`Subscriber`] is dropped.
//!
//! A message is acknowledged only when the lane says so. A connection that breaks is opened again: the broker keeps the
//! session, sends the unacknowledged messages again, and those the lane already holds are skipped.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::client::{Broker, Link, Session, disconnected};
use crate::connect::pause;
use crate::error::{MqttError, reason};
use crate::packet::{Filter, Packet, Publish, Qos};

/// Seconds after which an idle connection is checked.
const KEEP_ALIVE: u16 = 30;
/// The packet identifiers of the subscriber's own requests, of which there is one at a time of each kind.
const SUBSCRIBE: u16 = 1;
const UNSUBSCRIBE: u16 = 2;

/// What a lane subscribes to.
#[derive(Debug, Clone)]
pub(crate) struct Subscription {
    pub(crate) client_id: String,
    pub(crate) filters: Vec<String>,
    /// The filters of the other form (plain or shared), which an earlier run may have left in the session.
    pub(crate) stale: Vec<String>,
    /// Client ids whose sessions end before this one starts.
    pub(crate) retired: Vec<String>,
    pub(crate) shared: bool,
    pub(crate) qos: Qos,
    /// Seconds the broker keeps the session without a connection.
    pub(crate) expiry: u32,
    /// The broker must still have the session: an earlier run used it.
    pub(crate) expected: bool,
    /// Bytes of messages held for the lane.
    pub(crate) buffer: usize,
}

/// What ends a subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ended {
    Failed(MqttError),
    /// The broker no longer has the session, and with it the messages it kept.
    SessionLost,
}

impl From<MqttError> for Ended {
    fn from(e: MqttError) -> Self {
        Self::Failed(e)
    }
}

/// A message for the lane.
#[derive(Debug)]
pub(crate) struct Received {
    pub(crate) message: Publish,
    /// Microseconds since 1970.
    pub(crate) arrived: i64,
    /// None with QoS 0.
    pub(crate) ticket: Option<Ticket>,
    _room: Option<OwnedSemaphorePermit>,
}

/// What acknowledges a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ticket {
    id: u16,
    /// Tells two messages apart that had the same packet identifier.
    serial: u64,
}

/// The lane's end of the task.
#[derive(Debug)]
pub(crate) struct Subscriber {
    messages: mpsc::UnboundedReceiver<Result<Received, Ended>>,
    acks: mpsc::UnboundedSender<Vec<Ticket>>,
    task: JoinHandle<()>,
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Subscriber {
    pub(crate) fn start(broker: Arc<Broker>, subscription: Subscription, tolerant: bool) -> Self {
        let (to_lane, messages) = mpsc::unbounded_channel();
        let (acks, from_lane) = mpsc::unbounded_channel();
        let expected = subscription.expected;
        let task = Task {
            broker,
            room: Arc::new(Semaphore::new(
                subscription.buffer.min(Semaphore::MAX_PERMITS),
            )),
            subscription,
            tolerant,
            expected,
            to_lane,
            from_lane,
            held: HashMap::new(),
            waiting: None,
            serial: 0,
            fresh: true,
            connected: false,
            answer_by: Instant::now(),
            lost: false,
        };
        Self {
            messages,
            acks,
            task: tokio::spawn(task.run()),
        }
    }

    /// The next message. A dropped future loses nothing.
    pub(crate) async fn next(&mut self) -> Result<Received, Ended> {
        match self.messages.recv().await {
            Some(next) => next,
            None => Err(MqttError::Closed.into()),
        }
    }

    /// A message that is already here.
    pub(crate) fn ready(&mut self) -> Option<Result<Received, Ended>> {
        self.messages.try_recv().ok()
    }

    /// Acknowledges messages, which are stored.
    pub(crate) fn acknowledge(&self, tickets: Vec<Ticket>) {
        // An ended task says why through `messages`.
        let _ = self.acks.send(tickets);
    }
}

/// A message of the session that the broker has not been told the end of.
#[derive(Debug, Clone, Copy)]
struct Held {
    serial: u64,
    qos: Qos,
    /// QoS 2: PUBREC is sent, PUBREL is not here.
    received: bool,
}

struct Task {
    broker: Arc<Broker>,
    subscription: Subscription,
    /// Goes on after a lost session.
    tolerant: bool,
    expected: bool,
    to_lane: mpsc::UnboundedSender<Result<Received, Ended>>,
    from_lane: mpsc::UnboundedReceiver<Vec<Ticket>>,
    room: Arc<Semaphore>,
    held: HashMap<u16, Held>,
    /// A message read from the socket for which there is no room. Nothing more is read until there is.
    waiting: Option<Received>,
    serial: u64,
    /// No connection of this process has subscribed yet.
    fresh: bool,
    /// The current connection has subscribed.
    connected: bool,
    /// Until when the broker has to answer the request that is under way, while the connection is not made.
    answer_by: Instant,
    /// The session is lost and the query has to stop; its empty successor is not removed yet.
    lost: bool,
}

impl Task {
    async fn run(mut self) {
        let patience = self.broker.settings.reconnect;
        let mut attempt = 0;
        let mut deadline = Instant::now() + patience;
        loop {
            self.connected = false;
            let ended = match self.serve().await {
                Ok(()) => return,
                Err(ended) => ended,
            };
            if self.connected {
                attempt = 0;
                deadline = Instant::now() + patience;
            }
            let wait = pause(attempt);
            match ended {
                Ended::Failed(e) if e.is_transient() && Instant::now() + wait < deadline => {
                    tracing::warn!(detail = e.log_detail(), "MQTT source connects again: {e}");
                }
                ended => {
                    // A failed cleanup does not hide the loss.
                    let ended = if self.lost { Ended::SessionLost } else { ended };
                    let _ = self.to_lane.send(Err(ended));
                    return;
                }
            }
            tokio::time::sleep(wait).await;
            attempt += 1;
        }
    }

    /// Runs one connection. Returns without an error when the lane is gone.
    async fn serve(&mut self) -> Result<(), Ended> {
        if self.lost {
            return self.end_lost().await;
        }
        let kept = self.subscription.qos != Qos::AtMostOnce;
        while let Some(old) = self.subscription.retired.last() {
            self.broker.forget(old).await?;
            self.subscription.retired.pop();
        }
        let session = if kept {
            Session::Kept(self.subscription.expiry)
        } else {
            Session::Clean
        };
        let id = self.subscription.client_id.clone();
        let mut link = self.broker.connect(&id, session, KEEP_ALIVE).await?;
        if self.subscription.shared && link.server.shared_available == Some(false) {
            return Err(MqttError::service(0x9e, "").into());
        }
        if !link.session_present {
            // Identifiers of the old session mean nothing in the new one.
            self.held.clear();
            if kept && self.expected {
                if !self.tolerant {
                    drop(link);
                    self.lost = true;
                    return self.end_lost().await;
                }
                tracing::warn!(
                    "the MQTT broker lost the session of a source; messages may be missing"
                );
            }
        }
        let v5 = self.broker.settings.version == crate::packet::Version::V5;
        if self.fresh || v5 || !link.session_present {
            let filter = |filter: &String| Filter {
                filter: filter.clone(),
                qos: self.subscription.qos,
                retained_once: true,
            };
            link.writer.put(&Packet::Subscribe {
                id: SUBSCRIBE,
                filters: self.subscription.filters.iter().map(filter).collect(),
            })?;
        } else {
            self.subscribed();
        }
        self.pump(&mut link).await
    }

    /// Removes the empty session, which must not look like the old one at the next start, and
    /// reports the loss.
    async fn end_lost(&self) -> Result<(), Ended> {
        self.broker.forget(&self.subscription.client_id).await?;
        Err(Ended::SessionLost)
    }

    fn subscribed(&mut self) {
        self.connected = true;
        self.fresh = false;
    }

    async fn pump(&mut self, link: &mut Link) -> Result<(), Ended> {
        let seconds = link.server.server_keep_alive.unwrap_or(KEEP_ALIVE);
        let every = Duration::from_secs(u64::from(seconds.max(2))) / 2;
        self.answer_by = Instant::now() + self.broker.settings.timeout;
        let mut heard = Instant::now();
        let mut check = heard + every;
        loop {
            let cost = self.waiting.as_ref().map(|r| cost(&r.message));
            let limit = self.subscription.buffer.min(Semaphore::MAX_PERMITS);
            let permits = u32::try_from(cost.unwrap_or(0).min(limit)).unwrap_or(u32::MAX);
            let Link { reader, writer, .. } = link;
            tokio::select! {
                biased;
                tickets = self.from_lane.recv() => {
                    let Some(tickets) = tickets else { return Ok(()) };
                    // From here on the lane has stored messages of this session, and its marker
                    // says that the next run expects the session too.
                    self.expected |= !tickets.is_empty();
                    for ticket in tickets {
                        self.stored(ticket, link)?;
                    }
                }
                sent = writer.flush(), if writer.waiting() > 0 => sent?,
                room = Arc::clone(&self.room).acquire_many_owned(permits), if cost.is_some() => {
                    if let Some(mut received) = self.waiting.take() {
                        received._room = room.ok();
                        if self.to_lane.send(Ok(received)).is_err() {
                            return Ok(());
                        }
                    }
                    // Nothing was read meanwhile, so the silence says nothing about the broker.
                    heard = Instant::now();
                }
                () = sleep_until(self.answer_by), if !self.connected => {
                    return Err(MqttError::Timeout.into());
                }
                () = sleep_until(check) => {
                    let now = Instant::now();
                    if self.waiting.is_none() && now >= heard + every * 3 {
                        return Err(MqttError::Timeout.into());
                    }
                    writer.put(&Packet::PingReq)?;
                    check = now + every;
                }
                packet = reader.read(), if cost.is_none() => {
                    heard = Instant::now();
                    self.handle(packet?, link)?;
                }
            }
        }
    }

    /// Acknowledges a message that the lane has stored.
    fn stored(&mut self, ticket: Ticket, link: &mut Link) -> Result<(), MqttError> {
        let Some(held) = self.held.get_mut(&ticket.id) else {
            return Ok(());
        };
        if held.serial != ticket.serial {
            return Ok(());
        }
        let (id, code) = (ticket.id, reason::SUCCESS);
        if held.qos == Qos::ExactlyOnce {
            held.received = true;
            link.writer.put(&Packet::PubRec { id, code })
        } else {
            self.held.remove(&id);
            link.writer.put(&Packet::PubAck { id, code })
        }
    }

    fn handle(&mut self, packet: Packet, link: &mut Link) -> Result<(), MqttError> {
        match packet {
            Packet::Publish(message) => self.message(message, link),
            Packet::PubRel { id, .. } => {
                let known = self.held.remove(&id).is_some();
                let code = if known {
                    reason::SUCCESS
                } else {
                    reason::UNKNOWN_PACKET_ID
                };
                link.writer.put(&Packet::PubComp { id, code })
            }
            Packet::SubAck { id, codes } if id == SUBSCRIBE => {
                if codes.len() != self.subscription.filters.len() {
                    return Err(MqttError::Protocol("an answer to other subscriptions"));
                }
                let asked = self.subscription.qos;
                for code in codes {
                    match Qos::of(code) {
                        None => return Err(MqttError::service(code, "")),
                        Some(Qos::AtMostOnce) if asked != Qos::AtMostOnce => {
                            return Err(MqttError::client(
                                "the broker offers only QoS 0, which loses messages; set qos to 0 to accept that",
                            ));
                        }
                        Some(given) if given < asked => {
                            tracing::warn!("the MQTT broker offers QoS 1 instead of 2");
                        }
                        Some(_) => {}
                    }
                }
                // After the new form, so that no message falls between the two. Asked again on each
                // connection until the broker answers. The connection counts as made only then, so that
                // a broker that keeps refusing uses up the time to reconnect.
                let stale = &self.subscription.stale;
                if self.subscription.qos != Qos::AtMostOnce
                    && !stale.is_empty()
                    && link.server.shared_available != Some(false)
                {
                    link.writer.put(&Packet::Unsubscribe {
                        id: UNSUBSCRIBE,
                        filters: stale.clone(),
                    })?;
                    // A second request, with its own time to be answered.
                    self.answer_by = Instant::now() + self.broker.settings.timeout;
                } else {
                    self.subscribed();
                }
                Ok(())
            }
            Packet::UnsubAck { id, codes } if id == UNSUBSCRIBE => {
                if let Some(code) = codes.iter().find(|code| **code >= 0x80) {
                    return Err(MqttError::service(*code, ""));
                }
                self.subscription.stale.clear();
                self.subscribed();
                Ok(())
            }
            Packet::PingResp => Ok(()),
            Packet::Disconnect { code, properties } => Err(disconnected(code, properties)),
            _ => Err(MqttError::Protocol("a packet that no subscriber gets")),
        }
    }

    fn message(&mut self, message: Publish, link: &mut Link) -> Result<(), MqttError> {
        if message.topic.is_empty() || message.properties.topic_alias.is_some() {
            return Err(MqttError::Protocol("a topic alias, which was not offered"));
        }
        let id = message.id;
        let ticket = if message.qos == Qos::AtMostOnce {
            None
        } else {
            if let Some(held) = self.held.get(&id) {
                // With QoS 2 an identifier in use is the same message. With QoS 1 only a repeated one is.
                if held.received {
                    let code = reason::SUCCESS;
                    return link.writer.put(&Packet::PubRec { id, code });
                }
                if held.qos == Qos::ExactlyOnce || message.dup {
                    return Ok(());
                }
            }
            self.serial += 1;
            let serial = self.serial;
            self.held.insert(
                id,
                Held {
                    serial,
                    qos: message.qos,
                    received: false,
                },
            );
            Some(Ticket { id, serial })
        };
        self.waiting = Some(Received {
            message,
            arrived: now(),
            ticket,
            _room: None,
        });
        Ok(())
    }
}

/// The bytes a message takes, about.
pub(crate) fn cost(message: &Publish) -> usize {
    let user = &message.properties.user;
    let headers: usize = user.iter().map(|(k, v)| k.len() + v.len() + 48).sum();
    let content_type = message.properties.content_type.as_ref();
    let content_type = content_type.map_or(0, String::len);
    message.payload.len() + message.topic.len() + content_type + headers + 128
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or(0)
}

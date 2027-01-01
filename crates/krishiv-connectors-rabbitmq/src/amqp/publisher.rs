// SPDX-License-Identifier: Apache-2.0
//! Sends messages and waits until the broker has taken each of them.

use std::sync::Arc;

use bytes::Bytes;
use tokio::time::{Instant, timeout_at};

use super::link::{CHANNEL, Link, checked};
use super::{Frame, Header, Method, Properties};
use crate::broker::Broker;
use crate::connect::pause;
use crate::error::{RabbitError, reply};

/// How many messages may wait for the broker's word.
const IN_FLIGHT: usize = 1_000;
/// How many bytes are encoded ahead of the network.
const AHEAD: usize = 1 << 20;

/// A message to send.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Outgoing {
    pub(crate) exchange: String,
    pub(crate) routing_key: String,
    pub(crate) properties: Properties,
    pub(crate) body: Bytes,
}

/// A connection for messages, made again when it breaks.
pub(crate) struct Publisher {
    broker: Arc<Broker>,
    link: Option<Open>,
}

/// A link with confirms switched on.
struct Open {
    link: Link,
    /// The number that the broker gives the next message.
    next: u64,
}

impl std::fmt::Debug for Publisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Publisher").finish_non_exhaustive()
    }
}

impl Publisher {
    pub(crate) fn new(broker: Arc<Broker>) -> Self {
        Self { broker, link: None }
    }

    /// Sends `messages` and returns when the broker has taken all of them. A message whose answer was lost goes out
    /// again, so it can arrive twice.
    pub(crate) async fn send(&mut self, messages: &[Outgoing]) -> Result<(), RabbitError> {
        let limit = self.broker.settings.reconnect;
        let mut taken = vec![false; messages.len()];
        let mut left = messages.len();
        let mut deadline = Instant::now() + limit;
        let mut attempt = 0;
        while left > 0 {
            let Err(e) = self.attempt(messages, &mut taken).await else {
                return Ok(());
            };
            let now = taken.iter().filter(|taken| !**taken).count();
            if now < left {
                left = now;
                attempt = 0;
                deadline = Instant::now() + limit;
            }
            attempt += 1;
            let wait = pause(attempt);
            if !e.is_transient() || Instant::now() + wait > deadline {
                return Err(e);
            }
            tracing::debug!(error = %e, detail = e.log_detail(), attempt, "sending to RabbitMQ again");
            tokio::time::sleep(wait).await;
        }
        Ok(())
    }

    async fn attempt(
        &mut self,
        messages: &[Outgoing],
        taken: &mut [bool],
    ) -> Result<(), RabbitError> {
        // The link is taken out, so that an exchange which ends half-way leaves none behind.
        let mut open = match self.link.take() {
            Some(open) => open,
            None => {
                let mut link = Link::open(&self.broker, 0).await?;
                let limit = Instant::now() + self.broker.settings.timeout;
                timeout_at(
                    limit,
                    link.ask(Method::ConfirmSelect, &Method::ConfirmSelectOk),
                )
                .await
                .map_err(|_| RabbitError::Timeout)??;
                Open { link, next: 1 }
            }
        };
        open.exchange(messages, taken, self.broker.settings.timeout)
            .await?;
        self.link = Some(open);
        Ok(())
    }

    pub(crate) async fn close(&mut self) {
        if let Some(open) = self.link.take() {
            open.link.close().await;
        }
    }
}

impl Open {
    /// Sends the messages that are not taken yet and marks those that the broker takes.
    async fn exchange(
        &mut self,
        messages: &[Outgoing],
        taken: &mut [bool],
        timeout: std::time::Duration,
    ) -> Result<(), RabbitError> {
        let mut waiting = messages
            .iter()
            .enumerate()
            .filter(|(i, _)| !taken[*i])
            .collect::<Vec<_>>()
            .into_iter()
            .peekable();
        let mut flying = Flying {
            first: self.next,
            messages: Vec::new(),
            left: 0,
        };
        let mut refused = false;
        // The part of the last message's body that is not in the output yet.
        let mut rest = Bytes::new();
        let mut deadline = Instant::now() + timeout;
        loop {
            while self.link.writer.waiting() < AHEAD {
                // A body that has begun is finished, also after a refusal.
                if !rest.is_empty() {
                    let part = rest.split_to(rest.len().min(self.link.body));
                    self.link.writer.put(&Frame::Body(CHANNEL, part))?;
                    continue;
                }
                if flying.left >= IN_FLIGHT || refused {
                    break;
                }
                let Some((i, message)) = waiting.next() else {
                    break;
                };
                rest = self.put(message)?;
                flying.messages.push(Some(i));
                flying.left += 1;
            }
            if rest.is_empty() && flying.left == 0 && (refused || waiting.peek().is_none()) {
                return if refused {
                    Err(RabbitError::Unconfirmed)
                } else {
                    Ok(())
                };
            }
            let Link { reader, writer, .. } = &mut self.link;
            let frame = timeout_at(deadline, async {
                tokio::select! {
                    sent = writer.flush(), if writer.waiting() > 0 => sent.map(|()| None),
                    frame = reader.read() => frame.map(Some),
                }
            })
            .await
            .map_err(|_| RabbitError::Timeout)??;
            let Some(frame) = frame.map(checked).transpose()?.flatten() else {
                continue;
            };
            match frame {
                Frame::Method(_, Method::Ack { delivery, multiple }) => {
                    flying.answered(delivery, multiple, |i| taken[i] = true)?;
                    deadline = Instant::now() + timeout;
                }
                // The broker could not take it, for example because the queue is full.
                Frame::Method(_, Method::Nack { delivery, multiple }) => {
                    flying.answered(delivery, multiple, |_| refused = true)?;
                    deadline = Instant::now() + timeout;
                }
                // It comes before the ack of the same message, which says only that nothing is left to do.
                Frame::Method(_, Method::Return(why)) => {
                    let code = if why.code == 0 {
                        reply::NO_ROUTE
                    } else {
                        why.code
                    };
                    return Err(RabbitError::reply(code, why.text));
                }
                // The returned message itself follows, but its return has ended the exchange.
                _ => return Err(RabbitError::Protocol("the broker sent an unexpected frame")),
            }
        }
    }

    /// Puts the frames before the body into the output; returns the body.
    fn put(&mut self, message: &Outgoing) -> Result<Bytes, RabbitError> {
        let publish = Method::Publish {
            exchange: message.exchange.clone(),
            routing_key: message.routing_key.clone(),
            mandatory: true,
        };
        let size = u64::try_from(message.body.len()).unwrap_or(u64::MAX);
        let header = Header {
            size,
            properties: message.properties.clone(),
        };
        self.link.writer.put(&Frame::Method(CHANNEL, publish))?;
        self.link.writer.put(&Frame::Header(CHANNEL, header))?;
        self.next += 1;
        Ok(message.body.clone())
    }
}

/// The messages that wait for the broker's word, by the broker's number.
struct Flying {
    /// The number of the first entry of `messages`.
    first: u64,
    messages: Vec<Option<usize>>,
    left: usize,
}

impl Flying {
    /// Hands the messages that `delivery` answers to `each`.
    fn answered(
        &mut self,
        delivery: u64,
        multiple: bool,
        mut each: impl FnMut(usize),
    ) -> Result<(), RabbitError> {
        const UNKNOWN: RabbitError =
            RabbitError::Protocol("the broker confirmed a message that was not sent");
        let last = delivery
            .checked_sub(self.first)
            .and_then(|i| usize::try_from(i).ok())
            .ok_or(UNKNOWN)?;
        let first = if multiple { 0 } else { last };
        for slot in self.messages.get_mut(first..=last).ok_or(UNKNOWN)? {
            if let Some(i) = slot.take() {
                self.left -= 1;
                each(i);
            }
        }
        // Answered messages at the front are not looked at again.
        let done = self
            .messages
            .iter()
            .take_while(|slot| slot.is_none())
            .count();
        if done >= IN_FLIGHT {
            self.messages.drain(..done);
            self.first += u64::try_from(done).unwrap_or(0);
        }
        Ok(())
    }
}

// SPDX-License-Identifier: Apache-2.0
//! The entries of one topic from a position on, over as many subscriptions as it takes.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::{Instant, sleep, timeout_at};

use crate::client::{Begin, Client, Consumer};
use crate::connect::pause;
use crate::connection::Delivery;
use crate::error::PulsarError;
use crate::frame::Entry;
use crate::offset::Position;

/// After this silence a new subscription is asked, and when that one is silent as long, nothing more comes. The broker
/// does not deliver the marks of transactions and the messages of aborted ones, so the end cannot always be seen.
const QUIET: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });
/// How long an endless read waits before it says that it is idle.
const IDLE: Duration = Duration::from_millis(500);
/// How often the subscription may break without an entry in between.
const ATTEMPTS: u32 = 10;

/// How much earlier than asked a read from a time begins, for clocks that differ.
const MARGIN_SECONDS: u64 = 10;

/// Milliseconds since 1970.
pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| {
            u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
        })
}

/// What comes next in a topic.
#[derive(Debug)]
pub(crate) enum Step {
    /// The entry at a position whose place in the batch is 0.
    Entry(Position, Box<Entry>),
    /// Nothing more comes at the moment.
    Quiet,
    /// The topic was terminated, and this was all of it.
    End,
}

/// Reads one topic without a trace on the broker.
pub(crate) struct Entries {
    client: Arc<Client>,
    topic: String,
    /// Entries before this one were given out.
    next: Position,
    /// Until the first entry came: only entries published after this time, in milliseconds since 1970, are needed.
    since: Option<u64>,
    permits: u32,
    /// Whether the read has an end, so that [`Step::Quiet`] must be sure.
    bounded: bool,
    consumer: Option<Consumer>,
    /// When the subscription last gave something.
    heard: Instant,
    silent_before: bool,
    failures: u32,
}

impl Entries {
    pub(crate) fn new(
        client: Arc<Client>,
        topic: String,
        from: Position,
        permits: u32,
        bounded: bool,
    ) -> Self {
        Self {
            client,
            topic,
            next: Position { batch: 0, ..from },
            since: None,
            permits,
            bounded,
            consumer: None,
            heard: Instant::now(),
            silent_before: false,
            failures: 0,
        }
    }

    /// All entries of the topic that may have a message published at or after `ms`, and some from shortly before.
    pub(crate) fn since(client: Arc<Client>, topic: String, ms: u64, permits: u32) -> Self {
        Self {
            since: Some(ms),
            ..Self::new(client, topic, Position::BEGINNING, permits, true)
        }
    }

    /// The next step. A caller may drop the future: nothing is lost.
    pub(crate) async fn next(&mut self) -> Result<Step, PulsarError> {
        loop {
            let consumer = if let Some(consumer) = &mut self.consumer {
                consumer
            } else {
                if self.failures > 0 {
                    sleep(pause(self.failures)).await;
                }
                let begin = match self.since {
                    Some(ms) => Begin::Since(now_ms().saturating_sub(ms) / 1000 + MARGIN_SECONDS),
                    None => Begin::Reader(self.next.start()),
                };
                let new = self
                    .client
                    .subscribe(&self.topic, &begin, self.permits)
                    .await?;
                self.heard = Instant::now();
                self.consumer.insert(new)
            };
            let patience = if self.bounded { QUIET } else { IDLE };
            let delivery = timeout_at(self.heard + patience, consumer.recv()).await;
            match delivery {
                Ok(Delivery::Entry { id, rest }) => {
                    let entry = Entry::decode(rest)?;
                    let messages = entry.metadata.num_messages_in_batch.unwrap_or(1);
                    // A failure shows again at the next delivery, which is that the consumer is closed.
                    let _ = consumer.taken(u32::try_from(messages).unwrap_or(1));
                    self.heard = Instant::now();
                    self.silent_before = false;
                    self.failures = 0;
                    let at = Position {
                        ledger: id.ledger_id,
                        entry: id.entry_id,
                        batch: 0,
                    };
                    // A broker may give a new subscription an entry from before its start.
                    if at < self.next {
                        continue;
                    }
                    self.next = at.after_entry();
                    self.since = None;
                    return Ok(Step::Entry(at, Box::new(entry)));
                }
                Ok(Delivery::EndOfTopic) => return Ok(Step::End),
                Ok(Delivery::Closed) => {
                    self.consumer = None;
                    self.failures += 1;
                    if self.failures > ATTEMPTS {
                        return Err(PulsarError::Closed);
                    }
                }
                Err(_) if !self.bounded => {
                    self.heard = Instant::now();
                    return Ok(Step::Quiet);
                }
                Err(_) => {
                    self.consumer = None;
                    if self.silent_before {
                        return Ok(Step::Quiet);
                    }
                    self.silent_before = true;
                }
            }
        }
    }
}

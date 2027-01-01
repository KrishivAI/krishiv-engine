// SPDX-License-Identifier: Apache-2.0
//! The receiving loop of one lane: collect messages, write them as one segment, and confirm them to
//! the broker only when that segment is durable.
//!
//! The loop stops at the first error and never skips a write. The source then reports the error at
//! its next cut, so a query whose receiver stopped fails; it does not wait for rows that never
//! come. The broker sends the unconfirmed messages again to the next receiver.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result;
use krishiv_memory::{Clock, Reservation};

use super::lane::LaneWriter;
use super::state::InboxState;

/// A connector's connection to its broker, for one lane.
pub trait Receiver: Send {
    /// The next messages as rows of the source's schema; it waits while there are none, and never
    /// reports an end. Cancel-safe: the loop races it against a deadline, and a dropped future
    /// loses no messages (they come with the next call, or the broker sends them again).
    fn receive(&mut self) -> BoxFuture<'_, Result<RecordBatch>>;

    /// Confirms to the broker **every** message [`receive`](Self::receive) returned so far: their
    /// segment is durable. A message that was fetched but not returned must not be confirmed.
    fn confirm(&mut self) -> BoxFuture<'_, Result<()>>;
}

/// When a lane writes, waits and rolls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxLimits {
    /// `inboxMaxBytes`: a segment is written once it holds this many bytes of rows in memory.
    pub max_bytes: usize,
    /// `inboxMaxDelay`: or once its first message has waited this long.
    pub max_delay: Duration,
    /// `inboxMaxBacklogBytes`: the receivers of the source stop pulling while this many bytes of
    /// segments wait for a durable manifest.
    pub max_backlog_bytes: u64,
    /// A lane without messages for this long replaces a read last segment by an empty one.
    pub idle_roll: Duration,
}

impl Default for InboxLimits {
    fn default() -> Self {
        Self {
            max_bytes: 8 << 20,
            max_delay: Duration::from_millis(500),
            max_backlog_bytes: 1 << 30,
            idle_roll: Duration::from_mins(10),
        }
    }
}

/// One lane of an inbox source, ready to receive. [`Inbox::open`](super::source::Inbox::open) gives
/// one for each receiver; dropping it without a [`run`](Self::run) fails the source too.
#[derive(Debug)]
pub struct InboxLane {
    writer: LaneWriter,
    schema: SchemaRef,
    limits: InboxLimits,
    clock: Arc<dyn Clock>,
    stop: StopOnDrop,
}

/// Fails the source when its lane goes away for whatever reason, so that no query waits for a
/// receiver that does not run. The first recorded reason stays.
#[derive(Debug)]
struct StopOnDrop {
    state: Arc<InboxState>,
    lane: u32,
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        let message = format!(
            "the receiver of inbox lane {} does not run any more",
            self.lane
        );
        self.state.fail(InternalError { message }.into());
    }
}

impl InboxLane {
    pub(super) fn new(
        writer: LaneWriter,
        schema: SchemaRef,
        limits: InboxLimits,
        clock: Arc<dyn Clock>,
        state: Arc<InboxState>,
    ) -> Self {
        let lane = writer.last().lane;
        Self {
            writer,
            schema,
            limits,
            clock,
            stop: StopOnDrop { state, lane },
        }
    }

    /// The lane's number, for the receiver's client id or consumer name.
    #[must_use]
    pub fn lane(&self) -> u32 {
        self.stop.lane
    }

    /// Receives until an error, and returns it. Subscribe only after [`Inbox::open`] returned: the
    /// lane exists from then on. `memory` holds the rows that are not written yet, from the
    /// query's pool. Drop the future to stop receiving: what was not confirmed comes again.
    ///
    /// [`Inbox::open`]: super::source::Inbox::open
    pub async fn run(
        mut self,
        receiver: &mut dyn Receiver,
        mut memory: Reservation,
    ) -> KrishivError {
        let Err(error) = self.serve(receiver, &mut memory).await;
        self.stop.state.fail(error.clone());
        error
    }

    async fn serve(
        &mut self,
        receiver: &mut dyn Receiver,
        memory: &mut Reservation,
    ) -> Result<Infallible> {
        loop {
            self.wait_for_room().await?;
            let rows = self.collect(receiver, memory).await?;
            if rows.is_empty() {
                if self.writer.roll().await? {
                    self.saw_last();
                }
                // Asked after the write: a commit from now on sees the new segment and deletes the
                // old one itself.
                let committed = self.stop.state.committed(self.lane());
                self.writer.delete_below(committed).await?;
                continue;
            }
            let batch = concat_batches(&self.schema, &rows).map_err(|e| {
                KrishivError::from(InternalError {
                    message: format!("the received messages do not have the source's schema: {e}"),
                })
            })?;
            drop(rows);
            self.writer.append(&[batch]).await?;
            self.saw_last();
            receiver.confirm().await?;
            memory.shrink(memory.size());
        }
    }

    fn saw_last(&self) {
        let last = self.writer.last();
        let size = self.writer.last_size();
        self.stop
            .state
            .saw(last.lane, last.seq, size, Some(last.rows));
    }

    /// The time `wait` from now; the limits are the caller's, so it may be past the clock's last one.
    fn after(&self, wait: Duration) -> Result<Instant> {
        let message = "an inbox limit is longer than the clock can count";
        let at = self.clock.now().checked_add(wait);
        at.ok_or_else(|| {
            InternalError {
                message: message.to_owned(),
            }
            .into()
        })
    }

    /// Waits while the backlog is full. Nothing is held then, so the messages stay at the broker.
    async fn wait_for_room(&self) -> Result<()> {
        while self.stop.state.backlog() >= self.limits.max_backlog_bytes {
            let until = self.after(self.limits.max_delay)?;
            self.clock.sleep_until(until)?.await;
        }
        Ok(())
    }

    /// The rows of the next segment; none when the lane was idle for `idle_roll`.
    async fn collect(
        &self,
        receiver: &mut dyn Receiver,
        memory: &mut Reservation,
    ) -> Result<Vec<RecordBatch>> {
        let mut held = Vec::new();
        let mut bytes = 0;
        let mut deadline = self.after(self.limits.idle_roll)?;
        loop {
            let sleep = self.clock.sleep_until(deadline)?;
            let batch = match select(receiver.receive(), sleep).await {
                Either::Left((batch, _)) => batch?,
                Either::Right(_) => return Ok(held),
            };
            if batch.num_rows() == 0 {
                continue;
            }
            if held.is_empty() {
                deadline = self.after(self.limits.max_delay)?;
            }
            let size = batch.get_array_memory_size();
            held.push(batch);
            bytes += size;
            // Twice: the rows, and their copy while the segment is built.
            let short = memory.try_grow(size * 2).is_err();
            if short {
                memory.grow(size * 2).await?;
            }
            if short || bytes >= self.limits.max_bytes || self.clock.now() >= deadline {
                return Ok(held);
            }
        }
    }
}

#[cfg(test)]
mod tests;

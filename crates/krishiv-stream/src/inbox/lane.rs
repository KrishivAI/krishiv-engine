// SPDX-License-Identifier: Apache-2.0
//! The writer of one lane, and its fencing.
//!
//! After a restart the previous receiver may still run for a while, and both write to the same
//! lane. Segments are created only if absent, and the generation inside them decides who owns the
//! lane:
//!
//! - A name taken by a **higher** generation: this receiver is the old one. It stops and confirms
//!   nothing.
//! - A name taken by a **lower** generation: a late write of the old receiver. It stays, and this
//!   receiver takes the next free name.
//! - A name taken by the **same** generation with other bytes: a bug, a hard error.
//!
//! A paused old receiver could also create a name again that was read and deleted. So the highest
//! segment of a lane is never deleted, and after each write the writer lists the lane from the
//! name it wrote: a higher `seq` means that it is the old one.
//!
//! [`LaneWriter::append`] returns only when the segment is durable and the lane is still this
//! writer's. Only then may the caller confirm the messages. After any error the writer is stopped:
//! a write that failed may still land, so nothing may go to another name.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_memory::Clock;

use super::segment::{SegmentHead, decode_head, encode_segment};
use super::{InboxPaths, parse_segment_name, segment_name};
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::{CheckpointRoot, Created};

/// How often a write with an unknown outcome is sent, on top of the store's own retries.
const WRITE_TRIES: u32 = 3;
/// The wait before the second try; it doubles for each further one.
const RETRY_WAIT: Duration = Duration::from_secs(1);

/// Who writes a lane, and where.
#[derive(Debug, Clone)]
pub struct LaneOwner {
    /// The checkpoint root.
    pub root: CheckpointRoot,
    /// The source's inbox.
    pub paths: InboxPaths,
    /// The lane.
    pub lane: u32,
    /// The restore generation (S0 §5.1): new for every start and every in-run retry.
    pub generation: u32,
    /// The coordinator generation's writer id.
    pub writer: WriterId,
}

/// The one writer of a lane in this process. One write is in flight at a time: `append` takes
/// `&mut self`.
#[derive(Debug)]
pub struct LaneWriter {
    owner: LaneOwner,
    schema: SchemaRef,
    clock: Arc<dyn Clock>,
    next: u64,
    /// The highest durable segment of the lane.
    last: SegmentHead,
    /// Its size in bytes.
    last_size: u64,
    /// Set while a write is not known to be complete, so also when an `append` was dropped
    /// half-way, and for good after an error.
    stopped: bool,
}

impl LaneWriter {
    /// Takes over the lane: finds its highest segment, or writes an empty segment 0 in a new lane.
    /// Call it before the receiver subscribes, so that every lane that ever received exists.
    ///
    /// `offset` is the lane's offset in the last manifest (the next `seq` to read), if any.
    ///
    /// # Errors
    /// The data-loss error when segments that the manifest counts on are gone or the highest one is
    /// damaged; an error when a newer generation owns the lane; the store's error.
    pub async fn open(
        owner: LaneOwner,
        schema: SchemaRef,
        clock: Arc<dyn Clock>,
        offset: Option<u64>,
    ) -> Result<Self, KrishivError> {
        let highest = highest(&owner.root.list(&owner.paths.lane(owner.lane)).await?);
        let needed = offset.and_then(|o| o.checked_sub(1));
        if let Some(seq) = needed
            && highest.is_none_or(|h| h < seq)
        {
            return Err(owner.paths.data_loss(owner.lane, seq, "is missing"));
        }
        let mut writer = Self {
            last: SegmentHead {
                lane: owner.lane,
                seq: 0,
                generation: owner.generation,
                rows: 0,
            },
            last_size: 0,
            owner,
            schema,
            clock,
            next: 0,
            stopped: false,
        };
        match highest {
            Some(seq) => {
                let (head, size) = writer.read_head(seq).await?;
                writer.check_owner(&head)?;
                writer.last = head;
                writer.last_size = size;
                writer.next = after(seq)?;
            }
            None => {
                writer.append(&[]).await?;
            }
        }
        Ok(writer)
    }

    /// The highest durable segment of the lane.
    #[must_use]
    pub fn last(&self) -> SegmentHead {
        self.last
    }

    /// The size of the highest segment's file in bytes.
    #[must_use]
    pub fn last_size(&self) -> u64 {
        self.last_size
    }

    /// Writes `batches` as the lane's next segment and returns its `seq`. When it returns `Ok`, the
    /// messages may be confirmed.
    ///
    /// # Errors
    /// The writer is stopped after any error, and the messages must not be confirmed: a newer
    /// generation owns the lane, a segment in the way is damaged, or the store failed.
    pub async fn append(&mut self, batches: &[RecordBatch]) -> Result<u64, KrishivError> {
        if self.stopped {
            return Err(internal(format!(
                "the writer of inbox lane {} is stopped after a failed write",
                self.owner.lane
            )));
        }
        self.stopped = true;
        let (head, size) = self.write(batches).await?;
        self.next = after(head.seq)?;
        self.last = head;
        self.last_size = size;
        self.stopped = false;
        Ok(head.seq)
    }

    /// Writes an empty segment behind a highest segment that holds rows, so that an idle lane does
    /// not keep the rows of its last messages: the fence needs the segment's name only. Returns
    /// whether it wrote one; it does not when the highest segment is empty already.
    ///
    /// # Errors
    /// As [`append`](Self::append).
    pub async fn roll(&mut self) -> Result<bool, KrishivError> {
        if self.last.rows == 0 {
            return Ok(false);
        }
        self.append(&[]).await?;
        Ok(true)
    }

    /// Deletes the segments below `offset`, which no retained manifest needs. The highest one
    /// stays, whatever `offset` is.
    ///
    /// It lists the lane, so it also finds a segment that a paused old receiver created again under
    /// a deleted name. Nobody reads that one, and its messages were not confirmed.
    ///
    /// # Errors
    /// The store's error.
    pub async fn delete_below(&self, offset: u64) -> Result<(), KrishivError> {
        let LaneOwner { paths, lane, .. } = self.owner;
        let below = offset.min(self.last.seq);
        if below == 0 {
            return Ok(());
        }
        for name in self.owner.root.list(&paths.lane(lane)).await? {
            if let Some(seq) = parse_segment_name(&name).filter(|seq| *seq < below) {
                self.owner.root.delete(&paths.segment(lane, seq)).await?;
            }
        }
        Ok(())
    }

    async fn write(&self, batches: &[RecordBatch]) -> Result<(SegmentHead, u64), KrishivError> {
        let LaneOwner {
            paths,
            lane,
            generation,
            writer,
            ..
        } = self.owner;
        let mut seq = self.next;
        loop {
            let bytes = encode_segment(lane, seq, generation, writer, &self.schema, batches)?;
            let size = bytes.len() as u64;
            match self.create(&paths.segment(lane, seq), bytes.into()).await? {
                Created::Own => {
                    if let Some(newer) = self.highest_after(seq).await? {
                        return Err(self.stale(newer));
                    }
                    let head = SegmentHead {
                        lane,
                        seq,
                        generation,
                        rows: batches.iter().map(|b| b.num_rows() as u64).sum(),
                    };
                    return Ok((head, size));
                }
                Created::Other(found) => {
                    let head = self.head_of(seq, &found)?;
                    self.check_owner(&head)?;
                    if head.generation == generation {
                        return Err(internal(format!(
                            "generation {generation} wrote segment {} twice with different contents",
                            paths.segment(lane, seq)
                        )));
                    }
                    // Late writes of an older receiver: keep them all and go after the last, unless
                    // a newer one wrote behind them.
                    if let Some(last) = self.highest_after(seq).await? {
                        self.check_owner(&self.read_head(last).await?.0)?;
                        seq = last;
                    }
                    seq = after(seq)?;
                }
            }
        }
    }

    /// Creates the file, sending the same bytes to the same name again while the outcome is
    /// unknown.
    async fn create(&self, path: &str, bytes: Bytes) -> Result<Created, KrishivError> {
        let mut wait = RETRY_WAIT;
        let mut tries = 1;
        loop {
            match self.owner.root.create_or_read(path, bytes.clone()).await {
                Ok(created) => return Ok(created),
                Err(e) if tries >= WRITE_TRIES => return Err(e),
                Err(_) => {
                    let until = self.clock.now() + wait;
                    self.clock.sleep_until(until)?.await;
                    wait *= 2;
                    tries += 1;
                }
            }
        }
    }

    async fn highest_after(&self, seq: u64) -> Result<Option<u64>, KrishivError> {
        let dir = self.owner.paths.lane(self.owner.lane);
        let names = self.owner.root.list_after(&dir, &segment_name(seq)).await?;
        Ok(highest(&names))
    }

    async fn read_head(&self, seq: u64) -> Result<(SegmentHead, u64), KrishivError> {
        let LaneOwner { paths, lane, .. } = self.owner;
        let bytes = self.owner.root.get(&paths.segment(lane, seq)).await?;
        // The highest segment is never deleted, so one that was just listed must exist.
        let bytes = bytes.ok_or_else(|| paths.data_loss(lane, seq, "is missing"))?;
        Ok((self.head_of(seq, &bytes)?, bytes.len() as u64))
    }

    fn head_of(&self, seq: u64, bytes: &[u8]) -> Result<SegmentHead, KrishivError> {
        let LaneOwner { paths, lane, .. } = self.owner;
        paths.checked(lane, seq, decode_head(bytes), |head| *head)
    }

    fn check_owner(&self, head: &SegmentHead) -> Result<(), KrishivError> {
        if head.generation > self.owner.generation {
            return Err(self.stale(head.seq));
        }
        Ok(())
    }

    fn stale(&self, seq: u64) -> KrishivError {
        let LaneOwner {
            paths,
            lane,
            generation,
            ..
        } = self.owner;
        internal(format!(
            "the receiver of generation {generation} stopped: a newer one owns its inbox lane, it \
             wrote {}",
            paths.segment(lane, seq)
        ))
    }
}

fn highest(names: &[String]) -> Option<u64> {
    names.iter().filter_map(|n| parse_segment_name(n)).max()
}

fn after(seq: u64) -> Result<u64, KrishivError> {
    seq.checked_add(1)
        .ok_or_else(|| internal("an inbox lane ran out of segment numbers".to_owned()))
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

#[cfg(test)]
mod tests;

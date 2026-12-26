// SPDX-License-Identifier: Apache-2.0
//! The inbox: a durable buffer in the checkpoint for sources whose broker forgets a message once it
//! is confirmed (NATS, Redis Streams, Pub/Sub, MQTT, `RabbitMQ`, webhooks; design 0.4-queues §3).
//!
//! A receiver collects messages into a segment, writes it, and confirms the messages only when the
//! write is durable. The query then reads immutable segments, so an epoch reads the same rows again
//! after a restart.
//!
//! ```text
//! <checkpoint>/sources/<source id>/inbox/<lane>/<seq, 20 digits>.seg
//! ```
//!
//! Each receiver owns one lane, and a lane's segments have no gaps. A crash between the write and
//! the confirmation makes the broker send the messages again, so a row can appear twice; a
//! confirmed message is never lost. [`segment`] is the file format, [`lane`] the writer and its
//! fencing against an older receiver that still runs, [`receive`] the loop that collects, writes and
//! confirms, [`source`] the [`StreamSource`](crate::source::StreamSource) that reads the lanes, and
//! [`options`] what the user can set.

use krishiv_common::error::{KrishivError, KrishivStreamInboxDataLoss};
use krishiv_types::stream::SourceId;

use crate::checkpoint_file::CheckpointFileError;
use segment::SegmentHead;

pub mod lane;
pub mod options;
pub mod receive;
pub mod segment;
pub mod source;
mod state;

/// The number of digits of a segment's `seq` in its file name: names sort as their numbers.
const SEQ_DIGITS: usize = 20;

/// The paths of one source's inbox, relative to the checkpoint root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboxPaths {
    source: SourceId,
}

impl InboxPaths {
    /// The inbox of `source`.
    #[must_use]
    pub fn new(source: SourceId) -> Self {
        Self { source }
    }

    /// The directory that holds the lanes.
    #[must_use]
    pub fn lanes(self) -> String {
        format!("sources/{}/inbox", self.source.0)
    }

    /// The directory of `lane`.
    #[must_use]
    pub fn lane(self, lane: u32) -> String {
        format!("{}/{lane}", self.lanes())
    }

    /// The file of segment `seq` of `lane`.
    #[must_use]
    pub fn segment(self, lane: u32, seq: u64) -> String {
        format!("{}/{}", self.lane(lane), segment_name(seq))
    }

    /// The error for a segment that is gone or damaged; `problem` completes "segment X ...".
    #[must_use]
    pub fn data_loss(self, lane: u32, seq: u64, problem: &str) -> KrishivError {
        KrishivStreamInboxDataLoss {
            source: self.source.0.to_string(),
            segment: self.segment(lane, seq),
            problem: problem.to_owned(),
        }
        .into()
    }

    /// The decoded segment `seq` of `lane`, or the data-loss error when it is damaged or holds
    /// another segment's contents.
    fn checked<T>(
        self,
        lane: u32,
        seq: u64,
        decoded: Result<T, CheckpointFileError>,
        head: impl Fn(&T) -> SegmentHead,
    ) -> Result<T, KrishivError> {
        let decoded = decoded.map_err(|e| {
            if e.is_corrupt() {
                self.data_loss(lane, seq, "is damaged").with_cause(e.into())
            } else {
                e.into()
            }
        })?;
        let head = head(&decoded);
        if (head.lane, head.seq) != (lane, seq) {
            return Err(self.data_loss(lane, seq, "holds another segment's contents"));
        }
        Ok(decoded)
    }
}

/// The file name of segment `seq`.
#[must_use]
pub fn segment_name(seq: u64) -> String {
    format!("{seq:0SEQ_DIGITS$}.seg")
}

/// The `seq` in a segment's file name; `None` for a file that is not a segment.
#[must_use]
pub fn parse_segment_name(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".seg")?;
    if digits.len() != SEQ_DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The lane in a lane directory's name; `None` for a directory that is not a lane.
#[must_use]
pub fn parse_lane_name(name: &str) -> Option<u32> {
    let lane: u32 = name.parse().ok()?;
    // Only the form this module writes: `+1` and `01` parse too.
    (lane.to_string() == name).then_some(lane)
}

#[cfg(test)]
mod testkit;
#[cfg(test)]
mod tests;

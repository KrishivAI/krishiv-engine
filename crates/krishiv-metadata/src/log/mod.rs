// SPDX-License-Identifier: Apache-2.0
//! The files of the log.
//!
//! ```text
//! <krishiv.coordinator.dir>/
//!   lock                    process start number of the holder; never read as state
//!   volume-id               the volume's id, written once
//!   mark                    volume id and cluster id: the log counts from here on
//!   raft/
//!     log-<first index, 20 digits>
//!     vote                  the highest term, and for whom
//!     last                  the last entry that is known to be durable, in two slots
//! ```
//!
//! Every file, and each slot of `last`, begins with 8 bytes that name its
//! kind and a `u32` format version, and ends with a checksum (XXH3-64) over
//! all before it. Numbers are little-endian. The checksum finds damage, not
//! tampering.

mod files;
pub(crate) mod fs;
mod view;

#[cfg(test)]
pub(crate) use files::LAST_SLOT_LEN;
pub(crate) use files::{
    Bad, FileFormat, LAST_SLOTS, Last, Mark, SEGMENT_HEADER_LEN, SegmentHeader, SlotState,
    VolumeId, Vote, last_slot, segment_index, segment_name,
};
pub(crate) use view::{Files, Names, Segment};

/// The size at which the next start begins a new segment.
pub(crate) const SEGMENT_ROLL: u64 = 16 * 1024 * 1024;

/// The file that a running server holds a lock on.
pub(crate) const LOCK: &str = "lock";
/// The file with the volume's id.
pub(crate) const VOLUME_ID: &str = "volume-id";
/// The file that makes the log count.
pub(crate) const MARK: &str = "mark";
/// The folder of the log.
pub(crate) const RAFT: &str = "raft";
/// The file with the vote, in [`RAFT`].
pub(crate) const VOTE: &str = "vote";
/// The note of the last entry, in [`RAFT`].
pub(crate) const LAST: &str = "last";
/// The end of the name of a file that is not finished.
pub(crate) const TEMPORARY: &str = ".tmp";

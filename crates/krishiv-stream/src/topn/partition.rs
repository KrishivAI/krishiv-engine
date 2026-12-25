// SPDX-License-Identifier: Apache-2.0

//! One partition of a streaming top-N: the state entry of a row, the rank that decides which rows are kept, and the
//! place a scan of the state has reached.

use bytes::{BufMut, Bytes, BytesMut};
use krishiv_exec::Result;
use krishiv_exec::window::RankLike;

use super::corrupt;

/// The entry has no expiry stamp (the first byte of every stateful operator's value).
const NO_TTL: u8 = 0x00;
/// Bytes of an entry.
const ENTRY_LEN: usize = 25;
/// The byte after the partition's prefix: the partition's header, or one of its rows. It also keeps the header's key
/// from being a prefix of the rows' keys.
pub(super) const TAG_HEADER: u8 = 0x00;
pub(super) const TAG_ROW: u8 = 0x01;

/// The value stored for a row: how its key splits, how many copies arrived and how many were emitted. A partition's
/// header is an entry whose `sent` is the total of its rows' `sent`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Entry {
    /// Bytes of the key before the tag.
    pub(super) partition: u32,
    /// Bytes of the order key after the tag; the row's own bytes follow.
    pub(super) order: u32,
    /// Copies of the row in the input so far. Below zero only inside an epoch.
    pub(super) copies: i64,
    /// Copies of the row in the changelog so far.
    pub(super) sent: i64,
}

impl Entry {
    pub(super) fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(ENTRY_LEN);
        out.put_u8(NO_TTL);
        out.put_u32(self.partition);
        out.put_u32(self.order);
        out.put_i64(self.copies);
        out.put_i64(self.sent);
        out.freeze()
    }

    pub(super) fn decode(value: &[u8]) -> Result<Self> {
        let parts = value.split_first().filter(|(ttl, _)| **ttl == NO_TTL);
        let read = parts.and_then(|(_, rest)| {
            let (partition, rest) = rest.split_first_chunk::<4>()?;
            let (order, rest) = rest.split_first_chunk::<4>()?;
            let (copies, rest) = rest.split_first_chunk::<8>()?;
            let (sent, rest) = rest.split_first_chunk::<8>()?;
            rest.is_empty().then(|| Self {
                partition: u32::from_be_bytes(*partition),
                order: u32::from_be_bytes(*order),
                copies: i64::from_be_bytes(*copies),
                sent: i64::from_be_bytes(*sent),
            })
        });
        read.ok_or_else(|| corrupt("an entry of a stream top-N is unreadable"))
    }

    /// Nothing is left to remember of the row.
    pub(super) fn is_empty(&self) -> bool {
        self.copies == 0 && self.sent == 0
    }
}

/// A key of the state, split.
#[derive(Debug)]
pub(super) struct SplitKey<'a> {
    pub(super) partition: &'a [u8],
    pub(super) tag: u8,
    pub(super) order: &'a [u8],
    /// Where the row's bytes start.
    pub(super) row: usize,
}

/// `key` split as `entry` says.
pub(super) fn split_key<'a>(key: &'a [u8], entry: &Entry) -> Result<SplitKey<'a>> {
    let unreadable = || corrupt("a key of a stream top-N does not match its entry");
    let (partition, rest) = key
        .split_at_checked(entry.partition as usize)
        .ok_or_else(unreadable)?;
    let (tag, rest) = rest.split_first().ok_or_else(unreadable)?;
    let (order, row) = rest
        .split_at_checked(entry.order as usize)
        .ok_or_else(unreadable)?;
    Ok(SplitKey {
        partition,
        tag: *tag,
        order,
        row: key.len() - row.len(),
    })
}

/// Decides how many copies of each row are in the top `limit`, over a partition's rows in order.
#[derive(Debug, Clone)]
pub(super) struct Ranker {
    function: RankLike,
    limit: u64,
    rows: u64,
    rank: u64,
    peer: Option<Vec<u8>>,
    past: bool,
}

impl Ranker {
    pub(super) fn new(function: RankLike, limit: u64) -> Self {
        Self {
            function,
            limit,
            rows: 0,
            rank: 0,
            peer: None,
            past: false,
        }
    }

    /// Starts the next partition.
    pub(super) fn restart(&mut self) {
        self.rows = 0;
        self.rank = 0;
        self.peer = None;
        self.past = false;
    }

    /// No later row of the partition is kept.
    pub(super) fn past(&self) -> bool {
        self.past
    }

    /// How many of `copies` equal rows with the order key `order` are kept.
    pub(super) fn keep(&mut self, order: &[u8], copies: i64) -> i64 {
        let Some(count) = u64::try_from(copies).ok().filter(|c| *c > 0) else {
            return 0;
        };
        if self.past {
            return 0;
        }
        let kept = match self.function {
            RankLike::RowNumber => {
                let left = self.limit.saturating_sub(self.rows);
                i64::try_from(left).map_or(copies, |left| left.min(copies))
            }
            RankLike::Rank | RankLike::DenseRank => {
                if self.peer.as_deref() != Some(order) {
                    self.rank = match self.function {
                        RankLike::DenseRank => self.rank + 1,
                        _ => self.rows.saturating_add(1),
                    };
                    self.peer = Some(order.to_vec());
                }
                if self.rank <= self.limit { copies } else { 0 }
            }
        };
        self.rows = self.rows.saturating_add(count);
        self.past = kept < copies;
        kept
    }
}

/// What a scan does with the rows it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Visit {
    /// Emits what changed since the last barrier.
    Changes,
    /// Drops the rows past the limit, emits nothing.
    Prune,
    /// Emits the partitions that close; their state is deleted by range.
    Final,
    /// Emits every partition whole.
    All,
}

/// A scan of the state in progress.
#[derive(Debug, Clone)]
pub(super) struct Walk {
    pub(super) visit: Visit,
    /// The next key to read.
    pub(super) from: Bytes,
    /// The first key past the scan.
    pub(super) to: Bytes,
    /// Bytes to read in the next step.
    pub(super) budget: usize,
    /// The partition the scan is in.
    pub(super) partition: Option<Bytes>,
    pub(super) ranker: Ranker,
    /// The header read: copies emitted before this barrier.
    pub(super) header: i64,
    /// Copies emitted before this barrier, of the rows read so far.
    pub(super) seen: i64,
    /// Copies emitted after this barrier, of the rows read so far.
    pub(super) total: i64,
}

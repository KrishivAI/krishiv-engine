// SPDX-License-Identifier: Apache-2.0
//! The small values that the records are made of.

use std::fmt;

use bytes::Bytes;

/// Milliseconds since 1970, by the clock of the leader that wrote the record.
/// The rules never read a clock themselves.
pub type UnixMillis = i64;

/// A stage of a query. The exchange that a stage writes has the same number.
pub type StageId = u32;

/// A SHA-256.
pub type Digest = [u8; 32];

/// A query's id, a UUID that its planner made.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueryId(pub [u8; 16]);

/// The id of a batch of the log: made once by the leader and kept when the
/// batch is sent again.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BatchId(pub [u8; 16]);

fn hex(name: &str, bytes: &[u8], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{name}(")?;
    for b in bytes {
        write!(f, "{b:02x}")?;
    }
    f.write_str(")")
}

impl fmt::Debug for QueryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        hex("QueryId", &self.0, f)
    }
}

impl fmt::Debug for BatchId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        hex("BatchId", &self.0, f)
    }
}

/// A cached relation: the start number of the coordinator process that
/// registered it, and a counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CacheId {
    /// The process start number.
    pub process_start: u64,
    /// The counter of that process.
    pub counter: u64,
}

/// One filling of a cached relation by a query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FillId {
    /// The query that started it.
    pub query: QueryId,
    /// The term of the leader that started it.
    pub term: u64,
    /// The counter of that leader.
    pub counter: u32,
}

/// Bytes that let their holder read data or sign something. They are only in
/// the log and its snapshots: `Debug` does not show them, and no error
/// carries them.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Secret<const N: usize>([u8; N]);

impl<const N: usize> Secret<N> {
    /// Wraps the bytes.
    #[must_use]
    pub const fn new(bytes: [u8; N]) -> Self {
        Self(bytes)
    }

    /// The bytes, for the message or the record that carries them. To check
    /// a secret that somebody sent, compare in constant time.
    #[must_use]
    pub const fn expose(&self) -> &[u8; N] {
        &self.0
    }
}

impl<const N: usize> fmt::Debug for Secret<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// Bytes in a form that another part of the engine defines, such as a
/// predicate of the plan codec. They can hold user data, so `Debug` shows
/// only their length.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Opaque(pub Bytes);

impl fmt::Debug for Opaque {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Opaque({} bytes)", self.0.len())
    }
}

/// Something too large for a record, kept in object storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayloadRef {
    /// Where it is.
    pub location: String,
    /// The digest of its bytes.
    pub digest: Digest,
    /// Its length in bytes.
    pub length: u64,
}

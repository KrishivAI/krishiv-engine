// SPDX-License-Identifier: Apache-2.0
//! The bytes of `volume-id`, `mark`, `vote`, `last` and a segment's header.

use crate::entry::checksum;

/// The format version of every file.
pub(crate) const VERSION: u32 = 1;

/// Where the two slots of `last` begin: so far apart that no page and no
/// block of a file system holds both.
pub(crate) const LAST_SLOTS: [u64; 2] = [0, 1024 * 1024];

/// The size of a slot of `last`.
pub(crate) const LAST_SLOT_LEN: usize = <Last as FileFormat>::LEN;

/// The size of a segment's header.
pub(crate) const SEGMENT_HEADER_LEN: usize = <SegmentHeader as FileFormat>::LEN;

/// The kind (8 bytes) and the version (4).
const HEADER: usize = 12;
const CHECKSUM: usize = 8;

/// Why the bytes are not what they should be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Bad {
    Damaged(&'static str),
    Newer(u32),
}

/// A content of fixed size between a header and a checksum.
pub(crate) trait FileFormat: Sized {
    const MAGIC: &'static [u8; 8];
    /// The size with the header and the checksum.
    const LEN: usize;

    fn put(&self, to: &mut Vec<u8>);
    fn take(from: &mut Cursor<'_>) -> Option<Self>;

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Self::LEN);
        bytes.extend(Self::MAGIC);
        bytes.extend(VERSION.to_le_bytes());
        self.put(&mut bytes);
        bytes.extend(checksum(&bytes).to_le_bytes());
        debug_assert_eq!(bytes.len(), Self::LEN);
        bytes
    }

    /// Reads the first [`Self::LEN`] bytes. The version is read before the
    /// checksum: a newer version may have it elsewhere.
    fn decode(bytes: &[u8]) -> Result<Self, Bad> {
        let mut cursor = Cursor(bytes);
        let magic = cursor.bytes::<8>().ok_or(Bad::Damaged("it is too short"))?;
        if magic != *Self::MAGIC {
            return Err(Bad::Damaged("it does not begin with the mark of its kind"));
        }
        let version = cursor.bytes::<4>().ok_or(Bad::Damaged("it is too short"))?;
        match u32::from_le_bytes(version) {
            0 => return Err(Bad::Damaged("its format version is 0")),
            VERSION => {}
            newer => return Err(Bad::Newer(newer)),
        }
        let content = Self::take(&mut cursor).ok_or(Bad::Damaged("it is too short"))?;
        let sum = cursor.u64().ok_or(Bad::Damaged("it is too short"))?;
        let summed = bytes
            .get(..Self::LEN - CHECKSUM)
            .ok_or(Bad::Damaged("it is too short"))?;
        if checksum(summed) != sum {
            return Err(Bad::Damaged("its checksum is wrong"));
        }
        Ok(content)
    }

    /// Reads a file that holds nothing else.
    fn decode_file(bytes: &[u8]) -> Result<Self, Bad> {
        let content = Self::decode(bytes)?;
        if bytes.len() == Self::LEN {
            Ok(content)
        } else {
            Err(Bad::Damaged("it is too long"))
        }
    }
}

/// The bytes that are left to read.
pub(crate) struct Cursor<'a>(&'a [u8]);

impl Cursor<'_> {
    fn bytes<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }

    fn u64(&mut self) -> Option<u64> {
        self.bytes().map(u64::from_le_bytes)
    }
}

/// `volume-id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VolumeId(
    /// A UUID.
    pub [u8; 16],
);

impl FileFormat for VolumeId {
    const MAGIC: &'static [u8; 8] = b"KRSVVOLM";
    const LEN: usize = HEADER + 16 + CHECKSUM;

    fn put(&self, to: &mut Vec<u8>) {
        to.extend(self.0);
    }

    fn take(from: &mut Cursor<'_>) -> Option<Self> {
        Some(Self(from.bytes()?))
    }
}

/// `mark`: the log counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Mark {
    /// The volume's id.
    pub volume_id: [u8; 16],
    /// The cluster's id.
    pub cluster_id: [u8; 16],
}

impl FileFormat for Mark {
    const MAGIC: &'static [u8; 8] = b"KRSVMARK";
    const LEN: usize = HEADER + 16 + 16 + CHECKSUM;

    fn put(&self, to: &mut Vec<u8>) {
        to.extend(self.volume_id);
        to.extend(self.cluster_id);
    }

    fn take(from: &mut Cursor<'_>) -> Option<Self> {
        Some(Self {
            volume_id: from.bytes()?,
            cluster_id: from.bytes()?,
        })
    }
}

/// `vote`: the highest term that this member has seen, and for whom it
/// voted in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Vote {
    /// The volume's id.
    pub volume_id: [u8; 16],
    /// The term.
    pub term: u64,
    /// The member that got the vote.
    pub node_id: u64,
    /// Whether that member is known to lead the term.
    pub committed: bool,
}

impl FileFormat for Vote {
    const MAGIC: &'static [u8; 8] = b"KRSVVOTE";
    const LEN: usize = HEADER + 16 + 8 + 8 + 1 + CHECKSUM;

    fn put(&self, to: &mut Vec<u8>) {
        to.extend(self.volume_id);
        to.extend(self.term.to_le_bytes());
        to.extend(self.node_id.to_le_bytes());
        to.push(u8::from(self.committed));
    }

    fn take(from: &mut Cursor<'_>) -> Option<Self> {
        Some(Self {
            volume_id: from.bytes()?,
            term: from.u64()?,
            node_id: from.u64()?,
            // Any other value fails the checksum: only this code writes it.
            committed: from.bytes::<1>()? == [1],
        })
    }
}

/// A slot of `last`: the last entry that is known to be durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Last {
    /// The volume's id.
    pub volume_id: [u8; 16],
    /// Rises by one per write. The slot with the higher one counts.
    pub counter: u64,
    /// The entry's index.
    pub index: u64,
    /// The entry's term.
    pub term: u64,
}

impl FileFormat for Last {
    const MAGIC: &'static [u8; 8] = b"KRSVLAST";
    const LEN: usize = HEADER + 16 + 8 + 8 + 8 + CHECKSUM;

    fn put(&self, to: &mut Vec<u8>) {
        to.extend(self.volume_id);
        to.extend(self.counter.to_le_bytes());
        to.extend(self.index.to_le_bytes());
        to.extend(self.term.to_le_bytes());
    }

    fn take(from: &mut Cursor<'_>) -> Option<Self> {
        Some(Self {
            volume_id: from.bytes()?,
            counter: from.u64()?,
            index: from.u64()?,
            term: from.u64()?,
        })
    }
}

/// The start of a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentHeader {
    /// The volume's id.
    pub volume_id: [u8; 16],
    /// The index of the first entry. The file's name has it too.
    pub first_index: u64,
}

impl FileFormat for SegmentHeader {
    const MAGIC: &'static [u8; 8] = b"KRSVSEGM";
    const LEN: usize = HEADER + 16 + 8 + CHECKSUM;

    fn put(&self, to: &mut Vec<u8>) {
        to.extend(self.volume_id);
        to.extend(self.first_index.to_le_bytes());
    }

    fn take(from: &mut Cursor<'_>) -> Option<Self> {
        Some(Self {
            volume_id: from.bytes()?,
            first_index: from.u64()?,
        })
    }
}

/// One slot of `last`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SlotState {
    /// Zeros, or beyond the end of the file: never written.
    Absent,
    Good(Last),
    Bad(Bad),
}

/// The slot of `last` that begins at `offset` in the file.
pub(crate) fn last_slot(file: &[u8], offset: u64) -> SlotState {
    let bytes = usize::try_from(offset)
        .ok()
        .and_then(|start| file.get(start..))
        .unwrap_or_default();
    let bytes = bytes.get(..LAST_SLOT_LEN).unwrap_or(bytes);
    if bytes.iter().all(|b| *b == 0) {
        return SlotState::Absent;
    }
    match Last::decode(bytes) {
        Ok(last) => SlotState::Good(last),
        Err(bad) => SlotState::Bad(bad),
    }
}

/// The name of the segment whose first entry has this index.
#[must_use]
pub(crate) fn segment_name(first_index: u64) -> String {
    format!("log-{first_index:020}")
}

/// The first index in a segment's name, or `None` for another file.
pub(crate) fn segment_index(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("log-")?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

// SPDX-License-Identifier: Apache-2.0
//! The manifest: the one object whose creation makes an epoch durable (`docs/own-store.md`, section 6), and the names
//! of all objects of a store. A manifest is complete: it names every file and every cut of the state.
//!
//! ```text
//! magic "KSM1", version u16, required features u32, length of the message u32, message (protobuf), crc32c of it all
//! ```
//!
//! Integers are little-endian. The checksum is checked before the version, so a flipped bit is damage and never an
//! unknown version.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use krishiv_common::checksum::crc32c;
use krishiv_common::error::KrishivError;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_types::stream::{EpochId, QueryId};
use prost::Message as _;
use uuid::Uuid;

use super::files::StoreError;
use super::types::{
    Cut, CutStamp, FileEntry, KeyEnd, MAX_BOUND_BYTES, SlotBounds, Stamp, Valid, ValidSlots,
};
use crate::backend::internal;
use crate::key::StateSlot;

const MAGIC: [u8; 4] = *b"KSM1";
/// The version this build writes. 0 is the version before the freeze: no release reads it.
const CURRENT_VERSION: u16 = 0;
/// The oldest version this build reads.
const MIN_VERSION: u16 = 0;
/// The required features this build knows: none.
const KNOWN_FEATURES: u32 = 0;
/// Magic, version, features, length.
const HEAD_BYTES: usize = 14;
const CRC_BYTES: usize = 4;

/// The largest manifest, in bytes.
pub(crate) const MAX_MANIFEST_BYTES: usize = 16 << 20;
/// The most files a manifest names.
pub(crate) const MAX_FILES: usize = 4_000;
/// The most cuts a manifest holds. The others go into the cut blocks of data files.
pub(crate) const MAX_CUTS: usize = 4_096;

/// The directory of one open store. Its uuid is new for each open, so no other writer ever uses its names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct StoreDir {
    pub(crate) generation: u32,
    pub(crate) uuid: Uuid,
}

/// Where the directories of all stores are.
pub(crate) const SHARED_DIR: &str = "state/shared";

impl StoreDir {
    pub(crate) fn path(&self) -> String {
        format!(
            "{SHARED_DIR}/g{}-{}",
            self.generation,
            self.uuid.as_simple()
        )
    }

    pub(crate) fn data_file(&self, number: u64) -> Arc<str> {
        Arc::from(format!("{}/f/{number}", self.path()))
    }

    pub(crate) fn manifest(&self, epoch: EpochId) -> Arc<str> {
        Arc::from(format!("{}/m/{}", self.path(), epoch.0))
    }

    /// The store and the number of a data file or the epoch of a manifest (`kind` is `f` or `m`). `None` for any name
    /// that this store would not have written itself, so a stored name never leads out of [`SHARED_DIR`].
    pub(crate) fn parse(name: &str, kind: &str) -> Option<(Self, u64)> {
        let mut parts = name
            .strip_prefix(SHARED_DIR)?
            .strip_prefix("/g")?
            .split('/');
        let (generation, uuid) = parts.next()?.split_once('-')?;
        let dir = Self {
            generation: generation.parse().ok()?,
            uuid: Uuid::try_parse(uuid).ok()?,
        };
        if parts.next()? != kind {
            return None;
        }
        let number = parts.next()?.parse().ok()?;
        let canonical = format!("{}/{kind}/{number}", dir.path());
        (canonical == name).then_some((dir, number))
    }
}

/// The data files that the manifest `name` names, each with the level of the merge that wrote it (0 for a commit or a
/// spill). Empty if `bytes` is no manifest. For the soak, which counts reads by it.
#[cfg(feature = "test-store")]
#[must_use]
pub fn manifest_levels(name: &str, bytes: &Bytes) -> Vec<(Arc<str>, u8)> {
    Manifest::decode(&Arc::from(name), bytes).map_or_else(
        |_| Vec::new(),
        |m| {
            (m.files.iter())
                .map(|f| (Arc::clone(&f.name), f.level))
                .collect()
        },
    )
}

/// What one manifest says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Manifest {
    pub(crate) query: QueryId,
    pub(crate) dir: StoreDir,
    pub(crate) epoch: EpochId,
    /// The first number that no data file of `dir` has yet.
    pub(crate) next_file: u64,
    /// Newest first.
    pub(crate) files: Vec<Arc<FileEntry>>,
    /// All of them [`CutStamp::Fixed`], with short bounds.
    pub(crate) cuts: Arc<[Cut]>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ManifestMessage {
    /// 16 bytes, big-endian.
    #[prost(bytes = "bytes", tag = "1")]
    query: Bytes,
    #[prost(uint32, tag = "2")]
    generation: u32,
    #[prost(bytes = "bytes", tag = "3")]
    uuid: Bytes,
    #[prost(uint64, tag = "4")]
    epoch: u64,
    #[prost(uint64, tag = "5")]
    next_file: u64,
    /// The directories of the files; a file entry holds an index.
    #[prost(message, repeated, tag = "6")]
    dirs: Vec<DirMessage>,
    /// The valid parts; a file entry holds an index plus one, 0 is all.
    #[prost(message, repeated, tag = "7")]
    valid: Vec<ValidMessage>,
    #[prost(message, repeated, tag = "8")]
    files: Vec<FileMessage>,
    #[prost(message, repeated, tag = "9")]
    cuts: Vec<CutMessage>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct DirMessage {
    #[prost(uint32, tag = "1")]
    generation: u32,
    #[prost(bytes = "bytes", tag = "2")]
    uuid: Bytes,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ValidMessage {
    #[prost(message, repeated, tag = "1")]
    slots: Vec<ValidSlotMessage>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ValidSlotMessage {
    #[prost(uint32, tag = "1")]
    slot: u32,
    /// Start and end of each range of key groups, one after the other.
    #[prost(uint32, repeated, tag = "2")]
    groups: Vec<u32>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct FileMessage {
    #[prost(uint32, tag = "1")]
    dir: u32,
    #[prost(uint64, tag = "2")]
    number: u64,
    #[prost(uint64, tag = "3")]
    size: u64,
    #[prost(fixed32, tag = "4")]
    footer_crc: u32,
    #[prost(uint64, tag = "5")]
    epoch: u64,
    #[prost(uint32, tag = "6")]
    part: u32,
    #[prost(uint32, tag = "7")]
    level: u32,
    #[prost(bytes = "bytes", tag = "8")]
    first: Bytes,
    #[prost(bytes = "bytes", tag = "9")]
    last: Bytes,
    #[prost(bool, tag = "10")]
    last_open: bool,
    #[prost(uint64, tag = "11")]
    rows: u64,
    #[prost(uint32, tag = "12")]
    cuts: u32,
    #[prost(message, repeated, tag = "13")]
    slots: Vec<BoundsMessage>,
    #[prost(uint32, tag = "14")]
    version: u32,
    #[prost(uint32, tag = "15")]
    features: u32,
    #[prost(uint32, tag = "16")]
    largest_block: u32,
    #[prost(uint32, tag = "17")]
    valid: u32,
    #[prost(uint64, optional, tag = "18")]
    cuts_applied: Option<u64>,
    #[prost(uint64, tag = "19")]
    cut_bytes: u64,
}

#[derive(Clone, Copy, PartialEq, prost::Message)]
struct BoundsMessage {
    #[prost(uint32, tag = "1")]
    from: u32,
    /// Slots after `from` that share the bounds.
    #[prost(uint32, tag = "2")]
    more: u32,
    #[prost(fixed64, tag = "3")]
    min: u64,
    #[prost(fixed64, tag = "4")]
    max: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct CutMessage {
    #[prost(uint32, tag = "1")]
    slot: u32,
    #[prost(uint32, tag = "2")]
    groups_start: u32,
    #[prost(uint32, tag = "3")]
    groups_end: u32,
    #[prost(bytes = "bytes", tag = "4")]
    from: Bytes,
    #[prost(bytes = "bytes", optional, tag = "5")]
    to: Option<Bytes>,
    #[prost(uint64, tag = "6")]
    epoch: u64,
    #[prost(uint32, tag = "7")]
    part: u32,
}

fn too_large(what: &str) -> KrishivError {
    internal(format!(
        "the state of this query is too large for one manifest of the shared store: {what}; run it with more \
         processes or with the other state store"
    ))
}

/// The index of `value` in a table that `add` extends.
fn index_of<K: std::hash::Hash + Eq>(
    seen: &mut HashMap<K, u32>,
    value: K,
    add: impl FnOnce(),
) -> u32 {
    let next = u32::try_from(seen.len()).unwrap_or(u32::MAX);
    *seen.entry(value).or_insert_with(|| {
        add();
        next
    })
}

impl Manifest {
    fn message(&self) -> Result<ManifestMessage, KrishivError> {
        let mut dirs = Vec::new();
        let mut dirs_seen = HashMap::new();
        let mut valid = Vec::new();
        let mut valid_seen = HashMap::new();
        let mut files = Vec::with_capacity(self.files.len());
        for f in &self.files {
            let (dir, number) = StoreDir::parse(&f.name, "f")
                .ok_or_else(|| internal(format!("state file with the name {}", f.name)))?;
            let dir = index_of(&mut dirs_seen, dir, || {
                dirs.push(DirMessage {
                    generation: dir.generation,
                    uuid: Bytes::copy_from_slice(dir.uuid.as_bytes()),
                });
            });
            let part = match &f.valid {
                Valid::All => 0,
                Valid::Slots(slots) => {
                    1 + index_of(&mut valid_seen, Arc::clone(slots), || {
                        valid.push(ValidMessage {
                            slots: (slots.iter())
                                .map(|(slot, groups)| ValidSlotMessage {
                                    slot: u32::from(slot.0),
                                    groups: groups.iter().flat_map(|g| [g.start, g.end]).collect(),
                                })
                                .collect(),
                        });
                    })
                }
            };
            files.push(FileMessage {
                dir,
                number,
                size: f.size,
                footer_crc: f.footer_crc,
                epoch: f.at.epoch.0,
                part: f.at.part,
                level: u32::from(f.level),
                first: f.first.clone(),
                last: f.last.bytes.clone(),
                last_open: f.last.open,
                rows: f.rows,
                cuts: f.cuts,
                slots: (f.slots.iter())
                    .map(|b| BoundsMessage {
                        from: u32::from(b.from.0),
                        more: u32::from(b.to.0.saturating_sub(b.from.0)),
                        min: u64::from_be_bytes(b.min),
                        max: u64::from_be_bytes(b.max),
                    })
                    .collect(),
                version: u32::from(f.version),
                features: f.features,
                largest_block: f.largest_block,
                valid: part,
                cuts_applied: f.cuts_applied.map(|epoch| epoch.0),
                cut_bytes: f.cut_bytes,
            });
        }
        let cuts = (self.cuts.iter())
            .map(|c| {
                let CutStamp::Fixed(at) = c.at else {
                    return Err(internal("a cut without an epoch in a manifest".to_owned()));
                };
                Ok(CutMessage {
                    slot: u32::from(c.slot.0),
                    groups_start: c.groups.start,
                    groups_end: c.groups.end,
                    from: c.from.clone(),
                    to: c.to.clone(),
                    epoch: at.epoch.0,
                    part: at.part,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(ManifestMessage {
            query: Bytes::copy_from_slice(&self.query.0.to_be_bytes()),
            generation: self.dir.generation,
            uuid: Bytes::copy_from_slice(self.dir.uuid.as_bytes()),
            epoch: self.epoch.0,
            next_file: self.next_file,
            dirs,
            valid,
            files,
            cuts,
        })
    }

    /// The bytes of the object.
    ///
    /// # Errors
    /// More than [`MAX_FILES`] files or [`MAX_MANIFEST_BYTES`], both known before the bytes are built.
    pub(crate) fn encode(&self) -> Result<Bytes, KrishivError> {
        if self.files.len() > MAX_FILES {
            return Err(too_large(&format!(
                "{} files, the limit is {MAX_FILES}",
                self.files.len()
            )));
        }
        let message = self.message()?;
        let len = message.encoded_len();
        let total = HEAD_BYTES + len + CRC_BYTES;
        let len = u32::try_from(len)
            .ok()
            .filter(|_| total <= MAX_MANIFEST_BYTES);
        let Some(len) = len else {
            return Err(too_large(&format!(
                "{total} bytes, the limit is {MAX_MANIFEST_BYTES}"
            )));
        };
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&CURRENT_VERSION.to_le_bytes());
        out.extend_from_slice(&KNOWN_FEATURES.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        message.encode_raw(&mut out);
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(Bytes::from(out))
    }

    /// What tells the encoded manifest `bytes` from others of its length: the checksum it ends with, over all before it.
    /// One over all of `bytes` would be the same for every manifest of a length.
    pub(crate) fn checksum(bytes: &[u8]) -> u32 {
        crc32c(&bytes[..bytes.len().saturating_sub(CRC_BYTES)])
    }

    /// Reads the object `name`, whose bytes are `bytes`.
    ///
    /// # Errors
    /// [`StoreError::Damaged`] and [`StoreError::Version`], never the one for the other.
    pub(crate) fn decode(name: &Arc<str>, bytes: &Bytes) -> Result<Self, StoreError> {
        let damaged = |cause: &str| StoreError::Damaged {
            file: Arc::clone(name),
            cause: cause.to_owned(),
        };
        let (body, crc) =
            (bytes.split_last_chunk::<CRC_BYTES>()).ok_or_else(|| damaged("it is too short"))?;
        if crc32c(body) != u32::from_le_bytes(*crc) {
            return Err(damaged("its checksum does not match"));
        }
        let Some((&[m0, m1, m2, m3, v0, v1, f0, f1, f2, f3, l0, l1, l2, l3], message)) =
            body.split_first_chunk::<HEAD_BYTES>()
        else {
            return Err(damaged("it is too short"));
        };
        if [m0, m1, m2, m3] != MAGIC {
            return Err(damaged("it is no manifest"));
        }
        let version = u16::from_le_bytes([v0, v1]);
        let features = u32::from_le_bytes([f0, f1, f2, f3]);
        if !(MIN_VERSION..=CURRENT_VERSION).contains(&version) || features & !KNOWN_FEATURES != 0 {
            return Err(StoreError::Version {
                file: Arc::clone(name),
                version,
                features,
            });
        }
        if usize::try_from(u32::from_le_bytes([l0, l1, l2, l3])) != Ok(message.len()) {
            return Err(damaged("its length does not match"));
        }
        let message = ManifestMessage::decode(bytes.slice_ref(message))
            .map_err(|e| damaged(&e.to_string()))?;
        let manifest =
            Self::from_message(message).ok_or_else(|| damaged("a field is out of range"))?;
        match StoreDir::parse(name, "m") {
            Some((dir, epoch)) if dir == manifest.dir && epoch == manifest.epoch.0 => Ok(manifest),
            _ => Err(damaged("it was written under another name")),
        }
    }

    /// `None` if a field cannot come from [`Manifest::encode`].
    fn from_message(m: ManifestMessage) -> Option<Self> {
        let dir = |generation: u32, uuid: &Bytes| {
            Some(StoreDir {
                generation,
                uuid: Uuid::from_slice(uuid).ok()?,
            })
        };
        let dirs = (m.dirs.iter())
            .map(|d| dir(d.generation, &d.uuid))
            .collect::<Option<Vec<_>>>()?;
        let valid = m.valid.iter().map(valid_part).collect::<Option<Vec<_>>>()?;
        let files = (m.files.into_iter())
            .map(|f| file_entry(f, &dirs, &valid).map(Arc::new))
            .collect::<Option<Vec<_>>>()?;
        let cuts = m.cuts.into_iter().map(cut).collect::<Option<Arc<[_]>>>()?;
        let sorted = files.is_sorted_by(|a, b| a.at >= b.at);
        let epoch = EpochId(m.epoch);
        let none_newer = files.first().is_none_or(|f| f.at.epoch <= epoch);
        (sorted && none_newer).then_some(Self {
            query: QueryId(u128::from_be_bytes(m.query.as_ref().try_into().ok()?)),
            dir: dir(m.generation, &m.uuid)?,
            epoch,
            next_file: m.next_file,
            files,
            cuts,
        })
    }
}

fn slot(n: u32) -> Option<StateSlot> {
    u16::try_from(n).ok().map(StateSlot)
}

fn groups(start: u32, end: u32) -> Option<Range<u32>> {
    (start < end && end <= KEY_GROUPS).then_some(start..end)
}

fn short(bound: &Bytes) -> bool {
    bound.len() <= MAX_BOUND_BYTES
}

fn valid_part(m: &ValidMessage) -> Option<ValidSlots> {
    let slots = (m.slots.iter())
        .map(|s| {
            let (pairs, rest) = s.groups.as_chunks::<2>();
            let ranges = pairs
                .iter()
                .map(|[a, b]| groups(*a, *b))
                .collect::<Option<Vec<_>>>()?;
            let ascend = ranges.is_sorted_by(|a, b| a.end < b.start);
            (rest.is_empty() && ascend).then_some((slot(s.slot)?, ranges))
        })
        .collect::<Option<Arc<[_]>>>()?;
    slots.is_sorted_by(|a, b| a.0 < b.0).then_some(slots)
}

fn file_entry(m: FileMessage, dirs: &[StoreDir], valid: &[ValidSlots]) -> Option<FileEntry> {
    let slots = (m.slots.iter())
        .map(|b| {
            Some(SlotBounds {
                from: slot(b.from)?,
                to: slot(b.from.checked_add(b.more)?)?,
                min: b.min.to_be_bytes(),
                max: b.max.to_be_bytes(),
            })
        })
        .collect::<Option<Arc<[_]>>>()?;
    let fits = short(&m.first) && short(&m.last) && slots.is_sorted_by(|a, b| a.to < b.from);
    fits.then_some(FileEntry {
        name: dirs.get(usize::try_from(m.dir).ok()?)?.data_file(m.number),
        size: m.size,
        footer_crc: m.footer_crc,
        at: Stamp {
            epoch: EpochId(m.epoch),
            part: m.part,
        },
        level: u8::try_from(m.level).ok()?,
        first: m.first,
        last: KeyEnd {
            bytes: m.last,
            open: m.last_open,
        },
        rows: m.rows,
        cuts: m.cuts,
        slots,
        version: u16::try_from(m.version).ok()?,
        features: m.features,
        largest_block: m.largest_block,
        valid: match m.valid.checked_sub(1) {
            None => Valid::All,
            Some(i) => Valid::Slots(Arc::clone(valid.get(usize::try_from(i).ok()?)?)),
        },
        cuts_applied: m.cuts_applied.map(EpochId),
        cut_bytes: m.cut_bytes,
    })
}

fn cut(m: CutMessage) -> Option<Cut> {
    (short(&m.from) && m.to.as_ref().is_none_or(short)).then_some(Cut {
        slot: slot(m.slot)?,
        groups: groups(m.groups_start, m.groups_end)?,
        from: m.from,
        to: m.to,
        at: CutStamp::Fixed(Stamp {
            epoch: EpochId(m.epoch),
            part: m.part,
        }),
    })
}

#[cfg(test)]
mod tests;

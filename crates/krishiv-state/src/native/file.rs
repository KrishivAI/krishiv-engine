// SPDX-License-Identifier: Apache-2.0
//! The data file of the state store, format version 0 (version 1 when it is frozen). All of its bytes are
//! written and read here (`docs/own-store.md`, section 6).
//!
//! ```text
//! header   magic "KSF1", version u16, required features u32, crc32c
//! blocks   rows sorted by key, each key once, about 16 KiB a block (`block`)
//! filter   Bloom filter parts, one for about 64 KiB of rows (`filter`)
//! cuts     pieces of the cut block, about 16 KiB each (`cuts`)
//! index    where all of these are (`index`)
//! footer   the file's own name, a checksum of the parts before it and more (`Footer`), then its length u32, version
//!          u16, required features u32, crc32c of the footer up to here, magic
//! ```
//!
//! The last 18 bytes keep their place and meaning in every version.
//!
//! The checksums of the parts do not show that a whole file took the place of another one. The footer does: its own
//! checksum, which the manifest has, covers the name and the [`Sums`] of all other parts.

pub(crate) mod block;
mod cuts;
pub(crate) mod filter;
mod index;
pub(crate) mod reader;
mod wire;
pub(crate) mod writer;

use std::sync::Arc;

use wire::{Input, check_crc, put_bytes, put_crc};

/// The first and the last four bytes of a data file.
const MAGIC: [u8; 4] = *b"KSF1";
/// The version this build writes. 0 is the version before the freeze: no release reads it.
pub(crate) const CURRENT_VERSION: u16 = 0;
/// The oldest version this build reads.
const MIN_VERSION: u16 = 0;
/// The required features this build knows: none.
const KNOWN_FEATURES: u32 = 0;
/// Magic, version, features, checksum.
const HEADER_BYTES: usize = 14;
/// Footer length, version, features, checksum, magic.
const TAIL_BYTES: usize = 18;
/// The longest name of a file: its footer must fit into the first request of a reader.
const MAX_NAME_BYTES: usize = 4 << 10;
/// Blocks of sorted rows (the columnar blocks of ADR 0019 would be another kind).
const ROW_BLOCKS: u8 = 0;
/// XXH64 of the full key.
const HASH_XXH64: u8 = 1;

/// Why the bytes of a data file cannot be used or written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FormatError {
    /// A part of the file is damaged.
    Damaged {
        /// The part.
        part: String,
        /// What is wrong with it.
        why: String,
    },
    /// The file was written by a build with a version or a required feature this one does not know.
    Version {
        /// Its format version.
        version: u16,
        /// Its required features.
        features: u32,
    },
    /// Rows that break the order the caller promised.
    Unsorted(&'static str),
    /// Rows that do not fit the format.
    TooLarge(String),
}

impl FormatError {
    fn damaged(part: &str, why: &str) -> Self {
        Self::Damaged {
            part: part.to_owned(),
            why: why.to_owned(),
        }
    }
}

impl std::fmt::Display for FormatError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Damaged { part, why } => write!(f, "{part} is damaged: {why}"),
            Self::Version { version, features } => write!(
                f,
                "written by a newer build: version {version}, required features {features:#x}"
            ),
            Self::Unsorted(what) => write!(f, "rows for a data file have {what}"),
            Self::TooLarge(what) => write!(f, "too large for a data file: {what}"),
        }
    }
}

/// What ties the parts of a file to its footer.
///
/// They are made from the checksums at the end of the parts, never from the parts' bytes: the CRC of bytes with their
/// own CRC behind them is the same whatever the bytes are, so a checksum of whole parts would only tell their lengths.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Sums {
    /// CRC32C of the checksums of all blocks, in order.
    blocks: u32,
    /// The same of the filter parts and then the pieces of the cut block. Apart from the blocks, so that a check can
    /// read both side by side.
    sides: u32,
    /// The checksum of the index.
    index: u32,
}

/// The part of a file that says where the rest is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Footer {
    /// The name the file was created under.
    name: Arc<str>,
    sums: Sums,
    /// Where the index starts and how long it is.
    index: (u64, u32),
    /// Rows, delete marks among them.
    rows: u64,
    /// Delete marks.
    deletes: u64,
    /// Cuts in the cut block.
    cuts: u32,
    /// The body of the largest block, in bytes.
    largest_block: u32,
    version: u16,
    features: u32,
}

/// The first bytes of a file.
fn header() -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_BYTES);
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&CURRENT_VERSION.to_le_bytes());
    out.extend_from_slice(&KNOWN_FEATURES.to_le_bytes());
    put_crc(&mut out);
    out
}

/// Checks that the header says the same as the footer.
fn check_header(header: &[u8], footer: &Footer) -> Result<(), FormatError> {
    const WHAT: &str = "the header";
    let mut input = Input::new(check_crc(header, WHAT)?, WHAT);
    let same = input.array()? == MAGIC
        && input.u16()? == footer.version
        && input.u32()? == footer.features;
    if !same {
        return Err(input.damaged("it differs from the footer"));
    }
    input.end()
}

impl Footer {
    /// Appends the footer to `out` and returns its checksum, which the file entry keeps.
    fn put(&self, out: &mut Vec<u8>) -> u32 {
        let mut b = Vec::with_capacity(80 + self.name.len());
        b.extend_from_slice(&self.index.0.to_le_bytes());
        b.extend_from_slice(&self.index.1.to_le_bytes());
        b.extend_from_slice(&self.rows.to_le_bytes());
        b.extend_from_slice(&self.deletes.to_le_bytes());
        b.extend_from_slice(&self.cuts.to_le_bytes());
        b.extend_from_slice(&self.largest_block.to_le_bytes());
        b.push(ROW_BLOCKS);
        b.push(HASH_XXH64);
        for sum in [self.sums.blocks, self.sums.sides, self.sums.index] {
            b.extend_from_slice(&sum.to_le_bytes());
        }
        put_bytes(&mut b, self.name.as_bytes());
        let len = u32::try_from(b.len()).unwrap_or(u32::MAX);
        b.extend_from_slice(&len.to_le_bytes());
        b.extend_from_slice(&self.version.to_le_bytes());
        b.extend_from_slice(&self.features.to_le_bytes());
        let crc = krishiv_common::checksum::crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        b.extend_from_slice(&MAGIC);
        out.extend_from_slice(&b);
        crc
    }

    /// Reads the footer from `end`, the last bytes of a file of `size` bytes. Returns it with its checksum.
    fn read(end: &[u8], size: u64) -> Result<(Self, u32), FormatError> {
        const WHAT: &str = "the footer";
        let damaged = |why: &str| FormatError::damaged(WHAT, why);
        let mut tail = end
            .len()
            .checked_sub(TAIL_BYTES)
            .and_then(|at| end.get(at..))
            .map(|t| Input::new(t, WHAT))
            .ok_or_else(|| damaged("the file is too short"))?;
        let (len, version, features) = (tail.u32()?, tail.u16()?, tail.u32()?);
        let crc = tail.u32()?;
        if tail.array()? != MAGIC {
            return Err(damaged("the file does not end like a data file"));
        }
        // The checksum comes before the version: a flipped bit is damage, never a newer build.
        let framed = usize::try_from(len)
            .ok()
            .and_then(|len| end.len().checked_sub(len.checked_add(TAIL_BYTES)?))
            .and_then(|at| end.get(at..end.len() - 4))
            .ok_or_else(|| damaged("its length does not fit"))?;
        check_crc(framed, WHAT)?;
        if !(MIN_VERSION..=CURRENT_VERSION).contains(&version) || features & !KNOWN_FEATURES != 0 {
            return Err(FormatError::Version { version, features });
        }
        let mut input = Input::new(framed.get(..framed.len() - 14).unwrap_or_default(), WHAT);
        let index = (input.u64()?, input.u32()?);
        let (rows, deletes) = (input.u64()?, input.u64()?);
        let (cuts, largest_block) = (input.u32()?, input.u32()?);
        let (kind, hash) = (input.u8()?, input.u8()?);
        let sums = Sums {
            blocks: input.u32()?,
            sides: input.u32()?,
            index: input.u32()?,
        };
        let name =
            std::str::from_utf8(input.bytes()?).map_err(|_| damaged("its name is not text"))?;
        let footer = Self {
            name: Arc::from(name),
            sums,
            index,
            rows,
            deletes,
            cuts,
            largest_block,
            version,
            features,
        };
        input.end()?;
        if kind != ROW_BLOCKS || hash != HASH_XXH64 {
            return Err(damaged("it names an unknown kind of block or hash"));
        }
        let index_end = footer.index.0.checked_add(u64::from(footer.index.1));
        let footer_at = size.checked_sub(u64::from(len) + TAIL_BYTES as u64);
        if index_end.is_none() || index_end != footer_at {
            return Err(damaged("the index does not end where the footer starts"));
        }
        Ok((footer, crc))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn footer() -> Footer {
        Footer {
            name: Arc::from("g1-u/7"),
            sums: Sums {
                blocks: 5,
                sides: 6,
                index: 7,
            },
            index: (100, 20),
            rows: 7,
            deletes: 2,
            cuts: 1,
            largest_block: 99,
            version: CURRENT_VERSION,
            features: 0,
        }
    }

    fn read(bytes: &[u8]) -> Result<(Footer, u32), FormatError> {
        Footer::read(bytes, 120 + bytes.len() as u64)
    }

    #[test]
    fn a_footer_comes_back_and_damage_is_never_a_version() {
        let mut bytes = Vec::new();
        let crc = footer().put(&mut bytes);
        assert_eq!(read(&bytes).unwrap(), (footer(), crc));
        for i in 0..bytes.len() {
            for bit in 0..8 {
                let mut bad = bytes.clone();
                bad[i] ^= 1 << bit;
                assert!(
                    matches!(read(&bad), Err(FormatError::Damaged { .. })),
                    "byte {i} bit {bit}"
                );
            }
        }
    }

    #[test]
    fn a_newer_version_or_feature_is_named() {
        for newer in [
            Footer {
                version: CURRENT_VERSION + 1,
                ..footer()
            },
            Footer {
                features: 2,
                ..footer()
            },
        ] {
            let mut bytes = Vec::new();
            newer.put(&mut bytes);
            assert!(matches!(read(&bytes), Err(FormatError::Version { .. })));
        }
    }

    #[test]
    fn the_header_must_agree_with_the_footer() {
        let good = header();
        assert_eq!(good.len(), HEADER_BYTES);
        check_header(&good, &footer()).unwrap();
        assert!(
            check_header(
                &good,
                &Footer {
                    version: 1,
                    ..footer()
                }
            )
            .is_err()
        );
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 4;
            assert!(check_header(&bad, &footer()).is_err());
        }
    }
}

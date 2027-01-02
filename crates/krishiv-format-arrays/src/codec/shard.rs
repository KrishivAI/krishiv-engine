// SPDX-License-Identifier: Apache-2.0
//! `sharding_indexed`: a stored chunk that holds inner chunks and an index of
//! where each one is.

use std::ops::Range;

use krishiv_io::{FormatError, FormatResult};
use serde_json::{Map, Value};

use super::{CodecChain, big_endian, stage};
use crate::assemble::{ArrayBuilder, element_count};
use crate::dtype::ElementType;
use crate::elements::Elements;
use crate::error::{bad_chunk, bad_metadata, unsupported};
use crate::grid::{ChunkGrid, advance};
use crate::json;

/// An index entry of a chunk that is not stored: both numbers are this.
const MISSING: u64 = u64::MAX;
/// Bytes per index entry: the offset and the length.
const ENTRY: u64 = 16;
/// Most shards inside one another.
const MAX_DEPTH: usize = 4;

/// How a shard is cut into inner chunks.
#[derive(Debug, Clone)]
pub struct Sharding {
    grid: ChunkGrid,
    inner: CodecChain,
    index_big_endian: bool,
    index_checksum: bool,
    index_at_start: bool,
}

/// Where the inner chunks of one shard are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardIndex {
    counts: Vec<u64>,
    chunks: Vec<Option<Range<u64>>>,
}

impl ShardIndex {
    /// Inner chunks along each dimension.
    #[must_use]
    pub fn counts(&self) -> &[u64] {
        &self.counts
    }

    /// The bytes of the shard that hold the inner chunk at `index`; `None`
    /// when it is not stored, or outside the shard.
    #[must_use]
    pub fn chunk(&self, index: &[u64]) -> Option<Range<u64>> {
        if index.len() != self.counts.len() {
            return None;
        }
        let mut place = 0_u64;
        for (i, n) in index.iter().zip(&self.counts) {
            if i >= n {
                return None;
            }
            place = place.checked_mul(*n)?.checked_add(*i)?;
        }
        self.chunks.get(usize::try_from(place).ok()?)?.clone()
    }
}

impl Sharding {
    /// The configuration of the codec, for shards of `shape`.
    pub(super) fn from_v3(
        config: &Map<String, Value>,
        element: &ElementType,
        fill: &[u8],
        shape: &[u64],
        depth: usize,
    ) -> FormatResult<Self> {
        if depth >= MAX_DEPTH {
            return Err(unsupported(format!(
                "Zarr shards nested deeper than {MAX_DEPTH}"
            )));
        }
        let inner_shape = json::lengths("chunk_shape", json::member(config, "chunk_shape")?)?;
        let grid = ChunkGrid::new(shape.to_vec(), inner_shape)?;
        let mut pairs = shape.iter().zip(grid.chunk_shape());
        if !pairs.all(|(n, inner)| n.is_multiple_of(*inner)) {
            return Err(bad_metadata("a Zarr shard is not a whole number of chunks"));
        }
        let codecs = json::member(config, "codecs")?;
        let inner = CodecChain::from_v3_at(codecs, element, fill, grid.chunk_shape(), depth + 1)?;
        let index_at_start = match config.get("index_location").map(Value::as_str) {
            None | Some(Some("end")) => false,
            Some(Some("start")) => true,
            Some(_) => return Err(bad_metadata("invalid Zarr `index_location`")),
        };
        let index_codecs = json::member(config, "index_codecs")?.as_array();
        let mut index_codecs = index_codecs.map(Vec::as_slice).unwrap_or_default().iter();
        let refused = || unsupported("Zarr shard index codecs other than `bytes` and `crc32c`");
        let first = index_codecs.next().ok_or_else(refused)?;
        let (name, bytes) = json::named("index_codecs", first)?;
        if name != "bytes" {
            return Err(refused());
        }
        let index_checksum = match index_codecs.next() {
            None => false,
            Some(codec) if json::named("index_codecs", codec)?.0 == "crc32c" => true,
            Some(_) => return Err(refused()),
        };
        if index_codecs.next().is_some() {
            return Err(refused());
        }
        Ok(Self {
            index_big_endian: big_endian(&bytes, true)?,
            grid,
            inner,
            index_checksum,
            index_at_start,
        })
    }

    /// The shape of the inner chunks.
    #[must_use]
    pub fn chunk_shape(&self) -> &[u64] {
        self.grid.chunk_shape()
    }

    /// The codecs of the inner chunks.
    #[must_use]
    pub fn codecs(&self) -> &CodecChain {
        &self.inner
    }

    /// The bytes of the index in a shard of `shard_len` bytes.
    ///
    /// # Errors
    /// The shard is shorter than its index.
    pub fn index_range(&self, shard_len: u64) -> FormatResult<Range<u64>> {
        let checksum = if self.index_checksum { 4 } else { 0 };
        let chunks = (self.grid.counts().iter()).try_fold(1_u64, |n, c| n.checked_mul(*c));
        let start = chunks
            .and_then(|n| n.checked_mul(ENTRY)?.checked_add(checksum))
            .and_then(|len| Some((len, shard_len.checked_sub(len)?)));
        match start {
            Some((len, _)) if self.index_at_start => Ok(0..len),
            Some((_, start)) => Ok(start..shard_len),
            None => Err(bad_chunk("a Zarr shard is shorter than its index")),
        }
    }

    /// Reads the index from `bytes`, the [`Self::index_range`] of a shard of
    /// `shard_len` bytes.
    ///
    /// # Errors
    /// The index is damaged, or puts a chunk outside the shard or into the
    /// index.
    pub fn index(&self, bytes: &[u8], shard_len: u64) -> FormatResult<ShardIndex> {
        let bad = || bad_chunk("the index of a Zarr shard is damaged");
        let range = self.index_range(shard_len)?;
        if u64::try_from(bytes.len()).ok() != Some(range.end - range.start) {
            return Err(bad());
        }
        let entries = if self.index_checksum {
            stage::checked(bytes)?
        } else {
            bytes
        };
        let number = |b: &[u8; 8]| {
            if self.index_big_endian {
                u64::from_be_bytes(*b)
            } else {
                u64::from_le_bytes(*b)
            }
        };
        let (numbers, _) = entries.as_chunks::<8>();
        let (pairs, _) = numbers.as_chunks::<2>();
        let chunks = pairs.iter().map(|[offset, len]| {
            let (offset, len) = (number(offset), number(len));
            if offset == MISSING && len == MISSING {
                return Ok(None);
            }
            // One half of the missing mark alone ends past any shard.
            let end = offset.checked_add(len).filter(|end| *end <= shard_len);
            let end = end.ok_or_else(bad)?;
            if len > 0 && offset < range.end && end > range.start {
                return Err(bad());
            }
            Ok(Some(offset..end))
        });
        Ok(ShardIndex {
            chunks: chunks.collect::<FormatResult<_>>()?,
            counts: self.grid.counts(),
        })
    }

    /// The fill value that an array of this shard needs when `missing` of its
    /// chunks are not stored. A value of any length is left out when no element
    /// takes it: a copy for each of many small shards is more than they decode
    /// to, and no limit counts it.
    fn fill(&self, missing: usize) -> &[u8] {
        if missing == 0 && self.inner.element().size().is_none() {
            return &[];
        }
        self.inner.fill()
    }

    /// The elements of the whole shard `bytes` of `shape`.
    pub(super) fn decode(
        &self,
        bytes: &[u8],
        shape: &[usize],
        limit: usize,
        payload: usize,
    ) -> FormatResult<Elements> {
        let bad = || bad_chunk("a Zarr shard is damaged");
        let lengths = shape.iter().map(|n| u64::try_from(*n).unwrap_or(u64::MAX));
        if !lengths.eq(self.grid.shape().iter().copied()) {
            return Err(bad_chunk(
                "a Zarr shard does not have the shape of its grid",
            ));
        }
        let len = u64::try_from(bytes.len()).map_err(|_| bad())?;
        let slice = |range: Range<u64>| {
            let start = usize::try_from(range.start).ok()?;
            bytes.get(start..usize::try_from(range.end).ok()?)
        };
        let index = slice(self.index_range(len)?).ok_or_else(bad)?;
        let index = self.index(index, len)?;
        let inner_shape = self.chunk_shape();
        let part_shape: Vec<usize> = inner_shape
            .iter()
            .map(|n| usize::try_from(*n).ok())
            .collect::<Option<_>>()
            .ok_or_else(bad)?;
        let element = self.inner.element();
        let missing = index.chunks.iter().filter(|c| c.is_none()).count();
        let fill = self.fill(missing);
        let array = || ArrayBuilder::new(shape.to_vec(), element.size(), fill.to_vec());
        if index.chunks.is_empty() {
            return array()?.finish();
        }
        let too_large = || super::too_large("sharding_indexed", limit);
        // Values of any length may repeat one stored range: count what they add
        // up to, with the fill values of the missing chunks first.
        let mut left = payload;
        if element.size().is_none() {
            left = element_count(&part_shape)
                .and_then(|n| n.checked_mul(missing)?.checked_mul(fill.len()))
                .and_then(|filled| left.checked_sub(filled))
                .ok_or_else(too_large)?;
        }
        // `left` is for the payload only: a shape needs room of its own.
        let decode = |range: Range<u64>, left: usize| {
            let stored = slice(range).ok_or_else(bad)?;
            (self.inner.decode_with(stored, inner_shape, limit, left)).map_err(|e| match e {
                FormatError::ChunkTooLarge { .. } if element.size().is_none() => too_large(),
                other => other,
            })
        };
        let mut at = vec![0_u64; index.counts.len()];
        // One chunk as large as the shard is the shard. In any other shard a
        // chunk has at most half of the elements, so that all the arrays of
        // nested shards together take less than twice the outermost one.
        if part_shape == shape {
            return match index.chunk(&at) {
                Some(range) => decode(range, left),
                None => array()?.finish(),
            };
        }
        let mut out = array()?;
        loop {
            if let Some(range) = index.chunk(&at) {
                let part = decode(range, left)?;
                if let Elements::Variable { bytes, .. } = &part {
                    left = left.checked_sub(bytes.len()).ok_or_else(too_large)?;
                }
                let origin: Vec<usize> = (at.iter().zip(&part_shape))
                    .map(|(i, n)| usize::try_from(*i).ok()?.checked_mul(*n))
                    .collect::<Option<_>>()
                    .ok_or_else(bad)?;
                out.paste(&origin, &part_shape, &part)?;
            }
            if !advance(&mut at, &index.counts) {
                return out.finish();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use krishiv_io::FormatError;
    use serde_json::json;

    use super::super::CodecChain;
    use crate::dtype::ElementType;
    use crate::elements::Elements;

    fn chain(location: &str) -> CodecChain {
        let codecs = json!([{"name": "sharding_indexed", "configuration": {
            "chunk_shape": [2],
            "codecs": ["bytes"],
            "index_codecs": [{"name": "bytes", "configuration": {"endian": "little"}}, "crc32c"],
            "index_location": location,
        }}]);
        CodecChain::from_v3(&codecs, &ElementType::UInt8, &[9], &[6]).unwrap()
    }

    /// Three inner chunks, the second one missing; `base` is where data starts.
    fn index(base: u64) -> Vec<u8> {
        let numbers = [base + 2, 2, u64::MAX, u64::MAX, base, 2];
        let mut out: Vec<u8> = numbers.iter().flat_map(|n| n.to_le_bytes()).collect();
        out.extend(krishiv_common::checksum::crc32c(&out).to_le_bytes());
        out
    }

    #[test]
    fn whole_and_partial_reads() {
        let data = [5, 6, 1, 2];
        let want = Elements::Fixed(vec![1, 2, 9, 9, 5, 6]);
        let at_end = [&data[..], &index(0)].concat();
        let at_start = [&index(52)[..], &data].concat();
        assert_eq!(chain("end").decode(&at_end, &[6], 6).unwrap(), want);
        assert_eq!(chain("start").decode(&at_start, &[6], 6).unwrap(), want);

        let chain = chain("end");
        let sharding = chain.sharding().unwrap();
        assert_eq!(sharding.index_range(56).unwrap(), 4..56);
        let index = sharding.index(&index(0), 56).unwrap();
        assert_eq!(index.counts(), [3]);
        let chunks = [0, 1, 2, 3].map(|i| index.chunk(&[i]));
        assert_eq!(chunks, [Some(2..4), None, Some(0..2), None]);
        assert_eq!(
            sharding.codecs().decode(&[1, 2], &[2], 2).unwrap(),
            Elements::Fixed(vec![1, 2])
        );
    }

    #[test]
    fn earlier_values_do_not_shrink_the_shape_allowance() {
        let codecs = json!([{"name": "sharding_indexed", "configuration": {
            "chunk_shape": [2],
            "codecs": ["vlen-utf8"],
            "index_codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
        }}]);
        let c = CodecChain::from_v3(&codecs, &ElementType::String, &[], &[4]).unwrap();
        let vlen = |values: [&str; 2]| {
            let mut out = 2_u32.to_le_bytes().to_vec();
            for v in values {
                out.extend(u32::try_from(v.len()).unwrap().to_le_bytes());
                out.extend(v.as_bytes());
            }
            out
        };
        let (first, second) = (vlen(["abcdefabcdef", "ghijklghijkl"]), vlen(["", ""]));
        let mut shard = [&first[..], &second].concat();
        for n in [0, first.len(), first.len(), second.len()] {
            shard.extend(u64::try_from(n).unwrap().to_le_bytes());
        }
        let want = Elements::Variable {
            offsets: vec![0, 12, 24, 24, 24],
            bytes: b"abcdefabcdefghijklghijkl".to_vec(),
        };
        let limit = 4 * size_of::<usize>() + 24;
        assert_eq!(c.decode(&shard, &[4], limit).unwrap(), want);
        assert!(c.decode(&shard, &[4], limit - 1).is_err());
    }

    #[test]
    fn damaged_shards_are_errors() {
        let c = chain("end");
        let mut shard = [&[5, 6, 1, 2][..], &index(0)].concat();
        assert!(c.decode(&shard[1..], &[6], 6).is_err());
        assert!(c.decode(&[0; 10], &[6], 6).is_err());
        shard[4] ^= 1;
        assert!(c.decode(&shard, &[6], 6).is_err());
        // A chunk past the end of the shard, with a good checksum.
        assert!(c.decode(&index(60), &[6], 6).is_err());
        // Half of the missing mark, and a shape that is not the shard's.
        let sharding = c.sharding().unwrap();
        for half in [[u64::MAX, 0, 0, 2, 0, 2], [0, u64::MAX, 0, 2, 0, 2]] {
            let mut entries: Vec<u8> = half.iter().flat_map(|n| n.to_le_bytes()).collect();
            entries.extend(krishiv_common::checksum::crc32c(&entries).to_le_bytes());
            assert!(sharding.index(&entries, 56).is_err(), "{half:?}");
        }
        let shard = [&[5, 6, 1, 2][..], &index(0)].concat();
        assert!(c.decode(&shard, &[4], 6).is_err());
    }

    #[test]
    fn deep_nesting_is_refused() {
        let mut codecs = json!(["bytes"]);
        for depth in 1..=5 {
            codecs = json!([{"name": "sharding_indexed", "configuration": {
                "chunk_shape": [2],
                "codecs": codecs,
                "index_codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            }}]);
            let chain = CodecChain::from_v3(&codecs, &ElementType::UInt8, &[0], &[2]);
            assert_eq!(chain.is_ok(), depth <= 4, "{depth}");
        }
    }

    /// Four shards inside one another, each as large as its only chunk.
    fn nested(leaf: &str, element: &ElementType, fill: &[u8], len: u64) -> CodecChain {
        let mut codecs = json!([leaf]);
        for _ in 0..4 {
            codecs = json!([{"name": "sharding_indexed", "configuration": {
                "chunk_shape": [len],
                "codecs": codecs,
                "index_codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            }}]);
        }
        CodecChain::from_v3(&codecs, element, fill, &[len]).unwrap()
    }

    /// `chunk` behind the indexes of `depth` shards with one chunk each.
    fn wrap(mut chunk: Vec<u8>, depth: usize) -> Vec<u8> {
        for _ in 0..depth {
            let len = chunk.len() as u64;
            chunk.extend([0_u64.to_le_bytes(), len.to_le_bytes()].as_flattened());
        }
        chunk
    }

    #[test]
    fn shards_of_one_chunk_hold_no_array_of_their_own() {
        let c = nested("vlen-utf8", &ElementType::String, b"z", 2);
        let stored = [2, 0, 0, 0, 1, 0, 0, 0, b'a', 0, 0, 0, 0].to_vec();
        let want = Elements::Variable {
            offsets: vec![0, 1, 1],
            bytes: b"a".to_vec(),
        };
        let limit = 2 * size_of::<usize>() + 2;
        assert_eq!(c.decode(&wrap(stored, 4), &[2], limit).unwrap(), want);
        // The innermost chunk is missing.
        let want = Elements::Variable {
            offsets: vec![0, 1, 2],
            bytes: b"zz".to_vec(),
        };
        assert_eq!(
            c.decode(&wrap(vec![255; 16], 3), &[2], limit).unwrap(),
            want
        );

        // No memory holds an array of this shape: the damaged chunk is
        // reported because no shard makes one first.
        for (leaf, element, fill, len, word) in [
            (
                "vlen-utf8",
                ElementType::String,
                &b""[..],
                usize::MAX / size_of::<usize>(),
                "variable-length",
            ),
            (
                "bytes",
                ElementType::UInt8,
                &[0],
                usize::MAX,
                "bytes of values",
            ),
        ] {
            let len = len as u64;
            let c = nested(leaf, &element, fill, len);
            let e = c.decode(&wrap(vec![0; 4], 4), &[len], usize::MAX);
            let e = e.unwrap_err().to_string();
            assert!(e.contains(word), "{e}");
        }
    }

    /// Two halves, one missing and one with nothing but a missing chunk: 48
    /// bytes for any number of empty strings. Their offsets count.
    #[test]
    fn offsets_count_toward_the_limit() {
        let index = json!([{"name": "bytes", "configuration": {"endian": "little"}}]);
        let shards = |len: u64| {
            let codecs = json!([{"name": "sharding_indexed", "configuration": {
                "chunk_shape": [len / 2],
                "codecs": [{"name": "sharding_indexed", "configuration": {
                    "chunk_shape": [len / 2],
                    "codecs": ["vlen-utf8"],
                    "index_codecs": index,
                }}],
                "index_codecs": index,
            }}]);
            CodecChain::from_v3(&codecs, &ElementType::String, b"", &[len]).unwrap()
        };
        let mut shard = vec![255; 16];
        for n in [0, 16, u64::MAX, u64::MAX] {
            shard.extend(n.to_le_bytes());
        }
        assert_eq!(shard.len(), 48);
        // Twice the limit, whatever the size of an offset.
        let len = (1_u64 << 29) / size_of::<usize>() as u64;
        let e = shards(len).decode(&shard, &[len], 1 << 28);
        assert!(matches!(e, Err(FormatError::ChunkTooLarge { .. })), "{e:?}");
        let table = size_of::<[usize; 8]>();
        assert!(shards(8).decode(&shard, &[8], table - 1).is_err());
        let want = Elements::Variable {
            offsets: vec![0; 9],
            bytes: Vec::new(),
        };
        assert_eq!(shards(8).decode(&shard, &[8], table).unwrap(), want);
    }

    /// Two halves that share one shard of a missing chunk: offsets and fill
    /// values have one limit together, not one each.
    #[test]
    fn offsets_and_values_share_the_limit() {
        let index = json!([{"name": "bytes", "configuration": {"endian": "little"}}]);
        let codecs = json!([{"name": "sharding_indexed", "configuration": {
            "chunk_shape": [4],
            "codecs": [{"name": "sharding_indexed", "configuration": {
                "chunk_shape": [4],
                "codecs": ["vlen-utf8"],
                "index_codecs": index,
            }}],
            "index_codecs": index,
        }}]);
        let c = CodecChain::from_v3(&codecs, &ElementType::String, b"12345678", &[8]).unwrap();
        let mut shard = vec![255; 16];
        for n in [0_u64, 16, 0, 16] {
            shard.extend(n.to_le_bytes());
        }
        let limit = size_of::<[usize; 8]>() + 64;
        for e in [
            c.decode(&shard, &[8], limit - 1),
            c.missing(&[8], limit - 1),
        ] {
            assert!(matches!(e, Err(FormatError::ChunkTooLarge { .. })), "{e:?}");
        }
        let want = Elements::Variable {
            offsets: (0..=8).map(|i| 8 * i).collect(),
            bytes: b"12345678".repeat(8),
        };
        assert_eq!(c.decode(&shard, &[8], limit).unwrap(), want);
        assert_eq!(c.missing(&[8], limit).unwrap(), want);
    }

    /// Only an array with a missing chunk takes a copy of the fill value, whose
    /// bytes then count toward the limit.
    #[test]
    fn whole_shards_do_not_copy_the_fill_value() {
        let index = json!([{"name": "bytes", "configuration": {"endian": "little"}}]);
        let codecs = json!([{"name": "sharding_indexed", "configuration": {
            "chunk_shape": [2],
            "codecs": [{"name": "sharding_indexed", "configuration": {
                "chunk_shape": [1],
                "codecs": ["vlen-utf8"],
                "index_codecs": index,
            }}],
            "index_codecs": index,
        }}]);
        let fill = vec![b'z'; 1 << 20];
        let c = CodecChain::from_v3(&codecs, &ElementType::String, &fill, &[6]).unwrap();
        let outer = c.sharding().unwrap();
        for sharding in [outer, outer.codecs().sharding().unwrap()] {
            assert!(sharding.fill(0).is_empty());
            assert_eq!(sharding.fill(1), fill);
        }
        // An element of a fixed size always has its fill value.
        assert_eq!(chain("end").sharding().unwrap().fill(0), [9]);

        // Three shards, each twice the same chunk of one empty string.
        let mut shard = [1_u32.to_le_bytes(), [0; 4]].concat();
        for n in [0_u64, 8, 0, 8] {
            shard.extend(n.to_le_bytes());
        }
        let len = shard.len() as u64;
        for n in [0, len, 0, len, 0, len] {
            shard.extend(n.to_le_bytes());
        }
        let want = Elements::Variable {
            offsets: vec![0; 7],
            bytes: Vec::new(),
        };
        let limit = size_of::<[usize; 6]>();
        assert_eq!(c.decode(&shard, &[6], limit).unwrap(), want);
    }

    #[test]
    fn missing_chunks_count_toward_the_limit() {
        let codecs = json!([{"name": "sharding_indexed", "configuration": {
            "chunk_shape": [2],
            "codecs": ["vlen-utf8"],
            "index_codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
        }}]);
        let c = CodecChain::from_v3(&codecs, &ElementType::String, b"zz", &[6]).unwrap();
        // One stored chunk of two 20-byte values, used twice around a missing one.
        let value = [&20_u32.to_le_bytes()[..], &b"0123456789".repeat(2)].concat();
        let mut shard = [&2_u32.to_le_bytes()[..], &value, &value].concat();
        let len = shard.len() as u64;
        for n in [0, len, u64::MAX, u64::MAX, 0, len] {
            shard.extend(n.to_le_bytes());
        }
        let limit = 6 * size_of::<usize>() + 84;
        let Elements::Variable { offsets, bytes } = c.decode(&shard, &[6], limit).unwrap() else {
            panic!("not variable");
        };
        assert_eq!(offsets, [0, 20, 40, 42, 44, 64, 84]);
        assert_eq!(&bytes[40..44], b"zzzz");
        // The 80 stored bytes fit; the 4 bytes of fill values do not.
        let error = c.decode(&shard, &[6], limit - 1).unwrap_err().to_string();
        assert!(error.contains("sharding_indexed"), "{error}");
    }
}

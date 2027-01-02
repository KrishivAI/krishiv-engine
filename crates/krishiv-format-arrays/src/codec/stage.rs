// SPDX-License-Identifier: Apache-2.0
//! The codecs that turn bytes into bytes: compressors, checksums, and the
//! `shuffle` and `delta` filters of V2.

use krishiv_common::checksum::crc32c;
use krishiv_io::FormatResult;
use serde_json::{Map, Value};

use crate::dtype::ElementType;
use crate::error::{bad_chunk, bad_metadata, printable};
use crate::error::{too_large, unsupported};
use crate::json;
use crate::{blosc, bounded};

/// One bytes-to-bytes codec. The compressors take no settings: their frames
/// say all that decoding needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Stage {
    Gzip,
    Zlib,
    Bz2,
    Zstd,
    Lz4,
    Blosc,
    /// A CRC-32C after the bytes, little-endian.
    Crc32c,
    /// Byte `b` of every element together; the element size.
    Shuffle(usize),
    /// Every value less the one before it.
    Delta {
        kind: DeltaKind,
        big_endian: bool,
    },
}

/// The arithmetic of a `delta`. Signed and unsigned integers wrap alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeltaKind {
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
}

impl Stage {
    /// The V3 codec `name`.
    pub(super) fn from_v3(name: &str) -> FormatResult<Self> {
        Ok(match name {
            "gzip" => Self::Gzip,
            "zstd" => Self::Zstd,
            "blosc" => Self::Blosc,
            "crc32c" => Self::Crc32c,
            other => {
                return Err(unsupported(format!(
                    "the Zarr codec `{}`",
                    printable(other)
                )));
            }
        })
    }

    /// A V2 compressor or filter, named by its `id`.
    pub(crate) fn from_v2(config: &Map<String, Value>) -> FormatResult<Self> {
        let id = json::member(config, "id")?.as_str().unwrap_or_default();
        Ok(match id {
            "gzip" => Self::Gzip,
            "zlib" => Self::Zlib,
            "bz2" => Self::Bz2,
            "zstd" => Self::Zstd,
            "lz4" => Self::Lz4,
            "blosc" => Self::Blosc,
            "shuffle" => {
                let size = config.get("elementsize").map_or(Some(4), Value::as_u64);
                let size = size
                    .and_then(|n| usize::try_from(n).ok())
                    .filter(|n| *n > 0);
                Self::Shuffle(size.ok_or_else(|| bad_metadata("invalid Zarr `shuffle` filter"))?)
            }
            "delta" => delta(config)?,
            other => {
                return Err(unsupported(format!(
                    "the Zarr V2 codec `{}`",
                    printable(other)
                )));
            }
        })
    }

    /// The bytes that `src` encodes, at most `cap`.
    pub(super) fn decode(&self, src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
        match self {
            Self::Gzip => bounded::gzip(src, cap),
            Self::Zlib => bounded::zlib(src, cap),
            Self::Bz2 => bounded::bz2(src, cap),
            Self::Zstd => bounded::zstd(src, cap),
            Self::Lz4 => bounded::lz4(src, cap),
            Self::Blosc => blosc::decode(src, cap),
            // Before the copy: a stored chunk can have any length.
            Self::Crc32c if src.len().saturating_sub(4) > cap => Err(too_large("crc32c", cap)),
            Self::Crc32c => Ok(checked(src)?.to_vec()),
            Self::Shuffle(_) | Self::Delta { .. } if src.len() > cap => {
                Err(too_large("filter", cap))
            }
            Self::Shuffle(size) => {
                if !src.len().is_multiple_of(*size) {
                    return Err(bad_chunk("a shuffled Zarr chunk ends inside an element"));
                }
                let mut out = vec![0; src.len()];
                blosc::unshuffle(src, *size, &mut out);
                Ok(out)
            }
            Self::Delta { kind, big_endian } => undelta(src, *kind, *big_endian),
        }
    }
}

/// `src` without the CRC-32C at its end, which must match.
pub(super) fn checked(src: &[u8]) -> FormatResult<&[u8]> {
    let (bytes, sum) = src
        .split_last_chunk::<4>()
        .ok_or_else(|| bad_chunk("a Zarr chunk is too short for its checksum"))?;
    if crc32c(bytes) != u32::from_le_bytes(*sum) {
        return Err(bad_chunk("the CRC-32C of a Zarr chunk does not match"));
    }
    Ok(bytes)
}

/// The `delta` filter: one type, stored as itself.
fn delta(config: &Map<String, Value>) -> FormatResult<Stage> {
    let dtype = json::member(config, "dtype")?.as_str().unwrap_or_default();
    let stored = config.get("astype").filter(|s| !s.is_null());
    let refused = || {
        unsupported(format!(
            "the Zarr `delta` filter over `{}`",
            printable(dtype)
        ))
    };
    if stored.is_some_and(|s| s.as_str() != Some(dtype)) {
        return Err(refused());
    }
    let (element, big_endian) = ElementType::from_numpy(dtype)?.ok_or_else(refused)?;
    let kind = match element {
        ElementType::Int8 | ElementType::UInt8 => DeltaKind::Int8,
        ElementType::Int16 | ElementType::UInt16 => DeltaKind::Int16,
        ElementType::Int32 | ElementType::UInt32 => DeltaKind::Int32,
        ElementType::Int64 | ElementType::UInt64 => DeltaKind::Int64,
        ElementType::Float32 => DeltaKind::Float32,
        ElementType::Float64 => DeltaKind::Float64,
        _ => return Err(refused()),
    };
    Ok(Stage::Delta { kind, big_endian })
}

/// The running sum of `src`.
fn undelta(src: &[u8], kind: DeltaKind, big_endian: bool) -> FormatResult<Vec<u8>> {
    macro_rules! sum {
        ($ty:ty, $add:expr) => {{
            let (values, rest) = src.as_chunks::<{ size_of::<$ty>() }>();
            if !rest.is_empty() {
                return Err(bad_chunk("a Zarr `delta` chunk ends inside a value"));
            }
            let mut out = Vec::with_capacity(src.len());
            let mut last: Option<$ty> = None;
            for v in values {
                let v = if big_endian {
                    <$ty>::from_be_bytes(*v)
                } else {
                    <$ty>::from_le_bytes(*v)
                };
                let v = last.map_or(v, |last| $add(last, v));
                last = Some(v);
                out.extend(if big_endian {
                    v.to_be_bytes()
                } else {
                    v.to_le_bytes()
                });
            }
            out
        }};
    }
    Ok(match kind {
        DeltaKind::Int8 => sum!(u8, u8::wrapping_add),
        DeltaKind::Int16 => sum!(u16, u16::wrapping_add),
        DeltaKind::Int32 => sum!(u32, u32::wrapping_add),
        DeltaKind::Int64 => sum!(u64, u64::wrapping_add),
        DeltaKind::Float32 => sum!(f32, |a: f32, b: f32| a + b),
        DeltaKind::Float64 => sum!(f64, |a: f64, b: f64| a + b),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::Stage;

    fn v2(config: &Value) -> krishiv_io::FormatResult<Stage> {
        Stage::from_v2(config.as_object().unwrap())
    }

    #[test]
    fn filters() {
        let s = v2(&json!({"id": "shuffle", "elementsize": 2})).unwrap();
        assert_eq!(s.decode(&[1, 3, 2, 4], 4).unwrap(), [1, 2, 3, 4]);
        assert!(s.decode(&[1, 3, 2], 4).is_err());
        assert!(s.decode(&[1, 3, 2, 4], 3).is_err());

        let d = v2(&json!({"id": "delta", "dtype": ">i2"})).unwrap();
        assert_eq!(
            d.decode(&[1, 0, 0, 1, 255, 255], 6).unwrap(),
            [1, 0, 1, 1, 1, 0]
        );
        let d = v2(&json!({"id": "delta", "dtype": "|u1", "astype": "|u1"})).unwrap();
        assert_eq!(d.decode(&[250, 10], 6).unwrap(), [250, 4]);
    }

    #[test]
    fn refused_codecs() {
        assert!(v2(&json!({"id": "pickle"})).is_err());
        assert!(v2(&json!({"id": "shuffle", "elementsize": 0})).is_err());
        assert!(v2(&json!({"id": "delta", "dtype": "<i4", "astype": "<i2"})).is_err());
        assert!(v2(&json!({"id": "delta", "dtype": "|O"})).is_err());
        assert!(Stage::from_v3("zlib").is_err());
    }

    #[test]
    fn checksums() {
        // The check value of CRC-32C.
        let mut chunk = b"123456789".to_vec();
        chunk.extend(0xe306_9283_u32.to_le_bytes());
        assert_eq!(Stage::Crc32c.decode(&chunk, 100).unwrap(), b"123456789");
        assert!(Stage::Crc32c.decode(&chunk, 8).is_err());
        chunk[0] ^= 1;
        assert!(Stage::Crc32c.decode(&chunk, 100).is_err());
        assert!(Stage::Crc32c.decode(&[1], 100).is_err());
    }
}

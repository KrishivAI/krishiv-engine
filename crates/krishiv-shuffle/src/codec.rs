// SPDX-License-Identifier: Apache-2.0
//! The compression of frame bodies (P5-T010 §4.1): byte 7 of a frame's header names the codec, and a compressed body
//! starts with its uncompressed length (`u32`), which is checked before anything is allocated.
//!
//! A body that would not get smaller by [`MIN_SAVING_PERCENT`] is kept as it is.

use std::cell::RefCell;

use arrow_array::RecordBatch;

use crate::frame::{FrameError, body_batch};

/// A body without compression.
pub const NONE: u8 = 0;
/// A body that is one LZ4 block.
pub const LZ4: u8 = 1;
/// A body that is one ZSTD frame.
pub const ZSTD: u8 = 2;

/// What compression must save for a body to be kept compressed.
pub const MIN_SAVING_PERCENT: usize = 10;

/// The longest body a reader takes, before and after decompression.
const MAX_BODY: usize = 256 << 20;

/// How a writer compresses the bodies of its frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Codec {
    /// Not at all.
    #[default]
    None,
    /// LZ4 block format.
    Lz4,
    /// ZSTD at this level.
    Zstd(i32),
}

impl Codec {
    /// Its number in a frame's header.
    #[must_use]
    pub fn code(self) -> u8 {
        match self {
            Self::None => NONE,
            Self::Lz4 => LZ4,
            Self::Zstd(_) => ZSTD,
        }
    }
}

impl std::str::FromStr for Codec {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text.split_once(':') {
            None if text == "none" => Ok(Self::None),
            None if text == "lz4" => Ok(Self::Lz4),
            Some(("zstd", level)) => level.parse().map(Self::Zstd).map_err(|e| e.to_string()),
            _ => Err(format!("{text:?} is not none, lz4 or zstd:LEVEL")),
        }
    }
}

thread_local! {
    /// The ZSTD contexts of this thread; a new one for each frame would cost more than a small frame does.
    static PACK: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> = const { RefCell::new(None) };
    static UNPACK: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

fn body_error(e: impl std::fmt::Display) -> FrameError {
    FrameError::Body(e.to_string())
}

/// `body` compressed, whatever it saves; none without a codec.
///
/// # Errors
/// [`FrameError::Body`] when the codec fails or the body is too long for a reader.
pub fn pack(codec: Codec, body: &[u8]) -> Result<Option<Vec<u8>>, FrameError> {
    if codec == Codec::None {
        return Ok(None);
    }
    if body.len() > MAX_BODY {
        return Err(FrameError::Body(format!("a body of {} bytes", body.len())));
    }
    let length = u32::try_from(body.len()).map_err(body_error)?;
    let room = match codec {
        Codec::None => return Ok(None),
        Codec::Lz4 => lz4_flex::block::get_maximum_output_size(body.len()),
        Codec::Zstd(_) => zstd::zstd_safe::compress_bound(body.len()),
    };
    let mut out = vec![0_u8; 4 + room];
    out[..4].copy_from_slice(&length.to_le_bytes());
    let to = &mut out[4..];
    let packed = match codec {
        Codec::None => 0,
        Codec::Lz4 => lz4_flex::block::compress_into(body, to).map_err(body_error)?,
        Codec::Zstd(level) => PACK.with_borrow_mut(|slot| {
            let (_, context) = match slot {
                Some(kept) if kept.0 == level => kept,
                _ => slot.insert((
                    level,
                    zstd::bulk::Compressor::new(level).map_err(body_error)?,
                )),
            };
            context.compress_to_buffer(body, to).map_err(body_error)
        })?,
    };
    out.truncate(4 + packed);
    Ok(Some(out))
}

/// `body` compressed, or none when it is to be kept as it is.
///
/// # Errors
/// As [`pack`].
pub fn compress(codec: Codec, body: &[u8]) -> Result<Option<Vec<u8>>, FrameError> {
    let packed = pack(codec, body)?;
    Ok(packed.filter(|p| p.len() * 100 <= body.len() * (100 - MIN_SAVING_PERCENT)))
}

/// The body that `packed` was made from.
///
/// # Errors
/// [`FrameError::Compression`] for a codec this reader does not know, [`FrameError::Body`] for a damaged body.
pub fn unpack(compression: u8, packed: &[u8]) -> Result<Vec<u8>, FrameError> {
    let (length, packed) = packed
        .split_first_chunk::<4>()
        .ok_or(FrameError::Truncated(packed.len()))?;
    let length = u32::from_le_bytes(*length) as usize;
    if length > MAX_BODY {
        return Err(FrameError::Body(format!("a body of {length} bytes")));
    }
    let mut out = vec![0_u8; length];
    let got = match compression {
        LZ4 => lz4_flex::block::decompress_into(packed, &mut out).map_err(body_error)?,
        ZSTD => UNPACK.with_borrow_mut(|slot| {
            let context = match slot {
                Some(kept) => kept,
                None => slot.insert(zstd::bulk::Decompressor::new().map_err(body_error)?),
            };
            context
                .decompress_to_buffer(packed, out.as_mut_slice())
                .map_err(body_error)
        })?,
        other => return Err(FrameError::Compression(other)),
    };
    if got != length {
        return Err(FrameError::Body(format!("{got} bytes of {length}")));
    }
    Ok(out)
}

/// The rows of a `Data` body as it is kept.
///
/// # Errors
/// As [`unpack`], and [`FrameError::Body`] when the body is not one batch.
pub fn rows(compression: u8, body: &[u8]) -> Result<RecordBatch, FrameError> {
    if compression == NONE {
        return body_batch(body);
    }
    body_batch(&unpack(compression, body)?)
}

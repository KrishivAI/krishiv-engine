// SPDX-License-Identifier: Apache-2.0
//! The codecs of a message's payload.

use std::io::{Read as _, Write as _};

use bytes::Bytes;

use crate::error::PulsarError;
use crate::proto::CompressionType;

/// The largest payload that is unpacked. The size comes from the message, so it needs a bound.
pub(crate) const LARGEST: usize = 256 * 1024 * 1024;

const DAMAGED: PulsarError = PulsarError::Protocol("a message's compressed payload is damaged");

/// The codec with the number `codec` in a message.
pub(crate) fn codec(codec: i32) -> Result<CompressionType, PulsarError> {
    CompressionType::try_from(codec)
        .map_err(|_| PulsarError::Protocol("a message has a compression codec that is not known"))
}

/// Unpacks `payload`, which has `size` bytes after that.
pub(crate) fn decompress(
    codec: CompressionType,
    payload: Bytes,
    size: u32,
) -> Result<Bytes, PulsarError> {
    if codec == CompressionType::None {
        return Ok(payload);
    }
    let size = usize::try_from(size)
        .ok()
        .filter(|size| *size <= LARGEST)
        .ok_or(PulsarError::Protocol(
            "a message is larger than 256 MiB without its compression",
        ))?;
    let out = match codec {
        CompressionType::None => return Ok(payload),
        CompressionType::Lz4 => lz4_flex::block::decompress(&payload, size).map_err(|_| DAMAGED)?,
        CompressionType::Zlib => read(flate2::read::ZlibDecoder::new(&payload[..]), size)?,
        CompressionType::Zstd => {
            let decoder = zstd::stream::read::Decoder::new(&payload[..]).map_err(|_| DAMAGED)?;
            read(decoder, size)?
        }
        CompressionType::Snappy => {
            if snap::raw::decompress_len(&payload).map_err(|_| DAMAGED)? != size {
                return Err(DAMAGED);
            }
            snap::raw::Decoder::new()
                .decompress_vec(&payload)
                .map_err(|_| DAMAGED)?
        }
    };
    if out.len() == size {
        Ok(Bytes::from(out))
    } else {
        Err(DAMAGED)
    }
}

/// At most one byte more than `size`, so that a payload that is too long shows.
fn read(from: impl std::io::Read, size: usize) -> Result<Vec<u8>, PulsarError> {
    let limit = u64::try_from(size).unwrap_or(u64::MAX).saturating_add(1);
    let mut out = Vec::new();
    from.take(limit)
        .read_to_end(&mut out)
        .map_err(|_| DAMAGED)?;
    Ok(out)
}

/// Packs `payload`.
pub(crate) fn compress(codec: CompressionType, payload: Bytes) -> Result<Bytes, PulsarError> {
    fn failed(e: impl std::fmt::Display) -> PulsarError {
        PulsarError::Client {
            reason: "a payload could not be compressed",
            detail: e.to_string(),
        }
    }
    Ok(Bytes::from(match codec {
        CompressionType::None => return Ok(payload),
        CompressionType::Lz4 => lz4_flex::block::compress(&payload),
        CompressionType::Zlib => {
            let level = flate2::Compression::default();
            let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), level);
            encoder.write_all(&payload).map_err(failed)?;
            encoder.finish().map_err(failed)?
        }
        CompressionType::Zstd => {
            zstd::bulk::compress(&payload, zstd::DEFAULT_COMPRESSION_LEVEL).map_err(failed)?
        }
        CompressionType::Snappy => snap::raw::Encoder::new()
            .compress_vec(&payload)
            .map_err(failed)?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [CompressionType; 5] = [
        CompressionType::None,
        CompressionType::Lz4,
        CompressionType::Zlib,
        CompressionType::Zstd,
        CompressionType::Snappy,
    ];

    #[test]
    fn every_codec_goes_there_and_back() {
        let text = Bytes::from(b"a payload that repeats ".repeat(50));
        for codec in ALL {
            for payload in [text.clone(), Bytes::new()] {
                let size = u32::try_from(payload.len()).unwrap();
                let packed = compress(codec, payload.clone()).unwrap();
                assert_eq!(
                    decompress(codec, packed, size).unwrap(),
                    payload,
                    "{codec:?}"
                );
            }
        }
    }

    #[test]
    fn a_wrong_size_or_damaged_bytes_are_errors() {
        let payload = Bytes::from(b"a payload that repeats ".repeat(50));
        let size = u32::try_from(payload.len()).unwrap();
        for codec in &ALL[1..] {
            let packed = compress(*codec, payload.clone()).unwrap();
            assert!(
                decompress(*codec, packed.clone(), size - 1).is_err(),
                "{codec:?}"
            );
            assert!(decompress(*codec, packed, size + 1).is_err(), "{codec:?}");
            let junk = Bytes::from_static(&[0xff; 9]);
            assert!(decompress(*codec, junk, size).is_err(), "{codec:?}");
            assert!(decompress(*codec, Bytes::new(), u32::MAX).is_err());
        }
        assert!(codec(9).is_err());
    }
}

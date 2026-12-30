// SPDX-License-Identifier: Apache-2.0
//! Decompressors that stop at a size limit, so a small damaged or hostile
//! chunk cannot fill the memory.

use std::io::{ErrorKind, Read};

use krishiv_io::FormatResult;

use crate::error::{bad_chunk, too_large};

/// Everything `reader` gives, at most `cap` bytes. Never reserves more than
/// `cap`.
fn read(codec: &str, mut reader: impl Read, cap: usize) -> FormatResult<Vec<u8>> {
    let mut out = Vec::new();
    let mut buffer = [0; 8 * 1024];
    loop {
        let n = match reader.read(&mut buffer) {
            Ok(0) => return Ok(out),
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(bad_chunk(format!("a {codec} chunk is damaged: {e}"))),
        };
        if n > cap - out.len() {
            return Err(too_large(codec, cap));
        }
        if n > out.capacity() - out.len() {
            let grown = out.len().saturating_mul(2).max(out.len() + n).min(cap);
            out.reserve_exact(grown - out.len());
        }
        out.extend_from_slice(buffer.get(..n).unwrap_or_default());
    }
}

#[cfg(feature = "zarr")]
pub(crate) fn gzip(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    read("gzip", flate2::read::MultiGzDecoder::new(src), cap)
}

pub(crate) fn zlib(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let mut decoder = flate2::read::ZlibDecoder::new(src);
    let out = read("zlib", &mut decoder, cap)?;
    if u64::try_from(src.len()).ok() != Some(decoder.total_in()) {
        return Err(bad_chunk("a zlib chunk has bytes after its stream"));
    }
    Ok(out)
}

pub(crate) fn bz2(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    read("bz2", bzip2::read::MultiBzDecoder::new(src), cap)
}

pub(crate) fn zstd(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let damaged = |e| bad_chunk(format!("a zstd chunk is damaged: {e}"));
    let mut decoder = zstd::stream::read::Decoder::with_buffer(src).map_err(damaged)?;
    // A frame names the window it needs. Streaming writers use several MiB for
    // small chunks too, so 8 MiB (RFC 8878) is always allowed; libzstd's own
    // limit of 128 MiB only for chunks that large.
    let window = cap.checked_next_power_of_two().map_or(27, usize::ilog2);
    decoder
        .window_log_max(window.clamp(23, 27))
        .map_err(damaged)?;
    read("zstd", decoder, cap)
}

/// `numcodecs.lz4`: the decoded size as a little-endian `u32`, then one block.
#[cfg(feature = "zarr")]
pub(crate) fn lz4(src: &[u8], cap: usize) -> FormatResult<Vec<u8>> {
    let bad = || bad_chunk("an lz4 chunk is damaged");
    let (size, block) = src.split_first_chunk::<4>().ok_or_else(bad)?;
    let size = usize::try_from(u32::from_le_bytes(*size)).map_err(|_| bad())?;
    if size > cap {
        return Err(too_large("lz4", cap));
    }
    // One input byte makes at most 255 output bytes.
    if size / 255 > block.len() {
        return Err(bad());
    }
    let mut out = vec![0; size];
    match lz4_flex::block::decompress_into(block, &mut out) {
        Ok(n) if n == size => Ok(out),
        _ => Err(bad()),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    #[test]
    fn limits_hold() {
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        z.write_all(&[7; 1000]).unwrap();
        let z = z.finish().unwrap();
        assert_eq!(super::zlib(&z, 1000).unwrap(), [7; 1000]);
        assert!(super::zlib(&z, 999).is_err());
        assert!(super::zlib(&[&z[..], &[0]].concat(), 1000).is_err());
    }

    #[cfg(feature = "zarr")]
    #[test]
    fn lz4_limits_hold() {
        let mut l = 1000_u32.to_le_bytes().to_vec();
        l.extend(lz4_flex::block::compress(&[7; 1000]));
        assert_eq!(super::lz4(&l, 1000).unwrap(), [7; 1000]);
        assert!(super::lz4(&l, 999).is_err());
        assert!(super::lz4(&[255, 255, 255, 255, 0], usize::MAX).is_err());
    }
}

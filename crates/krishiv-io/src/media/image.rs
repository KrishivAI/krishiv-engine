// SPDX-License-Identifier: Apache-2.0
//! The size, the format and the camera's notes of an image file, from its headers.

use super::bytes::{Chunks, array, be16, be32, from, le16, le32, positive, window};
use super::exif::{self, Exif};

/// What the headers of an image file say.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ImageInfo {
    /// `png`, `jpeg`, `gif`, `webp`, `bmp` or `tiff`.
    pub format: &'static str,
    /// The stored width in pixels, before any rotation.
    pub width: i32,
    /// The stored height in pixels, before any rotation.
    pub height: i32,
    /// Bits of one sample of one channel; of a palette's index for a palette image.
    pub bit_depth: Option<i32>,
    /// Whether the file has transparency.
    pub has_alpha: bool,
    /// The camera's notes; empty when the file has none.
    pub exif: Exif,
}

/// What the headers of an image file say; `None` for a file that is not an image of a known format, whose
/// headers are cut, or whose size is zero.
#[must_use]
pub fn image_info(file: &[u8]) -> Option<ImageInfo> {
    match file.get(..4)? {
        [0x89, b'P', b'N', b'G'] => png(file),
        [0xFF, 0xD8, 0xFF, _] => jpeg(file),
        b"GIF8" => gif(file),
        b"RIFF" if file.get(8..12)? == b"WEBP" => webp(file),
        [b'B', b'M', ..] => bmp(file),
        b"II*\0" | b"MM\0*" => tiff(file),
        _ => None,
    }
}

fn info(
    format: &'static str,
    (width, height): (u32, u32),
    bit_depth: u32,
    has_alpha: bool,
    exif: Option<Exif>,
) -> Option<ImageInfo> {
    Some(ImageInfo {
        format,
        width: positive(width)?,
        height: positive(height)?,
        bit_depth: positive(bit_depth),
        has_alpha,
        exif: exif.unwrap_or_default(),
    })
}

fn png(file: &[u8]) -> Option<ImageInfo> {
    if file.get(4..16)? != b"\r\n\x1a\n\0\0\0\rIHDR" {
        return None;
    }
    let size = (be32(file, 16)?, be32(file, 20)?);
    let (depth, colour) = (*file.get(24)?, *file.get(25)?);
    let mut alpha = matches!(colour, 4 | 6);
    let mut camera = None;
    // Length, id, content and a checksum. A chunk takes 12 bytes at least, so the walk is linear in the file.
    let mut at = 33;
    while let (Some(len), Some(id)) = (be32(file, at), array::<4>(file, at + 4)) {
        let content = window(file, at + 8, u64::from(len));
        match &id {
            b"tRNS" => alpha = true,
            b"eXIf" => camera = exif::read(content).map(|(_, e)| e),
            b"IEND" => break,
            _ => {}
        }
        at += 12 + content.len();
    }
    info("png", size, u32::from(depth), alpha, camera)
}

fn jpeg(file: &[u8]) -> Option<ImageInfo> {
    let mut at = 2;
    let mut camera = None;
    loop {
        while *file.get(at)? != 0xFF {
            at += 1;
        }
        while *file.get(at)? == 0xFF {
            at += 1;
        }
        let marker = file[at];
        at += 1;
        match marker {
            // Stuffed bytes, TEM and restarts have no length.
            0x00 | 0x01 | 0xD0..=0xD8 => continue,
            // The end, or a scan before any frame.
            0xD9 | 0xDA => return None,
            _ => {}
        }
        let len = be16(file, at)?.max(2);
        let segment = window(file, at + 2, u64::from(len) - 2);
        match marker {
            0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF => {
                let size = (u32::from(be16(segment, 3)?), u32::from(be16(segment, 1)?));
                let depth = u32::from(*segment.first()?);
                return info("jpeg", size, depth, false, camera);
            }
            0xE1 if camera.is_none() => {
                camera = segment
                    .strip_prefix(b"Exif\0\0")
                    .and_then(exif::read)
                    .map(|(_, e)| e);
            }
            _ => {}
        }
        at += usize::from(len);
    }
}

fn gif(file: &[u8]) -> Option<ImageInfo> {
    if !matches!(file.get(4..6)?, b"7a" | b"9a") {
        return None;
    }
    let size = (u32::from(le16(file, 6)?), u32::from(le16(file, 8)?));
    let packed = *file.get(10)?;
    let table = |packed: u8| {
        if packed & 0x80 == 0 {
            0
        } else {
            3 << ((packed & 7) + 1)
        }
    };
    // The extensions before the first frame: a graphic control says whether that frame has a clear colour.
    let mut at = 13 + table(packed);
    let mut alpha = false;
    while file.get(at) == Some(&0x21) {
        if file.get(at + 1) == Some(&0xF9) {
            alpha = file.get(at + 3).is_some_and(|flags| flags & 1 == 1);
        }
        at += 2;
        while let Some(&len) = file.get(at) {
            at += 1 + usize::from(len);
            if len == 0 {
                break;
            }
        }
    }
    let depth = u32::from((packed >> 4) & 7) + 1;
    info("gif", size, depth, alpha, None)
}

fn webp(file: &[u8]) -> Option<ImageInfo> {
    let mut size = None;
    let mut alpha = false;
    let mut camera = None;
    let chunks = Chunks {
        bytes: from(file, 12),
        big_endian: false,
    };
    for (id, _, c) in chunks {
        match &id {
            b"VP8X" => {
                let flags = *c.first()?;
                let side = |at: usize| {
                    let b = array::<3>(c, at)?;
                    Some(u32::from_le_bytes([b[0], b[1], b[2], 0]) + 1)
                };
                alpha = flags & 0x10 != 0;
                size = Some((side(4)?, side(7)?));
                if flags & 0x08 == 0 {
                    break;
                }
            }
            b"VP8 " if size.is_none() => {
                if c.get(3..6)? != [0x9D, 0x01, 0x2A] {
                    return None;
                }
                let side = |at| Some(u32::from(le16(c, at)? & 0x3FFF));
                size = Some((side(6)?, side(8)?));
                break;
            }
            b"VP8L" if size.is_none() => {
                if c.first() != Some(&0x2F) {
                    return None;
                }
                let bits = le32(c, 1)?;
                size = Some(((bits & 0x3FFF) + 1, ((bits >> 14) & 0x3FFF) + 1));
                alpha = bits >> 28 & 1 == 1;
                break;
            }
            b"EXIF" => {
                // Some writers keep the JPEG segment's prefix.
                let block = c.strip_prefix(b"Exif\0\0").unwrap_or(c);
                camera = exif::read(block).map(|(_, e)| e);
                break;
            }
            _ => {}
        }
    }
    info("webp", size?, 8, alpha, camera)
}

fn bmp(file: &[u8]) -> Option<ImageInfo> {
    let header = le32(file, 14)?;
    // The oldest header (12 bytes) has 16-bit sides; the later ones 32-bit, with a negative height for rows
    // stored from the top.
    let (size, bits) = if header == 12 {
        let size = (u32::from(le16(file, 18)?), u32::from(le16(file, 20)?));
        (size, le16(file, 24)?)
    } else if (40..=124).contains(&header) {
        let height = i32::from_le_bytes(array(file, 22)?).unsigned_abs();
        ((le32(file, 18)?, height), le16(file, 28)?)
    } else {
        return None;
    };
    let alpha = header >= 56 && le32(file, 66)? != 0;
    let depth = match bits {
        1 | 4 | 8 => u32::from(bits),
        16 => 5,
        24 | 32 => 8,
        _ => return None,
    };
    info("bmp", size, depth, alpha, None)
}

fn tiff(file: &[u8]) -> Option<ImageInfo> {
    let (image, exif) = exif::read(file)?;
    info(
        "tiff",
        (image.width?, image.height?),
        image.bits,
        image.alpha,
        Some(exif),
    )
}

// SPDX-License-Identifier: Apache-2.0
//! Decoding one file into the fields of Spark's `ImageSchema`: rows of 8-bit samples, BGR or BGRA, with OpenCV's
//! `mode` codes. A file that does not decode within the limits is an invalid image, never an error.

use std::io::Cursor;

use image::{DynamicImage, ImageFormat, ImageReader, Limits};

/// One decoded image as Spark stores it.
#[derive(Debug)]
pub(super) struct Pixels {
    pub(super) height: i32,
    pub(super) width: i32,
    pub(super) channels: i32,
    pub(super) mode: i32,
    pub(super) data: Vec<u8>,
}

/// Bytes a decode may hold at its peak, per pixel: a 16-bit RGBA PNG takes 8 decoded and 4 converted, a progressive
/// JPEG 9 (`i16` coefficients of three components and the output). Measured on the worst files of each format.
pub(super) const PEAK_BYTES_PER_PIXEL: u64 = 12;

/// What [`probe`] found: the format (`None` for WBMP, which the `image` crate has no reader for) and the size.
pub(super) type Probed = (Option<ImageFormat>, u32, u32);

/// The format and size of a file, when it is an image of at most `max_pixels`.
pub(super) fn probe(file: &[u8], max_pixels: u64) -> Option<Probed> {
    let r = ImageReader::new(Cursor::new(file))
        .with_guessed_format()
        .ok()?;
    let (format, w, h) = match r.format() {
        Some(format) => {
            let (w, h) = r.into_dimensions().ok()?;
            (Some(format), w, h)
        }
        None => {
            let (w, h, _) = wbmp_header(file)?;
            (None, w, h)
        }
    };
    (u64::from(w) * u64::from(h) <= max_pixels).then_some((format, w, h))
}

/// A WBMP's width, height and where its rows start: type 0, fixed header 0, two multi-byte integers, and rows of
/// `ceil(width / 8)` bytes (Java's `WBMPImageReader`, which Spark decodes with, refuses anything else).
fn wbmp_header(file: &[u8]) -> Option<(u32, u32, usize)> {
    if file.get(..2)? != [0, 0] {
        return None;
    }
    let mut at = 2;
    let mut int = || -> Option<u32> {
        let mut v: u32 = 0;
        for _ in 0..5 {
            let b = *file.get(at)?;
            at += 1;
            v = v.checked_mul(128)?.checked_add(u32::from(b & 0x7f))?;
            if b & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    };
    let (w, h) = (int()?, int()?);
    let row = usize::try_from(w.div_ceil(8)).ok()?;
    let body = row.checked_mul(usize::try_from(h).ok()?)?;
    (w > 0 && h > 0 && file.len().checked_sub(at)? >= body).then_some((w, h, at))
}

/// One BGR pixel per bit: a set bit is white, as the JDK's reader gives it.
fn wbmp_pixels(file: &[u8], w: u32, h: u32) -> Option<Vec<u8>> {
    let (_, _, start) = wbmp_header(file)?;
    let (w, h) = (usize::try_from(w).ok()?, usize::try_from(h).ok()?);
    let row = w.div_ceil(8);
    let mut out = Vec::with_capacity(w.checked_mul(h)?.checked_mul(3)?);
    for y in 0..h {
        let line = file.get(start + y * row..start + (y + 1) * row)?;
        for x in 0..w {
            let v = if line[x / 8] >> (7 - x % 8) & 1 == 1 {
                255
            } else {
                0
            };
            out.extend_from_slice(&[v, v, v]);
        }
    }
    Some(out)
}

/// What a decode of `w` x `h` pixels holds at its peak.
pub(super) fn peak_bytes(w: u32, h: u32) -> u64 {
    u64::from(w) * u64::from(h) * PEAK_BYTES_PER_PIXEL
}

/// Decodes a file [`probe`] accepted.
pub(super) fn decode(file: &[u8], probed: Probed, max_bytes: u64) -> Option<Pixels> {
    let (format, w, h) = probed;
    let Some(format) = format else {
        return Some(Pixels {
            height: i32::try_from(h).ok()?,
            width: i32::try_from(w).ok()?,
            channels: 3,
            mode: 16,
            data: wbmp_pixels(file, w, h)?,
        });
    };
    let mut r = ImageReader::new(Cursor::new(file))
        .with_guessed_format()
        .ok()?;
    let mut limits = Limits::default();
    limits.max_alloc = Some(max_bytes);
    r.limits(limits);
    let img = r.decode().ok()?;
    let color = img.color();
    // The GIF decoder always gives RGBA; Java's colour model has alpha only with a transparent index.
    let alpha = color.has_alpha() && (format != ImageFormat::Gif || gif_is_transparent(file));
    let (channels, mode, data) = if !color.has_color() {
        (1, 0, gray(&img))
    } else if alpha {
        let mut p = img.into_rgba8().into_raw();
        p.as_chunks_mut::<4>()
            .0
            .iter_mut()
            .for_each(|c| c.swap(0, 2));
        (4, 24, p)
    } else {
        let mut p = img.into_rgb8().into_raw();
        p.as_chunks_mut::<3>()
            .0
            .iter_mut()
            .for_each(|c| c.swap(0, 2));
        (3, 16, p)
    };
    Some(Pixels {
        height: i32::try_from(h).ok()?,
        width: i32::try_from(w).ok()?,
        channels,
        mode,
        data,
    })
}

/// One byte per pixel. Of a 16-bit sample Spark keeps the low byte (`raster.getSample(..).toByte`).
fn gray(img: &DynamicImage) -> Vec<u8> {
    let low = |v: &u16| v.to_le_bytes()[0];
    match img {
        DynamicImage::ImageLuma16(b) => b.as_raw().iter().map(low).collect(),
        DynamicImage::ImageLumaA16(b) => b.as_raw().iter().step_by(2).map(low).collect(),
        DynamicImage::ImageLumaA8(b) => b.as_raw().iter().step_by(2).copied().collect(),
        other => other.to_luma8().into_raw(),
    }
}

/// Whether the first frame's graphic control extension declares a transparent colour index.
fn gif_is_transparent(file: &[u8]) -> bool {
    let walk = || -> Option<bool> {
        let flags = *file.get(10)?;
        let table = if flags & 0x80 == 0 {
            0
        } else {
            3 << ((flags & 7) + 1)
        };
        let mut at: usize = 13 + table;
        loop {
            if *file.get(at)? != 0x21 {
                return Some(false);
            }
            if *file.get(at + 1)? == 0xF9 {
                return Some(file.get(at + 3)? & 1 == 1);
            }
            at += 2;
            loop {
                let len = usize::from(*file.get(at)?);
                at += 1 + len;
                if len == 0 {
                    break;
                }
            }
        }
    };
    walk().unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::{decode, probe};

    /// A 4x3 24-bit BMP, bottom-up rows of 12 bytes (no padding), every sample 7.
    fn bmp() -> Vec<u8> {
        let rows = vec![7u8; 36];
        let mut f = b"BM".to_vec();
        f.extend_from_slice(&(54u32 + 36).to_le_bytes());
        f.extend_from_slice(&[0; 4]);
        f.extend_from_slice(&54u32.to_le_bytes());
        f.extend_from_slice(&40u32.to_le_bytes());
        f.extend_from_slice(&4i32.to_le_bytes());
        f.extend_from_slice(&3i32.to_le_bytes());
        f.extend_from_slice(&1u16.to_le_bytes());
        f.extend_from_slice(&24u16.to_le_bytes());
        f.extend_from_slice(&[0; 24]);
        f.extend_from_slice(&rows);
        f
    }

    fn run(file: &[u8], max_pixels: u64, max_bytes: u64) -> Option<super::Pixels> {
        let probed = probe(file, max_pixels)?;
        decode(file, probed, max_bytes)
    }

    #[test]
    fn decodes_within_limits() {
        let p = run(&bmp(), 12, 1 << 20).expect("decodes");
        assert_eq!((p.height, p.width, p.channels, p.mode), (3, 4, 3, 16));
        assert_eq!(p.data.len(), 36);
    }

    #[test]
    fn more_pixels_than_max_pixels_is_invalid() {
        assert!(run(&bmp(), 11, 1 << 20).is_none());
    }

    #[test]
    fn a_decode_over_max_bytes_is_invalid() {
        assert!(run(&bmp(), 12, 8).is_none());
    }

    #[test]
    fn a_wbmp_is_bgr_with_set_bits_white() {
        // 10 x 2: rows of two bytes.
        let file = [
            0,
            0,
            10,
            2,
            0b1010_0000,
            0b0100_0000,
            0b0000_0000,
            0b1100_0000,
        ];
        let p = run(&file, 100, 1 << 20).expect("decodes");
        assert_eq!((p.height, p.width, p.channels, p.mode), (2, 10, 3, 16));
        assert_eq!(&p.data[..9], &[255, 255, 255, 0, 0, 0, 255, 255, 255]);
        assert_eq!(&p.data[24..27], &[0, 0, 0]);
        assert_eq!(&p.data[30 + 24..30 + 30], &[255, 255, 255, 255, 255, 255]);
    }

    #[test]
    fn a_wbmp_with_a_short_body_or_another_type_is_invalid() {
        assert!(run(&[0, 0, 10, 2, 0, 0, 0], 100, 1 << 20).is_none());
        assert!(run(&[0, 1, 8, 1, 0], 100, 1 << 20).is_none());
        assert!(run(&[0, 0, 0, 1], 100, 1 << 20).is_none());
    }

    #[test]
    fn the_peak_is_twelve_bytes_a_pixel() {
        assert_eq!(super::peak_bytes(4, 3), 144);
        assert_eq!(super::peak_bytes(1 << 13, 1 << 13), 12 << 26);
    }
}

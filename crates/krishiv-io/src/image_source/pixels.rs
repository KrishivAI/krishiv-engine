// SPDX-License-Identifier: Apache-2.0
//! Decoding one file into the fields of Spark's `ImageSchema`: rows of 8-bit samples, BGR or BGRA, with OpenCV's
//! `mode` codes. A file that does not decode within the limits is an invalid image, never an error.

use image::{
    ColorType, DynamicImage, ImageDecoder as _, ImageFormat, ImageReader, Limits, RgbImage,
};

use super::spliced::Spliced;

/// One decoded image as Spark stores it.
#[derive(Debug)]
pub(super) struct Pixels {
    pub(super) height: i32,
    pub(super) width: i32,
    pub(super) channels: i32,
    pub(super) mode: i32,
    pub(super) data: Vec<u8>,
}

/// What [`probe`] found: the format (`None` for WBMP, which the `image` crate has no reader for), the size and
/// what a decode holds at its peak beyond the file (see [`peak_bytes`]).
pub(super) type Probed = (Option<ImageFormat>, u32, u32, u64);

/// What a TIFF decode needs of its limit besides the two decoded buffers.
const TIFF_HEADROOM: u64 = 1 << 20;

/// The format and size of a file, when it is an image of at most `max_pixels` whose decoded buffers (two for a
/// TIFF) are at most `max_bytes`. A larger one is invalid here, before its peak is asked of the pool: the decode could not succeed.
pub(super) fn probe(file: &[u8], max_pixels: u64, max_bytes: u64) -> Option<Probed> {
    // The JPEG decoder copies all it is given; the size and colour type need the headers only, and this runs
    // before anything is reserved for the decode.
    let head = if file.starts_with(&[0xFF, 0xD8]) {
        jpeg_header(file)
    } else {
        file
    };
    let r = ImageReader::new(Spliced::of(head))
        .with_guessed_format()
        .ok()?;
    let (format, w, h, decoded, peak) = match r.format() {
        Some(format) => {
            let d = r.into_decoder().ok()?;
            let (w, h) = d.dimensions();
            let peak = peak_bytes(format, d.color_type(), w, h, d.total_bytes(), file);
            (Some(format), w, h, d.total_bytes(), peak)
        }
        None => {
            let (w, h, _) = wbmp_header(file)?;
            // The 3-byte pixels are the whole decode.
            let bytes = pixel_count(w, h).saturating_mul(3);
            (None, w, h, bytes, bytes)
        }
    };
    // The TIFF codec holds `tiff`'s result and its own copy of it, both within the decoder's limit, and `tiff`
    // reads the tag values and strips within what is left.
    let decoded = match format {
        Some(ImageFormat::Tiff) => decoded.saturating_mul(2).saturating_add(TIFF_HEADROOM),
        _ => decoded,
    };
    (pixel_count(w, h) <= max_pixels && decoded <= max_bytes).then_some((format, w, h, peak))
}

/// Where a JPEG's first scan header ends and how many components its frame has (4, the most, when no frame
/// was passed). Markers are found as the decoder finds them: bytes between segments are passed over, `FF` and
/// `00` after a `FF` are fill, and every marker but EOI has a length. `None` when there is no scan.
fn jpeg_scan(file: &[u8]) -> Option<(usize, u8)> {
    let mut i = 2; // past SOI
    let mut components = 4;
    loop {
        while *file.get(i)? != 0xFF {
            i += 1;
        }
        let mut last = 0;
        while matches!(file.get(i)?, 0x00 | 0xFF) {
            last = file[i];
            i += 1;
        }
        let marker = file[i];
        i += 1;
        if last != 0xFF {
            continue;
        }
        if marker == 0xD9 {
            return None;
        }
        let len = file.get(i..i + 2)?;
        if matches!(marker, 0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF) {
            components = *file.get(i + 7)?;
        }
        i += usize::from(u16::from_be_bytes([len[0], len[1]])).max(2);
        if marker == 0xDA {
            return Some((i, components));
        }
    }
}

/// A JPEG up to the end of its first scan header, or nothing when there is none (the file is then invalid, and
/// the probe must not copy it).
fn jpeg_header(file: &[u8]) -> &[u8] {
    jpeg_scan(file)
        .and_then(|(end, _)| file.get(..end))
        .unwrap_or_default()
}

/// A grayscale PNG of 1, 2 or 4 bits a sample: IHDR's bit depth and colour type 0. Java gives it an indexed
/// colour model, so Spark returns three channels (unless a `tRNS` chunk adds alpha, which the decoder reports).
fn packed_gray_png(file: &[u8]) -> bool {
    file.get(24).is_some_and(|&depth| depth < 8) && file.get(25) == Some(&0)
}

fn pixel_count(w: u32, h: u32) -> u64 {
    u64::from(w) * u64::from(h)
}

/// Whether the JPEG decoder converts row by row. Said only of a file this walk understands whole, as the
/// decoder and the walk may part ways at anything else: between SOI and the scan the application segments, `COM`, `DQT`, `DHT`,
/// `DRI` and one sequential Huffman frame (SOF0 or SOF1), each with its length and no fill bytes; then one scan
/// of every component; then entropy data up to EOI. Any other file is reserved for as if the decoder buffered
/// the whole image's coefficients.
fn jpeg_streams(file: &[u8]) -> bool {
    let walk = || -> Option<bool> {
        let mut i = 2; // past SOI
        let mut components = None;
        loop {
            let head = file.get(i..i + 4)?;
            let len = usize::from(u16::from_be_bytes([head[2], head[3]]));
            if head[0] != 0xFF || len < 2 {
                return Some(false);
            }
            let segment = file.get(i + 4..i + 2 + len)?;
            i += 2 + len;
            match head[1] {
                0xE0..=0xEF | 0xFE | 0xDB | 0xC4 | 0xDD => {}
                0xC0 | 0xC1 if components.is_none() => components = Some(*segment.get(5)?),
                0xDA => {
                    if segment.first().copied() != components {
                        return Some(false);
                    }
                    break;
                }
                _ => return Some(false),
            }
        }
        // The entropy data: a `FF` in it is stuffed (`00`) or a restart, and the next marker ends the image.
        loop {
            if *file.get(i)? == 0xFF {
                match *file.get(i + 1)? {
                    0x00 | 0xD0..=0xD7 => i += 1,
                    0xFF => {}
                    marker => return Some(marker == 0xD9),
                }
            }
            i += 1;
        }
    };
    walk().unwrap_or(false)
}

/// What decoding a file holds at its peak, beyond the file: the decoder's own buffer (`decoded` bytes, held twice
/// by the TIFF codec, which copies `tiff`'s result into its own), the 8-bit output the converted image takes
/// (`w * h * 1, 3 or 4`), what a buffering JPEG (a file `jpeg_streams` does not accept) holds besides, and the JPEG
/// decoder's copy of the file.
/// Measured on the worst files of each format: 16-bit RGBA PNG 12 bytes a pixel, progressive JPEG 9, float RGBA
/// TIFF 31, 8-bit baseline JPEG, BMP and WBMP 3.
fn peak_bytes(
    format: ImageFormat,
    color: ColorType,
    w: u32,
    h: u32,
    decoded: u64,
    file: &[u8],
) -> u64 {
    let px = pixel_count(w, h);
    let out_channels = if format == ImageFormat::Png && packed_gray_png(file) {
        3
    } else if !color.has_color() {
        1
    } else if color.has_alpha() {
        4
    } else {
        3
    };
    let copies = if format == ImageFormat::Tiff { 2 } else { 1 };
    // A buffering JPEG holds the coefficient planes too: measured 14.4 bytes a pixel in all for three
    // components written one scan each, and 19.3 for four.
    let extra = if format == ImageFormat::Jpeg && !jpeg_streams(file) {
        let four = jpeg_scan(file).is_none_or(|(_, components)| components > 3);
        px.saturating_mul(if four { 14 } else { 9 })
    } else {
        0
    };
    // The JPEG decoder holds its own copy of the file.
    let copy = if format == ImageFormat::Jpeg {
        u64::try_from(file.len()).unwrap_or(u64::MAX)
    } else {
        0
    };
    decoded
        .saturating_mul(copies)
        .saturating_add(px.saturating_mul(out_channels))
        .saturating_add(extra)
        .saturating_add(copy)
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

/// Decodes a file [`probe`] accepted.
pub(super) fn decode(file: &[u8], probed: Probed, max_bytes: u64) -> Option<Pixels> {
    let (format, w, h, _) = probed;
    let Some(format) = format else {
        return Some(Pixels {
            height: i32::try_from(h).ok()?,
            width: i32::try_from(w).ok()?,
            channels: 3,
            mode: 16,
            data: wbmp_pixels(file, w, h)?,
        });
    };
    let img = read(file, max_bytes)?;
    let color = img.color();
    // The GIF decoder always gives RGBA; Java's colour model has alpha only with a transparent index.
    let alpha = color.has_alpha() && (format != ImageFormat::Gif || gif_is_transparent(file));
    let indexed_gray = format == ImageFormat::Png && packed_gray_png(file) && !color.has_alpha();
    let (channels, mode, data) = if !color.has_color() && !indexed_gray {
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

/// The `image` crate's decode of a file, which may allocate `max_bytes`.
fn read(file: &[u8], max_bytes: u64) -> Option<DynamicImage> {
    let mut r = ImageReader::new(Spliced::of(file))
        .with_guessed_format()
        .ok()?;
    let mut limits = Limits::default();
    limits.max_alloc = Some(max_bytes);
    r.limits(limits);
    r.decode().ok()
}

/// Decodes a file [`probe`] accepted, with its samples as the file has them.
pub(super) fn decode_image(file: &[u8], probed: Probed, max_bytes: u64) -> Option<DynamicImage> {
    let (format, w, h, _) = probed;
    match format {
        Some(_) => read(file, max_bytes),
        None => RgbImage::from_raw(w, h, wbmp_pixels(file, w, h)?).map(DynamicImage::ImageRgb8),
    }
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
        // The last graphic control before the first frame applies to it.
        let mut transparent = false;
        loop {
            if file.get(at) != Some(&0x21) {
                return Some(transparent);
            }
            // A plain text block leaves the control to the image after it, as in Spark's reader.
            if *file.get(at + 1)? == 0xF9 {
                transparent = *file.get(at + 2)? != 0 && file.get(at + 3)? & 1 == 1;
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
        let probed = probe(file, max_pixels, 1 << 29)?;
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
    fn the_peak_follows_the_decoders_own_size() {
        // A 4x3 24-bit BMP: 36 decoded bytes and 36 converted.
        assert_eq!(
            super::probe(&bmp(), u64::MAX, u64::MAX).expect("probe").3,
            72
        );
        // A 16-bit RGBA PNG's 8 decoded bytes a pixel and 4 converted: the 12 measured.
        let px = 1u64 << 20;
        let png16 = super::peak_bytes(
            image::ImageFormat::Png,
            image::ColorType::Rgba16,
            1 << 10,
            1 << 10,
            px * 8,
            &[],
        );
        assert_eq!(png16, px * 12);
        // A float RGBA TIFF is held twice, plus its 8-bit output: 36 bytes a pixel reserved for the 31 measured.
        let tiff = super::peak_bytes(
            image::ImageFormat::Tiff,
            image::ColorType::Rgba32F,
            1 << 10,
            1 << 10,
            px * 16,
            &[],
        );
        assert_eq!(tiff, px * 36);
    }

    #[test]
    fn a_float_tiff_probes_at_its_held_size() {
        let img = image::DynamicImage::ImageRgba32F(image::Rgba32FImage::new(8, 8));
        let mut file = std::io::Cursor::new(Vec::new());
        img.write_to(&mut file, image::ImageFormat::Tiff)
            .expect("encode");
        // 16 bytes decoded, held twice, and 4 converted: 36 a pixel.
        let probed = super::probe(file.get_ref(), u64::MAX, u64::MAX).expect("probe");
        assert_eq!(probed.3, 64 * 36);
        // Both buffers fit the decoder's limit, or the file is invalid at the probe.
        let limit = 64 * 32 + super::TIFF_HEADROOM;
        assert!(super::probe(file.get_ref(), u64::MAX, limit - 1).is_none());
        let probed = super::probe(file.get_ref(), u64::MAX, limit).expect("probe");
        assert!(super::decode(file.get_ref(), probed, limit).is_some());
    }

    /// SOI, a frame of `frame` components (marker `sof`), the scans `(components)` each followed by entropy data
    /// with a stuffed `FF 00` and a restart marker, and EOI.
    fn jpeg(sof: u8, frame: u8, scans: &[u8]) -> Vec<u8> {
        let mut f = vec![0xFF, 0xD8, 0xFF, sof, 0, 17, 8, 0, 8, 0, 8, frame];
        f.extend((0..frame).flat_map(|i| [i + 1, 0x11, 0]));
        for &n in scans {
            f.extend([0xFF, 0xDA, 0, 6 + 2 * n, n]);
            f.extend((0..n).flat_map(|i| [i + 1, 0]));
            f.extend([0, 63, 0]);
            f.extend([1, 2, 0xFF, 0x00, 3, 0xFF, 0xD0, 4]);
        }
        f.extend([0xFF, 0xD9]);
        f
    }

    #[test]
    fn a_jpeg_that_buffers_its_coefficients_reserves_for_them() {
        let buffers = |f: &[u8]| !super::jpeg_streams(f);
        // One interleaved baseline scan streams.
        assert!(!buffers(&jpeg(0xC0, 3, &[3])));
        // A progressive frame, a scan of fewer components than the frame, and more than one scan buffer.
        assert!(buffers(&jpeg(0xC2, 3, &[3])));
        assert!(buffers(&jpeg(0xC0, 3, &[1])));
        assert!(buffers(&jpeg(0xC0, 3, &[1, 1, 1])));
        // `FF 00` between segments, which the decoder reads as fill: it takes the scan after it, of one
        // component, where a walk that reads a length passes over it.
        let mut hidden = jpeg(0xC0, 3, &[]);
        hidden.truncate(hidden.len() - 2);
        hidden.extend([
            0xFF, 0x00, 0xFF, 0xDA, 0, 8, 1, 1, 0, 0, 63, 0, 1, 2, 0xFF, 0xD9,
        ]);
        assert!(buffers(&hidden));
        assert_eq!(super::jpeg_scan(&hidden).map(|(_, n)| n), Some(3));
        assert_eq!(super::jpeg_header(&hidden).len(), hidden.len() - 4);
        // Fill bytes, a restart before the scan and a segment of another kind are not understood.
        for extra in [&[0xFF][..], &[0xFF, 0xD0], &[0xFF, 0xDC, 0, 4, 0, 8]] {
            let plain = jpeg(0xC0, 3, &[3]);
            assert!(buffers(&[&plain[..2], extra, &plain[2..]].concat()));
        }
        // No scan: the probe is given nothing to copy.
        assert!(super::jpeg_header(&jpeg(0xC0, 3, &[])).is_empty());
        // A file that stops early or is not a JPEG errs high.
        assert!(buffers(&jpeg(0xC0, 3, &[3])[..20]));
        assert!(buffers(&[0xFF, 0xD8, 1, 2, 3]));
        let px = 1u64 << 20;
        let at = |file: &[u8], format| {
            super::peak_bytes(
                format,
                image::ColorType::Rgb8,
                1 << 10,
                1 << 10,
                px * 3,
                file,
            )
        };
        for (file, per_pixel) in [
            (jpeg(0xC0, 3, &[3]), 6),
            (jpeg(0xC0, 3, &[1]), 15),
            (jpeg(0xC0, 4, &[1]), 20),
        ] {
            let want = px * per_pixel + file.len() as u64;
            assert_eq!(at(&file, image::ImageFormat::Jpeg), want);
        }
        // A GIF is decoded into its frame: no second buffer.
        assert_eq!(at(&[], image::ImageFormat::Gif), px * 6);
    }

    #[test]
    fn a_huge_header_saturates_instead_of_overflowing() {
        let peak = super::peak_bytes(
            image::ImageFormat::Tiff,
            image::ColorType::Rgba32F,
            u32::MAX,
            u32::MAX,
            u64::MAX,
            &[],
        );
        assert_eq!(peak, u64::MAX);
    }

    /// A decode past `max_bytes` is invalid at the probe, before any peak is asked for: the WBMP reader and the
    /// `image` crate's decoders alike.
    #[test]
    fn a_decoded_buffer_past_the_limit_is_invalid_at_the_probe() {
        let wbmp = [0, 0, 8, 2, 0xAA, 0x55];
        assert!(super::probe(&wbmp, u64::MAX, 48).is_some());
        assert!(super::probe(&wbmp, u64::MAX, 47).is_none());
        // `bmp()` decodes to 2 pixels or more of 3 bytes: a limit of 1 byte refuses it.
        assert!(super::probe(&bmp(), u64::MAX, 1).is_none());
    }
}

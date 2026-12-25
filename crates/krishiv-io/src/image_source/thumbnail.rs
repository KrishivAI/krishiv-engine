// SPDX-License-Identifier: Apache-2.0
//! `image_thumbnail`: a smaller copy of an image file, encoded as JPEG or PNG. The limits are the `image`
//! source's defaults, and the decode's peak is reserved on the query's pool before the decode starts.

use std::io::Cursor;

use image::codecs::jpeg::JpegEncoder;
use image::codecs::png::PngEncoder;
use image::metadata::Orientation;
use image::{DynamicImage, RgbImage};
use krishiv_common::error::KrishivError;
use krishiv_memory::{Reservation, scoped_reservation};

use super::pixels::{decode_image, probe};
use super::{MAX_DECODED_BYTES, MAX_PIXELS};

/// The longest side a thumbnail can be asked for: the most a JPEG can hold.
pub const MAX_THUMBNAIL_SIDE: u32 = 65535;

/// The quality a JPEG thumbnail is written with, of 100.
const JPEG_QUALITY: u8 = 85;
/// What a pixel of the thumbnail takes while it is scaled, turned, converted and encoded: two copies of up to
/// 8 bytes, one of 4 and the output with its spare room. The rare 16-byte pixels of a float TIFF fit too, as
/// the decode's own peak is over by then.
const PIXEL_BYTES: u64 = 32;
/// The encoders' tables and compression state.
const ENCODER_BYTES: u64 = 1 << 20;

/// The file format of a thumbnail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ThumbnailFormat {
    /// JPEG; transparent parts of the image become white.
    Jpeg,
    /// PNG, which keeps transparency.
    Png,
}

impl ThumbnailFormat {
    /// The format called `name` (`jpeg`, `jpg` or `png`, in any case).
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        let is = |s: &str| name.eq_ignore_ascii_case(s);
        if is("jpeg") || is("jpg") {
            Some(Self::Jpeg)
        } else if is("png") {
            Some(Self::Png)
        } else {
            None
        }
    }
}

/// Makes the thumbnails of one batch. Its reservation covers the decode under way and the thumbnails made so
/// far, and ends when it is dropped. Outside a query's memory scope nothing is reserved.
#[derive(Debug)]
pub struct Thumbnailer {
    memory: Option<Reservation>,
}

impl Default for Thumbnailer {
    fn default() -> Self {
        Self::new()
    }
}

impl Thumbnailer {
    /// A maker of thumbnails for the query this thread runs ([`krishiv_memory::with_pool`]).
    #[must_use]
    pub fn new() -> Self {
        Self {
            memory: scoped_reservation("ImageThumbnail"),
        }
    }

    /// `file` as an image whose longer side is at most `max_side` pixels, upright by its EXIF orientation. An
    /// image that is small enough keeps its size. `None` for bytes that are not an image the `image` source
    /// decodes.
    ///
    /// # Errors
    /// The query's pool refuses the memory of the decode.
    pub fn thumbnail(
        &mut self,
        file: &[u8],
        max_side: u32,
        format: ThumbnailFormat,
    ) -> Result<Option<Vec<u8>>, KrishivError> {
        let Some(probed) = probe(file, MAX_PIXELS.unsigned_abs(), MAX_DECODED_BYTES) else {
            return Ok(None);
        };
        let (_, width, height, peak) = probed;
        let side = u64::from(max_side.max(1));
        let scaled = (u64::from(width).min(side)).saturating_mul(u64::from(height).min(side));
        let need = scaled
            .saturating_mul(PIXEL_BYTES)
            .saturating_add(peak)
            .saturating_add(ENCODER_BYTES);
        let need = usize::try_from(need).unwrap_or(usize::MAX);
        if let Some(memory) = &mut self.memory {
            memory.try_grow(need)?;
        }
        let out = decode_image(file, probed, MAX_DECODED_BYTES)
            .and_then(|image| encode(&upright(shrink(image, max_side), file), format));
        if let Some(memory) = &mut self.memory {
            // The caller copies the bytes into its column, so they are held twice for a while.
            let kept = out
                .as_ref()
                .map_or(0, |bytes| bytes.len().saturating_mul(2));
            if kept <= need {
                memory.shrink(need - kept);
            } else {
                memory.try_grow(kept - need)?;
            }
        }
        Ok(out)
    }
}

/// `image` scaled down to `max_side`, its aspect ratio kept; never enlarged.
fn shrink(image: DynamicImage, max_side: u32) -> DynamicImage {
    let side = max_side.max(1);
    if image.width() <= side && image.height() <= side {
        image
    } else {
        image.thumbnail(side, side)
    }
}

/// `image` turned as the EXIF orientation of its `file` says.
fn upright(mut image: DynamicImage, file: &[u8]) -> DynamicImage {
    let turn = crate::media::image_info(file)
        .and_then(|info| info.exif.orientation)
        .and_then(|o| u8::try_from(o).ok())
        .and_then(Orientation::from_exif);
    if let Some(turn) = turn {
        image.apply_orientation(turn);
    }
    image
}

fn encode(image: &DynamicImage, format: ThumbnailFormat) -> Option<Vec<u8>> {
    let mut out = Cursor::new(Vec::new());
    let color = image.color();
    match format {
        ThumbnailFormat::Jpeg => {
            let encoder = JpegEncoder::new_with_quality(&mut out, JPEG_QUALITY);
            if color.has_alpha() {
                on_white(image).write_with_encoder(encoder)
            } else if color.has_color() {
                image.to_rgb8().write_with_encoder(encoder)
            } else {
                image.to_luma8().write_with_encoder(encoder)
            }
        }
        ThumbnailFormat::Png => {
            let encoder = PngEncoder::new(&mut out);
            match (color.has_color(), color.has_alpha()) {
                (true, true) => image.to_rgba8().write_with_encoder(encoder),
                (true, false) => image.to_rgb8().write_with_encoder(encoder),
                (false, true) => image.to_luma_alpha8().write_with_encoder(encoder),
                (false, false) => image.to_luma8().write_with_encoder(encoder),
            }
        }
    }
    .ok()?;
    Some(out.into_inner())
}

/// `image` over a white background.
fn on_white(image: &DynamicImage) -> RgbImage {
    let rgba = image.to_rgba8();
    RgbImage::from_fn(rgba.width(), rgba.height(), |x, y| {
        let [r, g, b, a] = rgba.get_pixel(x, y).0;
        let over = |c: u8| {
            let a = u32::from(a);
            let v = (u32::from(c) * a + 255 * (255 - a) + 127) / 255;
            u8::try_from(v).unwrap_or(u8::MAX)
        };
        image::Rgb([over(r), over(g), over(b)])
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use image::{GenericImageView as _, ImageFormat, Rgb, Rgba, RgbaImage};
    use krishiv_common::error::ErrorClass;
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool, with_pool};

    use super::*;

    fn file(image: impl Into<DynamicImage>, format: ImageFormat) -> Vec<u8> {
        let mut out = Cursor::new(Vec::new());
        image.into().write_to(&mut out, format).unwrap();
        out.into_inner()
    }

    fn thumb(file: &[u8], side: u32, format: ThumbnailFormat) -> Option<DynamicImage> {
        let made = Thumbnailer::new().thumbnail(file, side, format);
        let bytes = made.unwrap_or_else(|e| panic!("{e:?}"))?;
        Some(decoded(&bytes, format))
    }

    fn decoded(bytes: &[u8], format: ThumbnailFormat) -> DynamicImage {
        let as_format = match format {
            ThumbnailFormat::Jpeg => ImageFormat::Jpeg,
            ThumbnailFormat::Png => ImageFormat::Png,
        };
        assert_eq!(image::guess_format(bytes).unwrap(), as_format);
        image::load_from_memory(bytes).unwrap()
    }

    #[test]
    fn the_longer_side_is_bounded_and_nothing_is_enlarged() {
        let wide = file(RgbImage::new(400, 100), ImageFormat::Png);
        for format in [ThumbnailFormat::Jpeg, ThumbnailFormat::Png] {
            for (side, size) in [
                (100, (100, 25)),
                (400, (400, 100)),
                (1000, (400, 100)),
                (1, (1, 1)),
            ] {
                let t = thumb(&wide, side, format).unwrap();
                assert_eq!(t.dimensions(), size, "{format:?} {side}");
            }
        }
        let line = file(RgbImage::new(1000, 1), ImageFormat::Png);
        let t = thumb(&line, 10, ThumbnailFormat::Png).unwrap();
        assert_eq!(t.dimensions(), (10, 1));
    }

    #[test]
    fn every_decoded_format_gives_a_thumbnail() {
        let image = RgbImage::from_pixel(8, 4, Rgb([200, 10, 10]));
        for format in [
            ImageFormat::Png,
            ImageFormat::Jpeg,
            ImageFormat::Gif,
            ImageFormat::Bmp,
            ImageFormat::Tiff,
        ] {
            let t = thumb(&file(image.clone(), format), 4, ThumbnailFormat::Png).unwrap();
            assert_eq!(t.dimensions(), (4, 2), "{format:?}");
            let Rgba([r, g, _, a]) = t.get_pixel(1, 1);
            assert!(r > 180 && g < 40 && a == 255, "{format:?}: {r} {g} {a}");
        }
        // A WBMP of 8 by 1 white pixels.
        let t = thumb(&[0, 0, 8, 1, 0xFF], 4, ThumbnailFormat::Png).unwrap();
        assert_eq!(t.get_pixel(0, 0), Rgba([255, 255, 255, 255]));
    }

    #[test]
    fn sixteen_bit_gray_keeps_its_brightness() {
        let gray = image::ImageBuffer::from_pixel(4, 4, image::Luma([0x80_01u16]));
        let t = thumb(
            &file(DynamicImage::ImageLuma16(gray), ImageFormat::Png),
            2,
            ThumbnailFormat::Png,
        );
        assert_eq!(t.unwrap().to_luma8().get_pixel(0, 0).0, [0x80]);
    }

    #[test]
    fn transparency_is_kept_in_png_and_white_in_jpeg() {
        let clear = file(
            RgbaImage::from_pixel(8, 8, Rgba([0, 0, 0, 0])),
            ImageFormat::Png,
        );
        let png = thumb(&clear, 4, ThumbnailFormat::Png).unwrap();
        assert_eq!(png.get_pixel(0, 0).0[3], 0);
        let jpeg = thumb(&clear, 4, ThumbnailFormat::Jpeg).unwrap();
        assert!(jpeg.get_pixel(0, 0).0.iter().all(|&v| v > 250));
    }

    /// `jpeg` with an EXIF block that holds `orientation` only.
    fn with_orientation(jpeg: &[u8], orientation: u8) -> Vec<u8> {
        let mut exif = b"Exif\0\0II*\0\x08\0\0\0\x01\0\x12\x01\x03\0\x01\0\0\0".to_vec();
        exif.extend([orientation, 0, 0, 0, 0, 0, 0, 0]);
        let mut out = jpeg[..2].to_vec();
        out.extend([0xFF, 0xE1]);
        out.extend(u16::try_from(exif.len() + 2).unwrap().to_be_bytes());
        out.extend(exif);
        out.extend(&jpeg[2..]);
        out
    }

    #[test]
    fn the_exif_orientation_is_applied() {
        // The left half is white; turned clockwise (6) it is the top half.
        let image = RgbImage::from_fn(64, 32, |x, _| Rgb(if x < 32 { [255; 3] } else { [0; 3] }));
        let jpeg = file(image, ImageFormat::Jpeg);
        let t = thumb(&with_orientation(&jpeg, 6), 32, ThumbnailFormat::Png).unwrap();
        assert_eq!(t.dimensions(), (16, 32));
        assert!(t.get_pixel(8, 4).0[0] > 200 && t.get_pixel(8, 28).0[0] < 50);
        let t = thumb(&with_orientation(&jpeg, 1), 32, ThumbnailFormat::Png).unwrap();
        assert_eq!(t.dimensions(), (32, 16));
    }

    #[test]
    fn other_and_damaged_bytes_have_no_thumbnail() {
        let png = file(RgbImage::new(64, 64), ImageFormat::Png);
        for bytes in [&b""[..], b"text", &png[..png.len() / 2]] {
            assert!(thumb(bytes, 8, ThumbnailFormat::Jpeg).is_none());
        }
    }

    #[test]
    fn an_image_of_too_many_pixels_is_refused_by_its_header() {
        let mut png = file(RgbImage::new(1, 1), ImageFormat::Png);
        png[16..24].copy_from_slice(&[0, 0, 0x40, 0, 0, 0, 0x40, 0]);
        assert!(thumb(&png, 8, ThumbnailFormat::Jpeg).is_none());
    }

    fn pool(limit: usize) -> (Arc<TreePool>, Arc<dyn MemoryPool>) {
        let root = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let query = root.child("query", None);
        (root, query)
    }

    #[test]
    fn a_decode_over_the_querys_memory_fails_and_none_is_held_after() {
        let png = file(RgbImage::new(512, 512), ImageFormat::Png);
        let run = |pool: &Arc<dyn MemoryPool>| {
            with_pool(pool, || {
                let mut t = Thumbnailer::new();
                let first = t.thumbnail(&png, 16, ThumbnailFormat::Png)?.unwrap();
                let held = pool.reserved();
                Ok::<_, KrishivError>((first.len(), held))
            })
        };
        // 512 * 512 pixels of 3 bytes, decoded and converted.
        let (_root, small) = pool(512 * 512 * 6);
        assert_eq!(
            run(&small).unwrap_err().error_class(),
            ErrorClass::UnableToAcquireMemory
        );
        assert_eq!(small.reserved(), 0);

        let (_root, large) = pool(16 << 20);
        let (len, held) = run(&large).unwrap();
        assert_eq!(held, 2 * len);
        assert_eq!(large.reserved(), 0);
    }

    #[test]
    fn formats_are_read_by_name() {
        for name in ["jpeg", "JPG", "Jpeg"] {
            assert_eq!(ThumbnailFormat::parse(name), Some(ThumbnailFormat::Jpeg));
        }
        assert_eq!(ThumbnailFormat::parse("PNG"), Some(ThumbnailFormat::Png));
        for name in ["", "webp", " png"] {
            assert_eq!(ThumbnailFormat::parse(name), None);
        }
    }
}

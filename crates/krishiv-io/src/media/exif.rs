// SPDX-License-Identifier: Apache-2.0
//! The TIFF structure: the tags of a TIFF file, and the EXIF block a camera puts in a JPEG, PNG or WebP file,
//! which is a small TIFF file of its own.

use super::bytes::{be16, be32, from, le16, le32, text};

/// What a camera wrote about a picture.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Exif {
    /// How the stored pixels are turned: 1 (upright) to 8.
    pub orientation: Option<i32>,
    /// When the picture was taken by the camera's clock, in microseconds since 1970-01-01 00:00:00 of that clock.
    pub taken_at_micros: Option<i64>,
    /// The camera's maker.
    pub camera_make: Option<String>,
    /// The camera's model.
    pub camera_model: Option<String>,
    /// Degrees north.
    pub latitude: Option<f64>,
    /// Degrees east.
    pub longitude: Option<f64>,
}

/// What a TIFF file's first directory says of its picture.
#[derive(Debug, Default)]
pub(super) struct TiffImage {
    pub(super) width: Option<u32>,
    pub(super) height: Option<u32>,
    pub(super) bits: u32,
    pub(super) alpha: bool,
}

/// A TIFF block and its byte order.
#[derive(Clone, Copy)]
struct Tiff<'a> {
    b: &'a [u8],
    big: bool,
}

/// One directory entry: the tag, the type and count, and the values' bytes.
struct Entry<'a> {
    tag: u16,
    kind: u16,
    count: u32,
    data: &'a [u8],
}

impl<'a> Tiff<'a> {
    fn new(b: &'a [u8]) -> Option<Self> {
        let big = match b.get(..4)? {
            [b'M', b'M', 0, 42] => true,
            [b'I', b'I', 42, 0] => false,
            _ => return None,
        };
        Some(Self { b, big })
    }

    fn u16(&self, b: &[u8], at: usize) -> Option<u16> {
        if self.big { be16(b, at) } else { le16(b, at) }
    }

    fn u32(&self, b: &[u8], at: usize) -> Option<u32> {
        if self.big { be32(b, at) } else { le32(b, at) }
    }

    /// The entries of the directory at `at`: at most 65,535, each inside the block. One whose values lie
    /// outside is passed over.
    fn directory(self, at: u32) -> impl Iterator<Item = Entry<'a>> {
        let dir = usize::try_from(at).map_or(&[][..], |at| from(self.b, at));
        let n = usize::from(self.u16(dir, 0).unwrap_or(0));
        from(dir, 2)
            .as_chunks::<12>()
            .0
            .iter()
            .take(n)
            .filter_map(move |e| {
                let kind = self.u16(e, 2)?;
                let count = self.u32(e, 4)?;
                let size: usize = match kind {
                    1 | 2 | 6 | 7 => 1,
                    3 | 8 => 2,
                    4 | 9 | 11 | 13 => 4,
                    5 | 10 | 12 => 8,
                    _ => return None,
                };
                let len = usize::try_from(count).ok()?.checked_mul(size)?;
                let data = if len <= 4 {
                    e.get(8..8 + len)?
                } else {
                    let at = usize::try_from(self.u32(e, 8)?).ok()?;
                    self.b.get(at..at.checked_add(len)?)?
                };
                Some(Entry {
                    tag: self.u16(e, 0)?,
                    kind,
                    count,
                    data,
                })
            })
    }

    /// An entry's `i`th value as an unsigned number.
    fn number(&self, e: &Entry<'_>, i: usize) -> Option<u32> {
        match e.kind {
            1 => e.data.get(i).copied().map(u32::from),
            3 => self.u16(e.data, i.checked_mul(2)?).map(u32::from),
            4 | 13 => self.u32(e.data, i.checked_mul(4)?),
            _ => None,
        }
    }

    /// A GPS coordinate: degrees, minutes and seconds as fractions.
    fn degrees(&self, e: &Entry<'_>, limit: f64) -> Option<f64> {
        if e.kind != 5 || e.count != 3 {
            return None;
        }
        let part = |i: usize| -> Option<f64> {
            let n = f64::from(self.u32(e.data, 8 * i)?);
            let d = f64::from(self.u32(e.data, 8 * i + 4)?);
            // Some cameras write 0/0 for a part they leave out.
            if d == 0.0 {
                return (n == 0.0 && i > 0).then_some(0.0);
            }
            Some(n / d)
        };
        let v = part(0)? + part(1)? / 60.0 + part(2)? / 3600.0;
        (v <= limit).then_some(v)
    }
}

/// Reads an EXIF block, or the tags of a TIFF file.
pub(super) fn read(block: &[u8]) -> Option<(TiffImage, Exif)> {
    let t = Tiff::new(block)?;
    let mut image = TiffImage {
        bits: 1,
        ..TiffImage::default()
    };
    let mut exif = Exif::default();
    let (mut camera, mut gps) = (None, None);
    for e in t.directory(t.u32(block, 4)?) {
        match e.tag {
            0x100 => image.width = t.number(&e, 0),
            0x101 => image.height = t.number(&e, 0),
            0x102 => image.bits = t.number(&e, 0).unwrap_or(1),
            // ExtraSamples: 1 and 2 are alpha, 0 is unspecified data.
            0x152 => image.alpha = matches!(t.number(&e, 0), Some(1 | 2)),
            0x10F => exif.camera_make = text(e.data),
            0x110 => exif.camera_model = text(e.data),
            0x112 => {
                exif.orientation = t
                    .number(&e, 0)
                    .and_then(|v| i32::try_from(v).ok())
                    .filter(|v| (1..=8).contains(v));
            }
            0x8769 => camera = t.number(&e, 0),
            0x8825 => gps = t.number(&e, 0),
            _ => {}
        }
    }
    // Each sub-directory is read once and its own links are not followed, so a loop in the file does no harm.
    if let Some(at) = camera {
        for e in t.directory(at).filter(|e| e.tag == 0x9003 && e.kind == 2) {
            exif.taken_at_micros = date_time(e.data);
        }
    }
    if let Some(at) = gps {
        let (mut lat, mut lon) = (None, None);
        let (mut south, mut west) = (None, None);
        for e in t.directory(at) {
            match e.tag {
                1 => south = sign(e.data, b'N', b'S'),
                2 => lat = t.degrees(&e, 90.0),
                3 => west = sign(e.data, b'E', b'W'),
                4 => lon = t.degrees(&e, 180.0),
                _ => {}
            }
        }
        // Half a position is none.
        if let (Some(lat), Some(lon), Some(s), Some(w)) = (lat, lon, south, west) {
            exif.latitude = Some(lat * s);
            exif.longitude = Some(lon * w);
        }
    }
    Some((image, exif))
}

/// The sign of a coordinate by its hemisphere letter; `None` for any other letter.
fn sign(data: &[u8], plus: u8, minus: u8) -> Option<f64> {
    match data.first()? {
        c if *c == plus => Some(1.0),
        c if *c == minus => Some(-1.0),
        _ => None,
    }
}

/// `YYYY:MM:DD HH:MM:SS` as microseconds. A camera without a clock writes zeros or blanks: `None`.
fn date_time(b: &[u8]) -> Option<i64> {
    let b = b.get(..19)?;
    let separators = [b[4], b[7], b[10], b[13], b[16]];
    if separators != *b":: ::" {
        return None;
    }
    let int = |at: usize, n: usize| -> Option<i64> {
        b[at..at + n].iter().try_fold(0, |v, c| {
            c.is_ascii_digit().then(|| v * 10 + i64::from(c - b'0'))
        })
    };
    let (y, m, d) = (int(0, 4)?, int(5, 2)?, int(8, 2)?);
    let (h, min, s) = (int(11, 2)?, int(14, 2)?, int(17, 2)?);
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days_in_month = match m {
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        1..=12 => 31,
        _ => return None,
    };
    if y == 0 || !(1..=days_in_month).contains(&d) || h > 23 || min > 59 || s > 59 {
        return None;
    }
    // Days since 1970-01-01 of a proleptic Gregorian date, counting years from March.
    let (y, m) = if m > 2 { (y, m - 3) } else { (y - 1, m + 9) };
    let days = 365 * y + y / 4 - y / 100 + y / 400 + (153 * m + 2) / 5 + d - 1 - 719_468;
    Some((days * 86_400 + h * 3600 + min * 60 + s) * 1_000_000)
}

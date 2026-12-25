// SPDX-License-Identifier: Apache-2.0
//! MP4, MOV and M4A (ISO base media): the boxes of `moov`, never the media data.

use super::bytes::{array, be16, be32, be64, from, millis, positive, text, window};
use super::{Container, Track};

/// The boxes of a slice: type and content. A box takes 8 bytes at least, so a walk is linear in the slice.
struct Boxes<'a>(&'a [u8]);

impl<'a> Iterator for Boxes<'a> {
    type Item = ([u8; 4], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let short = be32(self.0, 0)?;
        let kind = array(self.0, 4)?;
        let (header, size) = match short {
            0 => (8, u64::MAX), // to the end
            1 => (16, be64(self.0, 8)?),
            n => (8, u64::from(n)),
        };
        let len = size.checked_sub(header)?;
        let header = if short == 1 { 16 } else { 8 };
        let content = window(self.0, header, len);
        self.0 = from(self.0, header + content.len());
        Some((kind, content))
    }
}

fn child<'a>(b: &'a [u8], kind: &[u8; 4]) -> Option<&'a [u8]> {
    Boxes(b).find(|(k, _)| k == kind).map(|(_, c)| c)
}

/// Reads the file's `moov`; `None` when the file does not start with a box these files start with.
pub(super) fn read(file: &[u8]) -> Option<Container> {
    let first = array::<4>(file, 4)?;
    if !matches!(
        &first,
        b"ftyp" | b"moov" | b"mdat" | b"free" | b"skip" | b"wide"
    ) {
        return None;
    }
    let moov = child(file, b"moov")?;
    let mut out = Container {
        format: "mp4",
        ..Container::default()
    };
    let mut scale = 0;
    for (kind, c) in Boxes(moov) {
        match &kind {
            b"mvhd" => {
                let (s, d) = times(c)?;
                scale = s;
                out.duration_ms = d.and_then(|d| millis(d, s));
            }
            // A fragmented file has its length here.
            b"mvex" if out.duration_ms.is_none() => {
                out.duration_ms = child(c, b"mehd").and_then(|h| {
                    let d = if *h.first()? == 1 {
                        be64(h, 4)?
                    } else {
                        u64::from(be32(h, 4)?)
                    };
                    millis(d, scale).filter(|&ms| ms > 0)
                });
            }
            b"trak" => track(c, &mut out),
            _ => {}
        }
    }
    Some(out)
}

/// The time scale and duration of an `mvhd` or `mdhd`. A zero or all-ones duration is "not known".
fn times(c: &[u8]) -> Option<(u64, Option<u64>)> {
    let (scale, d, unknown) = if *c.first()? == 1 {
        (be32(c, 20)?, be64(c, 24)?, u64::MAX)
    } else {
        (be32(c, 12)?, u64::from(be32(c, 16)?), u64::from(u32::MAX))
    };
    Some((
        u64::from(scale),
        Some(d).filter(|&d| d != 0 && d != unknown),
    ))
}

/// Keeps a track if it is the first of its kind. One whose boxes are cut is passed over.
fn track(trak: &[u8], out: &mut Container) {
    let mut read = || -> Option<()> {
        let mdia = child(trak, b"mdia")?;
        let kind = array::<4>(child(mdia, b"hdlr")?, 8)?;
        let slot = match &kind {
            b"vide" => &mut out.video,
            b"soun" => &mut out.audio,
            _ => return None,
        };
        if slot.is_some() {
            return None;
        }
        let (scale, duration) = times(child(mdia, b"mdhd")?)?;
        let stbl = child(child(mdia, b"minf")?, b"stbl")?;
        // The first sample description: 8 bytes of version and count, then a box.
        let (id, entry) = Boxes(from(child(stbl, b"stsd")?, 8)).next()?;
        let mut t = Track {
            codec: codec(&id),
            duration_ms: duration.and_then(|d| millis(d, scale)),
            ..Track::default()
        };
        if &kind == b"vide" {
            t.width = be16(entry, 24).and_then(positive);
            t.height = be16(entry, 26).and_then(positive);
            t.rotation = child(trak, b"tkhd").and_then(rotation);
            t.frame_rate = child(stbl, b"stts").and_then(|s| frame_rate(s, scale));
        } else {
            t.channels = be16(entry, 16).and_then(positive);
            // 16.16 fixed point. Above 65,535 Hz it reads 0, and the track's time scale is the rate.
            t.sample_rate = be16(entry, 24)
                .and_then(positive)
                .or_else(|| positive(scale));
        }
        *slot = Some(t);
        Some(())
    };
    // `None`: not a track to keep.
    let _ = read();
}

/// Samples over their summed durations.
fn frame_rate(stts: &[u8], scale: u64) -> Option<f64> {
    let n = usize::try_from(be32(stts, 4)?).ok()?;
    let (mut samples, mut units) = (0u64, 0u64);
    for e in from(stts, 8).as_chunks::<8>().0.iter().take(n) {
        let count = u64::from(be32(e, 0)?);
        samples = samples.checked_add(count)?;
        units = units.checked_add(count.checked_mul(u64::from(be32(e, 4)?))?)?;
    }
    rate(samples, scale, units)
}

/// `samples * scale / units`, to three decimals.
pub(super) fn rate(samples: u64, scale: u64, units: u64) -> Option<f64> {
    let milli = (u128::from(samples) * u128::from(scale))
        .checked_mul(1000)?
        .checked_add(u128::from(units / 2))?
        .checked_div(u128::from(units))?;
    let milli = u32::try_from(milli).ok().filter(|&v| v > 0)?;
    Some(f64::from(milli) / 1000.0)
}

/// The turn of a track header's matrix, when it is a quarter turn.
fn rotation(tkhd: &[u8]) -> Option<i32> {
    let at = if *tkhd.first()? == 1 { 52 } else { 40 };
    let cell = |i: usize| array(tkhd, at + 4 * i).map(|b| i32::from_be_bytes(b).signum());
    match (cell(0)?, cell(1)?, cell(3)?, cell(4)?) {
        (1, 0, 0, 1) => Some(0),
        (0, 1, -1, 0) => Some(90),
        (-1, 0, 0, -1) => Some(180),
        (0, -1, 1, 0) => Some(270),
        _ => None,
    }
}

/// The common name of a four-character code, else the code.
pub(super) fn codec(id: &[u8; 4]) -> Option<String> {
    let name = match id.to_ascii_lowercase().as_slice() {
        b"avc1" | b"avc3" | b"h264" | b"x264" => "h264",
        b"hvc1" | b"hev1" | b"hevc" | b"h265" => "hevc",
        b"av01" => "av1",
        b"vp08" | b"vp80" => "vp8",
        b"vp09" | b"vp90" => "vp9",
        b"mp4v" | b"xvid" | b"divx" | b"dx50" => "mpeg4",
        b"mjpg" | b"jpeg" => "mjpeg",
        b"mp4a" => "aac",
        b"ac-3" => "ac3",
        b"ec-3" => "eac3",
        b".mp3" => "mp3",
        b"sowt" | b"twos" | b"lpcm" => "pcm",
        other => return text(other),
    };
    Some(name.to_owned())
}

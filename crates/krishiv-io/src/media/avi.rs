// SPDX-License-Identifier: Apache-2.0
//! AVI: the header list of a RIFF file.

use super::bytes::{Chunks, array, from, le16, le32, millis, positive};
use super::{Container, Track};

fn chunks(bytes: &[u8]) -> Chunks<'_> {
    Chunks {
        bytes,
        big_endian: false,
    }
}

/// The first list of type `kind` in `b`, without its type.
fn list<'a>(b: &'a [u8], kind: &[u8; 4]) -> Option<&'a [u8]> {
    chunks(b)
        .find(|(id, _, c)| id == b"LIST" && c.starts_with(kind))
        .map(|(_, _, c)| from(c, 4))
}

pub(super) fn read(file: &[u8]) -> Option<Container> {
    if !file.starts_with(b"RIFF") || file.get(8..12)? != b"AVI " {
        return None;
    }
    let headers = list(from(file, 12), b"hdrl")?;
    let mut out = Container {
        format: "avi",
        ..Container::default()
    };
    for (id, _, c) in chunks(headers) {
        match &id {
            b"avih" => {
                let (micros, frames) = (le32(c, 0)?, le32(c, 16)?);
                out.duration_ms =
                    millis(u64::from(micros) * u64::from(frames), 1_000_000).filter(|&ms| ms > 0);
            }
            b"LIST" if c.starts_with(b"strl") => track(from(c, 4), &mut out),
            _ => {}
        }
    }
    Some(out)
}

/// Keeps a stream if it is the first of its kind. One whose chunks are cut is passed over.
fn track(strl: &[u8], out: &mut Container) {
    let find = |kind: &[u8; 4]| chunks(strl).find(|(id, _, _)| id == kind).map(|c| c.2);
    let mut read = || -> Option<()> {
        let (header, format) = (find(b"strh")?, find(b"strf")?);
        let (scale, rate) = (u64::from(le32(header, 20)?), u64::from(le32(header, 24)?));
        let length = u64::from(le32(header, 32)?);
        let mut t = Track {
            duration_ms: length
                .checked_mul(scale)
                .and_then(|units| millis(units, rate))
                .filter(|&ms| ms > 0),
            ..Track::default()
        };
        let slot = match header.get(..4)? {
            b"vids" => {
                t.width = le32(format, 4).and_then(positive);
                // Negative for rows stored from the top.
                t.height = positive(i32::from_le_bytes(array(format, 8)?).unsigned_abs());
                t.frame_rate = super::mp4::rate(1, rate, scale);
                t.codec = super::mp4::codec(&array(format, 16)?);
                &mut out.video
            }
            b"auds" => {
                t.codec = super::audio::wave_codec(le16(format, 0)?);
                t.channels = le16(format, 2).and_then(positive);
                t.sample_rate = le32(format, 4).and_then(positive);
                &mut out.audio
            }
            _ => return None,
        };
        slot.get_or_insert(t);
        Some(())
    };
    // `None`: not a stream to keep.
    let _ = read();
}

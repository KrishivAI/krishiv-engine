// SPDX-License-Identifier: Apache-2.0
//! Ogg: the first page of each stream, and the last page for the length.

use super::bytes::{array, be32, from, le16, le32, le64, millis, positive};
use super::{Container, Track};

/// How far from the end the last page is looked for: the largest page is 65,307 bytes, and a file may end with
/// a page of the other stream.
const TAIL: usize = 4 * 65_307;

/// One page's header: whether it starts a stream, the stream, and its content.
struct Page<'a> {
    first: bool,
    serial: u32,
    content: &'a [u8],
    len: usize,
}

fn page(b: &[u8]) -> Option<Page<'_>> {
    if !b.starts_with(b"OggS\0") {
        return None;
    }
    let segments = usize::from(*b.get(26)?);
    let start = 27 + segments;
    let len: usize = b.get(27..start)?.iter().map(|&n| usize::from(n)).sum();
    Some(Page {
        first: b.get(5)? & 2 != 0,
        serial: le32(b, 14)?,
        content: b.get(start..start + len)?,
        len: start + len,
    })
}

/// What a stream's positions count: units a second, and the units before the first sample.
type Clock = (u64, u64);

pub(super) fn read(file: &[u8]) -> Option<Container> {
    let mut out = Container {
        format: "ogg",
        ..Container::default()
    };
    let mut clock: Option<(u32, Clock)> = None;
    let mut at = 0;
    // The first pages of all streams stand before every other page.
    while let Some(p) = page(from(file, at)).filter(|p| p.first) {
        at += p.len;
        if let Some((track, c)) = audio(p.content) {
            if out.audio.is_none() {
                out.audio = Some(track);
                clock = Some((p.serial, c));
            }
        } else if let Some(track) = theora(p.content) {
            out.video.get_or_insert(track);
        }
    }
    if at == 0 {
        return None;
    }
    // The length is the audio's: a Theora position counts frames in two parts.
    if let Some((serial, (rate, skip))) = clock {
        out.duration_ms = last_position(file, serial)
            .and_then(|p| millis(p.saturating_sub(skip), rate))
            .filter(|&ms| ms > 0);
    }
    Some(out)
}

/// The position of the last page of a stream near the end of the file.
fn last_position(file: &[u8], serial: u32) -> Option<u64> {
    let tail = from(file, file.len().saturating_sub(TAIL));
    let mut last = None;
    for (at, _) in tail.windows(5).enumerate().filter(|(_, w)| *w == b"OggS\0") {
        let b = from(tail, at);
        // All ones: no packet ends on the page.
        if le32(b, 14) == Some(serial) {
            last = le64(b, 6).filter(|&p| p != u64::MAX).or(last);
        }
    }
    last
}

fn audio(head: &[u8]) -> Option<(Track, Clock)> {
    let track = |codec: &str, rate: u32, channels: u8| Track {
        codec: Some(codec.to_owned()),
        sample_rate: positive(rate),
        channels: positive(channels),
        ..Track::default()
    };
    if head.starts_with(b"OpusHead") {
        // Opus always plays at 48 kHz; its header's rate is the one of the source.
        let skip = u64::from(le16(head, 10)?);
        Some((track("opus", 48_000, *head.get(9)?), (48_000, skip)))
    } else if head.starts_with(b"\x01vorbis") {
        let rate = le32(head, 12)?;
        Some((track("vorbis", rate, *head.get(11)?), (u64::from(rate), 0)))
    } else if head.starts_with(b"\x7FFLAC") {
        let t = super::audio::flac_stream(from(head, 9))?;
        let rate = t.sample_rate.and_then(|r| u64::try_from(r).ok())?;
        Some((t, (rate, 0)))
    } else {
        None
    }
}

fn theora(head: &[u8]) -> Option<Track> {
    if !head.starts_with(b"\x80theora") {
        return None;
    }
    let side = |at| {
        let b = array::<3>(head, at)?;
        positive(u32::from_be_bytes([0, b[0], b[1], b[2]]))
    };
    let (rate, scale) = (be32(head, 22)?, be32(head, 26)?);
    // The picture's size; the coded one before it is in blocks of 16.
    Some(Track {
        codec: Some("theora".to_owned()),
        width: side(14),
        height: side(17),
        frame_rate: super::mp4::rate(1, u64::from(rate), u64::from(scale)),
        ..Track::default()
    })
}

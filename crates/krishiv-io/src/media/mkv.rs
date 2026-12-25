// SPDX-License-Identifier: Apache-2.0
//! Matroska and WebM: the `Info` and `Tracks` elements before the first cluster.

use super::bytes::{array, from, positive, text, window};
use super::{Container, Track};

/// The elements of a slice: id and content. An element of unknown length runs to the end of the slice.
struct Elements<'a>(&'a [u8]);

/// A variable-length number at the start of `b`: its value, its length, and whether all its value bits are set
/// (an unknown length). `marker` keeps the length bit, as an id does.
fn vint(b: &[u8], marker: bool) -> Option<(u64, usize, bool)> {
    let first = *b.first()?;
    let len = usize::try_from(first.leading_zeros()).ok()? + 1;
    if len > 8 {
        return None;
    }
    let mut v = u64::from(first);
    if !marker {
        v &= (1 << (8 - len)) - 1;
    }
    for &c in b.get(1..len)? {
        v = v << 8 | u64::from(c);
    }
    Some((v, len, !marker && v == (1 << (7 * len)) - 1))
}

impl<'a> Iterator for Elements<'a> {
    type Item = (u64, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let (id, id_len, _) = vint(self.0, true)?;
        let (size, size_len, unknown) = vint(from(self.0, id_len), false)?;
        let at = id_len + size_len;
        let content = window(self.0, at, if unknown { u64::MAX } else { size });
        self.0 = from(self.0, at + content.len());
        Some((id, content))
    }
}

/// An unsigned integer of at most 8 bytes.
fn uint(b: &[u8]) -> Option<u64> {
    (b.len() <= 8).then(|| b.iter().fold(0, |v, &c| v << 8 | u64::from(c)))
}

fn float(b: &[u8]) -> Option<f64> {
    let v = match b.len() {
        4 => f64::from(f32::from_be_bytes(array(b, 0)?)),
        8 => f64::from_be_bytes(array(b, 0)?),
        _ => return None,
    };
    (v.is_finite() && v > 0.0).then_some(v)
}

pub(super) fn read(file: &[u8]) -> Option<Container> {
    let mut top = Elements(file);
    let (0x1A45_DFA3, header) = top.next()? else {
        return None;
    };
    let doc_type = Elements(header).find(|(id, _)| *id == 0x4282)?.1;
    let mut out = Container {
        format: match doc_type {
            b"webm" => "webm",
            b"matroska" => "matroska",
            _ => return None,
        },
        ..Container::default()
    };
    let segment = top.find(|(id, _)| *id == 0x1853_8067)?.1;
    for (id, c) in Elements(segment) {
        match id {
            0x1549_A966 => out.duration_ms = duration(c),
            0x1654_AE6B => {
                for (_, t) in Elements(c).filter(|(id, _)| *id == 0xAE) {
                    track(t, &mut out);
                }
            }
            0x1F43_B675 => break,
            _ => {}
        }
    }
    Some(out)
}

fn duration(info: &[u8]) -> Option<i64> {
    let mut nanos_a_tick = 1_000_000;
    let mut ticks = None;
    for (id, c) in Elements(info) {
        match id {
            0x2A_D7B1 => nanos_a_tick = uint(c)?,
            0x4489 => ticks = float(c),
            _ => {}
        }
    }
    let nanos_a_tick = f64::from(u32::try_from(nanos_a_tick).ok()?);
    let ms = (ticks? * nanos_a_tick / 1e6).round();
    // Above this (some 285,000 years) a double is no whole number of milliseconds.
    #[expect(clippy::cast_possible_truncation, reason = "a whole number below 2^53")]
    (ms < 9e15).then_some(ms as i64)
}

/// Keeps a track if it is the first of its kind.
fn track(entry: &[u8], out: &mut Container) {
    let mut kind = None;
    let mut t = Track::default();
    for (id, c) in Elements(entry) {
        match id {
            0x83 => kind = uint(c),
            0x86 => t.codec = codec(c),
            0x23_E383 => {
                t.frame_rate = uint(c).and_then(|ns| super::mp4::rate(1, 1_000_000_000, ns));
            }
            0xE0 => {
                for (id, c) in Elements(c) {
                    match id {
                        0xB0 => t.width = uint(c).and_then(positive),
                        0xBA => t.height = uint(c).and_then(positive),
                        _ => {}
                    }
                }
            }
            0xE1 => {
                for (id, c) in Elements(c) {
                    match id {
                        0xB5 => t.sample_rate = float(c).and_then(whole),
                        0x9F => t.channels = uint(c).and_then(positive),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    let slot = match kind {
        Some(1) => &mut out.video,
        Some(2) => {
            // Audio frames have a default duration too; it is no picture rate.
            t.frame_rate = None;
            // The format's defaults for elements left out.
            t.sample_rate = t.sample_rate.or(Some(8000));
            t.channels = t.channels.or(Some(1));
            &mut out.audio
        }
        _ => return,
    };
    slot.get_or_insert(t);
}

/// A positive sample rate as a whole number.
fn whole(v: f64) -> Option<i32> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "checked against the range of i32"
    )]
    (v.round() >= 1.0 && v < f64::from(i32::MAX)).then_some(v.round() as i32)
}

fn codec(id: &[u8]) -> Option<String> {
    let id = text(id)?;
    let name = match id.as_str() {
        "V_MPEG4/ISO/AVC" => "h264",
        "V_MPEGH/ISO/HEVC" => "hevc",
        "V_AV1" => "av1",
        "V_VP8" => "vp8",
        "V_VP9" => "vp9",
        "V_MPEG4/ISO/SP" | "V_MPEG4/ISO/ASP" | "V_MPEG4/ISO/AP" => "mpeg4",
        "V_THEORA" => "theora",
        "A_OPUS" => "opus",
        "A_VORBIS" => "vorbis",
        "A_FLAC" => "flac",
        "A_MPEG/L3" => "mp3",
        "A_AC3" => "ac3",
        "A_EAC3" => "eac3",
        "A_PCM/INT/LIT" | "A_PCM/INT/BIG" => "pcm",
        "A_PCM/FLOAT/IEEE" => "pcm_float",
        aac if aac == "A_AAC" || aac.starts_with("A_AAC/") => "aac",
        _ => return Some(id),
    };
    Some(name.to_owned())
}

// SPDX-License-Identifier: Apache-2.0
//! The files that hold one audio stream: WAV, AIFF, FLAC, MP3 and AAC (ADTS).

use super::Track;
use super::bytes::{
    Chunks, array, be16, be32, be64, from, le16, le32, millis, positive, text, window,
};

/// The format's name and the stream.
pub(super) fn read(file: &[u8]) -> Option<(&'static str, Track)> {
    if file.starts_with(b"RIFF") {
        return Some(("wav", wav(file)?));
    }
    if file.starts_with(b"FORM") {
        return Some(("aiff", aiff(file)?));
    }
    // ID3 tags stand before MP3 and AAC frames, and before some FLAC files.
    let stream = from(file, id3_len(file));
    if stream.starts_with(b"fLaC") {
        return Some(("flac", flac_stream(stream)?));
    }
    aac(stream)
        .map(|t| ("aac", t))
        .or_else(|| mp3(stream).map(|t| ("mp3", t)))
}

/// The codec of a WAV format tag; the tag's number for one without a common name.
pub(super) fn wave_codec(tag: u16) -> Option<String> {
    Some(match tag {
        0x0001 => "pcm".to_owned(),
        0x0003 => "pcm_float".to_owned(),
        0x0002 | 0x0011 => "adpcm".to_owned(),
        0x0006 => "alaw".to_owned(),
        0x0007 => "mulaw".to_owned(),
        0x0055 => "mp3".to_owned(),
        0x00FF | 0x1610 => "aac".to_owned(),
        0x2000 => "ac3".to_owned(),
        0 => return None,
        other => format!("0x{other:04x}"),
    })
}

fn wav(file: &[u8]) -> Option<Track> {
    if file.get(8..12)? != b"WAVE" {
        return None;
    }
    let mut out: Option<(Track, u64)> = None;
    let mut data = None;
    let chunks = Chunks {
        bytes: from(file, 12),
        big_endian: false,
    };
    for (id, _, c) in chunks {
        match &id {
            b"fmt " => {
                let tag = match le16(c, 0)? {
                    // The extensible form keeps the tag at the start of a GUID.
                    0xFFFE => le16(c, 24)?,
                    tag => tag,
                };
                let track = Track {
                    codec: wave_codec(tag),
                    channels: le16(c, 2).and_then(positive),
                    sample_rate: le32(c, 4).and_then(positive),
                    ..Track::default()
                };
                out = Some((track, u64::from(le32(c, 8)?)));
            }
            // What is there, not what the header says: a writer that could not go back leaves all ones.
            b"data" => {
                data = u64::try_from(c.len()).ok();
                break;
            }
            _ => {}
        }
    }
    let (mut track, bytes_a_second) = out?;
    track.duration_ms = data.and_then(|n| millis(n, bytes_a_second));
    Some(track)
}

fn aiff(file: &[u8]) -> Option<Track> {
    let kind = array::<4>(file, 8)?;
    if !matches!(&kind, b"AIFF" | b"AIFC") {
        return None;
    }
    let mut chunks = Chunks {
        bytes: from(file, 12),
        big_endian: true,
    };
    let (_, _, c) = chunks.find(|(id, _, _)| id == b"COMM")?;
    let frames = u64::from(be32(c, 2)?);
    // An 80-bit float: 15 bits of exponent and a 64-bit mantissa with its leading 1.
    let exponent = u32::from(be16(c, 8)? & 0x7FFF);
    let shift = 16_446u32.checked_sub(exponent)?;
    let rate = be64(c, 10)?.checked_shr(shift)?;
    let codec = if &kind == b"AIFC" {
        match &array::<4>(c, 18)? {
            b"NONE" | b"sowt" | b"twos" => Some("pcm".to_owned()),
            b"fl32" | b"FL32" | b"fl64" | b"FL64" => Some("pcm_float".to_owned()),
            b"ulaw" | b"ULAW" => Some("mulaw".to_owned()),
            other => text(other).map(|t| t.to_ascii_lowercase()),
        }
    } else {
        Some("pcm".to_owned())
    };
    Some(Track {
        codec,
        duration_ms: millis(frames, rate),
        sample_rate: positive(rate),
        channels: be16(c, 0).and_then(positive),
        ..Track::default()
    })
}

/// A FLAC stream from its `fLaC` marker: the first block is always STREAMINFO.
pub(super) fn flac_stream(b: &[u8]) -> Option<Track> {
    if !b.starts_with(b"fLaC") || b.get(4)? & 0x7F != 0 {
        return None;
    }
    // 20 bits of rate, 3 of channels less one, 5 of sample size less one, 36 of samples (0: not known).
    let packed = be64(b, 18)?;
    let rate = packed >> 44;
    let samples = packed & 0xF_FFFF_FFFF;
    positive(rate)?;
    Some(Track {
        codec: Some("flac".to_owned()),
        duration_ms: Some(samples)
            .filter(|&n| n > 0)
            .and_then(|n| millis(n, rate)),
        sample_rate: positive(rate),
        channels: positive((packed >> 41 & 7) + 1),
        ..Track::default()
    })
}

/// The length of the ID3v2 tag a file starts with, 0 without one.
fn id3_len(file: &[u8]) -> usize {
    let read = || -> Option<usize> {
        if !file.starts_with(b"ID3") {
            return None;
        }
        let footer = if file.get(5)? & 0x10 == 0 { 0 } else { 10 };
        let size = array::<4>(file, 6)?;
        let size = size
            .iter()
            .fold(0usize, |v, &b| v << 7 | usize::from(b & 0x7F));
        Some(10 + size + footer)
    };
    read().unwrap_or(0)
}

/// One MPEG audio frame header.
#[derive(Clone, Copy, PartialEq)]
struct Frame {
    /// 3 for MPEG-1, 2 for MPEG-2, 0 for MPEG-2.5.
    version: u8,
    sample_rate: u32,
    channels: i32,
    /// Bits a second.
    bit_rate: u32,
    /// Bytes to the next frame.
    len: usize,
    samples: u32,
}

/// A Layer III header.
fn frame(b: &[u8], at: usize) -> Option<Frame> {
    const RATES_1: [u16; 14] = [
        32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320,
    ];
    const RATES_2: [u16; 14] = [8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160];
    let h = array::<4>(b, at)?;
    let version = h[1] >> 3 & 3;
    // The sync bits, no reserved version, and layer III.
    if h[0] != 0xFF || h[1] & 0xE0 != 0xE0 || version == 1 || h[1] >> 1 & 3 != 1 {
        return None;
    }
    let index = usize::from(h[2] >> 4).checked_sub(1)?;
    let kbits = *if version == 3 { RATES_1 } else { RATES_2 }.get(index)?;
    let base = *[44_100u32, 48_000, 32_000].get(usize::from(h[2] >> 2 & 3))?;
    let sample_rate = match version {
        3 => base,
        2 => base / 2,
        _ => base / 4,
    };
    let samples = if version == 3 { 1152 } else { 576 };
    let bit_rate = u32::from(kbits) * 1000;
    let len = samples / 8 * bit_rate / sample_rate + u32::from(h[2] >> 1 & 1);
    Some(Frame {
        version,
        sample_rate,
        channels: if h[3] >> 6 == 3 { 1 } else { 2 },
        bit_rate,
        len: usize::try_from(len).ok()?,
        samples,
    })
}

/// How far into a file the first MP3 frame may stand.
const MP3_SEARCH: usize = 64 << 10;

fn mp3(b: &[u8]) -> Option<Track> {
    // Two frames in a row of one kind: the sync bits alone turn up in any data.
    let (at, first) = (0..b.len().min(MP3_SEARCH)).find_map(|at| {
        let f = frame(b, at)?;
        let next = frame(b, at + f.len)?;
        (next.version == f.version && next.sample_rate == f.sample_rate).then_some((at, f))
    })?;
    let rate = u64::from(first.sample_rate);
    // The first frame of a file with a varying bit rate counts the frames: `Xing`/`Info` after the side
    // information, or `VBRI` 32 bytes after the header.
    let side = match (first.version == 3, first.channels == 1) {
        (true, false) => 32,
        (true, true) | (false, false) => 17,
        (false, true) => 9,
    };
    let xing = at + 4 + side;
    let counted = match array::<4>(b, xing) {
        Some(id) if matches!(&id, b"Xing" | b"Info") => be32(b, xing + 4)
            .filter(|flags| flags & 1 == 1)
            .and_then(|_| be32(b, xing + 8)),
        _ if array(b, at + 36) == Some(*b"VBRI") => be32(b, at + 50),
        _ => None,
    };
    let duration_ms = match counted.filter(|&n| n > 0) {
        Some(frames) => millis(u64::from(frames) * u64::from(first.samples), rate),
        None => {
            // Taken for a constant bit rate, without the 128-byte tag at the end.
            let mut stream = from(b, at);
            if stream.len() >= 128 && window(stream, stream.len() - 128, 3) == b"TAG" {
                stream = &stream[..stream.len() - 128];
            }
            let bits = u64::try_from(stream.len()).ok()?.checked_mul(8)?;
            millis(bits, u64::from(first.bit_rate))
        }
    };
    Some(Track {
        codec: Some("mp3".to_owned()),
        duration_ms,
        sample_rate: positive(first.sample_rate),
        channels: Some(first.channels),
        ..Track::default()
    })
}

/// An ADTS stream has no header of its own: its frames are counted by their headers.
fn aac(b: &[u8]) -> Option<Track> {
    const RATES: [u32; 13] = [
        96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025,
        8_000, 7_350,
    ];
    let header = |at: usize| -> Option<(u32, u8, usize, u64)> {
        let h = array::<7>(b, at)?;
        // Twelve sync bits and layer 0.
        if h[0] != 0xFF || h[1] & 0xF6 != 0xF0 {
            return None;
        }
        let rate = *RATES.get(usize::from(h[2] >> 2 & 15))?;
        let channels = (h[2] & 1) << 2 | h[3] >> 6;
        let len = usize::from(h[3] & 3) << 11 | usize::from(h[4]) << 3 | usize::from(h[5] >> 5);
        (len >= 7).then_some((rate, channels, len, u64::from(h[6] & 3) + 1))
    };
    let (rate, channels, first, _) = header(0)?;
    // As for MP3, one header may be chance.
    header(first)?;
    let (mut at, mut blocks) = (0, 0u64);
    while let Some((_, _, len, n)) = header(at) {
        blocks += n;
        at += len;
    }
    Some(Track {
        codec: Some("aac".to_owned()),
        duration_ms: millis(blocks.checked_mul(1024)?, u64::from(rate)),
        sample_rate: positive(rate),
        channels: match channels {
            // 0: said inside the stream.
            0 => None,
            7 => Some(8),
            n => Some(i32::from(n)),
        },
        ..Track::default()
    })
}

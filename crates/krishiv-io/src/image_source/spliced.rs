// SPDX-License-Identifier: Apache-2.0
//! The part of a PNG or GIF the decoders are given, as slices of the file: a PNG without its ancillary chunks
//! (`tRNS` apart) and the first frame of a GIF on a screen of its own size, without extensions (the graphic
//! control apart). The `png` and `gif` crates keep colour profiles and other metadata as they open a file, which
//! no reservation covers, and Java's `ImageIO.read`, which Spark decodes with, returns a GIF's first frame at
//! the frame's size.

use std::borrow::Cow;
use std::io::{self, BufRead, Read, Seek, SeekFrom};
use std::ops::Range;

/// A reader over parts laid end to end.
pub(super) struct Spliced<'a> {
    parts: Vec<Cow<'a, [u8]>>,
    /// Where each part starts, and the length of the whole.
    starts: Vec<u64>,
    len: u64,
    pos: u64,
}

impl<'a> Spliced<'a> {
    pub(super) fn of(file: &'a [u8]) -> Self {
        let parts = if file.starts_with(b"\x89PNG\r\n\x1a\n") {
            png(file)
        } else if file.starts_with(b"GIF8") {
            gif(file).unwrap_or_else(|| vec![Cow::Borrowed(file)])
        } else {
            vec![Cow::Borrowed(file)]
        };
        let mut len = 0;
        let starts = parts
            .iter()
            .map(|p| {
                let start = len;
                len += p.len() as u64;
                start
            })
            .collect();
        Self {
            parts,
            starts,
            len,
            pos: 0,
        }
    }
}

impl BufRead for Spliced<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.pos >= self.len {
            return Ok(&[]);
        }
        let i = self.starts.partition_point(|&s| s <= self.pos) - 1;
        let at = usize::try_from(self.pos - self.starts[i]).map_err(io::Error::other)?;
        Ok(&self.parts[i][at..])
    }

    fn consume(&mut self, n: usize) {
        self.pos += n as u64;
    }
}

impl Read for Spliced<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.fill_buf()?.read(buf)?;
        self.consume(n);
        Ok(n)
    }
}

impl Seek for Spliced<'_> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let pos = match to {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::End(d) => self.len.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        };
        self.pos = pos.ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok(self.pos)
    }
}

/// The most runs of kept chunks a PNG is given to the decoder in.
const MAX_PNG_PARTS: usize = 1024;

/// The signature, the critical chunks (an upper-case first letter) and `tRNS`. A chunk that runs past the end of
/// the file is passed on as it is when it is one of those, for the decoder to refuse.
fn png(file: &[u8]) -> Vec<Cow<'_, [u8]>> {
    let mut kept: Vec<Range<usize>> = Vec::new();
    // The index of the parts is under no reservation, so it is bounded: a real file has a handful of runs
    // (its `IDAT`s follow each other). What lies past the bound is dropped, and the decoder refuses the file.
    let mut keep = |r: Range<usize>| {
        let room = kept.len() < MAX_PNG_PARTS;
        match kept.last_mut() {
            Some(last) if last.end == r.start => last.end = r.end,
            _ if room => kept.push(r),
            _ => {}
        }
    };
    keep(0..8);
    let mut at = 8;
    while let Some(head) = file.get(at..at + 8) {
        let len = u32::from_be_bytes([head[0], head[1], head[2], head[3]]);
        let end = usize::try_from(len)
            .ok()
            .and_then(|len| at.checked_add(len)?.checked_add(12))
            .map_or(file.len(), |end| end.min(file.len()));
        if head[4].is_ascii_uppercase() || &head[4..] == b"tRNS" {
            keep(at..end);
        }
        if &head[4..] == b"IEND" {
            break;
        }
        at = end;
    }
    kept.into_iter().map(|r| Cow::Borrowed(&file[r])).collect()
}

/// The length of a GIF colour table that `flags` announces.
fn table(flags: u8) -> usize {
    if flags & 0x80 == 0 {
        0
    } else {
        3 << ((flags & 7) + 1)
    }
}

/// Past the data sub-blocks that start at `at`, their terminator included.
fn past_sub_blocks(file: &[u8], mut at: usize) -> Option<usize> {
    loop {
        let len = usize::from(*file.get(at)?);
        at += 1 + len;
        if len == 0 {
            return Some(at);
        }
    }
}

/// `None` when the file ends before its screen descriptor and colour table. A file that ends or breaks later keeps
/// what the decoder needs to say so.
fn gif(file: &[u8]) -> Option<Vec<Cow<'_, [u8]>>> {
    let mut head: [u8; 13] = file.get(..13)?.try_into().ok()?;
    let mut at = 13 + table(head[10]);
    let palette = file.get(13..at)?;
    // Only the last graphic control before the frame applies to it: keeping one bounds the parts, which
    // no reservation covers, whatever the file repeats.
    let mut control: Option<Cow<'_, [u8]>> = None;
    loop {
        match file.get(at..at + 2) {
            Some(&[0x21, label]) => {
                let Some(end) = past_sub_blocks(file, at + 2) else {
                    break;
                };
                match label {
                    0xF9 => control = Some(Cow::Borrowed(&file[at..end])),
                    // A control before a plain text block belongs to that block.
                    0x01 => control = None,
                    _ => {}
                }
                at = end;
            }
            Some(&[0x2C, _]) => {
                let Some(mut image) = file
                    .get(at..at + 10)
                    .and_then(|b| <[u8; 10]>::try_from(b).ok())
                else {
                    break;
                };
                // The screen is the frame, and the frame starts at its corner.
                head[6..10].copy_from_slice(&image[5..9]);
                image[1..5].fill(0);
                // The colour table, the code size and the data.
                let data = at + 10;
                let end = past_sub_blocks(file, data + table(image[9]) + 1).unwrap_or(file.len());
                let mut parts = vec![Cow::Owned(head.to_vec()), Cow::Borrowed(palette)];
                parts.extend(control.take());
                parts.push(Cow::Owned(image.to_vec()));
                parts.push(Cow::Borrowed(&file[data..end]));
                parts.push(Cow::Borrowed(&b";"[..]));
                return Some(parts);
            }
            _ => break,
        }
    }
    // No frame: the decoder finds none.
    let mut parts = vec![Cow::Owned(head.to_vec()), Cow::Borrowed(palette)];
    parts.extend(control.take());
    Some(parts)
}

#[cfg(test)]
mod tests {
    use std::io::{Read as _, Seek as _, SeekFrom};

    use super::Spliced;

    fn all(file: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        Spliced::of(file).read_to_end(&mut out).expect("read");
        out
    }

    fn chunk(tag: &[u8; 4], data: &[u8]) -> Vec<u8> {
        let mut c = u32::try_from(data.len())
            .expect("len")
            .to_be_bytes()
            .to_vec();
        c.extend_from_slice(tag);
        c.extend_from_slice(data);
        c.extend_from_slice(&[0; 4]);
        c
    }

    #[test]
    fn a_png_keeps_critical_chunks_and_trns() {
        let sig = b"\x89PNG\r\n\x1a\n".to_vec();
        let [ihdr, iccp, trns, text, idat] = [
            chunk(b"IHDR", &[1; 13]),
            chunk(b"iCCP", &[2; 40]),
            chunk(b"tRNS", &[0, 3]),
            chunk(b"tEXt", &[4; 9]),
            chunk(b"IDAT", &[5; 6]),
        ];
        let file = [&sig[..], &ihdr, &iccp, &trns, &text, &idat].concat();
        assert_eq!(all(&file), [&sig[..], &ihdr, &trns, &idat].concat());
        // A cut ancillary chunk is dropped, a cut critical one kept.
        let cut = [&sig[..], &ihdr, &iccp[..20]].concat();
        assert_eq!(all(&cut), [&sig[..], &ihdr].concat());
        let cut = [&sig[..], &ihdr, &idat[..10]].concat();
        assert_eq!(all(&cut), cut);
    }

    /// A 4x3 first frame at (2, 1) of an 8x6 screen, with an application extension, a graphic control and a
    /// second frame.
    #[test]
    fn a_gif_is_its_first_frame_on_a_screen_of_the_frames_size() {
        let screen = |w: u8, h: u8| [b'G', b'I', b'F', b'8', b'9', b'a', w, 0, h, 0, 0x80, 0, 0];
        let palette = [9u8; 6];
        let app = [0x21, 0xFF, 2, 7, 7, 0];
        let control = [0x21, 0xF9, 4, 1, 0, 0, 0, 0];
        let descriptor = |x: u8, y: u8| [0x2C, x, 0, y, 0, 4, 0, 3, 0, 0];
        let data = [2, 2, 1, 2, 0];
        let file = [
            &screen(8, 6)[..],
            &palette,
            &app,
            &control,
            &descriptor(2, 1),
            &data,
            &descriptor(0, 0),
            &data,
            b";",
        ]
        .concat();
        let want = [
            &screen(4, 3)[..],
            &palette,
            &control,
            &descriptor(0, 0),
            &data,
            b";",
        ]
        .concat();
        assert_eq!(all(&file), want);
        // A file with no frame keeps its screen; a cut header is passed on.
        assert_eq!(
            all(&file[..19 + app.len()]),
            [&screen(8, 6)[..], &palette].concat()
        );
        assert_eq!(all(&file[..15]), &file[..15]);
    }

    /// Whatever a file repeats, the index of its parts stays small.
    #[test]
    fn the_parts_are_bounded() {
        let mut gif = b"GIF89a\x01\0\x01\0\0\0\0".to_vec();
        gif.extend([0x21, 0xF9, 0].repeat(100_000));
        assert!(Spliced::of(&gif).parts.len() <= 6);
        gif.extend([0x2C, 0, 0, 0, 0, 1, 0, 1, 0, 0, 2, 2, 0x44, 1, 0, b';']);
        assert!(Spliced::of(&gif).parts.len() <= 7);
        let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
        for _ in 0..100_000 {
            png.extend(chunk(b"IDAT", &[]));
            png.extend(chunk(b"tEXt", &[]));
        }
        assert_eq!(Spliced::of(&png).parts.len(), super::MAX_PNG_PARTS);
        // Nothing past the end chunk is read.
        let ended = [&png[..8], &chunk(b"IEND", &[]), &chunk(b"IDAT", &[1])].concat();
        assert_eq!(all(&ended), [&png[..8], &chunk(b"IEND", &[])].concat());
    }

    #[test]
    fn seeks_and_reads_across_parts() {
        let mut r = Spliced::of(b"plain");
        assert_eq!(r.seek(SeekFrom::End(-3)).expect("seek"), 2);
        let mut b = [0; 8];
        assert_eq!(r.read(&mut b).expect("read"), 3);
        assert_eq!(&b[..3], b"ain");
        assert_eq!(r.seek(SeekFrom::Current(-1)).expect("seek"), 4);
        assert!(r.seek(SeekFrom::Current(-9)).is_err());
        assert_eq!(r.seek(SeekFrom::Start(9)).expect("seek"), 9);
        assert_eq!(r.read(&mut b).expect("read"), 0);
    }
}

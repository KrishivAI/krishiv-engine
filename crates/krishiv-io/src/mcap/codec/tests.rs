// SPDX-License-Identifier: Apache-2.0

//! Tests of the chunk decompressors.

use super::*;

/// XXH32 with seed 0, the checksum of LZ4 frames (for the test encoder
/// below; the decoder skips checksums).
pub(crate) fn xxh32(data: &[u8]) -> u32 {
    const P1: u32 = 0x9E37_79B1;
    const P2: u32 = 0x85EB_CA77;
    const P3: u32 = 0xC2B2_AE3D;
    const P4: u32 = 0x27D4_EB2F;
    const P5: u32 = 0x1656_67B1;
    let word = |b: &[u8]| u32::from_le_bytes(b.try_into().unwrap());
    let round = |acc: u32, w: u32| {
        acc.wrapping_add(w.wrapping_mul(P2))
            .rotate_left(13)
            .wrapping_mul(P1)
    };
    let mut rest = data;
    let mut h = if data.len() >= 16 {
        let mut v = [P1.wrapping_add(P2), P2, 0, 0_u32.wrapping_sub(P1)];
        while rest.len() >= 16 {
            for (i, lane) in v.iter_mut().enumerate() {
                *lane = round(*lane, word(&rest[i * 4..i * 4 + 4]));
            }
            rest = &rest[16..];
        }
        v[0].rotate_left(1)
            .wrapping_add(v[1].rotate_left(7))
            .wrapping_add(v[2].rotate_left(12))
            .wrapping_add(v[3].rotate_left(18))
    } else {
        P5
    };
    h = h.wrapping_add(u32::try_from(data.len()).unwrap());
    while rest.len() >= 4 {
        h = h
            .wrapping_add(word(&rest[..4]).wrapping_mul(P3))
            .rotate_left(17)
            .wrapping_mul(P4);
        rest = &rest[4..];
    }
    for b in rest {
        h = h
            .wrapping_add(u32::from(*b).wrapping_mul(P5))
            .rotate_left(11)
            .wrapping_mul(P1);
    }
    h ^= h >> 15;
    h = h.wrapping_mul(P2);
    h ^= h >> 13;
    h = h.wrapping_mul(P3);
    h ^ (h >> 16)
}

/// An LZ4 frame of `blocks` (each compressed independently), with the
/// given flags, as a reference encoder would write it: a valid header
/// checksum and, with `checksums`, valid block and content checksums.
pub(crate) fn lz4_frame(data: &[u8], block: usize, checksums: bool) -> Vec<u8> {
    let mut out = LZ4_MAGIC.to_le_bytes().to_vec();
    let flg = 0b0110_0000 | if checksums { 0b1_0100 } else { 0 };
    let descriptor = [flg, 0x40];
    out.extend_from_slice(&descriptor);
    out.push(xxh32(&descriptor).to_le_bytes()[1]);
    for piece in data.chunks(block) {
        let c = lz4_flex::block::compress(piece);
        let stored = if c.len() < piece.len() {
            out.extend_from_slice(&u32::try_from(c.len()).unwrap().to_le_bytes());
            &c[..]
        } else {
            let word = u32::try_from(piece.len()).unwrap() | 0x8000_0000;
            out.extend_from_slice(&word.to_le_bytes());
            piece
        };
        out.extend_from_slice(stored);
        if checksums {
            out.extend_from_slice(&xxh32(stored).to_le_bytes());
        }
    }
    out.extend_from_slice(&[0; 4]);
    if checksums {
        out.extend_from_slice(&xxh32(data).to_le_bytes());
    }
    out
}

#[test]
fn xxh32_matches_the_reference() {
    assert_eq!(xxh32(b""), 0x02CC_5D05);
    assert_eq!(xxh32(b"a"), 0x550D_7456);
    assert_eq!(xxh32(b"abc"), 0x32D1_53FF);
    assert_eq!(
        xxh32(b"Nobody inspects the spammish repetition"),
        0xE229_3B2F
    );
}

/// Decodes `src` fed `step` bytes at a time into a `dst` of `out` bytes.
/// A call that takes and gives nothing gets a larger piece next, and
/// fails the test once the piece already reaches the end of `src`.
fn run(d: &mut dyn Decompressor, src: &[u8], total: usize, step: usize, out: usize) -> Vec<u8> {
    let mut result = Vec::new();
    let mut pos = 0;
    let mut extra = 0;
    let mut buf = vec![0; out];
    while result.len() < total {
        let end = (pos + step.max(d.next_read_size()) + extra).min(src.len());
        let room = out.min(total - result.len());
        let r = d.decompress(&src[pos..end], &mut buf[..room]).unwrap();
        if r.consumed == 0 && r.wrote == 0 {
            assert!(end < src.len(), "no progress with the rest of the data");
            extra = (extra * 2).max(1);
        } else {
            extra = 0;
        }
        pos += r.consumed;
        result.extend_from_slice(&buf[..r.wrote]);
    }
    result
}

#[test]
fn lz4_frames_decode_in_any_pieces() {
    let data: Vec<u8> = (0..200_000_u32)
        .map(|i| ((i % 251) ^ (i / 997)).to_le_bytes()[0])
        .collect();
    for checksums in [false, true] {
        let frame = lz4_frame(&data, 64 << 10, checksums);
        for (step, out) in [(1, 1), (7, 3), (1 << 20, 1 << 20), (5, 70_000)] {
            let mut d = Lz4Chunk::default();
            assert_eq!(run(&mut d, &frame, data.len(), step, out), data);
            d.reset().unwrap();
            assert_eq!(run(&mut d, &frame, data.len(), step, out), data);
        }
    }
}

#[test]
fn lz4_linked_blocks_from_liblz4() {
    // tests/fixtures/mcap/make-lz4-linked.py: liblz4's default frame.
    let frame = include_bytes!("../../../tests/fixtures/mcap/lz4-linked-blocks.lz4");
    let mut x: u32 = 0x9E37_79B9;
    let pattern: Vec<u8> = (0..3001)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x.to_le_bytes()[0]
        })
        .collect();
    let data: Vec<u8> = (0..300_000).map(|i| pattern[i % 3001]).collect();
    for (step, out) in [(1, 1), (7, 3), (1 << 20, 1 << 20), (5, 70_000)] {
        let mut d = Lz4Chunk::default();
        assert_eq!(run(&mut d, frame, data.len(), step, out), data);
        d.reset().unwrap();
        assert_eq!(run(&mut d, frame, data.len(), step, out), data);
    }
    let mut codecs = decompressors();
    assert_eq!(
        inflate(&mut codecs, "lz4", frame, data.len()).unwrap(),
        data
    );
}

#[test]
fn lz4_skippable_frames_and_raw_blocks() {
    let mut src = 0x184D_2A53_u32.to_le_bytes().to_vec();
    src.extend_from_slice(&3_u32.to_le_bytes());
    src.extend_from_slice(b"xyz");
    let raw = b"plain";
    src.extend_from_slice(&LZ4_MAGIC.to_le_bytes());
    src.extend_from_slice(&[0x60, 0x40, 0]);
    src.extend_from_slice(&(5_u32 | 0x8000_0000).to_le_bytes());
    src.extend_from_slice(raw);
    src.extend_from_slice(&[0; 4]);
    let mut d = Lz4Chunk::default();
    assert_eq!(run(&mut d, &src, 5, 2, 2), raw);
}

#[test]
fn lz4_garbage_is_an_error() {
    let cases: [&[u8]; 5] = [
        b"nope",
        &[0x04, 0x22, 0x4D, 0x18, 0x00, 0x40, 0x00],
        &[0x04, 0x22, 0x4D, 0x18, 0x60, 0x10, 0x00],
        // A 1 GiB block in a 64 KiB frame.
        &[0x04, 0x22, 0x4D, 0x18, 0x60, 0x40, 0x00, 0, 0, 0, 0x40],
        // A block that does not decode.
        &[
            0x04, 0x22, 0x4D, 0x18, 0x60, 0x40, 0x00, 3, 0, 0, 0, 0xF0, 0xFF, 0xFF,
        ],
    ];
    for src in cases {
        let mut d = Lz4Chunk::default();
        let mut out = [0; 64];
        assert!(d.decompress(src, &mut out).is_err(), "{src:?}");
    }
}

#[test]
fn crc32_eight_at_a_time_matches_one_at_a_time() {
    fn bytewise(crc: u32, data: &[u8]) -> u32 {
        !data.iter().fold(!crc, |c, b| {
            let mut c = c ^ u32::from(*b);
            for _ in 0..8 {
                c = if c & 1 == 0 {
                    c >> 1
                } else {
                    0xEDB8_8320 ^ (c >> 1)
                };
            }
            c
        })
    }
    let data: Vec<u8> = (0..300_u32)
        .map(|i| i.wrapping_mul(2_654_435_761).to_le_bytes()[2])
        .collect();
    // Every length and start, so every remainder and alignment.
    for start in 0..9 {
        for end in start..data.len() {
            let part = &data[start..end];
            assert_eq!(crc32(part), bytewise(0, part), "{start}..{end}");
            assert_eq!(
                crc32_extend(0x1234_5678, part),
                bytewise(0x1234_5678, part),
                "{start}..{end}"
            );
        }
    }
}

#[test]
fn crc32_matches_the_reference() {
    assert_eq!(crc32(b""), 0);
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    assert_eq!(crc32_extend(crc32(b"1234"), b"56789"), 0xCBF4_3926);
    assert_eq!(crc32_extend(crc32(b""), b"123456789"), 0xCBF4_3926);
    assert_eq!(
        crc32(b"The quick brown fox jumps over the lazy dog"),
        0x414F_A339
    );
}

#[test]
fn inflate_is_exact() {
    let data: Vec<u8> = (0..70_000_u32).map(|i| (i % 7) as u8).collect();
    let mut codecs = decompressors();
    let z = zstd::bulk::compress(&data, 3).unwrap();
    assert_eq!(inflate(&mut codecs, "zstd", &z, data.len()).unwrap(), data);
    let l = lz4_frame(&data, 64 << 10, false);
    assert_eq!(inflate(&mut codecs, "lz4", &l, data.len()).unwrap(), data);
    // Claiming more than the data holds, or an unknown codec.
    assert!(inflate(&mut codecs, "lz4", &l, data.len() + 1).is_err());
    assert!(inflate(&mut codecs, "zstd", &z, data.len() + 1).is_err());
    assert!(inflate(&mut codecs, "bz2", &z, 1).is_err());
    // The codecs still work after an error.
    assert_eq!(inflate(&mut codecs, "lz4", &l, data.len()).unwrap(), data);
    assert!(scratch_bytes("lz4", 10) < scratch_bytes("lz4", 1 << 20));
    assert_eq!(scratch_bytes("zstd", 1 << 20), ZSTD_OVERHEAD);
    // Empty data, and a frame that is not zstd.
    assert!(inflate(&mut codecs, "zstd", &[], 0).unwrap().is_empty());
    assert!(inflate(&mut codecs, "zstd", &[], 1).is_err());
    assert!(inflate(&mut codecs, "zstd", b"garbage!", 8).is_err());
    assert_eq!(inflate(&mut codecs, "zstd", &z, data.len()).unwrap(), data);
}

#[test]
fn zstd_chunks_need_no_window() {
    // A frame declaring a 64 MiB window, with no content size: inflated
    // straight into its 1,000-byte output.
    let data = vec![7_u8; 1000];
    let mut c = zstd::bulk::Compressor::new(19).unwrap();
    c.set_parameter(zstd::zstd_safe::CParameter::WindowLog(26))
        .unwrap();
    c.set_parameter(zstd::zstd_safe::CParameter::ContentSizeFlag(false))
        .unwrap();
    let mut frame = Vec::new();
    {
        let mut e = zstd::stream::Encoder::with_context(&mut frame, c.context_mut());
        std::io::Write::write_all(&mut e, &data).unwrap();
        e.finish().unwrap();
    }
    let mut codecs = decompressors();
    assert_eq!(inflate(&mut codecs, "zstd", &frame, 1000).unwrap(), data);
    assert!(inflate(&mut codecs, "zstd", &frame, 999).is_err());
    // A reset releases the streaming context and its window.
    let mut d = ZstdChunk::default();
    assert_eq!(run(&mut d, &frame, 1000, 1 << 20, 1 << 20), data);
    assert!(d.ctx.is_some());
    d.reset().unwrap();
    assert!(d.ctx.is_none());
    assert_eq!(run(&mut d, &frame, 1000, 1 << 20, 1 << 20), data);
}

#[test]
fn lz4_inflates_whole_frames_only() {
    let data: Vec<u8> = (0..70_000_u32).map(|i| (i % 7) as u8).collect();
    let l = lz4_frame(&data, 64 << 10, false);
    let mut codecs = decompressors();
    // Decoding past the size (the rest of a block), a frame without its
    // end mark, and bytes after the last frame.
    assert!(inflate(&mut codecs, "lz4", &l, data.len() - 1).is_err());
    assert!(inflate(&mut codecs, "lz4", &l[..l.len() - 4], data.len()).is_err());
    let mut extra = l.clone();
    extra.extend_from_slice(b"xy");
    assert!(inflate(&mut codecs, "lz4", &extra, data.len()).is_err());
    // A skippable frame after the last frame decodes to nothing.
    let mut skip = l.clone();
    skip.extend_from_slice(&0x184D_2A50_u32.to_le_bytes());
    skip.extend_from_slice(&2_u32.to_le_bytes());
    skip.extend_from_slice(b"ok");
    assert_eq!(
        inflate(&mut codecs, "lz4", &skip, data.len()).unwrap(),
        data
    );
}

#[test]
fn lz4_block_buffer_holds_no_more_than_the_largest_block() {
    // A 3 MiB block, then a 4 MiB one, stored raw (incompressible) or
    // compressed: the block buffer is sized to each, never doubled past
    // the largest block.
    let mut x: u32 = 0x2545_F491;
    let noise: Vec<u8> = (0..(7_u32 << 20))
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x.to_le_bytes()[0]
        })
        .collect();
    let pattern: Vec<u8> = (0..(7_u32 << 20)).map(|i| (i % 251) as u8).collect();
    for data in [noise, pattern] {
        let mut frame = LZ4_MAGIC.to_le_bytes().to_vec();
        // Independent blocks of up to 4 MiB.
        frame.extend_from_slice(&[0x60, 0x70, 0x00]);
        for piece in [&data[..3 << 20], &data[3 << 20..]] {
            let c = lz4_flex::block::compress(piece);
            if c.len() < piece.len() {
                frame.extend_from_slice(&u32::try_from(c.len()).unwrap().to_le_bytes());
                frame.extend_from_slice(&c);
            } else {
                let word = u32::try_from(piece.len()).unwrap() | 0x8000_0000;
                frame.extend_from_slice(&word.to_le_bytes());
                frame.extend_from_slice(piece);
            }
        }
        frame.extend_from_slice(&[0; 4]);
        let mut d = Lz4Chunk::default();
        let mut out = vec![0; data.len()];
        let (mut read, mut wrote) = (0, 0);
        while wrote < data.len() {
            let r = d.decompress(&frame[read..], &mut out[wrote..]).unwrap();
            assert!(
                d.pending.capacity() <= LZ4_BLOCK_MAX,
                "{}",
                d.pending.capacity()
            );
            assert!(r.consumed + r.wrote > 0, "the decoder made no progress");
            read += r.consumed;
            wrote += r.wrote;
        }
        assert_eq!(out, data);
    }
}

#[test]
fn small_blocks_in_a_frame_of_large_ones_zero_the_buffer_once() {
    // 64 blocks of 32 KiB, each half noise, so each is stored in about
    // 16 KiB and could (by its length alone) inflate to the frame's
    // whole 4 MiB block size.
    let mut x = 0x2545_F491_u32;
    let mut data = Vec::new();
    for _ in 0..64 {
        for _ in 0..(16 << 10) {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            data.push(x.to_le_bytes()[0]);
        }
        data.extend_from_slice(&[0; 16 << 10]);
    }
    let mut frame = LZ4_MAGIC.to_le_bytes().to_vec();
    frame.extend_from_slice(&[0x60, 0x70, 0x00]);
    for piece in data.chunks(32 << 10) {
        let c = lz4_flex::block::compress(piece);
        assert!(c.len() > 16 << 10 && c.len() < piece.len(), "{}", c.len());
        assert_eq!(lz4_block_bound(c.len()).min(LZ4_BLOCK_MAX), LZ4_BLOCK_MAX);
        frame.extend_from_slice(&u32::try_from(c.len()).unwrap().to_le_bytes());
        frame.extend_from_slice(&c);
    }
    frame.extend_from_slice(&[0; 4]);
    let mut d = Lz4Chunk::default();
    assert_eq!(d.inflate_all(&frame, data.len()).unwrap(), data);
    // Zeroed once for the first block, not 64 times.
    assert_eq!(d.zeroed, LZ4_BLOCK_MAX);
    assert!(d.pending.capacity() <= LZ4_BLOCK_MAX);
}

#[test]
fn a_run_of_growing_blocks_zeroes_a_bounded_multiple_of_the_largest() {
    // Raw blocks of 1, 2, ... 2048 bytes: each needs a little more room
    // than the last.
    let mut frame = LZ4_MAGIC.to_le_bytes().to_vec();
    frame.extend_from_slice(&[0x60, 0x40, 0x00]);
    let mut data = Vec::new();
    for n in 1..=2048_usize {
        let piece: Vec<u8> = (0..n).map(|i| (i % 251).to_le_bytes()[0]).collect();
        let word = u32::try_from(n).unwrap() | 0x8000_0000;
        frame.extend_from_slice(&word.to_le_bytes());
        frame.extend_from_slice(&piece);
        data.extend_from_slice(&piece);
    }
    frame.extend_from_slice(&[0; 4]);
    let mut d = Lz4Chunk::default();
    assert_eq!(d.inflate_all(&frame, data.len()).unwrap(), data);
    // Doubling: at most about twice the largest block, not the sum of
    // every block (about 2 MiB).
    assert!(d.zeroed <= 4 * 2048, "{}", d.zeroed);
}

#[test]
fn lz4_history_stays_within_its_window() {
    // A linked frame of 4 MiB blocks (each compressed alone, which a
    // linked frame allows).
    let data: Vec<u8> = (0..(9_u32 << 20)).map(|i| (i % 251) as u8).collect();
    let mut frame = LZ4_MAGIC.to_le_bytes().to_vec();
    frame.extend_from_slice(&[0x40, 0x70, 0x00]);
    for piece in data.chunks(LZ4_BLOCK_MAX) {
        let c = lz4_flex::block::compress(piece);
        frame.extend_from_slice(&u32::try_from(c.len()).unwrap().to_le_bytes());
        frame.extend_from_slice(&c);
    }
    frame.extend_from_slice(&[0; 4]);
    let mut d = Lz4Chunk::default();
    let mut out = vec![0; data.len()];
    let (mut read, mut wrote) = (0, 0);
    while wrote < data.len() {
        let r = d.decompress(&frame[read..], &mut out[wrote..]).unwrap();
        assert!(
            d.history.capacity() <= LZ4_HISTORY,
            "{}",
            d.history.capacity()
        );
        assert!(d.history.len() <= LZ4_HISTORY);
        assert!(r.consumed + r.wrote > 0, "the decoder made no progress");
        read += r.consumed;
        wrote += r.wrote;
    }
    assert_eq!(out, data);
    assert_eq!(window(&d.history), &data[data.len() - LZ4_WINDOW..]);
}

#[test]
fn small_linked_blocks_do_not_move_the_whole_window_each() {
    // A linked frame: one 64 KiB block, then 20,000 one-byte raw
    // blocks, each added to the window.
    let data: Vec<u8> = (0..LZ4_WINDOW + 20_000)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let mut frame = LZ4_MAGIC.to_le_bytes().to_vec();
    frame.extend_from_slice(&[0x40, 0x40, 0x00]);
    let (head, tail) = data.split_at(LZ4_WINDOW);
    let c = lz4_flex::block::compress(head);
    frame.extend_from_slice(&u32::try_from(c.len()).unwrap().to_le_bytes());
    frame.extend_from_slice(&c);
    for b in tail {
        frame.extend_from_slice(&0x8000_0001_u32.to_le_bytes());
        frame.push(*b);
    }
    frame.extend_from_slice(&[0; 4]);
    let mut d = Lz4Chunk::default();
    assert_eq!(d.inflate_all(&frame, data.len()).unwrap(), data);
    // Moving the window for every block would move about
    // 20,000 * 64 KiB; amortised, it is at most one window per window
    // appended.
    assert!(d.moved <= LZ4_WINDOW, "{}", d.moved);
    assert_eq!(window(&d.history), &data[data.len() - LZ4_WINDOW..]);
}

#[test]
fn zstd_streams_and_resets() {
    let data: Vec<u8> = (0..100_000_u32).map(|i| (i % 13) as u8).collect();
    let frame = zstd::bulk::compress(&data, 3).unwrap();
    let mut d = ZstdChunk::default();
    assert_eq!(run(&mut d, &frame, data.len(), 11, 4096), data);
    d.reset().unwrap();
    assert_eq!(run(&mut d, &frame, data.len(), 1 << 20, 1 << 20), data);
    let mut out = [0; 16];
    assert!(
        ZstdChunk::default()
            .decompress(b"garbage!", &mut out)
            .is_err()
    );
}

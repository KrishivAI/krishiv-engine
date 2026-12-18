// SPDX-License-Identifier: Apache-2.0
//! The codec state an Arrow write context keeps between frames, measured:
//! the LZ4 frame encoder and the zstd compression context. The spill
//! manager keeps a few contexts for the next writes and drops one whose
//! state is too large to keep (`ManagerInner::keep_context`).
//!
//! Arrow compresses each buffer of a batch on its own, through the
//! `IpcWriteContext`. The LZ4 encoder's buffers are fixed by the pinned
//! 256 KiB block. A zstd context grows with the largest buffer compressed,
//! up to the level's window (zstd sizes its tables for the input when the
//! input is smaller than the window), so its bound depends on the level and
//! on the largest buffer.
//!
//! The figures were measured for lz4_flex 0.14.0 and zstd 0.14.3 (zstd-safe
//! 8.2.0): bytes the Rust allocator held for the encoder after frames of
//! 1 KiB to 64 MiB, and `CCtx::sizeof` after one compression of 64 KiB,
//! 1 MiB, 4 MiB and 16 MiB at every level (zstd's own allocations are not
//! seen by the Rust allocator). The test
//! `the_zstd_bounds_cover_the_measured_context` checks the bounds against
//! the linked zstd, so a dependency upgrade that grows the context fails it.

use super::SpillCodec;

/// What a writer's LZ4 frame encoder holds at the pinned 256 KiB block: the
/// block buffer, its compress bound and the hash table (566,906 bytes
/// measured, whatever the frame size), rounded up.
const LZ4_ENCODER: usize = 576 << 10;

/// Room for what the context holds besides the codec (the flatbuffer
/// builder) and for allocator rounding.
const SLACK: usize = 64 << 10;

/// The largest buffer of each size class, as a power of two.
const CLASS_LOG: [u32; 4] = [16, 20, 22, 24];

/// `CCtx::sizeof` at levels below 0 (zstd's fast levels, down to -131072),
/// for a largest buffer of at most 64 KiB, 1 MiB, 4 MiB and 16 MiB.
const ZSTD_FAST: [usize; 4] = [287_776, 549_920, 549_920, 549_920];

/// The level zstd compresses at when asked for level 0.
const ZSTD_CLEVEL_DEFAULT: usize = 3;

/// `CCtx::sizeof` at levels 1 to 22 (zstd caps a higher level at 22), by
/// size class as [`ZSTD_FAST`].
const ZSTD_LEVELS: [[usize; 4]; 22] = [
    [304_160, 582_688, 582_688, 582_688],
    [402_464, 779_296, 779_296, 779_296],
    [664_608, 1_303_584, 1_303_584, 1_303_584],
    [1_057_824, 2_614_304, 2_614_304, 2_614_304],
    [926_752, 3_138_592, 3_138_592, 3_138_592],
    [926_752, 3_138_592, 3_138_592, 3_138_592],
    [926_752, 5_760_032, 5_760_032, 5_760_032],
    [926_752, 5_760_032, 5_760_032, 5_760_032],
    [926_752, 11_002_912, 11_002_912, 11_002_912],
    [926_752, 11_002_912, 21_488_672, 21_488_672],
    [1_319_968, 11_002_912, 21_488_672, 21_488_672],
    [1_319_968, 11_002_912, 42_460_192, 42_460_192],
    [1_469_216, 17_294_368, 34_071_584, 34_071_584],
    [1_791_455, 17_294_368, 50_848_800, 50_848_800],
    [1_791_455, 17_294_368, 67_626_016, 67_626_016],
    [1_791_455, 17_443_616, 34_220_832, 34_220_832],
    [1_791_455, 17_443_616, 50_998_048, 50_998_048],
    [1_791_455, 18_088_094, 51_642_526, 51_642_526],
    [1_791_455, 18_088_094, 51_642_526, 85_196_958],
    [1_791_455, 18_088_094, 68_419_742, 169_083_038],
    [1_791_455, 18_088_094, 68_419_742, 202_637_470],
    [1_791_455, 18_088_094, 68_419_742, 269_746_334],
];

impl SpillCodec {
    /// Bytes of codec state a write context holds once it has compressed a
    /// buffer of `largest_buffer` bytes: 0 without a codec, the LZ4
    /// encoder's fixed buffers, or the zstd context at `zstd_level`
    /// (`krishiv.spill.zstd.level`). It never shrinks while the context
    /// lives.
    #[must_use]
    pub(crate) fn retained_scratch_bytes(self, zstd_level: i64, largest_buffer: usize) -> usize {
        match self {
            Self::None => 0,
            Self::Lz4 => LZ4_ENCODER,
            Self::Zstd => zstd_context(zstd_level, largest_buffer).saturating_add(SLACK),
        }
    }
}

/// The zstd context's size at `level` after a buffer of `largest` bytes.
fn zstd_context(level: i64, largest: usize) -> usize {
    let row = match usize::try_from(level) {
        Err(_) => &ZSTD_FAST,
        // zstd reads level 0 as its default, `ZSTD_CLEVEL_DEFAULT` (3).
        Ok(0) => &ZSTD_LEVELS[ZSTD_CLEVEL_DEFAULT - 1],
        Ok(l) => &ZSTD_LEVELS[l.min(ZSTD_LEVELS.len()) - 1],
    };
    let class = CLASS_LOG
        .iter()
        .position(|&log| largest <= 1 << log)
        .unwrap_or(CLASS_LOG.len() - 1);
    let top = CLASS_LOG.len() - 1;
    if class < top || largest <= 1 << CLASS_LOG[top] || row[top] == row[top - 1] {
        // Within the measured classes, or the level's window is already
        // reached at 4 MiB (the context stopped growing).
        return row[class];
    }
    // Past 16 MiB at a level whose window is larger: the tables grow at most
    // in step with the input, so scale the 16 MiB figure.
    row[top].saturating_mul(largest.div_ceil(1 << CLASS_LOG[top]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bounds_follow_the_codec_the_level_and_the_largest_buffer() {
        assert_eq!(SpillCodec::None.retained_scratch_bytes(1, 1 << 30), 0);
        assert_eq!(SpillCodec::Lz4.retained_scratch_bytes(1, 0), LZ4_ENCODER);
        assert_eq!(
            SpillCodec::Lz4.retained_scratch_bytes(22, 1 << 30),
            LZ4_ENCODER
        );
        let zstd = |level, n| SpillCodec::Zstd.retained_scratch_bytes(level, n) - SLACK;
        assert_eq!(zstd(1, 1000), 304_160);
        assert_eq!(zstd(1, 1 << 30), 582_688);
        assert_eq!(zstd(-131_072, 1 << 20), 549_920);
        assert_eq!(zstd(0, 1 << 16), 664_608, "level 0 is zstd's default, 3");
        assert_eq!(zstd(0, 1 << 20), zstd(3, 1 << 20));
        assert_eq!(zstd(3, (1 << 20) + 1), 1_303_584);
        assert_eq!(zstd(40, 1 << 24), 269_746_334, "a level past 22 is 22");
        // Past 16 MiB a level with a larger window scales; a saturated one stays.
        assert_eq!(zstd(22, (1 << 25) + 1), 269_746_334 * 3);
        assert_eq!(zstd(9, 1 << 30), 11_002_912);
    }

    /// Compressible bytes, as a column's buffer would be.
    fn input(n: usize) -> Vec<u8> {
        let mut x: u64 = 1;
        (0..n)
            .map(|i| {
                x = x
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                if i % 3 == 0 {
                    x.to_be_bytes()[0]
                } else {
                    u8::try_from(i % 251).unwrap_or(0)
                }
            })
            .collect()
    }

    /// The context Arrow keeps (a `zstd::bulk::Compressor` reused across
    /// buffers) after a large buffer and then a small one.
    fn measured(level: i32, n: usize, data: &[u8]) -> usize {
        let mut z = zstd::bulk::Compressor::new(level).unwrap();
        let mut out = Vec::with_capacity(zstd::zstd_safe::compress_bound(n));
        z.compress_to_buffer(&data[..n], &mut out).unwrap();
        out.clear();
        z.compress_to_buffer(&data[..1024], &mut out).unwrap();
        z.context_mut().sizeof()
    }

    #[test]
    fn the_zstd_bounds_cover_the_measured_context() {
        let data = input(4 << 20);
        // Every level at the two small classes; the large classes at the
        // fast levels and the defaults (the high levels take seconds there;
        // their figures are from the same measurement).
        for level in [-131_072, -5, -1].into_iter().chain(0..=22) {
            for n in [1 << 16, 1 << 20] {
                let got = measured(level, n, &data);
                assert!(
                    got <= zstd_context(i64::from(level), n),
                    "level {level}, {n} bytes: {got}"
                );
            }
        }
        for level in [-1, 1, 2, 3] {
            let got = measured(level, 4 << 20, &data);
            assert!(
                got <= zstd_context(i64::from(level), 4 << 20),
                "level {level}: {got}"
            );
        }
    }

    #[test]
    fn the_rows_grow_with_the_buffer() {
        for row in std::iter::once(&ZSTD_FAST).chain(&ZSTD_LEVELS) {
            assert!(row.windows(2).all(|w| w[0] <= w[1]), "{row:?}");
        }
    }
}

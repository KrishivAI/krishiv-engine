// SPDX-License-Identifier: Apache-2.0
//! The chunk decompressors of the MCAP readers, implementing
//! [`mcap::sans_io::Decompressor`]: Zstandard through the engine's `zstd`
//! and LZ4 through the engine's `lz4_flex` block decoder, with the LZ4 frame
//! format parsed here (`lz4_flex`'s own frame decoder needs its `frame`
//! feature and `twox-hash`, which this build leaves out). Frame and block
//! checksums are skipped, not verified: an MCAP chunk carries its own CRC of
//! the uncompressed bytes.
//!
//! Both readers inflate each chunk whole, in one call ([`inflate`]), into a
//! buffer of exactly its declared uncompressed size, and check its CRC
//! ([`crc32`]) and its records before `mcap` reads it as an uncompressed
//! chunk. A Zstandard chunk is inflated straight into that buffer, so it
//! needs no window, whatever window its frames declare; an LZ4 chunk goes
//! through the streaming decoder below, which keeps one block and 64 KiB of
//! history.
//!
//! Both are fed untrusted bytes: every size is checked before anything is
//! allocated (an LZ4 block inflates to at most its frame's declared block
//! size, at most 4 MiB, and at most 255 times its compressed length), and
//! malformed input is an error, never a panic. Scratch buffers are released
//! between chunks.

use mcap::McapError;
use mcap::sans_io::decompressor::{DecompressResult, Decompressor};

/// The decompressors registered on every MCAP reader.
pub(crate) fn decompressors() -> (ZstdChunk, Lz4Chunk) {
    (ZstdChunk::default(), Lz4Chunk::default())
}

fn failed(reason: impl Into<String>) -> McapError {
    McapError::DecompressionError(reason.into())
}

/// The decoder's own tables, and a block when streaming, rounded up.
const ZSTD_OVERHEAD: usize = 512 << 10;

/// Zstandard chunks (`compression = "zstd"`).
#[derive(Default)]
pub(crate) struct ZstdChunk {
    /// Made at the first chunk; dropped by a reset, since a streamed frame
    /// leaves its window allocated in it.
    ctx: Option<zstd::zstd_safe::DCtx<'static>>,
    /// zstd's hint of the input it wants next (0 before the first call).
    hint: usize,
}

impl ZstdChunk {
    fn ctx(&mut self) -> mcap::McapResult<&mut zstd::zstd_safe::DCtx<'static>> {
        match &mut self.ctx {
            Some(ctx) => Ok(ctx),
            none => Ok(none.insert(
                zstd::zstd_safe::DCtx::try_create()
                    .ok_or_else(|| failed("no memory for a zstd decoder"))?,
            )),
        }
    }

    /// Inflates the whole frame (or frames) `src` to exactly `size` bytes in
    /// one call: straight into the output, with no window of its own, so a
    /// frame may declare any window.
    fn inflate_all(&mut self, src: &[u8], size: usize) -> mcap::McapResult<Vec<u8>> {
        use zstd::zstd_safe::get_error_name;
        let mut out = Vec::new();
        out.try_reserve_exact(size)
            .map_err(|_| failed("no memory for an inflated zstd chunk"))?;
        if src.is_empty() {
            return if size == 0 {
                Ok(out)
            } else {
                Err(failed(
                    "zstd: the chunk data ends before its uncompressed size",
                ))
            };
        }
        let n = self
            .ctx()?
            .decompress(&mut out, src)
            .map_err(|code| failed(format!("zstd: {}", get_error_name(code))))?;
        if n != size {
            return Err(failed(format!(
                "zstd: the chunk data inflates to {n} bytes, not its uncompressed size {size}"
            )));
        }
        Ok(out)
    }
}

impl Decompressor for ZstdChunk {
    fn next_read_size(&self) -> usize {
        self.hint
    }

    fn decompress(&mut self, src: &[u8], dst: &mut [u8]) -> mcap::McapResult<DecompressResult> {
        use zstd::zstd_safe::{InBuffer, OutBuffer, get_error_name};
        let mut source = InBuffer::around(src);
        let mut sink = OutBuffer::around(dst);
        self.hint = self
            .ctx()?
            .decompress_stream(&mut sink, &mut source)
            .map_err(|code| failed(format!("zstd: {}", get_error_name(code))))?;
        Ok(DecompressResult {
            consumed: source.pos(),
            wrote: sink.pos(),
        })
    }

    fn reset(&mut self) -> mcap::McapResult<()> {
        self.hint = 0;
        // Released, not kept: the window a streamed frame declared stays
        // allocated in the context, and the next chunk may be far smaller.
        self.ctx = None;
        Ok(())
    }

    fn name(&self) -> &'static str {
        "zstd"
    }
}

/// The magic number of an LZ4 frame.
const LZ4_MAGIC: u32 = 0x184D_2204;
/// Skippable frames: magic `0x184D2A50..=0x184D2A5F`.
const SKIPPABLE_MASK: u32 = 0xFFFF_FFF0;
const SKIPPABLE: u32 = 0x184D_2A50;
/// History linked blocks may refer back into.
const LZ4_WINDOW: usize = 64 << 10;
/// The history buffer holds up to twice the window, so that small linked
/// blocks append to it and the window is moved back to its start only once
/// per [`LZ4_WINDOW`] bytes appended.
const LZ4_HISTORY: usize = 2 * LZ4_WINDOW;
/// The largest LZ4 frame block size.
const LZ4_BLOCK_MAX: usize = 4 << 20;
/// An LZ4 sequence inflates at most this many times its compressed length
/// (each extra length byte adds at most 255 bytes of output).
const LZ4_RATIO: usize = 255;

/// The scratch memory inflating a chunk of `compressed` bytes with `codec`
/// in one call ([`inflate`]) takes besides its output: an LZ4 block buffer
/// and its history, or zstd's decoder tables.
pub(crate) fn scratch_bytes(codec: &str, compressed: u64) -> usize {
    match codec {
        "lz4" => {
            let compressed = usize::try_from(compressed).unwrap_or(usize::MAX);
            lz4_block_bound(compressed).min(LZ4_BLOCK_MAX) + LZ4_HISTORY
        }
        "zstd" => ZSTD_OVERHEAD,
        _ => 0,
    }
}

/// Makes the first `need` bytes of `buf` writable. Its bytes stay
/// initialised from block to block (they are overwritten, never read before
/// they are), so only bytes it never held before are zeroed: a run of small
/// blocks in a frame of large ones zeroes the buffer once, not once per
/// block. It grows (fallibly) by at least doubling, so a run of growing
/// blocks zeroes and allocates a bounded multiple of the largest, but never
/// past `limit` (at least `need`): the largest block the chunk's compressed
/// length allows, which [`scratch_bytes`] counts. Returns the bytes zeroed.
fn make_room(buf: &mut Vec<u8>, need: usize, limit: usize) -> mcap::McapResult<usize> {
    let had = buf.len();
    if had >= need {
        return Ok(0);
    }
    if buf.capacity() < need {
        // The old bytes are not needed: the block about to be decoded
        // overwrites them.
        let cap = need
            .max(buf.capacity().saturating_mul(2))
            .min(limit.max(need));
        *buf = Vec::new();
        buf.try_reserve_exact(cap)
            .map_err(|_| failed("no memory for an lz4 block"))?;
        buf.resize(need, 0);
        return Ok(need);
    }
    buf.resize(need, 0);
    Ok(need - had)
}

/// The most a block of `len` compressed bytes inflates to.
fn lz4_block_bound(len: usize) -> usize {
    len.saturating_mul(LZ4_RATIO).saturating_add(64)
}

/// Where an LZ4 stream is: what the next bytes are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lz4State {
    /// A frame's magic number (4 bytes).
    Magic,
    /// FLG and BD (2 bytes).
    Flags,
    /// The rest of the frame descriptor: content size, dictionary id, HC.
    Descriptor(usize),
    /// A block's size word (4 bytes).
    BlockSize,
    /// A block's data.
    Block { len: usize, raw: bool },
    /// A block's checksum (4 bytes, skipped).
    BlockChecksum,
    /// The content checksum after the end mark (4 bytes, skipped).
    ContentChecksum,
    /// A skippable frame's size word (4 bytes).
    SkipSize,
    /// A skippable frame's remaining bytes.
    Skip(u64),
}

/// The flags of the frame being read.
#[derive(Debug, Clone, Copy, Default)]
struct Lz4Frame {
    independent: bool,
    block_checksum: bool,
    content_checksum: bool,
    block_max: usize,
}

/// LZ4 frame chunks (`compression = "lz4"`).
pub(crate) struct Lz4Chunk {
    state: Lz4State,
    frame: Lz4Frame,
    /// The block buffer: its first `pending_len` bytes are the decoded
    /// bytes of one block; the rest is scratch kept initialised.
    pending: Vec<u8>,
    /// How many bytes of `pending` the last block decoded to.
    pending_len: usize,
    /// How much of those was handed over.
    pending_pos: usize,
    /// The most the block buffer may grow to: the largest block the
    /// chunk's compressed length allows (see [`make_room`]).
    limit: usize,
    /// The frame's decoded bytes, for linked blocks: at most
    /// [`LZ4_HISTORY`], of which the last [`LZ4_WINDOW`] are the window.
    history: Vec<u8>,
    /// Bytes moved within `history` (tests check it stays amortised).
    #[cfg(test)]
    moved: usize,
    /// Bytes of the block buffer zeroed (tests check it stays amortised).
    #[cfg(test)]
    zeroed: usize,
}

impl Default for Lz4Chunk {
    fn default() -> Self {
        Self {
            state: Lz4State::Magic,
            frame: Lz4Frame::default(),
            pending: Vec::new(),
            pending_len: 0,
            pending_pos: 0,
            limit: LZ4_BLOCK_MAX,
            history: Vec::new(),
            #[cfg(test)]
            moved: 0,
            #[cfg(test)]
            zeroed: 0,
        }
    }
}

/// The window linked blocks refer back into: the history's last
/// [`LZ4_WINDOW`] bytes.
fn window(history: &[u8]) -> &[u8] {
    &history[history.len().saturating_sub(LZ4_WINDOW)..]
}

fn u32_le(b: &[u8]) -> mcap::McapResult<u32> {
    b.get(..4)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| failed("lz4: a truncated word"))
}

impl Lz4Chunk {
    /// Appends the block just decoded (`pending`, at most its last
    /// [`LZ4_WINDOW`] bytes) to the history. The history grows to
    /// [`LZ4_HISTORY`] before its last window is moved back to its start,
    /// so a run of small blocks moves each byte about once rather than
    /// moving the whole window for every block.
    fn remember(&mut self) -> mcap::McapResult<()> {
        let block = &self.pending[..self.pending_len];
        let new = &block[block.len().saturating_sub(LZ4_WINDOW)..];
        if self.history.len() + new.len() > LZ4_HISTORY {
            let keep = LZ4_WINDOW - new.len();
            let cut = self.history.len().saturating_sub(keep);
            self.history.drain(..cut);
            #[cfg(test)]
            {
                self.moved += self.history.len();
            }
        }
        if self.history.capacity() < LZ4_HISTORY {
            self.history
                .try_reserve_exact(LZ4_HISTORY - self.history.len())
                .map_err(|_| failed("no memory for lz4 history"))?;
        }
        self.history.extend_from_slice(new);
        Ok(())
    }

    /// Inflates the whole LZ4 data `src` to exactly `size` bytes: every
    /// frame must be complete, and nothing may decode past `size`.
    fn inflate_all(&mut self, src: &[u8], size: usize) -> mcap::McapResult<Vec<u8>> {
        // No block of this chunk inflates past this.
        self.limit = lz4_block_bound(src.len()).min(LZ4_BLOCK_MAX);
        let mut out = Vec::new();
        out.try_reserve_exact(size)
            .map_err(|_| failed("no memory for an inflated lz4 chunk"))?;
        out.resize(size, 0);
        let (mut read, mut wrote) = (0, 0);
        while wrote < size {
            let input = src.get(read..).unwrap_or_default();
            let output = out.get_mut(wrote..).unwrap_or_default();
            let (room, left) = (output.len(), input.len());
            let r = self.decompress(input, output)?;
            if r.consumed > left || r.wrote > room {
                return Err(failed("lz4: a decoder that overran its buffers"));
            }
            if r.consumed == 0 && r.wrote == 0 {
                return Err(failed(
                    "lz4: the chunk data ends before its uncompressed size",
                ));
            }
            read += r.consumed;
            wrote += r.wrote;
        }
        // The rest of the data: end marks, checksums and skippable frames,
        // which decode to nothing.
        loop {
            if self.pending_pos < self.pending_len {
                return Err(failed(
                    "lz4: the chunk data inflates past its uncompressed size",
                ));
            }
            let input = src.get(read..).unwrap_or_default();
            if input.len() < self.need() {
                break;
            }
            read += self.consume(input)?;
        }
        if read != src.len() || self.state != Lz4State::Magic {
            return Err(failed(
                "lz4: the chunk data ends inside a frame, or has bytes after its last frame",
            ));
        }
        Ok(out)
    }

    /// Bytes the current element needs before it can be consumed.
    fn need(&self) -> usize {
        match self.state {
            Lz4State::Magic
            | Lz4State::BlockSize
            | Lz4State::BlockChecksum
            | Lz4State::ContentChecksum
            | Lz4State::SkipSize => 4,
            Lz4State::Flags => 2,
            Lz4State::Descriptor(n) => n,
            Lz4State::Block { len, .. } => len,
            // Any amount: skipped bytes are consumed as they come.
            Lz4State::Skip(n) => usize::try_from(n).unwrap_or(usize::MAX).min(1),
        }
    }

    /// Consumes the current element from `src` (which holds at least
    /// [`Self::need`] bytes), returning the bytes consumed.
    fn consume(&mut self, src: &[u8]) -> mcap::McapResult<usize> {
        match self.state {
            Lz4State::Magic => {
                let magic = u32_le(src)?;
                self.state = if magic == LZ4_MAGIC {
                    Lz4State::Flags
                } else if magic & SKIPPABLE_MASK == SKIPPABLE {
                    Lz4State::SkipSize
                } else {
                    return Err(failed("lz4: not an LZ4 frame (bad magic)"));
                };
                Ok(4)
            }
            Lz4State::Flags => {
                let (flg, bd) = (src[0], src[1]);
                if flg >> 6 != 0b01 {
                    return Err(failed("lz4: an unknown frame version"));
                }
                if flg & 0b10 != 0 || bd & 0x8F != 0 {
                    return Err(failed("lz4: reserved frame bits set"));
                }
                if flg & 0b1 != 0 {
                    return Err(failed("lz4: frames with a dictionary are not supported"));
                }
                let block_max = match (bd >> 4) & 0b111 {
                    4 => 64 << 10,
                    5 => 256 << 10,
                    6 => 1 << 20,
                    7 => 4 << 20,
                    _ => return Err(failed("lz4: an invalid block size")),
                };
                self.frame = Lz4Frame {
                    independent: flg & 0b10_0000 != 0,
                    block_checksum: flg & 0b1_0000 != 0,
                    content_checksum: flg & 0b100 != 0,
                    block_max,
                };
                self.history.clear();
                let content_size = if flg & 0b1000 != 0 { 8 } else { 0 };
                // The content size (if present), then the header checksum.
                self.state = Lz4State::Descriptor(content_size + 1);
                Ok(2)
            }
            Lz4State::Descriptor(n) => {
                self.state = Lz4State::BlockSize;
                Ok(n)
            }
            Lz4State::BlockSize => {
                let word = u32_le(src)?;
                if word == 0 {
                    self.state = if self.frame.content_checksum {
                        Lz4State::ContentChecksum
                    } else {
                        Lz4State::Magic
                    };
                    return Ok(4);
                }
                let len = usize::try_from(word & 0x7FFF_FFFF)
                    .map_err(|_| failed("lz4: a block too large"))?;
                if len > self.frame.block_max {
                    return Err(failed(format!(
                        "lz4: a block of {len} bytes in a frame of {}-byte blocks",
                        self.frame.block_max
                    )));
                }
                self.state = Lz4State::Block {
                    len,
                    raw: word & 0x8000_0000 != 0,
                };
                Ok(4)
            }
            Lz4State::Block { len, raw } => {
                let input = &src[..len];
                self.pending_pos = 0;
                self.pending_len = 0;
                // Never more than the block could inflate to.
                let most = if raw {
                    len
                } else {
                    self.frame.block_max.min(lz4_block_bound(len))
                };
                let zeroed = make_room(&mut self.pending, most, self.limit)?;
                #[cfg(test)]
                {
                    self.zeroed += zeroed;
                }
                #[cfg(not(test))]
                let _ = zeroed;
                let out = &mut self.pending[..most];
                self.pending_len = if raw {
                    out.copy_from_slice(input);
                    len
                } else if self.frame.independent {
                    lz4_flex::block::decompress_into(input, out)
                        .map_err(|e| failed(format!("lz4: {e}")))?
                } else {
                    lz4_flex::block::decompress_into_with_dict(input, out, window(&self.history))
                        .map_err(|e| failed(format!("lz4: {e}")))?
                };
                if !self.frame.independent {
                    self.remember()?;
                }
                self.state = if self.frame.block_checksum {
                    Lz4State::BlockChecksum
                } else {
                    Lz4State::BlockSize
                };
                Ok(len)
            }
            Lz4State::BlockChecksum => {
                self.state = Lz4State::BlockSize;
                Ok(4)
            }
            Lz4State::ContentChecksum => {
                self.state = Lz4State::Magic;
                Ok(4)
            }
            Lz4State::SkipSize => {
                self.state = Lz4State::Skip(u64::from(u32_le(src)?));
                Ok(4)
            }
            Lz4State::Skip(left) => {
                let n = usize::try_from(left).unwrap_or(usize::MAX).min(src.len());
                let rest = left - n as u64;
                self.state = if rest == 0 {
                    Lz4State::Magic
                } else {
                    Lz4State::Skip(rest)
                };
                Ok(n)
            }
        }
    }
}

impl Decompressor for Lz4Chunk {
    fn next_read_size(&self) -> usize {
        if self.pending_pos < self.pending_len {
            0
        } else {
            self.need()
        }
    }

    fn decompress(&mut self, src: &[u8], dst: &mut [u8]) -> mcap::McapResult<DecompressResult> {
        let mut consumed = 0;
        let mut wrote = 0;
        loop {
            // Hand over what is decoded first.
            if self.pending_pos < self.pending_len {
                let n = (self.pending_len - self.pending_pos).min(dst.len() - wrote);
                dst[wrote..wrote + n]
                    .copy_from_slice(&self.pending[self.pending_pos..self.pending_pos + n]);
                self.pending_pos += n;
                wrote += n;
                if self.pending_pos < self.pending_len {
                    break;
                }
            }
            if wrote == dst.len() && matches!(self.state, Lz4State::Block { .. }) {
                break;
            }
            let rest = &src[consumed..];
            let need = self.need();
            if rest.len() < need {
                break;
            }
            consumed += self.consume(rest)?;
        }
        Ok(DecompressResult { consumed, wrote })
    }

    fn reset(&mut self) -> mcap::McapResult<()> {
        self.state = Lz4State::Magic;
        self.frame = Lz4Frame::default();
        // Released, not kept: the next chunk may be far smaller.
        self.pending = Vec::new();
        self.pending_len = 0;
        self.pending_pos = 0;
        self.limit = LZ4_BLOCK_MAX;
        self.history = Vec::new();
        Ok(())
    }

    fn name(&self) -> &'static str {
        "lz4"
    }
}

/// Inflates the `codec` chunk data `src` to exactly `size` bytes with one
/// of `codecs`, then resets it.
///
/// # Errors
/// An unknown codec, data that does not inflate, or inflates to another size.
pub(crate) fn inflate(
    codecs: &mut (ZstdChunk, Lz4Chunk),
    codec: &str,
    src: &[u8],
    size: usize,
) -> mcap::McapResult<Vec<u8>> {
    // Reset after every chunk, failed ones too, so no decoder state or
    // scratch memory outlives the reservation that covered this chunk.
    let (result, reset) = match codec {
        "zstd" => (codecs.0.inflate_all(src, size), codecs.0.reset()),
        "lz4" => (codecs.1.inflate_all(src, size), codecs.1.reset()),
        other => return Err(McapError::UnsupportedCompression(other.to_owned())),
    };
    let out = result?;
    reset?;
    Ok(out)
}

/// The CRC-32 (IEEE, as zlib computes it) of `data`: what an MCAP chunk
/// records of its uncompressed bytes.
pub(crate) fn crc32(data: &[u8]) -> u32 {
    crc32_extend(0, data)
}

/// The CRC-32 of the bytes `crc` was computed over followed by `data`, so
/// a checksum can be built a piece at a time: `crc32_extend(crc32(a), b)`
/// is `crc32` of `a` then `b`. Eight bytes at a time ("slicing by 8"): a
/// chunk's records are hashed once, as they are read.
pub(crate) fn crc32_extend(crc: u32, data: &[u8]) -> u32 {
    let mut c = !crc;
    let (words, rest) = data.as_chunks::<8>();
    for &[a, b, d, e, f, g, h, i] in words {
        let [a, b, d, e] = (u32::from_le_bytes([a, b, d, e]) ^ c).to_le_bytes();
        c = CRC_TABLES[7][usize::from(a)]
            ^ CRC_TABLES[6][usize::from(b)]
            ^ CRC_TABLES[5][usize::from(d)]
            ^ CRC_TABLES[4][usize::from(e)]
            ^ CRC_TABLES[3][usize::from(f)]
            ^ CRC_TABLES[2][usize::from(g)]
            ^ CRC_TABLES[1][usize::from(h)]
            ^ CRC_TABLES[0][usize::from(i)];
    }
    !rest.iter().fold(c, |c, b| {
        CRC_TABLES[0][usize::from(c.to_le_bytes()[0] ^ b)] ^ (c >> 8)
    })
}

/// The tables of [`crc32_extend`]: the first is the usual byte-at-a-time
/// table of the reflected IEEE polynomial; table `k` advances a byte by `k`
/// more zero bytes.
static CRC_TABLES: [[u32; 256]; 8] = {
    let mut t = [[0_u32; 256]; 8];
    let mut i: u32 = 0;
    while i < 256 {
        let mut c = i;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 == 0 {
                c >> 1
            } else {
                0xEDB8_8320 ^ (c >> 1)
            };
            k += 1;
        }
        t[0][i as usize] = c;
        i += 1;
    }
    let mut k = 1;
    while k < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = t[k - 1][i];
            t[k][i] = (prev >> 8) ^ t[0][(prev & 0xFF) as usize];
            i += 1;
        }
        k += 1;
    }
    t
};

#[cfg(test)]
pub(crate) mod tests {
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
        let frame = include_bytes!("../../tests/fixtures/mcap/lz4-linked-blocks.lz4");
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
}

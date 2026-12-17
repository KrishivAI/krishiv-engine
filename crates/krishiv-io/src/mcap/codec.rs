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
pub(crate) mod tests;

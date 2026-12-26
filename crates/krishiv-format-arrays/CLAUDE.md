# krishiv-format-arrays

**Layer:** L2 (may depend only on crates in L2 or lower; `cargo xtask layering`).  
**Real code since:** the first Zarr slice (metadata and chunk decoding).

## Purpose
Readers of array file formats. Today, for Zarr V2 and V3: metadata of arrays and groups (also consolidated), the
chunk grid and keys, every core data type, the codecs, sharding, and joining chunks into one array.

Not here yet: reading a store through `IoContext`, the `FileFormat` or table binding, how arrays become rows, CF
decoding, partial reads of a shard, and HDF5.

## Layout
- `metadata/mod.rs` `ArrayMeta`, `GroupMeta`, `NodeMeta`: one shape for both versions; `ArrayMeta::decode_chunk`
- `metadata/v2.rs` `.zarray`, `.zgroup`, `.zattrs`, `.zmetadata`
- `metadata/v3.rs` `zarr.json`
- `dtype.rs` V2 type strings and V3 type names; the largest element size
- `fill.rs` fill values, from JSON to bytes
- `grid.rs` the regular chunk grid and the chunk keys
- `codec/mod.rs` `CodecChain`: the order of the codecs and what a missing chunk holds
- `codec/stage.rs` codecs from bytes to bytes: compressors, checksums, V2 filters
- `codec/blosc.rs` frames of c-blosc 1.x
- `codec/shard.rs` `sharding_indexed`
- `codec/bounded.rs` decompressors that stop at a size limit
- `assemble.rs` decoded elements, joined into one array
- `json.rs` JSON with the bare `NaN` and `Infinity` that Python writes
- `error.rs` constructors of the errors

## Rules
- Everything is behind the feature `zarr`, off by default until the reader is registered and its size is measured.
- No `unsafe`. Metadata and chunks are untrusted: check sizes before allocating, and decompress only through
  `codec/bounded.rs` or into a buffer whose size is known.
- What is not supported (a codec, type, grid or storage transformer) is refused by its name, never skipped.
- This crate opens no file and no connection. Callers bring the bytes; reads will go through `IoContext`.

## Testing
`cargo nextest run -p krishiv-format-arrays --features zarr`. `tests/stores.rs` compares every element of the stores in
`tests/fixtures/stores`, which zarr-python wrote. To make them again (needs `zarr==3.1.3` and `numcodecs==0.18.0`):
`python tests/fixtures/make_stores.py tests/fixtures/stores`.

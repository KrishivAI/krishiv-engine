# krishiv-format-arrays

**Layer:** L2 (may depend only on crates in L2 or lower; `cargo xtask layering`).  
**Real code since:** the first Zarr slice (metadata and chunk decoding).

## Purpose
Readers of array file formats. Today, for Zarr V2 and V3: metadata of arrays and groups (also consolidated), the
chunk grid and keys, every core data type, the codecs, sharding, and joining chunks into one array. For HDF5 (also
netCDF4): the datasets of a file, their types, and their elements, whole or chunk by chunk.

Not here yet: reading a Zarr store through `IoContext`, the `FileFormat` or table binding, how arrays become rows, CF
decoding, partial reads of a shard; for HDF5 virtual datasets, attributes, partial reads of data in one piece, and
memory accounting.

## Layout
- `metadata/mod.rs` `ArrayMeta`, `GroupMeta`, `NodeMeta`: one shape for both versions; `ArrayMeta::decode_chunk`
- `metadata/v2.rs` `.zarray`, `.zgroup`, `.zattrs`, `.zmetadata`
- `metadata/v3.rs` `zarr.json`
- `dtype.rs` V2 type strings and V3 type names; the largest element size
- `fill.rs` fill values, from JSON to bytes
- `grid.rs` the regular chunk grid and the chunk keys
- `codec/mod.rs` `CodecChain`: the order of the codecs and what a missing chunk holds
- `codec/stage.rs` codecs from bytes to bytes: compressors, checksums, V2 filters
- `blosc.rs` frames of c-blosc 1.x
- `codec/shard.rs` `sharding_indexed`
- `bounded.rs` decompressors that stop at a size limit
- `elements.rs` `Elements`: decoded values, of one size or of any
- `assemble.rs` joins decoded chunks into one array
- `hdf5/mod.rs` `Hdf5File`, `Limits`: open a file, list its datasets
- `hdf5/storage.rs` the blocking bridge from `ReadAt` to `hdf5-reader`, its block cache, links to other files, errors
- `hdf5/filters.rs` the filters `hdf5-reader` leaves out
- `hdf5/layout.rs` refuses numbers with an unusual bit layout, at any depth of a type
- `hdf5/types.rs` `Hdf5Type`, and stored values to packed little-endian ones
- `hdf5/dataset.rs` `Hdf5Dataset`: columns, whole reads, chunks
- `json.rs` JSON with the bare `NaN` and `Infinity` that Python writes
- `error.rs` constructors of the errors

## Rules
- Everything is behind the features `zarr` and `hdf5`, off by default until the readers are registered and their size is
  measured. `hdf5-reader` stays at its exact version, without its default features and `lz4` (ADR 0028).
- No `unsafe`. Metadata and chunks are untrusted: check sizes before allocating, and decompress only through
  `bounded.rs` or into a buffer whose size is known.
- What is not supported (a codec, type, grid or storage transformer) is refused by its name, never skipped.
- This crate opens no file and no connection. Callers bring the bytes; reads will go through `IoContext`.

## Testing
`cargo nextest run -p krishiv-format-arrays --features zarr,hdf5`. `tests/stores.rs` compares every element of
the stores in `tests/fixtures/stores`, which zarr-python wrote. To make them again (needs `zarr==3.1.3` and `numcodecs==0.18.0`):
`python tests/fixtures/make_stores.py tests/fixtures/stores`.

`tests/hdf5.rs` does the same for `tests/fixtures/hdf5`, which h5py and netCDF4 wrote (Python 3.13, `h5py==3.15.1`,
`hdf5plugin==6.0.0`, `netCDF4==1.7.3`): `python tests/fixtures/make_hdf5.py <new directory>`.

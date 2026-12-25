// SPDX-License-Identifier: Apache-2.0
//! Array file formats for Krishiv.
//!
//! - `zarr`: the metadata of Zarr V2 and V3 stores and the decoding of their
//!   chunks and shards. Callers pass the bytes of each object.
//! - `hdf5`: the datasets of an HDF5 file (`NetCDF-4` files included), read
//!   through a [`ReadAt`](krishiv_io::ReadAt) that the caller opens.
//!
//! Both give typed metadata and decoded elements. The mapping to tables and
//! the data sources are not written yet.
#![forbid(unsafe_code)]

#[cfg(feature = "zarr")]
mod assemble;
#[cfg(any(feature = "zarr", feature = "hdf5"))]
mod blosc;
#[cfg(any(feature = "zarr", feature = "hdf5"))]
mod bounded;
#[cfg(feature = "zarr")]
mod codec;
#[cfg(feature = "zarr")]
mod dtype;
#[cfg(any(feature = "zarr", feature = "hdf5"))]
mod elements;
#[cfg(any(feature = "zarr", feature = "hdf5"))]
mod error;
#[cfg(feature = "zarr")]
mod fill;
#[cfg(feature = "zarr")]
mod grid;
#[cfg(feature = "hdf5")]
pub mod hdf5;
#[cfg(feature = "zarr")]
mod json;
#[cfg(feature = "zarr")]
mod metadata;

#[cfg(any(feature = "zarr", feature = "hdf5"))]
pub use elements::Elements;
#[cfg(feature = "zarr")]
pub use {
    assemble::ArrayBuilder,
    codec::{CodecChain, ShardIndex, Sharding},
    dtype::{ElementType, TimeUnit},
    grid::{ChunkGrid, ChunkKeys},
    metadata::{ArrayMeta, GroupMeta, NodeMeta, v2, v3},
};

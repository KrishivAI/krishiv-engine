// SPDX-License-Identifier: Apache-2.0
//! Array file formats for Krishiv. Behind the `zarr` feature: the metadata
//! of Zarr V2 and V3 stores and the decoding of their chunks and shards.
//!
//! Nothing here reads a store: callers pass the bytes of a metadata object or
//! a chunk and get typed metadata or decoded elements. The mapping to tables
//! and the data source are not written yet.
#![forbid(unsafe_code)]

#[cfg(feature = "zarr")]
mod assemble;
#[cfg(feature = "zarr")]
mod codec;
#[cfg(feature = "zarr")]
mod dtype;
#[cfg(feature = "zarr")]
mod error;
#[cfg(feature = "zarr")]
mod fill;
#[cfg(feature = "zarr")]
mod grid;
#[cfg(feature = "zarr")]
mod json;
#[cfg(feature = "zarr")]
mod metadata;

#[cfg(feature = "zarr")]
pub use {
    assemble::{ArrayBuilder, Elements},
    codec::{CodecChain, ShardIndex, Sharding},
    dtype::{ElementType, TimeUnit},
    grid::{ChunkGrid, ChunkKeys},
    metadata::{ArrayMeta, GroupMeta, NodeMeta, v2, v3},
};

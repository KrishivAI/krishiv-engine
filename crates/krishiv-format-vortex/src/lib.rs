// SPDX-License-Identifier: Apache-2.0
//! The Vortex file format (ADR draft "vortex-format-dependency", design note
//! `design/0.4-vortex-V1.md` in krishiv-internal).
//!
//! Bundle V1 holds only [`read_metadata`]: a Vortex file's footer read through
//! [`krishiv_io::IoContext`], its schema as Arrow and its row count. The reader,
//! the writer and the registration as `format("vortex")` come with bundles V2
//! and V5.
//!
//! No `vortex_*` type appears in a public signature here (D13): Vortex's API
//! breaks at nearly every release, and this crate is published at the facade's
//! version.
#![forbid(unsafe_code)]

mod metadata;
mod session;

pub use metadata::{VortexMetadata, read_metadata};

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: Apache-2.0
//! The Vortex file format (ADR draft "vortex-format-dependency", design note
//! `design/0.4-vortex-V1.md` in krishiv-internal).
//!
//! Bundle V1 holds only `read_metadata`: a Vortex file's footer read through
//! `krishiv_io::IoContext`, its schema as Arrow and its row count. The reader,
//! the writer and the registration as `format("vortex")` come with bundles V2
//! and V5.
//!
//! Everything sits behind the crate's `vortex` feature, off by default (owner
//! 2026-12-17, option B): on Linux, Vortex's `vortex-io` builds `custom-labels`,
//! which needs a C++17 compiler and libclang, so default workspace builds,
//! the git hooks and the default CI jobs do not compile Vortex. CI's `vortex`
//! job builds and tests this crate with the feature.
//!
//! No `vortex_*` type appears in a public signature here (D13): Vortex's API
//! breaks at nearly every release, and this crate is published at the facade's
//! version.
#![forbid(unsafe_code)]

#[cfg(feature = "vortex")]
mod metadata;
#[cfg(feature = "vortex")]
mod session;

#[cfg(feature = "vortex")]
pub use metadata::{VortexMetadata, read_metadata};

#[cfg(test)]
mod tests;

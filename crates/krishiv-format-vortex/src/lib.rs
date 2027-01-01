// SPDX-License-Identifier: Apache-2.0
//! The Vortex file format (ADR 0088, design note
//! `design/0.4-vortex-V1.md` in krishiv-internal).
//!
//! `read_metadata` reads a file's footer through `krishiv_io::IoContext`;
//! `VortexFormat` plans one scan unit per natural row split and decodes
//! them sans-IO, Vortex's own async scan driven on the decoding thread.
//! Its encoder drives Vortex's writer the same way. Filters, pruning and the registration as `format("vortex")`
//! come with later bundles.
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
mod contain;
#[cfg(feature = "vortex")]
mod declared;
#[cfg(test)]
mod edition_tests;
#[cfg(feature = "vortex")]
mod error;
#[cfg(feature = "vortex")]
mod format;
#[cfg(feature = "vortex")]
mod metadata;
#[cfg(feature = "vortex")]
mod read_at;
#[cfg(feature = "vortex")]
mod reader;
#[cfg(feature = "vortex")]
mod runtime;
#[cfg(feature = "vortex")]
mod session;
#[cfg(feature = "vortex")]
mod uuid;
#[cfg(feature = "vortex")]
mod writer;

#[cfg(feature = "vortex")]
pub use format::VortexFormat;
#[cfg(feature = "vortex")]
pub use metadata::{VortexMetadata, read_metadata};

#[cfg(test)]
mod golden_tests;
#[cfg(test)]
mod reader_tests;
#[cfg(test)]
mod scan_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod writer_tests;

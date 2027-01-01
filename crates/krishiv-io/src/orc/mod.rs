// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./lib.rs), Apache-2.0; see NOTICE.

//! ORC reader, forked from orc-rust 0.9.0 (see NOTICE). The writer (`write`) is Krishiv's own,
//! over the encoders of the fork.

pub(crate) mod array_decoder;
pub(crate) mod bloom_filter;
mod column;
pub(crate) mod compression;
mod encoding;
pub(crate) mod error;
mod footer_columns;
mod format;
#[cfg(test)]
mod format_tests;
#[cfg(test)]
mod instant_tests;
pub(crate) mod lzo;
mod memory;
pub(crate) mod predicate;
pub(crate) mod projection;
pub(crate) mod proto;
pub(crate) mod reader;
pub(crate) mod row_group_filter;
pub(crate) mod row_index;
pub(crate) mod row_selection;
pub(crate) mod schema;
#[cfg(test)]
mod spark_tests;
pub(crate) mod statistics;
pub(crate) mod stripe;
mod write;

pub use write::{IcebergOrcCodec, IcebergOrcOptions, iceberg_orc_encoder};

pub(crate) use format::{OrcFormat, OrcMetadata, read_meta};
pub(crate) use row_selection::RowSelection;

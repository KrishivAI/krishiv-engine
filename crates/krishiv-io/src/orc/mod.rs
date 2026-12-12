// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./lib.rs), Apache-2.0; see NOTICE.

//! ORC reader, forked from orc-rust 0.9.0 (see NOTICE). Read-only: Krishiv writes ORC with its own writer (0.5).

#[cfg(test)]
mod apache_tests;
pub(crate) mod array_decoder;
mod column;
pub(crate) mod compression;
mod encoding;
pub(crate) mod error;
mod format;
#[cfg(test)]
mod format_tests;
mod lzo;
pub(crate) mod projection;
#[expect(
    dead_code,
    reason = "generated (tests/scripts/gen_orc_proto.py): a getter or setter for every field the reader keeps; some are called only by tests"
)]
pub(crate) mod proto;
pub(crate) mod reader;
pub(crate) mod row_selection;
pub(crate) mod schema;
#[cfg(test)]
mod spark_tests;
pub(crate) mod stripe;

pub(crate) use format::OrcFormat;
pub(crate) use row_selection::RowSelection;

// SPDX-License-Identifier: Apache-2.0
//! Writing a `DataFrame` with Spark's `jdbc` source (design 0.4 jdbc §1, §2).

pub mod columns;
pub mod commit;
pub mod modes;
pub mod options;
#[cfg(feature = "postgres")]
pub mod target;

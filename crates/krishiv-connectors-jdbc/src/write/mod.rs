// SPDX-License-Identifier: Apache-2.0
//! Writing a `DataFrame` with Spark's `jdbc` source (design 0.4 jdbc §1, §2).

pub mod columns;
pub mod commit;
#[cfg(feature = "postgres")]
pub mod connection;
#[cfg(feature = "postgres")]
pub mod encode;
pub mod modes;
pub mod options;
#[cfg(feature = "postgres")]
pub mod partition;
#[cfg(test)]
#[cfg(feature = "postgres")]
mod postgres_golden_tests;
#[cfg(test)]
#[cfg(feature = "postgres")]
pub(crate) mod scripted;
#[cfg(feature = "postgres")]
pub mod sink;
#[cfg(feature = "postgres")]
pub mod target;
#[cfg(feature = "postgres")]
pub mod transaction;

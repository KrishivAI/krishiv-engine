// SPDX-License-Identifier: Apache-2.0
//! Change data capture connectors (layer L5). PostgreSQL logical replication is behind `postgres-cdc`.

#![forbid(unsafe_code)]

#[cfg(feature = "postgres-cdc")]
mod error;
#[cfg(feature = "postgres-cdc")]
pub mod position;
#[cfg(feature = "postgres-cdc")]
pub mod postgres;
#[cfg(feature = "postgres-cdc")]
pub mod progress;
#[cfg(all(test, feature = "postgres-cdc"))]
mod testing;

// SPDX-License-Identifier: Apache-2.0
//! Change data capture connectors (layer L5). PostgreSQL logical replication is behind `postgres-cdc`.

#![forbid(unsafe_code)]

#[cfg(feature = "iceberg")]
pub mod iceberg_history;
#[cfg(feature = "postgres-cdc")]
pub mod position;
#[cfg(feature = "postgres-cdc")]
pub mod postgres;
#[cfg(feature = "postgres-cdc")]
pub mod progress;

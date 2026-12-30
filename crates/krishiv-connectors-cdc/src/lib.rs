// SPDX-License-Identifier: Apache-2.0
//! Change data capture connectors (layer L5). PostgreSQL logical replication is behind `postgres-cdc`,
//! the MySQL binary log behind `mysql-cdc`, SQL Server change tables behind `sqlserver-cdc`.

#![forbid(unsafe_code)]

#[cfg(any(
    feature = "mysql-cdc",
    feature = "postgres-cdc",
    feature = "sqlserver-cdc"
))]
mod error;
#[cfg(feature = "mysql-cdc")]
pub mod mysql;
#[cfg(any(
    feature = "mysql-cdc",
    feature = "postgres-cdc",
    feature = "sqlserver-cdc"
))]
pub mod position;
#[cfg(feature = "postgres-cdc")]
pub mod postgres;
#[cfg(feature = "postgres-cdc")]
pub mod progress;
#[cfg(any(
    feature = "mysql-cdc",
    feature = "postgres-cdc",
    feature = "sqlserver-cdc"
))]
pub mod spool;
#[cfg(feature = "sqlserver-cdc")]
pub mod sqlserver;
#[cfg(all(
    test,
    any(
        feature = "mysql-cdc",
        feature = "postgres-cdc",
        feature = "sqlserver-cdc"
    )
))]
mod testing;

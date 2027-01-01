// SPDX-License-Identifier: Apache-2.0
//! Database readers for Spark's `jdbc` source.

#![forbid(unsafe_code)]

pub mod array;
pub mod batch;
pub mod binary;
pub mod clock;
pub mod column;

#[cfg(feature = "postgres")]
mod certhash;
#[cfg(feature = "postgres")]
pub mod connect;
pub mod copy;
mod decimal;
pub mod dial;
pub mod dialect;
mod java;
pub mod limits;
#[cfg(feature = "mysql")]
pub mod mysql;
pub mod options;
pub mod partition;
#[cfg(feature = "postgres")]
pub mod read;
pub mod signin;
pub mod sql;
#[cfg(feature = "sqlserver")]
pub mod sqlserver;
#[cfg(feature = "postgres")]
pub mod stream;
#[cfg(feature = "postgres")]
pub mod table;
#[cfg(feature = "postgres")]
pub mod target;
pub mod tls;
pub mod types;
pub mod url;
pub mod write;

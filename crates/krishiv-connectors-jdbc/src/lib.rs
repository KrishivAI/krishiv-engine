// SPDX-License-Identifier: Apache-2.0
//! Database readers for Spark's `jdbc` source.

#![forbid(unsafe_code)]

mod decimal;
pub mod dial;
mod java;
pub mod limits;
pub mod options;
pub mod partition;
pub mod signin;
pub mod tls;
pub mod url;

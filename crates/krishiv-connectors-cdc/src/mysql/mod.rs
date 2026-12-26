// SPDX-License-Identifier: Apache-2.0
//! Change data capture from the binary log of a MySQL server.

pub mod boundary;
mod bytes;
pub mod checks;
pub mod client;
mod columns;
pub mod event;
pub mod feed;
mod json;
pub mod log;
pub mod position;
pub mod record;
pub mod rows;
pub mod segment;
pub mod source;
mod statement;
mod wire;

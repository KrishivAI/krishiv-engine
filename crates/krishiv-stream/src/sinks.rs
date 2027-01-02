// SPDX-License-Identifier: Apache-2.0
//! The built-in sinks of P4-T024: console, memory, `foreach` and `foreachBatch`.
//! [`mod@file`] holds the log format of the exactly-once file sink;
//! [`mv`] writes the change of a materialized view's refresh to its lake table.

pub mod console;
pub mod file;
pub mod foreach;
pub mod memory;
pub mod mv;

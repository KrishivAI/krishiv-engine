// SPDX-License-Identifier: Apache-2.0
//! The built-in sinks of P4-T024: console, memory, `foreach` and `foreachBatch`.
//! [`mod@file`] holds the log format of the exactly-once file sink.

pub mod console;
pub mod file;
pub mod foreach;
pub mod memory;

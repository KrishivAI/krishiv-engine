// SPDX-License-Identifier: Apache-2.0
//! The built-in streaming sources (S0 §6.1).

pub mod file;
pub mod memory;
pub mod rate;
mod time_string;

pub use time_string::time_string_ms;

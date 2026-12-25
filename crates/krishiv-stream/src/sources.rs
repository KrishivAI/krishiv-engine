// SPDX-License-Identifier: Apache-2.0
//! The built-in streaming sources (S0 §6.1).

pub mod file;
pub mod memory;
pub mod rate;
pub mod rate_per_second;
pub mod socket;
mod time_string;

pub use time_string::time_string_ms;

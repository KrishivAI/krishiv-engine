// SPDX-License-Identifier: Apache-2.0
//! The built-in streaming sources (S0 §6.1).

pub mod arrival;
pub mod clean_log;
pub mod clean_policy;
pub mod cleaner;
pub mod cloud_files;
pub mod file;
pub mod fingerprint;
pub mod memory;
pub mod notifications;
pub mod path_glob;
pub mod rate;
pub mod rate_per_second;
pub mod schema_evolution;
pub mod schema_inference;
pub mod schema_log;
pub mod socket;
pub mod source_log;
mod time_string;

pub use time_string::time_string_ms;

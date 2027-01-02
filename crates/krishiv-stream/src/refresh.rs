// SPDX-License-Identifier: Apache-2.0
//! The refresh of a materialized view from the changes of its tables: a triggered query of one epoch.

mod constant;
mod inputs;
mod io;
pub mod lost;
pub mod lower;
pub mod run;
pub mod start;
pub mod state;

// SPDX-License-Identifier: Apache-2.0
//! The long-running streaming task (S3): its loop, its times and its channel budget from the
//! run's confs.

mod config;
mod run;
mod source;
#[cfg(test)]
mod tests;

pub use config::channel_config;
pub use run::{FrameInput, FrameOutput, FrameStep, PassThrough, StreamTask, TaskMeter, TaskTimes};
pub use source::{DEFAULT_IDLE_BACKOFF, SourceInput};

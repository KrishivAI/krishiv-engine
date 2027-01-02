// SPDX-License-Identifier: Apache-2.0
//! The long-running streaming task (S3): its loop, its times and its channel budget from the
//! run's confs.

mod align;
mod barrier;
#[cfg(test)]
mod barrier_tests;
mod config;
mod continuous_source;
mod lookup_cache;
mod lookup_join;
#[cfg(test)]
mod lookup_join_tests;
mod run;
mod source;
#[cfg(test)]
mod source_tests;
#[cfg(test)]
mod tests;

pub use align::TaskAligner;
pub use barrier::{BarrierStep, EpochContexts, Stage, WatermarkFrom};
pub use config::channel_config;
pub use continuous_source::ContinuousSourceInput;
pub use lookup_cache::LookupCacheConfig;
pub use lookup_join::{
    LookupJoinConfig, LookupJoinInput, LookupJoinStats, LookupJoinType, LookupOutputMode,
};
pub use run::{
    AckKind, AckSink, FrameInput, FrameOutput, FrameStep, PassThrough, SourceCut, SourcePositions,
    StepInput, StreamTask, TaskMeter, TaskTimes,
};
pub(crate) use source::yield_once;
pub use source::{
    ContinuousControl, ControlInput, DEFAULT_IDLE_BACKOFF, EpochSourceInput, SourceControl,
    SourceInput,
};

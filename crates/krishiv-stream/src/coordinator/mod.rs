// SPDX-License-Identifier: Apache-2.0
//! The epoch coordinator (S2) and its policies: [`adapt`], the adaptive epoch size (S3-B);
//! [`cadence`], the cadences and bounds (§4.3); [`continuous`], the continuous loop (§4.5); [`cut`], the cut decisions (R2, R3, R8-R10); [`drive`], the epoch-batched and triggered drivers (S4 §2, §3);
//! [`epoch`], the epoch state machine (R11, R15); [`io`], what the loop talks to (§4.5); [`log_position`], where the run stands in the log; [`retention`], which manifests leave (R16 (b));
//! [`run`], the epoch-batched loop (§4.5); [`state_size`], the size of the state and its warning; [`store`], the checkpoint store it writes through
//! (R13); [`sweep`], the background removal of older generations' state (DS D3); [`watermark`], the watermark tracker (R6, R7); [`write`](mod@write), the one-in-flight write
//! lane (R12).

pub mod adapt;
pub mod attempts;
pub mod cadence;
mod commit_retry;
pub mod continuous;
pub mod cut;
mod data_time;
pub mod drive;
pub mod epoch;
pub mod facts;
pub mod io;
pub mod log_position;
mod loop_core;
pub mod retention;
pub mod run;
mod source_commit;
pub mod state_size;
pub mod store;
pub mod sweep;
pub mod watermark;
pub mod write;

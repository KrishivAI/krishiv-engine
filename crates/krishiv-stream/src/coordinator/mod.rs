// SPDX-License-Identifier: Apache-2.0
//! The epoch coordinator (S2) and its policies: [`adapt`], the adaptive epoch size (S3-B);
//! [`cadence`], the cadences and bounds (§4.3); [`epoch`], the epoch state machine (R11, R15);
//! [`store`], the checkpoint store it writes through
//! (R13); [`watermark`], the watermark tracker (R6, R7).

pub mod adapt;
pub mod cadence;
pub mod epoch;
pub mod store;
pub mod watermark;

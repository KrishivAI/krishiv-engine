// SPDX-License-Identifier: Apache-2.0
//! The epoch coordinator (S2) and its policies: [`adapt`], the adaptive epoch size (S3-B);
//! [`store`], the checkpoint store it writes through (R13); [`watermark`], the watermark tracker (R6, R7).

pub mod adapt;
pub mod store;
pub mod watermark;

// SPDX-License-Identifier: Apache-2.0
//! The epoch coordinator (S2) and its policies: [`adapt`], the adaptive epoch size (S3-B);
//! [`store`], the checkpoint store it writes through (R13).

pub mod adapt;
pub mod store;

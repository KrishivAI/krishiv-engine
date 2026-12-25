// SPDX-License-Identifier: Apache-2.0
//! The exactly-once file sink (design `0.4-stream-file-sink.md`). Its log's format and the commit of a group are here;
//! the writer is not written yet.

pub mod commit;
pub mod log;

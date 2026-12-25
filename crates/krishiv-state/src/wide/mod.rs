// SPDX-License-Identifier: Apache-2.0
//! Wide and hot keys (0.4 S8, design `design/0.4-S8-wide-hot-keys.md` in krishiv-internal): state
//! for keys with many rows (a join side, a list or map aggregate, a session) that never holds one
//! key's rows in memory.
//!
//! - [`encode`]: the key layout. A key is a header entry `(kg)(key)0x00` and, once wide, one entry
//!   per row `(kg)(key)0x01(sort, cut at 256 bytes)(seq u64 BE)`; a join row's matched marker is
//!   the row key + `0x01`.
//! - [`header`]: the header (format v1: counters, `next_seq`, earliest expiry, inline rows or not)
//!   and the row value.
//! - [`overlay`]: reads that see the epoch's own writes (an `EpochOnly` barrier commits nothing).
//!   Above a threshold it moves them to sorted spill runs on local disk (`runs`), with the range
//!   deletes kept as merged ranges (`ranges`).
//! - [`state`]: [`WideKeyState`]: appends, map entries, chunked reads, eviction below a bound in
//!   one `delete_range`, the inline/rows hysteresis and the wide-key report.
//! - [`expiry`]: an expiry index for idle keys and per-entry TTL.
//! - [`topk`]: SpaceSaving hot-key counters.

pub mod encode;
pub mod expiry;
pub mod header;
pub mod overlay;
mod ranges;
mod runs;
pub mod state;
pub mod topk;

pub use expiry::{Expired, ExpiryIndex};
pub use header::{Form, HEADER_VERSION, Header, Row, RowValue};
pub use overlay::Overlay;
pub use runs::{BlockingWork, OverlaySpill};
pub use state::{BarrierReport, WideKey, WideKeyLimits, WideKeyState};
pub use topk::{HotKey, TOP_K, TopK};

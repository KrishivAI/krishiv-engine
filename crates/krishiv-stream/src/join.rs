// SPDX-License-Identifier: Apache-2.0
//! Stream-stream joins (S13, `design/0.4-S13-stream-joins.md`): the state bounds of a join's two sides
//! ([`bounds`]), the bytes of its buffered rows ([`layout`]) and the writes that wait for a checkpoint ([`overlay`]).

pub mod bounds;
pub mod layout;
pub mod overlay;
pub mod symmetric;

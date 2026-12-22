// SPDX-License-Identifier: Apache-2.0
//! Stream-stream joins (S13, `design/0.4-S13-stream-joins.md`): the state bounds of a join's two sides
//! ([`bounds`]), its conf ([`config`]), the bytes of its buffered rows ([`layout`]) and the writes that wait for a
//! checkpoint ([`overlay`]). [`symmetric`] is the operator, and [`lower`] makes one from its plan node.

pub mod bounds;
pub mod config;
pub mod layout;
pub mod lower;
pub mod overlay;
pub mod symmetric;

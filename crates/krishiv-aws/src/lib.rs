// SPDX-License-Identifier: Apache-2.0
//! What Krishiv's own AWS clients share: request signing and the event-stream framing (layer L2).

#![forbid(unsafe_code)]

pub mod event_stream;
pub mod sigv4;

// SPDX-License-Identifier: Apache-2.0
//! Shuffle (layer L5): the exchange frame format v1-unstable
//! ([`frame`]) and [`LocalShuffle`], the exchange of the tasks of one
//! process (design P2-T176 unit 1), and the wire form of stream channel
//! messages ([`stream_wire`]) and the remote stream channel over them
//! ([`stream_remote`], 0.4 S1), carried by Flight `DoExchange`
//! ([`stream_flight`]), and HTTP/2 between nodes ([`node_http`]). Remote tiers
//! (Celeborn client, native service) are P5's.

#![forbid(unsafe_code)]

pub mod frame;
mod local;
pub mod node_http;
pub mod stream_flight;
pub mod stream_remote;
pub mod stream_wire;

pub use local::LocalShuffle;

#[cfg(test)]
mod tests;

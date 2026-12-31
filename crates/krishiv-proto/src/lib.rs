// SPDX-License-Identifier: Apache-2.0
//! The prototype cluster of PRE-5: `krishiv-proto` runs as a leader
//! (`coordinator`), a `worker`, a client (`submit`) or the metadata `store`, as
//! real processes that talk gRPC for orders and Arrow Flight for rows. It lives on the branch
//! `p5/proto-cluster` and is never merged; its pieces are copied from
//! `krishiv-sim`, not shared with it.
#![forbid(unsafe_code)]

pub mod commit;
pub mod edges;
pub mod events;
pub mod flight;
pub mod journal;
pub mod leader;
pub mod lease;
pub mod messages;
pub mod net;
pub mod pipe;
pub mod sched;
pub mod session;
pub mod store;
pub mod store_net;
pub mod submit;
pub mod task;
pub mod version;
pub mod worker;

use krishiv_common::error::{InternalError, KrishivError};

/// The result of this crate's functions.
pub type Result<T> = std::result::Result<T, KrishivError>;

/// An error of the prototype itself.
pub(crate) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

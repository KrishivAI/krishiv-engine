// SPDX-License-Identifier: Apache-2.0
//! The user's code of `transformWithState` and `applyInPandasWithState` in a worker, and the state server it talks
//! to (G19, T033; design `design/0.4-T033-stateful-python.md` §5 in krishiv-internal).

pub(crate) mod batch;
pub(crate) mod caller;
mod convert;
mod pickle;
mod protocol;
mod socket;
#[path = "state.pb.rs"]
#[expect(
    clippy::enum_variant_names,
    clippy::pedantic,
    unreachable_pub,
    reason = "generated from proto/spark-state by tools/state-protogen"
)]
mod wire;

pub use caller::StatefulCallSpec;
pub use protocol::SchemaParser;

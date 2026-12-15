// SPDX-License-Identifier: Apache-2.0
//! The HTTP client the REST catalogs share (design `0.4-unity.md` §3.1): a thread of its own per client, every
//! request on the egress policy client, one deadline per call.

pub(crate) mod body;
pub(crate) mod error;
pub(crate) mod transport;

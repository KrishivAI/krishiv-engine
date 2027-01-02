// SPDX-License-Identifier: Apache-2.0
//! The Iceberg REST catalog client (feature `iceberg-rest`; PR-17, T022b; decision 8 and the owner's decision of
//! 2026-11-15): Krishiv's own small read client, not `iceberg-catalog-rest` 0.11, which applies a server's `uri`
//! override and then sends the caller's token there. Wire forms follow the spec and the Java client at
//! `apache-iceberg-1.12.0`.
//!
//! [`config`] the declaration (URI, warehouse, auth, limits, the OneLake form, the S3 Tables refusal), [`client`]
//! the calls, [`types`] the response bodies, [`error`] the failures and their Krishiv errors; `auth`, `transport`
//! and `encode` are internal. The `Catalog` over it (metadata mapped through the Iceberg connector) is a later step.

pub(crate) use crate::auth::tokens as auth;
pub mod client;
#[cfg(test)]
mod commit_tests;
pub mod config;
pub use crate::auth::delegated;
#[cfg(test)]
mod delegated_tests;
pub(crate) mod encode;
pub mod error;
#[cfg(test)]
mod fixture_tests;
#[cfg(test)]
pub(crate) use crate::http_test_server as test_server;
#[cfg(feature = "session")]
pub(crate) mod signer;
#[cfg(all(test, feature = "session"))]
mod signer_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod view_tests;
pub(crate) use crate::http::transport;
pub mod types;

#[cfg(feature = "postgres-session")]
pub(crate) mod foreign;
#[cfg(all(test, feature = "postgres-session"))]
mod foreign_tests;
#[cfg(feature = "session")]
pub(crate) mod metric_views;
#[cfg(all(test, feature = "session"))]
mod metric_views_tests;
// The vended-credential parsers serve only the declared tables' reads (`declared::vended`), so they build with them.
#[cfg(feature = "session")]
pub(crate) mod vended;

/// The response parsers on one arbitrary body, for `fuzz/fuzz_targets/iceberg_rest_response.rs` only.
#[doc(hidden)]
pub mod fuzz_entry;

#[cfg(feature = "session")]
pub(crate) use client::Ddl;
pub use client::{ACT_AS_USER, CommitFailure, CommitReply, RestClient, Snapshots, ViewWrite};
pub use config::{ONELAKE_URI, RestAuth, RestConfig, RestLimits, TokenSource};
pub use delegated::{DelegationLimits, RestCaller, SubjectToken};
pub use error::{RestError, RestLimit};
pub use types::{
    CatalogConfig, LoadedTable, LoadedView, RemoteSigningConfig, StorageCredential, TableIdent,
};

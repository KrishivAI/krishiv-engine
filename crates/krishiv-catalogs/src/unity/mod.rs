// SPDX-License-Identifier: Apache-2.0
//! The Unity Catalog read-only client (feature `unity`; PR-16, design P3-lakehouse §3 and §5.6): Krishiv's own small
//! client for the open-source UC REST read endpoints (v0.7.0), over `reqwest` and `serde_json`, no UC SDK crate.
//!
//! [`config`] the declaration (server URI, one UC catalog, [`RestAuth`] (none, static token, client-credentials,
//! delegated: the token source the Iceberg REST client uses too), limits), [`client`] the four read calls and `temporary-table-credentials` ([`credentials`], UC-3),
//! [`error`] the failures and their Krishiv errors, [`catalog`] `UnityCatalog`, a read-only `Catalog` (no write half:
//! writes and DDL are refused by the capability check with `UNSUPPORTED_FEATURE.CATALOG_OPERATION`). Requests go
//! through the crate's shared `http` client (design `0.4-unity.md` §3.1), so either feature still builds without the other.
//!
//! Iceberg tables of UC are not read by this client, which refuses them as `UNSUPPORTED_FEATURE.TABLE_OPERATION`: UC
//! serves them through its own Iceberg REST endpoint (`/api/2.1/unity-catalog/iceberg`), which a declared `unity`
//! catalog reads with the Iceberg REST client (`declared/unity_iceberg.rs`). Whether the OSS server in the test image
//! serves that endpoint is unverified until `tests/scripts/unity_catalog_fixture.sh` (the acceptance in
//! `fixture_tests`) has run.

#[cfg(test)]
mod auth_tests;
pub mod catalog;
pub mod client;
pub mod config;
pub mod credentials;
#[cfg(test)]
mod drop_tests;
pub mod error;
#[cfg(test)]
mod fixture_tests;
#[cfg(test)]
mod managed_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod write_tests;

pub use crate::auth::delegated::{DelegationLimits, RestCaller, SubjectToken};
pub use catalog::{UnityCatalog, UnityFormat, UnityTable};
pub use client::{
    UcCommit, UcCommitAnswer, UcManagedTable, UcNewManagedTable, UcNewTable, UcProtocol,
    UcStagingTable, UcWriteError, UnityClient,
};
pub use config::{DEFAULT_SCOPE, RestAuth, UnityConfig, UnityLimits};
pub use credentials::{UcCredential, UcOperation, UcTemporaryCredentials};
pub use error::{UnityError, UnityLimit};

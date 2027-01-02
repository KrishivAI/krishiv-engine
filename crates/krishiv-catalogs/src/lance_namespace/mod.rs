// SPDX-License-Identifier: Apache-2.0
//! The Lance Namespace client (feature `lance-namespace`; design `lance.md` row 17): Krishiv's own small client for
//! the REST form of the Lance Namespace protocol (v0.13.0), over the crate's shared `http` client and `auth` token
//! sources, and the directory form over an object store. It needs no Lance code: it answers which tables exist and
//! where they are. Reading one is the Lance connector's work.
//!
//! [`config`] the declaration (server URI, namespace path, authentication, limits), [`client`] the REST calls,
//! [`directory`] the directory form, [`error`] the failures and their Krishiv errors.

pub mod client;
pub mod config;
pub mod directory;
#[cfg(test)]
mod directory_tests;
pub(crate) mod error;
#[cfg(test)]
mod tests;

pub use crate::auth::delegated::{DelegationLimits, RestCaller, SubjectToken};
pub use client::{NamespaceClient, NamespaceTable, NamespaceWriteError};
pub use config::{DELIMITER, NamespaceAuth, NamespaceConfig, NamespaceLimits, RestAuth};
pub use directory::NamespaceDirectory;

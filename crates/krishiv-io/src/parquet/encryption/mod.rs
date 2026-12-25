// SPDX-License-Identifier: Apache-2.0
//! Parquet modular encryption (`AES_GCM_V1`), compatible with the key tools
//! of parquet-java: data keys are wrapped by master keys that only the
//! server's [`ParquetKeyService`] can use.
//!
//! A file names the KMS it was written with; that name is never used to open
//! a connection. Plans and options hold master key ids, never keys.

mod cipher;
mod keys;
mod material;
pub(crate) mod modules;
pub(in crate::parquet) mod options;
pub(in crate::parquet) mod reader;
mod service;
pub(in crate::parquet) mod writer;

pub use keys::ParquetKeys;
pub use service::{KeyRequest, ParquetKeyService, SecretsKeyService};

#[cfg(test)]
mod tests;

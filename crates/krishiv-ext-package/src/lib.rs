// SPDX-License-Identifier: Apache-2.0
//! Extension packages of Krishiv: the `.kext` file, its manifest, the allow list of publishers and the local store.
//!
//! [`check`] is the one way from bytes to a [`CheckedPackage`], and [`Store`] repeats it on every load.
//! [`SigstoreVerifier`] verifies signatures offline; [`NoVerifier`] refuses every signed package.
#![forbid(unsafe_code)]

mod archive;
mod check;
mod digest;
mod error;
mod manifest;
mod settings;
mod sigstore;
mod store;
#[cfg(test)]
mod tests;
mod trust;

pub use check::{
    CheckedPackage, DEFAULT_MAX_PACKAGE_BYTES, NoVerifier, Request, VerifyBundle, check,
};
pub use digest::Digest;
pub use error::{ExtensionError, Mismatch, Refusal};
pub use manifest::{ApiVersion, Capability, Function, HOST_API, Manifest, Provides, Runtime};
pub use settings::{Mode, Settings};
pub use sigstore::SigstoreVerifier;
pub use store::{Installed, MAX_BUNDLE_BYTES, Store, read_files};
pub use trust::{GITHUB_ISSUER, Publisher, Signer, TrustPolicy};

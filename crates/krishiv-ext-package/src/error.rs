// SPDX-License-Identifier: Apache-2.0
//! Why an extension was refused, and the error classes the refusals are reported with.

use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivExtensionInvalid, KrishivExtensionNotAvailable,
};

use crate::digest::Digest;

/// An extension that cannot be installed or loaded.
#[derive(Debug, thiserror::Error)]
pub enum ExtensionError {
    /// The package was read and refused (`KRISHIV_EXTENSION_INVALID`).
    #[error("{}", KrishivError::from(self))]
    Invalid {
        /// The extension's name, or the path or address it came from while its name is not trusted yet.
        extension: String,
        /// The check that refused it.
        refusal: Refusal,
    },
    /// The package could not be read or stored, or is not installed (`KRISHIV_EXTENSION_NOT_AVAILABLE`).
    #[error("{}", KrishivError::from(self))]
    NotAvailable {
        /// The extension's name, or the path or address it was looked for at.
        extension: String,
        /// What failed, in words.
        reason: String,
    },
}

/// The check that refused a package. Each check has its own refusal, so a log shows which one held.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Refusal {
    /// The file is larger than `krishiv.extensions.maxPackageBytes`.
    #[error("the package has {size} bytes, more than the limit of {limit}")]
    TooLarge {
        /// Bytes of the file.
        size: usize,
        /// The limit.
        limit: usize,
    },
    /// The administrator blocked this file.
    #[error("the package {0} is blocked on this server")]
    Blocked(Digest),
    /// There is no signature bundle.
    #[error("the package is not signed: its .sigstore.json bundle is missing")]
    Unsigned,
    /// The bundle does not prove who signed this file.
    #[error("the signature could not be verified: {0}")]
    Signature(String),
    /// The signer is not on the allow list.
    #[error("its publisher is not allowed: {0}")]
    Publisher(Mismatch),
    /// The file is not a ZIP file a package may be.
    #[error("the package file is not valid: {0}")]
    Archive(String),
    /// The manifest is missing, malformed or asks for something unknown, or the component is missing.
    #[error("the package content is not valid: {0}")]
    Manifest(String),
    /// The package is another extension than the one asked for.
    #[error("the package holds the extension \"{found}\", not \"{wanted}\"")]
    WrongName {
        /// The name asked for.
        wanted: String,
        /// The name in the manifest.
        found: String,
    },
    /// The package is another version than the one asked for.
    #[error("the package holds version {found}, not {wanted}")]
    WrongVersion {
        /// The version asked for.
        wanted: String,
        /// The version in the manifest.
        found: String,
    },
    /// The extension was built for an API this engine does not have.
    #[error("it needs extension API {needed}, and this engine has {host}")]
    Api {
        /// The API in the manifest.
        needed: String,
        /// The API of this engine.
        host: String,
    },
    /// Native extensions are not loaded.
    #[error("native extensions are not supported, only WebAssembly ones")]
    NativeRuntime,
    /// The stored file is no longer the file that was installed.
    #[error(
        "the stored file has the digest {found}, not {expected}: it was changed after it was installed"
    )]
    StoredFileChanged {
        /// The digest it was stored under.
        expected: Digest,
        /// The digest it has now.
        found: Digest,
    },
    /// Another file is installed as this version.
    #[error("version {version} is already installed from another file, {installed}")]
    VersionTaken {
        /// The version.
        version: String,
        /// The digest of the installed file.
        installed: Digest,
    },
}

/// The first field in which a signer differs from the allow-list entry closest to it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Mismatch {
    /// The allow list is empty.
    #[error("no publisher is allowed on this server")]
    NoPublishers,
    /// No entry has this repository.
    #[error("the repository {0} is not on the allow list")]
    Repository(String),
    /// The repository has the listed name but another id: it was deleted and created again, or renamed.
    #[error("the repository id is {found}, not the listed {listed}")]
    RepositoryId {
        /// The id in the allow list.
        listed: u64,
        /// The id in the certificate.
        found: u64,
    },
    /// The certificate's identity comes from another issuer.
    #[error("the identity was issued by {0}, which is not the listed issuer")]
    Issuer(String),
    /// Another workflow of the repository signed the file.
    #[error("the workflow {0} is not the listed one")]
    Workflow(String),
    /// The workflow ran for another branch or tag.
    #[error("the ref {0} is not a listed one")]
    Reference(String),
    /// The entry lists files, and this is not one of them.
    #[error("the package {0} is not one of the listed files")]
    Digest(Digest),
    /// The publisher may not publish an extension of this name.
    #[error("the publisher may not provide an extension named \"{0}\"")]
    Name(String),
}

impl ExtensionError {
    /// The error class this error is reported with.
    #[must_use]
    pub fn error_class(&self) -> ErrorClass {
        match self {
            Self::Invalid { .. } => ErrorClass::KrishivExtensionInvalid,
            Self::NotAvailable { .. } => ErrorClass::KrishivExtensionNotAvailable,
        }
    }

    pub(crate) fn invalid(extension: &str, refusal: Refusal) -> Self {
        Self::Invalid {
            extension: extension.to_owned(),
            refusal,
        }
    }

    pub(crate) fn not_available(extension: &str, reason: impl Into<String>) -> Self {
        Self::NotAvailable {
            extension: extension.to_owned(),
            reason: reason.into(),
        }
    }
}

impl From<&ExtensionError> for KrishivError {
    fn from(e: &ExtensionError) -> Self {
        match e {
            ExtensionError::Invalid { extension, refusal } => KrishivExtensionInvalid {
                extension: extension.clone(),
                reason: refusal.to_string(),
            }
            .into(),
            ExtensionError::NotAvailable { extension, reason } => KrishivExtensionNotAvailable {
                extension: extension.clone(),
                reason: reason.clone(),
            }
            .into(),
        }
    }
}

impl From<ExtensionError> for KrishivError {
    fn from(e: ExtensionError) -> Self {
        Self::from(&e)
    }
}

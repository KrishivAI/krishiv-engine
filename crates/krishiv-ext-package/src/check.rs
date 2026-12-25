// SPDX-License-Identifier: Apache-2.0
//! The checks between the bytes of a package and an extension the engine may run.

use crate::archive::Archive;
use crate::digest::Digest;
use crate::error::{ExtensionError, Refusal};
use crate::manifest::Manifest;
use crate::trust::{Signer, TrustPolicy, check_provided_name};

/// The default of `krishiv.extensions.maxPackageBytes`: 256 MiB.
pub const DEFAULT_MAX_PACKAGE_BYTES: usize = 256 << 20;

const MANIFEST: &str = "manifest.toml";
const COMPONENT: &str = "extension.wasm";
const NO_VERIFIER: &str = "this build of Krishiv cannot verify signatures";
const MAX_MANIFEST_BYTES: usize = 64 << 10;

/// Verifies the signature bundle of a package, in two steps: the bundle says who signed, the caller decides whether that
/// signer is allowed, and only then is the claim proved. So a verifier is never asked to accept just any signer.
pub trait VerifyBundle {
    /// Reads who the bundle claims to be signed by. Nothing is proved yet.
    ///
    /// # Errors
    /// In words, why the bundle names no signer that an allow list could hold.
    fn claimed(&self, bundle: &[u8]) -> Result<Signer, String>;

    /// Proves that exactly this signer signed the file with this digest. The check covers the certificate chain, the
    /// transparency log and the signature.
    ///
    /// # Errors
    /// In words, what does not hold. Any doubt is an error: the caller treats `Ok` as proof.
    fn verify(&self, digest: &Digest, bundle: &[u8], claimed: &Signer) -> Result<(), String>;
}

/// The verifier of a build that has none: it refuses every signature.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoVerifier;

impl VerifyBundle for NoVerifier {
    fn claimed(&self, _: &[u8]) -> Result<Signer, String> {
        Err(NO_VERIFIER.into())
    }

    fn verify(&self, _: &Digest, _: &[u8], _: &Signer) -> Result<(), String> {
        Err(NO_VERIFIER.into())
    }
}

/// What the user asked for.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    /// The path or address of the package, for errors before its name can be trusted.
    pub shown: &'a str,
    /// The name asked for, if any.
    pub name: Option<&'a str>,
    /// The version asked for, if any.
    pub version: Option<&'a str>,
}

/// A package that passed every check.
#[derive(Debug, Clone)]
pub struct CheckedPackage {
    manifest: Manifest,
    digest: Digest,
    signer: Option<Signer>,
    component: Vec<u8>,
}

impl CheckedPackage {
    /// The manifest.
    #[must_use]
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// The digest of the package file.
    #[must_use]
    pub fn digest(&self) -> &Digest {
        &self.digest
    }

    /// Who signed it; `None` for an unsigned package, which only an embedded engine takes, with a warning.
    #[must_use]
    pub fn signer(&self) -> Option<&Signer> {
        self.signer.as_ref()
    }

    /// The WebAssembly component. Only its first bytes were looked at; the runtime validates it.
    #[must_use]
    pub fn component(&self) -> &[u8] {
        &self.component
    }
}

/// Runs every check on a package file and its bundle, in a fixed order: the cheap refusals first, then who signed
/// it, and only then what is inside, so that the bytes of an unknown publisher are never parsed.
///
/// # Errors
/// [`ExtensionError::Invalid`] with the first check that refuses the package.
pub fn check(
    package: &[u8],
    bundle: Option<&[u8]>,
    request: Request<'_>,
    policy: &TrustPolicy,
    verifier: &dyn VerifyBundle,
    max_bytes: usize,
) -> Result<CheckedPackage, ExtensionError> {
    run(package, bundle, request, policy, verifier, max_bytes)
        .map_err(|refusal| ExtensionError::invalid(request.name.unwrap_or(request.shown), refusal))
}

fn run(
    package: &[u8],
    bundle: Option<&[u8]>,
    request: Request<'_>,
    policy: &TrustPolicy,
    verifier: &dyn VerifyBundle,
    max_bytes: usize,
) -> Result<CheckedPackage, Refusal> {
    if package.len() > max_bytes {
        return Err(Refusal::TooLarge {
            size: package.len(),
            limit: max_bytes,
        });
    }
    let digest = Digest::of(package);
    if policy.is_blocked(&digest) {
        return Err(Refusal::Blocked(digest));
    }

    // A bundle that is there has to hold, also where unsigned packages are allowed.
    let signed = match bundle {
        Some(bundle) => {
            let signer = verifier.claimed(bundle).map_err(Refusal::Signature)?;
            let publishers = policy
                .publishers(&signer, &digest)
                .map_err(Refusal::Publisher)?;
            verifier
                .verify(&digest, bundle, &signer)
                .map_err(Refusal::Signature)?;
            Some((signer, publishers))
        }
        None if policy.allows_unsigned() => None,
        None => return Err(Refusal::Unsigned),
    };

    let archive = Archive::open(package).map_err(Refusal::Archive)?;
    let read = |name: &str, limit: usize| {
        archive
            .read(name, limit)
            .map_err(Refusal::Archive)?
            .ok_or_else(|| Refusal::Manifest(format!("the file {name} is missing")))
    };
    let manifest =
        Manifest::parse(&read(MANIFEST, MAX_MANIFEST_BYTES)?).map_err(Refusal::Manifest)?;
    if let Some((_, publishers)) = &signed {
        check_provided_name(publishers, &manifest.name).map_err(Refusal::Publisher)?;
    }
    if let Some(wanted) = request.name.filter(|name| *name != manifest.name) {
        return Err(Refusal::WrongName {
            wanted: wanted.to_owned(),
            found: manifest.name,
        });
    }
    if let Some(wanted) = request.version.filter(|v| *v != manifest.version) {
        return Err(Refusal::WrongVersion {
            wanted: wanted.to_owned(),
            found: manifest.version,
        });
    }
    manifest.check_host()?;
    let component = read(COMPONENT, max_bytes)?;
    if !component.starts_with(b"\0asm") {
        return Err(Refusal::Manifest(format!("{COMPONENT} is not WebAssembly")));
    }
    Ok(CheckedPackage {
        manifest,
        digest,
        signer: signed.map(|(signer, _)| signer),
        component,
    })
}

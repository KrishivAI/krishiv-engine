// SPDX-License-Identifier: Apache-2.0
//! The verifier of Sigstore bundles, such as GitHub's artifact attestations. It never uses the network.

use std::fmt;

use sigstore_verify::crypto::{CertificateInfo, SubjectAltName, parse_certificate_info};
use sigstore_verify::trust_root::{SigstoreInstance, TrustedRoot};
use sigstore_verify::types::{Bundle, Sha256Hash};
use sigstore_verify::{IdentityMatcher, VerificationPolicy, Verifier};

use crate::check::VerifyBundle;
use crate::digest::Digest;
use crate::trust::Signer;

/// Real bundles have some ten kilobytes.
const MAX_BUNDLE_BYTES: usize = 1 << 20;

/// Verifies Sigstore bundles against a trust root: the certificate chain, the certificate's and the signature's
/// entries in the transparency logs, the signature and the identity.
pub struct SigstoreVerifier(Verifier);

impl fmt::Debug for SigstoreVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SigstoreVerifier").finish_non_exhaustive()
    }
}

impl SigstoreVerifier {
    /// Trusts Sigstore's public instance, with the keys this build was made with.
    ///
    /// # Errors
    /// In words, what is wrong with the built-in trust root.
    pub fn public() -> Result<Self, String> {
        let root = TrustedRoot::from_embedded(SigstoreInstance::PublicGood);
        Self::new(&root.map_err(|e| e.to_string())?)
    }

    /// Trusts only the instance a `trusted_root.json` file describes.
    ///
    /// # Errors
    /// In words, what is wrong with the file.
    pub fn with_trust_root(json: &str) -> Result<Self, String> {
        Self::new(&TrustedRoot::from_json(json).map_err(|e| e.to_string())?)
    }

    fn new(root: &TrustedRoot) -> Result<Self, String> {
        Verifier::new(root).map(Self).map_err(|e| e.to_string())
    }
}

impl VerifyBundle for SigstoreVerifier {
    fn claimed(&self, bundle: &[u8]) -> Result<Signer, String> {
        signer(&certificate(&parse(bundle)?)?)
    }

    fn verify(&self, digest: &Digest, bundle: &[u8], claimed: &Signer) -> Result<(), String> {
        let bundle = parse(bundle)?;
        let policy = VerificationPolicy::new(
            IdentityMatcher::Uri(workflow_uri(&certificate(&bundle)?)?.to_owned()),
            claimed.issuer.as_str(),
        );
        let result = self
            .0
            .verify(Sha256Hash::new(*digest.as_bytes()), &bundle, &policy)
            .map_err(|e| e.to_string())?;
        // The policy above skips nothing, so these hold; a later version of the library must not change that.
        if !(result.certificate_verified()
            && result.sct_verified()
            && result.tlog_verified()
            && result.identity_policy_checked())
        {
            return Err("a check of the certificate or the transparency log was skipped".into());
        }
        // The other fields of the signer come from the certificate too, so compare what was verified.
        let verified = result.certificate().ok_or("there is no certificate")?;
        if signer(verified)? != *claimed {
            return Err("the certificate is for another identity".into());
        }
        Ok(())
    }
}

fn parse(bundle: &[u8]) -> Result<Bundle, String> {
    if bundle.len() > MAX_BUNDLE_BYTES {
        return Err(format!(
            "the bundle is larger than {MAX_BUNDLE_BYTES} bytes"
        ));
    }
    let text = std::str::from_utf8(bundle).map_err(|e| e.to_string())?;
    Bundle::from_json(text).map_err(|e| e.to_string())
}

fn certificate(bundle: &Bundle) -> Result<CertificateInfo, String> {
    let der = bundle
        .signing_certificate()
        .ok_or("it was made with a key, not by a workflow")?;
    parse_certificate_info(der).map_err(|e| e.to_string())
}

fn workflow_uri(certificate: &CertificateInfo) -> Result<&str, String> {
    match &certificate.identity {
        Some(SubjectAltName::Uri(uri)) => Ok(uri),
        _ => Err("the signer is not a workflow".into()),
    }
}

/// The signer a certificate names. The identity is `<repository address>/<workflow file>@<ref>`; a workflow that was
/// called from another repository, or for another ref, is not one an allow-list entry can describe.
fn signer(certificate: &CertificateInfo) -> Result<Signer, String> {
    fn claim<'a>(value: Option<&'a String>, name: &str) -> Result<&'a str, String> {
        value
            .map(String::as_str)
            .ok_or_else(|| format!("the certificate does not name the {name}"))
    }
    let claims = &certificate.ci_claims;
    let address = claim(claims.source_repository_uri.as_ref(), "repository")?;
    let id = claim(
        claims.source_repository_identifier.as_ref(),
        "repository id",
    )?;
    let reference = claim(claims.source_repository_ref.as_ref(), "ref")?;
    let workflow = workflow_uri(certificate)?
        .strip_prefix(address)
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(|rest| rest.strip_suffix(reference))
        .and_then(|rest| rest.strip_suffix('@'))
        .ok_or("the workflow is from another repository or ref than the source")?;
    let repository = address
        .strip_prefix("https://")
        .and_then(|rest| rest.split_once('/'))
        .map(|(_, repository)| repository)
        .ok_or("the repository address is not an https address")?;
    Ok(Signer {
        issuer: claim(certificate.issuer.as_ref(), "issuer")?.to_owned(),
        repository: repository.to_owned(),
        repository_id: id
            .parse()
            .map_err(|_| "the repository id is not a number")?,
        workflow: workflow.to_owned(),
        reference: reference.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::fs;

    use super::*;
    use crate::{
        ExtensionError, GITHUB_ISSUER, Mismatch, Refusal, Request, Store, TrustPolicy, check,
    };

    /// A file of our release 0.3.2 and the attestation our release workflow made for it.
    const FILE: &[u8] = include_bytes!("../tests/data/krishiv-0.3.2-SHA256SUMS");
    const BUNDLE: &str = include_str!("../tests/data/krishiv-0.3.2.sigstore.json");
    const ENTRY: &str = r#"
repository = "KrishivAI/krishiv-engine"
repository_id = 1422194682
workflow = ".github/workflows/publish-release-assets.yml"
ref = "refs/tags/v*"
names = ["acme_*"]
"#;

    fn check_with(file: &[u8], bundle: &str, policy: &TrustPolicy) -> Refusal {
        let verifier = SigstoreVerifier::public().unwrap();
        let request = Request {
            shown: "a.kext",
            name: None,
            version: None,
        };
        let bundle = Some(bundle.as_bytes());
        match check(file, bundle, request, policy, &verifier, 1 << 20) {
            Err(ExtensionError::Invalid { refusal, .. }) => refusal,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    fn policy(entry: &str) -> TrustPolicy {
        TrustPolicy::server(vec![toml::from_str(entry).unwrap()], HashSet::new())
    }

    #[test]
    fn a_bundle_of_our_own_workflow_verifies() {
        let verifier = SigstoreVerifier::public().unwrap();
        let signer = verifier.claimed(BUNDLE.as_bytes()).unwrap();
        let expected = Signer {
            issuer: GITHUB_ISSUER.into(),
            repository: "KrishivAI/krishiv-engine".into(),
            repository_id: 1_422_194_682,
            workflow: ".github/workflows/publish-release-assets.yml".into(),
            reference: "refs/tags/v0.3.2".into(),
        };
        assert_eq!(signer, expected);
        verifier
            .verify(&Digest::of(FILE), BUNDLE.as_bytes(), &signer)
            .unwrap();
        // The signed file is not a package, so the first check after the signature is what refuses it.
        let refusal = check_with(FILE, BUNDLE, &policy(ENTRY));
        assert!(matches!(refusal, Refusal::Archive(_)), "{refusal:?}");
    }

    #[test]
    fn a_real_bundle_is_refused_for_anything_it_does_not_prove() {
        let mut changed = FILE.to_vec();
        changed[0] ^= 1;
        let refusal = check_with(&changed, BUNDLE, &policy(ENTRY));
        assert!(matches!(refusal, Refusal::Signature(_)), "{refusal:?}");

        let other = policy(&ENTRY.replace("KrishivAI/", "acme/"));
        let mismatch = Mismatch::Repository("KrishivAI/krishiv-engine".into());
        assert_eq!(
            check_with(FILE, BUNDLE, &other),
            Refusal::Publisher(mismatch)
        );

        let recreated = policy(&ENTRY.replace("1422194682", "7"));
        let mismatch = Mismatch::RepositoryId {
            listed: 7,
            found: 1_422_194_682,
        };
        assert_eq!(
            check_with(FILE, BUNDLE, &recreated),
            Refusal::Publisher(mismatch)
        );

        let digest = Digest::of(FILE);
        let blocked = TrustPolicy::server(
            vec![toml::from_str(ENTRY).unwrap()],
            HashSet::from([digest]),
        );
        assert_eq!(check_with(FILE, BUNDLE, &blocked), Refusal::Blocked(digest));
    }

    /// The signed file is not a package, so `install` would refuse it: the test writes the store's files itself.
    #[test]
    fn every_load_checks_the_real_bundle_again() {
        let verifier = SigstoreVerifier::public().unwrap();
        let load = |file: &[u8], bundle: Option<&str>, policy: &TrustPolicy| {
            let home = tempfile::tempdir().unwrap();
            let folder = home.path().join("extensions/v1/wasm/acme_geo/1.2.0");
            let digest = Digest::of(file);
            fs::create_dir_all(&folder).unwrap();
            fs::write(folder.join(format!("{digest}.kext")), file).unwrap();
            if let Some(bundle) = bundle {
                fs::write(folder.join(format!("{digest}.kext.sigstore.json")), bundle).unwrap();
            }
            match Store::new(home.path()).load("acme_geo", "1.2.0", policy, &verifier, 1 << 20) {
                Err(ExtensionError::Invalid { refusal, .. }) => refusal,
                other => panic!("expected a refusal, got {other:?}"),
            }
        };

        // Only the check after the signature refuses it, so the stored bundle was read and verified.
        let refusal = load(FILE, Some(BUNDLE), &policy(ENTRY));
        assert!(matches!(refusal, Refusal::Archive(_)), "{refusal:?}");

        let mut changed = FILE.to_vec();
        changed[0] ^= 1;
        let refusal = load(&changed, Some(BUNDLE), &policy(ENTRY));
        assert!(matches!(refusal, Refusal::Signature(_)), "{refusal:?}");

        assert_eq!(load(FILE, None, &policy(ENTRY)), Refusal::Unsigned);

        let other = policy(&ENTRY.replace("KrishivAI/", "acme/"));
        let mismatch = Mismatch::Repository("KrishivAI/krishiv-engine".into());
        assert_eq!(
            load(FILE, Some(BUNDLE), &other),
            Refusal::Publisher(mismatch)
        );

        let digest = Digest::of(FILE);
        let blocked = TrustPolicy::server(
            vec![toml::from_str(ENTRY).unwrap()],
            HashSet::from([digest]),
        );
        assert_eq!(load(FILE, Some(BUNDLE), &blocked), Refusal::Blocked(digest));
    }

    #[test]
    fn an_incomplete_or_changed_bundle_does_not_verify() {
        let verifier = SigstoreVerifier::public().unwrap();
        let digest = Digest::of(FILE);
        let claimed = verifier.claimed(BUNDLE.as_bytes()).unwrap();
        let mut entries: serde_json::Value = serde_json::from_str(BUNDLE).unwrap();
        entries["verificationMaterial"]["tlogEntries"] = serde_json::json!([]);
        let mut signature: serde_json::Value = serde_json::from_str(BUNDLE).unwrap();
        let value = &mut signature["dsseEnvelope"]["signatures"][0]["sig"];
        let text = value.as_str().unwrap();
        // The middle of the text, away from the structure of the DER signature.
        let (head, tail) = text.split_at(text.len() / 2);
        let swapped = if tail.starts_with('A') { "B" } else { "A" };
        *value = format!("{head}{swapped}{}", &tail[1..]).into();
        for changed in [entries, signature] {
            let changed = changed.to_string();
            assert_eq!(verifier.claimed(changed.as_bytes()).unwrap(), claimed);
            verifier
                .verify(&digest, changed.as_bytes(), &claimed)
                .unwrap_err();
        }

        let mut other = claimed;
        other.repository_id += 1;
        verifier
            .verify(&digest, BUNDLE.as_bytes(), &other)
            .unwrap_err();
        verifier.claimed(b"{}").unwrap_err();
        verifier
            .claimed(&vec![b' '; MAX_BUNDLE_BYTES + 1])
            .unwrap_err();
    }

    #[test]
    fn another_trust_root_does_not_accept_the_public_instance() {
        let staging = SigstoreInstance::Staging.embedded_trusted_root_json();
        let verifier = SigstoreVerifier::with_trust_root(staging).unwrap();
        let claimed = verifier.claimed(BUNDLE.as_bytes()).unwrap();
        verifier
            .verify(&Digest::of(FILE), BUNDLE.as_bytes(), &claimed)
            .unwrap_err();
        SigstoreVerifier::with_trust_root("{}").unwrap_err();
    }

    #[test]
    fn only_a_workflow_of_the_source_repository_is_a_signer() {
        let real = certificate(&parse(BUNDLE.as_bytes()).unwrap()).unwrap();
        signer(&real).unwrap();

        let mut person = real.clone();
        person.identity = Some(SubjectAltName::Email("a@example.com".into()));
        let mut called = real.clone();
        called.ci_claims.source_repository_uri = Some("https://github.com/acme/geo".into());
        let mut longer_name = real.clone();
        longer_name.ci_claims.source_repository_uri =
            Some("https://github.com/KrishivAI/kri".into());
        let mut other_ref = real.clone();
        other_ref.ci_claims.source_repository_ref = Some("refs/heads/main".into());
        let mut no_id = real.clone();
        no_id.ci_claims.source_repository_identifier = None;
        let mut no_issuer = real;
        no_issuer.issuer = None;
        for certificate in [person, called, longer_name, other_ref, no_id, no_issuer] {
            signer(&certificate).unwrap_err();
        }
    }
}

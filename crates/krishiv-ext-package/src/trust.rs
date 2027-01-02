// SPDX-License-Identifier: Apache-2.0
//! Who may provide extensions: the allow list, the blocked files, and what a signature proves.

use std::collections::HashSet;

use serde::Deserialize;
use serde::de::{Deserializer, Error as _};

use crate::digest::Digest;
use crate::error::Mismatch;

/// The issuer of the identities of GitHub Actions workflows.
pub const GITHUB_ISSUER: &str = "https://token.actions.githubusercontent.com";

/// The identity in a signing certificate. It is a claim until [`crate::VerifyBundle::verify`] has proved it; the signer of
/// a [`crate::CheckedPackage`] is proved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signer {
    /// Who issued the identity.
    pub issuer: String,
    /// The source repository, `owner/name`.
    pub repository: String,
    /// The repository's number, which a new repository of the same name does not get.
    pub repository_id: u64,
    /// The path of the workflow file in the repository.
    pub workflow: String,
    /// The full ref the workflow ran for, for example `refs/tags/v1.2.0`.
    pub reference: String,
}

/// An allow-list entry: one workflow of one repository, and the extensions it may provide.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publisher(Entry);

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    repository: String,
    repository_id: u64,
    workflow: String,
    /// A full ref; a tag may end with `*`.
    #[serde(rename = "ref")]
    reference: String,
    #[serde(default = "github_issuer")]
    issuer: String,
    /// Extension names; each may end with `*`.
    names: Vec<String>,
    /// When not empty, only these files are allowed.
    #[serde(default, deserialize_with = "digests")]
    digests: Vec<Digest>,
}

fn github_issuer() -> String {
    GITHUB_ISSUER.to_owned()
}

fn digests<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Digest>, D::Error> {
    Vec::<String>::deserialize(deserializer)?
        .iter()
        .map(|text| text.parse().map_err(D::Error::custom))
        .collect()
}

impl<'de> Deserialize<'de> for Publisher {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let entry = Entry::deserialize(deserializer)?;
        entry.validate().map_err(D::Error::custom)?;
        Ok(Self(entry))
    }
}

impl Entry {
    fn validate(&self) -> Result<(), String> {
        let refuse = |field: &str, value: &str, form: &str| {
            Err(format!(
                "the {field} \"{}\" of an allowed publisher is not {form}",
                value.escape_debug()
            ))
        };
        let plain = |text: &str| {
            !text.is_empty() && text.bytes().all(|b| b.is_ascii_graphic() && b != b'*')
        };
        let two_parts = self
            .repository
            .split_once('/')
            .is_some_and(|(owner, name)| plain(owner) && plain(name) && !name.contains('/'));
        if !two_parts {
            return refuse("repository", &self.repository, "of the form owner/name");
        }
        if !self.workflow.starts_with(".github/workflows/") || !plain(&self.workflow) {
            return refuse("workflow", &self.workflow, "a path in .github/workflows/");
        }
        // A trailing `*` only for tags: any branch would let every contributor with a branch sign.
        let tag = self.reference.strip_prefix("refs/tags/");
        let fixed = tag.map_or(self.reference.as_str(), |tag| {
            tag.strip_suffix('*').unwrap_or(tag)
        });
        let named = tag.is_some() || self.reference.starts_with("refs/heads/");
        if !named || !(plain(fixed) || tag == Some("*")) {
            return refuse("ref", &self.reference, "a full branch or tag ref");
        }
        if !self.issuer.starts_with("https://") || !plain(&self.issuer) {
            return refuse("issuer", &self.issuer, "an https address");
        }
        if self.names.is_empty() {
            return Err("an allowed publisher lists no extension names".into());
        }
        match self
            .names
            .iter()
            .find(|name| !plain(name.strip_suffix('*').unwrap_or(name)))
        {
            Some(name) => refuse("name", name, "an extension name or a prefix with a `*`"),
            None => Ok(()),
        }
    }

    /// How many fields hold before the first one that does not, with that field; `Ok` when all hold.
    fn compare(&self, signer: &Signer, digest: &Digest) -> Result<(), (u8, Mismatch)> {
        // GitHub compares owner and repository names without case.
        if !self.repository.eq_ignore_ascii_case(&signer.repository) {
            return Err((0, Mismatch::Repository(signer.repository.clone())));
        }
        if self.repository_id != signer.repository_id {
            let (listed, found) = (self.repository_id, signer.repository_id);
            return Err((1, Mismatch::RepositoryId { listed, found }));
        }
        if self.issuer != signer.issuer {
            return Err((2, Mismatch::Issuer(signer.issuer.clone())));
        }
        if self.workflow != signer.workflow {
            return Err((3, Mismatch::Workflow(signer.workflow.clone())));
        }
        if !matches(&self.reference, &signer.reference) {
            return Err((4, Mismatch::Reference(signer.reference.clone())));
        }
        if !self.digests.is_empty() && !self.digests.contains(digest) {
            return Err((5, Mismatch::Digest(*digest)));
        }
        Ok(())
    }
}

fn matches(pattern: &str, text: &str) -> bool {
    pattern
        .strip_suffix('*')
        .map_or(pattern == text, |prefix| text.starts_with(prefix))
}

/// What the administrator allows. It is made from server settings, never from a session's.
#[derive(Debug, Clone, Default)]
pub struct TrustPolicy {
    allowed: Vec<Publisher>,
    blocked: HashSet<Digest>,
    allow_unsigned: bool,
}

impl TrustPolicy {
    /// The policy of a server, which never takes an unsigned package.
    #[must_use]
    pub fn server(allowed: Vec<Publisher>, blocked: HashSet<Digest>) -> Self {
        Self {
            allowed,
            blocked,
            allow_unsigned: false,
        }
    }

    /// The policy of an engine embedded in one user's process, which may take unsigned packages while an
    /// extension is being written. The caller warns on every load of one ([`crate::CheckedPackage::signer`]).
    #[must_use]
    pub fn embedded(
        allowed: Vec<Publisher>,
        blocked: HashSet<Digest>,
        allow_unsigned: bool,
    ) -> Self {
        Self {
            allowed,
            blocked,
            allow_unsigned,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.allowed.is_empty() && self.blocked.is_empty()
    }

    pub(crate) fn is_blocked(&self, digest: &Digest) -> bool {
        self.blocked.contains(digest)
    }

    pub(crate) fn allows_unsigned(&self) -> bool {
        self.allow_unsigned
    }

    /// The entries that allow this signer to provide this file, or how the closest entry differs.
    pub(crate) fn publishers(
        &self,
        signer: &Signer,
        digest: &Digest,
    ) -> Result<Vec<&Publisher>, Mismatch> {
        let mut matching = Vec::new();
        let mut closest = (0, Mismatch::NoPublishers);
        for publisher in &self.allowed {
            match publisher.0.compare(signer, digest) {
                Ok(()) => matching.push(publisher),
                Err(miss) if miss.0 > closest.0 || closest.1 == Mismatch::NoPublishers => {
                    closest = miss;
                }
                Err(_) => {}
            }
        }
        if matching.is_empty() {
            return Err(closest.1);
        }
        Ok(matching)
    }
}

/// Whether one of the entries that allow the signer also allows an extension of this name.
pub(crate) fn check_provided_name(publishers: &[&Publisher], name: &str) -> Result<(), Mismatch> {
    let allowed = publishers
        .iter()
        .flat_map(|publisher| &publisher.0.names)
        .any(|pattern| matches(pattern, name));
    if allowed {
        return Ok(());
    }
    Err(Mismatch::Name(name.to_owned()))
}

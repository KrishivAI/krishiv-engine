// SPDX-License-Identifier: Apache-2.0
//! Program certificates: which client certificates belong to a platform program, by role (MCP-E3).
//!
//! A program's leaf carries exactly one URI SAN, `spiffe://<install>/<program>/<role>`. Two startup lists name the
//! `<program>/<role>` pairs this server takes. A *trusted* role is an ordinary service principal under its full URI.
//! A *confirmed* role never acts for a user on its own word: the platform's access check confirms each session.
//! Once either list is set, a certificate whose role is in neither is refused.

use std::collections::BTreeSet;

use krishiv_common::error::KrishivError;
use sha2::{Digest, Sha256};

use super::der::CertNames;
use super::secret_ref::invalid;

const TRUSTED_KEY: &str = "krishiv.auth.program.trustedRoles";
const CONFIRMED_KEY: &str = "krishiv.auth.program.confirmedRoles";

/// The longest install, program or role name in a program URI.
const MAX_LABEL: usize = 63;

/// The program roles this server takes, each written `<program>/<role>`; both empty turns the rule off.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProgramRoles {
    /// Roles that are ordinary service principals (`krishiv.auth.program.trustedRoles`).
    pub trusted: BTreeSet<String>,
    /// Roles whose every session the platform confirms (`krishiv.auth.program.confirmedRoles`).
    pub confirmed: BTreeSet<String>,
}

/// A program that connected with a certificate of a confirmed role.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConfirmedProgram {
    /// The certificate's full URI SAN.
    pub name: String,
    /// The SHA-256 of the leaf certificate's DER bytes, in lowercase hexadecimal.
    pub sha256: String,
}

impl ConfirmedProgram {
    /// The program `name` that presented the DER certificate `leaf`.
    #[must_use]
    pub fn new(name: impl Into<String>, leaf: &[u8]) -> Self {
        Self {
            name: name.into(),
            sha256: lower_hex(&Sha256::digest(leaf)),
        }
    }
}

/// What the role lists say about one client certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProgramClass {
    /// No role list is set: the certificate is judged by the ordinary certificate rules.
    Unset,
    /// A trusted role, with its full URI.
    Trusted(String),
    /// A confirmed role.
    Confirmed(ConfirmedProgram),
    /// Lists are set and this certificate is in neither.
    Refused,
}

impl ProgramRoles {
    /// Applies `krishiv.auth.<rest>`; false when it is not one of the role lists.
    pub(crate) fn apply(&mut self, rest: &str, raw: &str) -> Result<bool, KrishivError> {
        match rest {
            "program.trustedRoles" => self.trusted = parse_roles(TRUSTED_KEY, raw)?,
            "program.confirmedRoles" => self.confirmed = parse_roles(CONFIRMED_KEY, raw)?,
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// Whether either list is set.
    #[must_use]
    pub fn is_set(&self) -> bool {
        !self.trusted.is_empty() || !self.confirmed.is_empty()
    }

    /// Startup checks: the lists need client certificates, and a role is in one list only.
    pub(crate) fn validate(&self, certificates_on: bool) -> Result<(), KrishivError> {
        if self.is_set() && !certificates_on {
            let key = if self.trusted.is_empty() {
                CONFIRMED_KEY
            } else {
                TRUSTED_KEY
            };
            return Err(invalid(
                key,
                "",
                "set, but krishiv.auth.clientCertificates is off",
            ));
        }
        match self.trusted.intersection(&self.confirmed).next() {
            Some(role) => Err(invalid(
                CONFIRMED_KEY,
                role,
                "the role is also in krishiv.auth.program.trustedRoles",
            )),
            None => Ok(()),
        }
    }

    /// Classifies the DER certificate `leaf`; one that cannot be read is refused.
    pub(crate) fn classify(&self, leaf: &[u8]) -> ProgramClass {
        if !self.is_set() {
            return ProgramClass::Unset;
        }
        match CertNames::from_der(leaf) {
            Ok(names) => self.classify_uris(&names.uris, leaf),
            Err(_) => ProgramClass::Refused,
        }
    }

    fn classify_uris(&self, uris: &[String], leaf: &[u8]) -> ProgramClass {
        let [uri] = uris else {
            return ProgramClass::Refused;
        };
        match program_role(uri) {
            Some(role) if self.trusted.contains(role) => ProgramClass::Trusted(uri.clone()),
            Some(role) if self.confirmed.contains(role) => {
                ProgramClass::Confirmed(ConfirmedProgram::new(uri.as_str(), leaf))
            }
            _ => ProgramClass::Refused,
        }
    }
}

/// The `<program>/<role>` part of a program URI; `None` for any other URI. The install name is not compared: the
/// client CA already decides which install's certificates are taken.
fn program_role(uri: &str) -> Option<&str> {
    let (install, role) = uri.strip_prefix("spiffe://")?.split_once('/')?;
    (is_label(install) && is_role(role)).then_some(role)
}

fn is_role(role: &str) -> bool {
    role.split_once('/')
        .is_some_and(|(program, name)| is_label(program) && is_label(name))
}

/// `[a-z0-9][a-z0-9-]{0,62}`.
fn is_label(label: &str) -> bool {
    label.len() <= MAX_LABEL
        && !label.is_empty()
        && !label.starts_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn parse_roles(key: &str, raw: &str) -> Result<BTreeSet<String>, KrishivError> {
    raw.split(',')
        .map(str::trim)
        .filter(|role| !role.is_empty())
        .map(|role| {
            if is_role(role) {
                Ok(role.to_owned())
            } else {
                Err(invalid(
                    key,
                    role,
                    "expected <program>/<role>, each of lowercase letters, digits and '-'",
                ))
            }
        })
        .collect()
}

fn lower_hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .flat_map(|byte| [byte >> 4, byte & 0x0f])
        .filter_map(|nibble| char::from_digit(u32::from(nibble), 16))
        .collect()
}

#[cfg(test)]
#[path = "program_tests.rs"]
mod tests;

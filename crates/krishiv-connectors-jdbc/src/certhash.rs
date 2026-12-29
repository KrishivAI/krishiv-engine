// SPDX-License-Identifier: Apache-2.0
//! The `tls-server-end-point` channel binding of a certificate (RFC 5929), which SCRAM-SHA-256-PLUS signs.
//!
//! The hash is the one of the certificate's signature, SHA-256 where that is MD5 or SHA-1. Only the
//! signature's algorithm identifier is read; the certificate itself was parsed by the TLS library.

use aws_lc_rs::digest::{Algorithm, SHA256, SHA384, SHA512, digest};

const SEQUENCE: u8 = 0x30;
const OID: u8 = 0x06;
/// The `[0]` that holds the hash in the parameters of RSASSA-PSS.
const PSS_HASH: u8 = 0xa0;

/// 1.2.840.113549.1.1, the PKCS #1 arc.
const PKCS1: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01];
/// 1.2.840.10045.4, the ECDSA signature arc.
const ECDSA: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04];
/// 2.16.840.1.101.3.4.2, the SHA-2 arc.
const SHA2: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x02];

/// The first DER value in `input`: its tag, its contents and what follows it.
fn value(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (length, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let count = usize::from(first & 0x7f);
        if count == 0 || count > 4 {
            return None;
        }
        let (bytes, rest) = rest.split_at_checked(count)?;
        let length = bytes
            .iter()
            .fold(0_usize, |sum, &byte| (sum << 8) | usize::from(byte));
        (length, rest)
    };
    let (contents, after) = rest.split_at_checked(length)?;
    Some((tag, contents, after))
}

/// The contents of the first value in `input`, which must have `tag`, and what follows it.
fn expect(input: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    let (found, contents, after) = value(input)?;
    (found == tag).then_some((contents, after))
}

/// The hash of RSASSA-PSS, whose parameters name it; SHA-1, the default, binds with SHA-256.
fn pss(parameters: &[u8]) -> Option<&'static Algorithm> {
    let (fields, _) = expect(parameters, SEQUENCE)?;
    let Some((PSS_HASH, hash, _)) = value(fields) else {
        return Some(&SHA256);
    };
    let (hash, _) = expect(hash, SEQUENCE)?;
    let (oid, _) = expect(hash, OID)?;
    match oid.strip_prefix(SHA2) {
        Some([1]) => Some(&SHA256),
        Some([2]) => Some(&SHA384),
        Some([3]) => Some(&SHA512),
        _ => None,
    }
}

fn algorithm(certificate: &[u8]) -> Option<&'static Algorithm> {
    let (certificate, _) = expect(certificate, SEQUENCE)?;
    let (_signed, rest) = expect(certificate, SEQUENCE)?;
    let (signature, _) = expect(rest, SEQUENCE)?;
    let (oid, parameters) = expect(signature, OID)?;
    if let Some(kind) = oid.strip_prefix(PKCS1) {
        return match kind {
            // MD5, SHA-1, SHA-256.
            [4 | 5 | 11] => Some(&SHA256),
            [10] => pss(parameters),
            [12] => Some(&SHA384),
            [13] => Some(&SHA512),
            _ => None,
        };
    }
    match oid.strip_prefix(ECDSA)? {
        // SHA-1, SHA-256.
        [1] | [3, 2] => Some(&SHA256),
        [3, 3] => Some(&SHA384),
        [3, 4] => Some(&SHA512),
        _ => None,
    }
}

/// What a sign-in over a connection with this certificate (DER) binds to. `None` when its signature names
/// no hash (Ed25519), so plain SCRAM is used.
pub(crate) fn server_end_point(certificate: &[u8]) -> Option<Vec<u8>> {
    let algorithm = algorithm(certificate)?;
    Some(digest(algorithm, certificate).as_ref().to_vec())
}

#[cfg(test)]
#[path = "certhash_tests.rs"]
mod tests;

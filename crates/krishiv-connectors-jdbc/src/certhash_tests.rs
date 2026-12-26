// SPDX-License-Identifier: Apache-2.0

use aws_lc_rs::digest::{SHA256, SHA384, digest};
use rcgen::{
    CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256, PKCS_ECDSA_P384_SHA384, PKCS_ED25519,
};

use super::server_end_point;

/// A certificate with only what is read: an empty signed part and the signature's algorithm.
fn signed_with(oid: &[u8], parameters: &[u8]) -> Vec<u8> {
    let wrap = |tag: u8, body: &[u8]| [&[tag, u8::try_from(body.len()).unwrap()], body].concat();
    let algorithm = wrap(0x30, &[wrap(0x06, oid), parameters.to_vec()].concat());
    wrap(0x30, &[wrap(0x30, &[]), algorithm].concat())
}

fn length(oid: &[u8], parameters: &[u8]) -> Option<usize> {
    server_end_point(&signed_with(oid, parameters)).map(|hash| hash.len())
}

#[test]
fn the_hash_follows_the_signature() {
    let rsa = |kind| [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, kind];
    for (kind, bytes) in [(4, 32), (5, 32), (11, 32), (12, 48), (13, 64)] {
        assert_eq!(length(&rsa(kind), &[]), Some(bytes), "{kind}");
    }
    // RSASSA-PSS: SHA-384 in [0], and the default when it is left out.
    let sha384 = [
        0x30, 0x0f, 0xa0, 0x0d, 0x30, 0x0b, 0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04,
        0x02, 0x02,
    ];
    assert_eq!(length(&rsa(10), &sha384), Some(48));
    assert_eq!(length(&rsa(10), &[0x30, 0x00]), Some(32));
    assert_eq!(length(&rsa(99), &[]), None);
}

#[test]
fn real_certificates() {
    for (kind, hash) in [
        (&PKCS_ECDSA_P256_SHA256, Some(&SHA256)),
        (&PKCS_ECDSA_P384_SHA384, Some(&SHA384)),
        (&PKCS_ED25519, None),
    ] {
        let key = KeyPair::generate_for(kind).unwrap();
        let certificate = CertificateParams::new(vec!["db.example".to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let der = certificate.der().as_ref();
        let expected = hash.map(|h| digest(h, der).as_ref().to_vec());
        assert_eq!(server_end_point(der), expected);
    }
}

#[test]
fn anything_cut_short_gives_nothing() {
    let whole = signed_with(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02], &[]);
    for cut in 0..whole.len() {
        assert_eq!(server_end_point(&whole[..cut]), None, "{cut}");
    }
}

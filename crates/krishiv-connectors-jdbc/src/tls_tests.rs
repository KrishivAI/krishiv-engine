// SPDX-License-Identifier: Apache-2.0

use std::io::ErrorKind;
use std::sync::Arc;

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::ServerConfig;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::TlsAcceptor;

use super::{Check, TlsError, client_config, handshake, request_tls};

async fn answered(answer: &[u8]) -> Result<bool, ErrorKind> {
    let (mut server, mut client) = tokio::io::duplex(64);
    server.write_all(answer).await.unwrap();
    if answer.is_empty() {
        // Close the sending half; the request can still be written.
        server.shutdown().await.unwrap();
    }
    let result = request_tls(&mut client).await.map_err(|e| e.kind());
    let mut sent = [0; 8];
    server.read_exact(&mut sent).await.unwrap();
    assert_eq!(sent, [0, 0, 0, 8, 4, 210, 22, 47]);
    result
}

#[tokio::test]
async fn only_a_lone_s_or_n_is_an_answer() {
    assert_eq!(answered(b"S").await, Ok(true));
    assert_eq!(answered(b"N").await, Ok(false));
    assert_eq!(answered(b"").await, Err(ErrorKind::UnexpectedEof));
    for bad in [&b"E"[..], b"SR", b"NN"] {
        assert_eq!(answered(bad).await, Err(ErrorKind::InvalidData), "{bad:?}");
    }
}

/// A root certificate in PEM form, and a server whose certificate it signed for `db.example`.
fn authority() -> (String, TlsAcceptor) {
    let root_key = KeyPair::generate().unwrap();
    let mut root = CertificateParams::new(Vec::new()).unwrap();
    root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let pem = root.self_signed(&root_key).unwrap().pem();
    let issuer = Issuer::new(root, root_key);
    let key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["db.example".to_owned()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(key.serialize_der()));
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![leaf.der().clone()], key)
        .unwrap();
    (pem, TlsAcceptor::from(Arc::new(server)))
}

async fn shakes(server: &TlsAcceptor, check: Check, roots: &str, host: &str) -> bool {
    let (near, far) = tokio::io::duplex(16 * 1024);
    let config = client_config(check, roots.as_bytes(), false).unwrap();
    let (client, _server) = tokio::join!(handshake(near, config, host), server.accept(far));
    client.is_ok()
}

#[tokio::test]
async fn each_level_checks_what_it_says() {
    let (root, server) = authority();
    let (other_root, _) = authority();
    for (check, roots, host, accepted) in [
        (Check::IssuerAndName, &root, "db.example", true),
        (Check::IssuerAndName, &root, "other.example", false),
        (Check::IssuerAndName, &root, "[::1]", false),
        (Check::IssuerAndName, &other_root, "db.example", false),
        (Check::Issuer, &root, "other.example", true),
        (Check::Issuer, &other_root, "db.example", false),
        (Check::Nothing, &other_root, "other.example", true),
    ] {
        let got = shakes(&server, check, roots, host).await;
        assert_eq!(got, accepted, "{check:?} {host}");
    }
}

#[test]
fn a_check_without_a_usable_root_is_refused() {
    for check in [Check::Issuer, Check::IssuerAndName] {
        for pem in ["", "not a certificate"] {
            let result = client_config(check, pem.as_bytes(), false);
            assert!(matches!(result, Err(TlsError::NoRoots)), "{check:?} {pem}");
        }
    }
    assert!(client_config(Check::Nothing, b"", false).is_ok());
}

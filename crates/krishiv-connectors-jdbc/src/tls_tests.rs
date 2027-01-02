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

/// Runs in a process of its own, as the machine's certificates are found through the environment.
#[cfg(feature = "postgres")]
#[test]
fn a_checked_connection_trusts_the_machines_roots() {
    const CHILD: &str = "KRISHIV_TEST_MACHINE_ROOTS";
    if let Some(file) = std::env::var_os(CHILD) {
        let (root, server) = authority();
        std::fs::write(file, root).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(trusts_the_machine(&server));
        return;
    }
    let file = std::env::temp_dir().join(format!("krishiv-roots-{}.pem", std::process::id()));
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tls::tests::a_checked_connection_trusts_the_machines_roots",
        ])
        .env(CHILD, &file)
        .env("SSL_CERT_FILE", &file)
        .env_remove("SSL_CERT_DIR")
        .output()
        .unwrap();
    // Only the child writes the file: without it no test of that name ran.
    let ran = std::fs::remove_file(&file).is_ok();
    assert!(
        ran && child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stdout)
    );
}

/// What a read and a write make of their URL, against a server whose authority the machine trusts.
#[cfg(feature = "postgres")]
async fn trusts_the_machine(server: &TlsAcceptor) {
    let session = crate::target::Given {
        os_user: "u",
        time_zone: "UTC",
        max_message: 1024,
        timeout: std::time::Duration::from_secs(1),
    };
    let given = crate::url::Properties::default();
    for (host, query, accepted) in [
        ("db.example", "ssl=true", true),
        ("db.example", "sslmode=verify-full", true),
        ("other.example", "sslmode=verify-full", false),
        ("other.example", "sslmode=verify-ca", true),
    ] {
        let url = format!("jdbc:postgresql://{host}/d?{query}");
        let read = crate::target::targets(&url, &given, &session).unwrap();
        let props = crate::url::resolve(&url, &given, "u").unwrap();
        let write = crate::write::connection::target(&props, Vec::new()).unwrap();
        for target in read.targets.iter().chain([&write]) {
            let check = Check::of(target.ssl_mode).unwrap();
            let config = client_config(check, &target.roots, target.system_roots).unwrap();
            let (near, far) = tokio::io::duplex(16 * 1024);
            let (client, _server) =
                tokio::join!(handshake(near, config, &target.host), server.accept(far));
            assert_eq!(client.is_ok(), accepted, "{url}");
        }
    }
}

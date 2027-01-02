// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use rcgen::{CertificateParams, KeyPair};
use rustls::ServerConfig;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

use super::{ConnectError, Target, cancel, connect, falls_back, options};
use crate::limits::{LimitError, Memory};
use crate::signin::SignInRefused;
use crate::tls::Check;
use crate::url::SslMode;

struct Unlimited;

impl Memory for Unlimited {
    fn grow(&mut self, _: usize) -> bool {
        true
    }
}

fn target(port: u16, ssl_mode: SslMode) -> Target {
    Target {
        host: "127.0.0.1".to_owned(),
        port,
        database: Some("sales".to_owned()),
        user: "reader".to_owned(),
        password: Some("hunter2".to_owned()),
        settings: vec![("DateStyle".to_owned(), "ISO".to_owned())],
        ssl_mode,
        roots: Vec::new(),
        system_roots: false,
        scram_only: false,
        max_message: 1 << 20,
        timeout: Duration::from_secs(20),
    }
}

/// Reads a message that has no type byte: the startup packet.
async fn startup<S: AsyncRead + Unpin>(stream: &mut S) -> Vec<u8> {
    let length = stream.read_u32().await.unwrap();
    let mut body = vec![0; length as usize - 4];
    stream.read_exact(&mut body).await.unwrap();
    body
}

async fn message<S: AsyncRead + Unpin>(stream: &mut S) -> Vec<u8> {
    let _kind = stream.read_u8().await.unwrap();
    startup(stream).await
}

async fn send<S: AsyncWrite + Unpin>(stream: &mut S, kind: u8, body: &[u8]) {
    let length = u32::try_from(body.len() + 4).unwrap();
    let message = [&[kind], &length.to_be_bytes()[..], body].concat();
    stream.write_all(&message).await.unwrap();
    stream.flush().await.unwrap();
}

fn authentication(code: u32, rest: &[u8]) -> Vec<u8> {
    [&code.to_be_bytes()[..], rest].concat()
}

async fn listener() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

/// Accepts once without TLS, answers the startup packet with `replies` and waits for the client to leave.
async fn plain_server(listener: TcpListener, replies: Vec<(u8, Vec<u8>)>) -> Vec<u8> {
    let (mut stream, _) = listener.accept().await.unwrap();
    let sent = startup(&mut stream).await;
    for (kind, body) in replies {
        send(&mut stream, kind, &body).await;
    }
    let mut rest = Vec::new();
    let _ = stream.read_to_end(&mut rest).await;
    sent
}

#[tokio::test]
async fn a_session_opens_and_sends_its_settings() {
    let (listener, port) = listener().await;
    let server = tokio::spawn(plain_server(
        listener,
        vec![(b'R', authentication(0, &[])), (b'Z', b"I".to_vec())],
    ));
    let session = connect(&target(port, SslMode::Disable), |_| true, Unlimited)
        .await
        .unwrap();
    assert_eq!(session.address.port(), port);
    drop(session);
    let sent = String::from_utf8_lossy(&server.await.unwrap()).into_owned();
    for part in [
        "user\0reader\0",
        "database\0sales\0",
        "options\0-c DateStyle=ISO\0",
        "application_name\0Krishiv\0",
    ] {
        assert!(sent.contains(part), "{part:?} in {sent:?}");
    }
}

/// What a cancel request holds after its length: the code, then the process and key of the session.
const CANCEL: [u8; 12] = [4, 210, 22, 46, 0, 0, 0, 7, 0, 0, 0, 9];

fn signed_in() -> Vec<(u8, Vec<u8>)> {
    vec![
        (b'R', authentication(0, &[])),
        (b'K', CANCEL[4..].to_vec()),
        (b'Z', b"I".to_vec()),
    ]
}

#[tokio::test]
async fn a_cancel_request_names_the_session() {
    let (listener, port) = listener().await;
    let server = tokio::spawn(async move {
        let (mut session, _) = listener.accept().await.unwrap();
        startup(&mut session).await;
        for (kind, body) in signed_in() {
            send(&mut session, kind, &body).await;
        }
        let (mut request, _) = listener.accept().await.unwrap();
        startup(&mut request).await
    });
    let target = target(port, SslMode::Disable);
    let session = connect(&target, |_| true, Unlimited).await.unwrap();
    let token = session.client.cancel_token();
    cancel(&target, session.address, session.encrypted, token)
        .await
        .unwrap();
    assert_eq!(server.await.unwrap(), CANCEL);
}

#[tokio::test]
async fn a_cancel_request_is_encrypted_as_the_session_was() {
    let (listener, port) = listener().await;
    let server = tokio::spawn(async move {
        let mut session = accept_tls(&listener).await;
        startup(&mut session).await;
        for (kind, body) in signed_in() {
            send(&mut session, kind, &body).await;
        }
        let mut request = accept_tls(&listener).await;
        startup(&mut request).await
    });
    let target = target(port, SslMode::Require);
    let session = connect(&target, |_| true, Unlimited).await.unwrap();
    let token = session.client.cancel_token();
    cancel(&target, session.address, session.encrypted, token)
        .await
        .unwrap();
    assert_eq!(server.await.unwrap(), CANCEL);
}

#[test]
fn settings_are_escaped() {
    let settings = [("a".to_owned(), "b c\\".to_owned())];
    assert_eq!(options(&settings), "-c a=b\\ c\\\\");
    let settings = [("a".to_owned(), "b\t\nc".to_owned())];
    assert_eq!(options(&settings), "-c a=b\\\t\\\nc");
}

#[tokio::test]
async fn the_stream_checks_reach_the_caller_as_themselves() {
    let (first, port) = listener().await;
    let server = tokio::spawn(plain_server(first, vec![(b'R', authentication(3, &[]))]));
    let mut registered = target(port, SslMode::Disable);
    registered.scram_only = true;
    let refused = connect(&registered, |_| true, Unlimited).await;
    assert!(
        matches!(
            refused,
            Err(ConnectError::SignIn(SignInRefused::NotScram(_)))
        ),
        "{:?}",
        refused.err()
    );
    server.await.unwrap();

    let (second, port) = listener().await;
    let server = tokio::spawn(async move {
        let (mut stream, _) = second.accept().await.unwrap();
        startup(&mut stream).await;
        // Only the header of a 2 MiB message: the length alone is refused.
        let header = [&b"R"[..], &(2_i32 << 20).to_be_bytes()].concat();
        stream.write_all(&header).await.unwrap();
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest).await;
    });
    let too_large = connect(&target(port, SslMode::Disable), |_| true, Unlimited).await;
    assert!(
        matches!(
            too_large,
            Err(ConnectError::Limit(LimitError::TooLarge { .. }))
        ),
        "{:?}",
        too_large.err()
    );
    server.await.unwrap();
}

#[tokio::test]
async fn a_refused_address_and_a_silent_server_end_the_attempt() {
    let (listener, port) = listener().await;
    let refused = connect(&target(port, SslMode::Disable), |_| false, Unlimited).await;
    assert!(matches!(refused, Err(ConnectError::Dial(_))));
    let mut slow = target(port, SslMode::Disable);
    slow.timeout = Duration::from_millis(200);
    let timed_out = connect(&slow, |_| true, Unlimited).await;
    assert!(matches!(timed_out, Err(ConnectError::TimedOut(_))));
    drop(listener);
}

#[tokio::test]
async fn a_server_without_tls_is_used_only_where_tls_is_optional() {
    for (mode, opens) in [(SslMode::Prefer, true), (SslMode::Require, false)] {
        let (listener, port) = listener().await;
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            startup(&mut stream).await;
            stream.write_all(b"N").await.unwrap();
            if opens {
                startup(&mut stream).await;
                send(&mut stream, b'R', &authentication(0, &[])).await;
                send(&mut stream, b'Z', b"I").await;
            }
            let _ = stream.read_to_end(&mut Vec::new()).await;
        });
        match connect(&target(port, mode), |_| true, Unlimited).await {
            Ok(session) => assert!(opens, "{mode:?} {}", session.address),
            Err(error) => assert!(
                !opens && matches!(error, ConnectError::NoTls),
                "{mode:?} {error}"
            ),
        }
        server.await.unwrap();
    }
}

#[test]
fn a_plain_session_to_another_machine_is_warned_of_where_tls_was_asked_for() {
    let (other, here) = ([192, 0, 2, 1].into(), [127, 0, 0, 1].into());
    for (mode, encrypted, peer, warned) in [
        (SslMode::Prefer, false, other, true),
        (SslMode::Allow, false, other, true),
        (SslMode::Prefer, true, other, false),
        (SslMode::Prefer, false, here, false),
        (SslMode::Disable, false, other, false),
    ] {
        let check = Check::of(mode);
        assert_eq!(
            falls_back(check, encrypted, peer),
            warned,
            "{mode:?} {peer}"
        );
    }
}

fn acceptor() -> TlsAcceptor {
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(vec!["db.example".to_owned()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(key.serialize_der()));
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.der().clone()], key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

/// The next connection, after it asked for TLS and was given it.
async fn accept_tls(listener: &TcpListener) -> tokio_rustls::server::TlsStream<TcpStream> {
    let (mut stream, _) = listener.accept().await.unwrap();
    startup(&mut stream).await;
    stream.write_all(b"S").await.unwrap();
    acceptor().accept(stream).await.unwrap()
}

/// Over TLS the driver must pick SCRAM-SHA-256-PLUS bound to the certificate, and must give up on a
/// server that asks for more than 100,000 rounds instead of computing them.
#[tokio::test]
async fn sign_in_over_tls_binds_to_the_certificate_and_bounds_the_rounds() {
    let (listener, port) = listener().await;
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        startup(&mut stream).await;
        stream.write_all(b"S").await.unwrap();
        let mut stream = acceptor().accept(stream).await.unwrap();
        startup(&mut stream).await;
        let mechanisms = b"SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0";
        send(&mut stream, b'R', &authentication(10, mechanisms)).await;
        let first = String::from_utf8_lossy(&message(&mut stream).await).into_owned();
        let nonce = first.split("r=").nth(1).unwrap().to_owned();
        let challenge = format!("r={nonce}more,s=c2FsdA==,i=100001");
        send(&mut stream, b'R', &authentication(11, challenge.as_bytes())).await;
        let _ = stream.read_to_end(&mut Vec::new()).await;
        first
    });
    let result = connect(&target(port, SslMode::Require), |_| true, Unlimited).await;
    let error = result.err().unwrap().to_string();
    assert!(error.contains("iteration count"), "{error}");
    assert!(!error.contains("hunter2"), "{error}");
    let first = server.await.unwrap();
    assert!(
        first.starts_with("SCRAM-SHA-256-PLUS\0") && first.contains("p=tls-server-end-point,,"),
        "{first:?}"
    );
}

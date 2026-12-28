// SPDX-License-Identifier: Apache-2.0
//! The sign-in gate against a scripted server.

use std::net::IpAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

use super::{SignInPolicy, SignInRefused, SignInStream, is_loopback};

const PLAIN_REMOTE: SignInPolicy = SignInPolicy::AsSpark {
    tls: false,
    loopback: false,
};

fn auth(code: u32) -> Vec<u8> {
    let mut m = vec![b'R', 0, 0, 0, 8];
    m.extend_from_slice(&code.to_be_bytes());
    m
}

/// Sends `answer` one byte at a time; returns what the reader got, the refusal, and whether a write after it
/// reached the server.
async fn exchange(
    policy: SignInPolicy,
    answer: &[u8],
) -> (Vec<u8>, Option<SignInRefused>, Vec<u8>) {
    let (client, mut server) = duplex(1);
    let mut stream = SignInStream::new(client, policy);
    let answer = answer.to_vec();
    let serve = async move {
        for byte in answer {
            // The client stops reading once it has refused.
            if server.write_all(&[byte]).await.is_err() {
                break;
            }
        }
        server.shutdown().await.ok();
        server
    };
    let read = async {
        let mut got = Vec::new();
        let mut chunk = [0; 4];
        loop {
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => got.extend_from_slice(&chunk[..n]),
            }
        }
        let refused = stream.refusal().cloned();
        if refused.is_some() {
            assert!(stream.write_all(b"p").await.is_err());
        }
        drop(stream);
        (got, refused)
    };
    let (mut server, (got, refused)) = tokio::join!(serve, read);
    let mut sent = Vec::new();
    server.read_to_end(&mut sent).await.unwrap();
    (got, refused, sent)
}

#[tokio::test]
async fn a_registered_connection_answers_sasl_only() {
    for code in [0, 2, 3, 5, 7, 9, 11, 12, 99] {
        let (got, refused, sent) = exchange(SignInPolicy::ScramOnly, &auth(code)).await;
        assert!(got.is_empty(), "code {code} reached the driver");
        assert!(
            matches!(refused, Some(SignInRefused::NotScram(_))),
            "{code}"
        );
        assert!(sent.is_empty(), "code {code}");
    }
    let mut sasl = vec![b'R', 0, 0, 0, 23];
    sasl.extend_from_slice(&10_u32.to_be_bytes());
    sasl.extend_from_slice(b"SCRAM-SHA-256\0\0");
    let (got, refused, _) = exchange(SignInPolicy::ScramOnly, &sasl).await;
    assert_eq!((got, refused), (sasl, None));
}

#[tokio::test]
async fn a_plain_url_sends_no_cleartext_password_over_the_network_unencrypted() {
    let (got, refused, sent) = exchange(PLAIN_REMOTE, &auth(3)).await;
    assert!(got.is_empty() && sent.is_empty());
    assert_eq!(refused, Some(SignInRefused::CleartextWithoutTls));
    for (tls, loopback) in [(true, false), (false, true), (true, true)] {
        let policy = SignInPolicy::AsSpark { tls, loopback };
        assert_eq!(exchange(policy, &auth(3)).await.0, auth(3));
    }
    for code in [0, 5, 10] {
        assert_eq!(exchange(PLAIN_REMOTE, &auth(code)).await.0, auth(code));
    }
}

#[tokio::test]
async fn an_error_answer_reaches_the_driver_and_anything_else_does_not() {
    let error = b"E\0\0\0\x06S\0";
    for policy in [SignInPolicy::ScramOnly, PLAIN_REMOTE] {
        assert_eq!(exchange(policy, error).await.0, error);
        // A notice first would hide the request that follows it; `R` too short to hold a code; a cut one.
        let notice = [b"N\0\0\0\x04".as_slice(), &auth(3)].concat();
        let short = [b"R\0\0\0\x04".as_slice(), &[0; 4]].concat();
        for bad in [notice.as_slice(), &short, b"R\0\0"] {
            let (got, refused, _) = exchange(policy, bad).await;
            assert!(got.is_empty());
            assert_eq!(refused, Some(SignInRefused::NotSignIn));
        }
        assert_eq!(exchange(policy, b"").await, (Vec::new(), None, Vec::new()));
    }
}

#[test]
fn loopback_is_judged_on_the_address() {
    for yes in ["127.0.0.1", "127.9.9.9", "::1", "::ffff:127.0.0.1"] {
        assert!(is_loopback(yes.parse::<IpAddr>().unwrap()), "{yes}");
    }
    for no in ["10.0.0.1", "::ffff:10.0.0.1", "0.0.0.0", "::"] {
        assert!(!is_loopback(no.parse::<IpAddr>().unwrap()), "{no}");
    }
}

// SPDX-License-Identifier: Apache-2.0
//! What the client does with a server that refuses, misbehaves or attacks. `tests/live.rs` has the real one.

use tokio::io::{DuplexStream, duplex};

use super::*;

fn message(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend(u32::try_from(body.len() + 4).unwrap().to_be_bytes());
    m.extend(body);
    m
}

fn auth(kind: i32, rest: &[u8]) -> Vec<u8> {
    message(b'R', &[&kind.to_be_bytes(), rest].concat())
}

fn error(code: &str, text: &str) -> Vec<u8> {
    message(b'E', format!("SERROR\0C{code}\0M{text}\0\0").as_bytes())
}

/// Signs in to a server that sends `sent` whatever the client says, then closes.
async fn sign_in(sent: &[u8]) -> Result<Client<DuplexStream>, ClientError> {
    let (ours, mut theirs) = duplex(1 << 20);
    theirs.write_all(sent).await.unwrap();
    theirs.shutdown().await.unwrap();
    let who = SignIn {
        user: "u",
        password: b"secret",
        database: "d",
        application_name: "krishiv",
    };
    let result = Client::sign_in(ours, who).await;
    let mut said = vec![0; 1 << 16];
    let n = theirs.read(&mut said).await.unwrap();
    assert!(
        !said[..n].windows(6).any(|w| w == b"secret"),
        "the password was sent"
    );
    result
}

/// A signed-in client and the server's end of its connection.
fn signed_in() -> (Client<DuplexStream>, DuplexStream) {
    let (ours, theirs) = duplex(1 << 20);
    let wire = Wire::new(ours, MAX_MESSAGE);
    (Client { wire }, theirs)
}

#[test]
fn debug_output_leaves_the_password_out() {
    let who = SignIn {
        user: "u",
        password: &[222, 173],
        database: "d",
        application_name: "krishiv",
    };
    let shown = format!("{who:?}");
    assert!(shown.contains("database: \"d\""), "{shown}");
    assert!(
        !shown.contains("password") && !shown.contains("222"),
        "{shown}"
    );
}

#[tokio::test]
async fn only_scram_signs_in() {
    let scram = auth(10, b"SCRAM-SHA-256\0\0");
    for (sent, asked) in [
        (auth(0, b""), "no password check"),
        (auth(3, b""), "a clear-text password"),
        (auth(5, b"salt"), "an MD5 password"),
        (auth(10, b"SCRAM-SHA-256-PLUS\0\0"), "SCRAM-SHA-256-PLUS"),
        (auth(12, b"v=AAAA"), "a SCRAM step out of order"),
        // The server skips the proof that it knows the password.
        ([scram.clone(), auth(0, b"")].concat(), "no password check"),
        (
            [scram.clone(), scram.clone()].concat(),
            "a SCRAM step out of order",
        ),
    ] {
        match sign_in(&sent).await {
            Err(ClientError::NotScram(got)) => assert_eq!(got, asked),
            other => panic!("{asked}: {other:?}"),
        }
    }
    let foreign_nonce = auth(11, b"r=other,s=c2FsdA==,i=4096");
    assert!(matches!(
        sign_in(&[scram, foreign_nonce].concat()).await,
        Err(ClientError::Scram(_))
    ));
}

#[tokio::test]
async fn sign_in_reports_the_servers_error_and_its_silence() {
    assert!(matches!(
        sign_in(&error("28000", "no pg_hba.conf entry")).await,
        Err(ClientError::Server { code, message })
            if code == "28000" && message == "no pg_hba.conf entry"
    ));
    assert!(matches!(sign_in(b"").await, Err(ClientError::Closed)));
}

#[tokio::test]
async fn sign_in_takes_small_messages_only() {
    let mut huge = vec![b'R'];
    huge.extend(u32::MAX.to_be_bytes());
    assert!(matches!(
        sign_in(&huge).await,
        Err(ClientError::TooLarge {
            limit: MAX_SIGN_IN_MESSAGE,
            ..
        })
    ));
    assert!(matches!(
        sign_in(&[b'R', 0, 0, 0, 3]).await,
        Err(ClientError::Protocol(ProtocolError::Truncated))
    ));
}

#[tokio::test]
async fn a_refused_query_leaves_the_connection_usable() {
    let (mut client, mut server) = signed_in();
    let ready = message(b'Z', b"I");
    let answer = [
        error("42601", "syntax error"),
        ready.clone(),
        message(b'N', b"\0"),
        message(b'T', b""),
        message(b'D', &[0, 2, 0, 0, 0, 1, b'a', 0xFF, 0xFF, 0xFF, 0xFF]),
        message(b'C', b"SELECT 1\0"),
        ready,
    ];
    server.write_all(&answer.concat()).await.unwrap();
    assert!(matches!(
        client.query("bad").await,
        Err(ClientError::Server { code, .. }) if code == "42601"
    ));
    assert_eq!(
        client.query("good").await.unwrap(),
        [vec![Some(Bytes::from_static(b"a")), None]]
    );
    assert!(matches!(
        client.query("zero\0byte").await,
        Err(ClientError::ZeroByte)
    ));
}

#[tokio::test]
async fn a_fatal_error_is_reported_and_not_the_closed_connection() {
    let (mut client, mut server) = signed_in();
    let sent = error("57P01", "terminating connection");
    server.write_all(&sent).await.unwrap();
    server.shutdown().await.unwrap();
    assert!(matches!(
        client.query("select 1").await,
        Err(ClientError::Server { code, .. }) if code == "57P01"
    ));
}

#[tokio::test]
async fn an_abandoned_read_loses_nothing() {
    let (client, mut server) = signed_in();
    server.write_all(&message(b'W', &[0, 0, 0])).await.unwrap();
    let mut stream = client.start_replication("s", Lsn(0), &["p"]).await.unwrap();

    let mut keepalive = vec![b'k'];
    keepalive.extend([0; 16]);
    keepalive.push(1);
    let keepalive = message(b'd', &keepalive);
    let (first, second) = keepalive.split_at(9);
    server.write_all(first).await.unwrap();
    let wait = std::time::Duration::from_millis(20);
    assert!(tokio::time::timeout(wait, stream.next()).await.is_err());
    server.write_all(second).await.unwrap();
    assert!(matches!(
        stream.next().await,
        Ok(Some(ServerFrame::Keepalive {
            reply_requested: true,
            ..
        }))
    ));

    server.write_all(&message(b'c', b"")).await.unwrap();
    assert!(matches!(stream.next().await, Ok(None)));
}

#[test]
fn names_are_quoted_for_both_grammars() {
    assert_eq!(
        start_replication_sql("s", Lsn(0x1_0000_00AB), &["p", "it's \"odd\", yes"]),
        "START_REPLICATION SLOT \"s\" LOGICAL 1/AB (proto_version '1', \
         publication_names '\"p\",\"it''s \"\"odd\"\", yes\"')"
    );
}

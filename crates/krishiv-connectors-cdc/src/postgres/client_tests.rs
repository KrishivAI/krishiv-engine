// SPDX-License-Identifier: Apache-2.0
//! What the client does with a server that refuses, misbehaves or attacks. `tests/live.rs` has the real one.

use std::hash::{BuildHasher, Hasher, RandomState};

use sha2::{Digest, Sha256};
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
    let wire = Wire::new(ours, MAX_ANSWER);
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

fn hmac(key: &[u8], text: &[u8]) -> [u8; 32] {
    let pad = |with: u8| -> Vec<u8> {
        (0..64)
            .map(|i| key.get(i).copied().unwrap_or(0) ^ with)
            .collect()
    };
    let inner = Sha256::digest([&pad(0x36), text].concat());
    Sha256::digest([pad(0x5C), inner.to_vec()].concat()).into()
}

fn base64(bytes: &[u8]) -> String {
    let digits = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::new();
    for chunk in bytes.chunks(3) {
        let at = |i: usize| u32::from(chunk.get(i).copied().unwrap_or(0));
        let bits = (at(0) << 16) | (at(1) << 8) | at(2);
        for i in 0..4 {
            let digit = digits[(bits >> (18 - 6 * i)) as usize & 63];
            text.push(if i <= chunk.len() { digit.into() } else { '=' });
        }
    }
    text
}

/// The body of the client's next message, as text.
async fn heard(server: &mut DuplexStream, tagged: bool) -> String {
    if tagged {
        assert_eq!(server.read_u8().await.unwrap(), b'p');
    }
    let mut body = vec![0; server.read_u32().await.unwrap() as usize - 4];
    server.read_exact(&mut body).await.unwrap();
    String::from_utf8_lossy(&body).into_owned()
}

/// A new value on each call, so that no password stands in the source.
fn random() -> String {
    format!("{:016x}", RandomState::new().build_hasher().finish())
}

/// A SCRAM server that knows the client's password, or has another one. `after` follows its proof.
async fn scram(knows: bool, after: &[u8]) -> Result<Client<DuplexStream>, ClientError> {
    let (ours, mut server) = duplex(1 << 16);
    let password = random();
    let theirs = if knows { password.clone() } else { random() };
    let who = SignIn {
        user: "u",
        password: password.as_bytes(),
        database: "d",
        application_name: "krishiv",
    };
    let serve = async {
        heard(&mut server, false).await;
        let offer = auth(10, b"SCRAM-SHA-256\0\0");
        server.write_all(&offer).await.unwrap();
        let hello = heard(&mut server, true).await;
        let first = hello.split_once("n,,").unwrap().1;
        let nonce = first.split_once("r=").unwrap().1;
        let challenge = format!("r={nonce}server,s={},i=1", base64(b"salt"));
        let sent = auth(11, challenge.as_bytes());
        server.write_all(&sent).await.unwrap();
        let answer = heard(&mut server, true).await;
        let last = answer.split_once(",p=").unwrap().0;
        // RFC 5802, with one iteration.
        let salted = hmac(theirs.as_bytes(), b"salt\0\0\0\x01");
        let signed = format!("{first},{challenge},{last}");
        let proof = hmac(&hmac(&salted, b"Server Key"), signed.as_bytes());
        let proof = auth(12, format!("v={}", base64(&proof)).as_bytes());
        // Fails when the client has hung up over the proof.
        let _ = server.write_all(&[&proof, after].concat()).await;
        server
    };
    tokio::join!(Client::sign_in(ours, who), serve).0
}

#[tokio::test]
async fn a_server_that_proves_it_knows_the_password_is_taken() {
    let ready = [
        auth(0, b""),
        message(b'S', b"TimeZone\0UTC\0"),
        message(b'K', &[0; 8]),
        message(b'Z', b"I"),
    ]
    .concat();
    scram(true, &ready).await.unwrap();
    assert!(matches!(
        scram(false, &ready).await,
        Err(ClientError::Scram(_))
    ));
    assert!(matches!(
        scram(true, &auth(0, b"more")).await,
        Err(ClientError::Protocol(ProtocolError::TrailingBytes(4)))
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
        Err(ClientError::Unsendable(_))
    ));
    // Nothing was sent, so the connection still works.
    server.write_all(&message(b'Z', b"I")).await.unwrap();
    assert!(client.query("good").await.unwrap().is_empty());
}

/// The rest of a failed answer must never be read as the answer to the next query.
#[tokio::test]
async fn an_answer_that_was_not_read_to_its_end_breaks_the_connection() {
    let mut claims_too_much = vec![b'D'];
    claims_too_much.extend(u32::try_from(MAX_ANSWER + 5).unwrap().to_be_bytes());
    let stale = message(b'D', &[0, 1, 0, 0, 0, 1, b'x']);
    for bad in [
        message(b'D', &[0, 1]),
        message(b'D', &[0, 0, 9]),
        message(b'G', b""),
        claims_too_much,
    ] {
        let (mut client, mut server) = signed_in();
        let sent = [bad, stale.clone(), message(b'Z', b"I")].concat();
        server.write_all(&sent).await.unwrap();
        client.query("first").await.unwrap_err();
        assert!(matches!(
            client.query("second").await,
            Err(ClientError::Broken)
        ));
        assert!(matches!(
            client.start_replication("s", Lsn(0), &["p"]).await,
            Err(ClientError::Broken)
        ));
    }
}

#[tokio::test]
async fn an_abandoned_query_breaks_the_connection() {
    let (mut client, mut server) = signed_in();
    let wait = std::time::Duration::from_millis(20);
    assert!(
        tokio::time::timeout(wait, client.query("slow"))
            .await
            .is_err()
    );
    let late = [
        message(b'D', &[0, 1, 0, 0, 0, 1, b'x']),
        message(b'Z', b"I"),
    ];
    server.write_all(&late.concat()).await.unwrap();
    assert!(matches!(
        client.query("next").await,
        Err(ClientError::Broken)
    ));
    // Broken comes first, also for a request that could not have been sent.
    assert!(matches!(
        client.query("zero\0byte").await,
        Err(ClientError::Broken)
    ));
}

/// A slice of the receive buffer would keep all of it alive, uncounted.
#[tokio::test]
async fn a_row_does_not_keep_the_receive_buffer_alive() {
    let (mut client, mut server) = signed_in();
    let row = message(b'D', &[0, 1, 0, 0, 0, 1, b'x']);
    let answer = [row.clone(), row, message(b'Z', b"I")];
    server.write_all(&answer.concat()).await.unwrap();
    let rows = client.query("two").await.unwrap();
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert!(row[0].as_ref().unwrap().is_unique());
    }
}

/// Nulls are 4 bytes on the wire and eight times that in memory.
#[tokio::test]
async fn an_answer_is_limited_by_the_memory_it_takes() {
    let columns = 10_000_u16;
    let mut nulls = columns.to_be_bytes().to_vec();
    nulls.extend(vec![0xFF; 4 * usize::from(columns)]);
    let rows = message(b'D', &nulls).repeat(100);
    assert!(rows.len() < MAX_ANSWER / 4);

    let (mut client, mut server) = signed_in();
    let send = async {
        // The client stops reading and hangs up, so the end of this may fail.
        let _ = server.write_all(&rows).await;
    };
    let ask = async move { client.query("many").await };
    let (answer, ()) = tokio::join!(ask, send);
    assert!(matches!(
        answer,
        Err(ClientError::TooLarge {
            limit: MAX_ANSWER,
            ..
        })
    ));
}

#[tokio::test]
async fn a_stream_is_over_after_a_message_that_cannot_be_read() {
    let (client, mut server) = signed_in();
    let mut keepalive = vec![b'k'];
    keepalive.extend([0; 17]);
    let sent = [
        message(b'W', &[0, 0, 0]),
        message(b'd', b"?"),
        message(b'd', &keepalive),
    ];
    server.write_all(&sent.concat()).await.unwrap();
    let mut stream = client.start_replication("s", Lsn(0), &["p"]).await.unwrap();
    assert!(matches!(stream.next().await, Err(ClientError::Protocol(_))));
    assert!(matches!(stream.next().await, Err(ClientError::Broken)));
    assert!(matches!(
        stream.confirm(Lsn(1), Lsn(1)).await,
        Err(ClientError::Broken)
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

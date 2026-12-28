// SPDX-License-Identifier: Apache-2.0
//! Tests of the client, over a server written by hand.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};

use super::*;

/// The server's end: whole packets with their numbers.
struct Server(DuplexStream);

impl Server {
    async fn send(&mut self, number: u8, body: &[u8]) {
        let mut packet = u32::try_from(body.len()).unwrap().to_le_bytes();
        packet[3] = number;
        self.0.write_all(&packet).await.unwrap();
        self.0.write_all(body).await.unwrap();
    }

    async fn receive(&mut self) -> (u8, Vec<u8>) {
        let mut head = [0; 4];
        self.0.read_exact(&mut head).await.unwrap();
        let mut body = vec![0; u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize];
        self.0.read_exact(&mut body).await.unwrap();
        (head[3], body)
    }

    async fn greet(&mut self, version: &str, method: &str) {
        let capabilities = (CAPABILITIES | SSL).to_le_bytes();
        let mut body = vec![10];
        body.extend_from_slice(version.as_bytes());
        body.extend_from_slice(&[0, 1, 0, 0, 0]);
        body.extend_from_slice(b"abcdefgh\0");
        body.extend_from_slice(&capabilities[..2]);
        body.extend_from_slice(&[45, 2, 0]);
        body.extend_from_slice(&capabilities[2..]);
        body.push(21);
        body.extend_from_slice(&[0; 10]);
        body.extend_from_slice(b"ijklmnopqrst\0");
        body.extend_from_slice(method.as_bytes());
        body.push(0);
        self.send(0, &body).await;
    }
}

const SHA2: &str = "caching_sha2_password";
const NATIVE: &str = "mysql_native_password";
const OK_MESSAGE: &[u8] = &[0, 0, 0, 2, 0, 0, 0];
const END_MESSAGE: &[u8] = &[0xFE, 0, 0, 2, 0];

fn pair() -> (DuplexStream, Server) {
    let (ours, theirs) = duplex(1 << 16);
    (ours, Server(theirs))
}

fn who() -> SignIn {
    SignIn {
        user: "cdc".to_owned(),
        password: "secret".to_owned(),
    }
}

async fn signed_in() -> (Client<DuplexStream>, Server) {
    let (ours, mut server) = pair();
    server.greet("8.4.3", NATIVE).await;
    server.send(2, OK_MESSAGE).await;
    let client = Greeted::new(ours)
        .await
        .unwrap()
        .sign_in(&who())
        .await
        .unwrap();
    server.receive().await;
    (client, server)
}

/// What a test's server answers to one statement: rows, or an error with this number.
pub(in crate::mysql) type Answer = Result<Vec<Vec<Option<&'static str>>>, u16>;

/// A client whose server gives these answers in order. The task ends with the statements that it was asked.
pub(in crate::mysql) async fn answering(
    version: &str,
    answers: Vec<Answer>,
) -> (Client<DuplexStream>, tokio::task::JoinHandle<Vec<String>>) {
    let (ours, mut server) = pair();
    server.greet(version, NATIVE).await;
    server.send(2, OK_MESSAGE).await;
    let client = Greeted::new(ours).await.unwrap();
    let client = client.sign_in(&who()).await.unwrap();
    server.receive().await;
    let asked = tokio::spawn(async move {
        let mut asked = Vec::new();
        for answer in answers {
            let (_, statement) = server.receive().await;
            asked.push(String::from_utf8(statement[1..].to_vec()).unwrap());
            let mut messages = Vec::new();
            match answer {
                Err(code) => {
                    messages.push([&[0xFF][..], &code.to_le_bytes(), b"#42000refused"].concat());
                }
                Ok(rows) => {
                    let columns = rows.first().map_or(1, Vec::len);
                    messages.push(vec![u8::try_from(columns).unwrap()]);
                    messages.extend(std::iter::repeat_n(b"column".to_vec(), columns));
                    messages.push(END_MESSAGE.to_vec());
                    for row in rows {
                        let mut body = Vec::new();
                        for value in row {
                            match value {
                                None => body.push(0xFB),
                                Some(value) => {
                                    body.push(u8::try_from(value.len()).unwrap());
                                    body.extend_from_slice(value.as_bytes());
                                }
                            }
                        }
                        messages.push(body);
                    }
                    messages.push(END_MESSAGE.to_vec());
                }
            }
            for (number, message) in (1..).zip(&messages) {
                server.send(number, message).await;
            }
        }
        asked
    });
    (client, asked)
}

#[tokio::test]
async fn a_cached_password_is_proved_without_being_sent() {
    let (ours, mut server) = pair();
    server.greet("8.4.3", SHA2).await;
    server.send(2, &[1, 3]).await;
    server.send(3, OK_MESSAGE).await;
    let client = Greeted::new(ours)
        .await
        .unwrap()
        .sign_in(&who())
        .await
        .unwrap();
    assert_eq!(client.version(), "8.4.3");
    let (number, body) = server.receive().await;
    assert_eq!(number, 1);
    let proof = scramble_sha256(b"abcdefghijklmnopqrst", b"secret").unwrap();
    assert!(body[32..].starts_with(b"cdc\0\x20"));
    assert_eq!(&body[37..69], &proof);
    assert_eq!(&body[69..], b"caching_sha2_password\0");
}

#[tokio::test]
async fn the_password_itself_goes_only_over_tls() {
    let (ours, mut server) = pair();
    server.greet("8.4.3", SHA2).await;
    server.send(2, &[1, 4]).await;
    let error = Greeted::new(ours)
        .await
        .unwrap()
        .sign_in(&who())
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::NeedsTls));
    server.receive().await;
    assert_eq!(
        server.0.read(&mut [0; 8]).await.unwrap(),
        0,
        "nothing more was sent"
    );

    let (ours, mut server) = pair();
    server.greet("8.4.3", SHA2).await;
    let (stream, encrypting) = Greeted::new(ours).await.unwrap().into_tls().await.unwrap();
    let (number, request) = server.receive().await;
    assert_eq!((number, request.len()), (1, 32));
    assert_ne!(u32::from_le_bytes(*request.first_chunk().unwrap()) & SSL, 0);
    // The packets go on counting over the encrypted stream.
    server.send(3, &[1, 4]).await;
    server.send(5, OK_MESSAGE).await;
    encrypting.encrypted(stream).sign_in(&who()).await.unwrap();
    assert_eq!(server.receive().await.0, 2);
    assert_eq!(server.receive().await, (4, b"secret\0".to_vec()));
}

#[tokio::test]
async fn what_came_before_tls_is_not_taken_for_its_answer() {
    let (ours, mut server) = pair();
    server.greet("8.4.3", SHA2).await;
    server.send(3, OK_MESSAGE).await;
    let error = Greeted::new(ours)
        .await
        .unwrap()
        .into_tls()
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::Protocol(_)));
}

#[tokio::test]
async fn the_server_names_the_users_method() {
    let (ours, mut server) = pair();
    server.greet("5.7.44", SHA2).await;
    server
        .send(2, b"\xFEmysql_native_password\0ABCDEFGHIJKLMNOPQRST\0")
        .await;
    server.send(4, OK_MESSAGE).await;
    Greeted::new(ours)
        .await
        .unwrap()
        .sign_in(&who())
        .await
        .unwrap();
    server.receive().await;
    let proof = scramble_native(b"ABCDEFGHIJKLMNOPQRST", b"secret").unwrap();
    assert_eq!(server.receive().await, (3, proof.to_vec()));

    let (ours, mut server) = pair();
    server.greet("8.4.3", SHA2).await;
    server.send(2, b"\xFEmysql_clear_password\0").await;
    let error = Greeted::new(ours)
        .await
        .unwrap()
        .sign_in(&who())
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::Method(name) if name == "mysql_clear_password"));
}

#[tokio::test]
async fn refusals_are_told_and_mariadb_is_one() {
    let (ours, mut server) = pair();
    server.send(0, b"\xFF\x69\x04Host is blocked").await;
    let error = Greeted::new(ours).await.unwrap_err();
    assert!(
        matches!(error, ClientError::Server { code: 1129, message } if message == "Host is blocked")
    );

    let (ours, mut server) = pair();
    server.greet("8.4.3", NATIVE).await;
    server.send(2, b"\xFF\x15\x04#28000Access denied").await;
    let error = Greeted::new(ours)
        .await
        .unwrap()
        .sign_in(&who())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ClientError::Server { code: 1045, message } if message == "Access denied")
    );

    let (ours, mut server) = pair();
    server.greet("5.5.5-10.11.6-MariaDB", NATIVE).await;
    assert!(matches!(
        Greeted::new(ours).await.unwrap_err(),
        ClientError::MariaDb(_)
    ));
    assert!(!format!("{:?}", who()).contains("secret"));
}

#[tokio::test]
async fn a_query_gives_rows_and_survives_an_error() {
    let (mut client, mut server) = signed_in().await;
    server.send(1, &[2]).await;
    server.send(2, b"column").await;
    server.send(3, b"column").await;
    server.send(4, END_MESSAGE).await;
    server.send(5, b"\x03ROW\xFB").await;
    server.send(6, END_MESSAGE).await;
    let rows = client.query("SELECT 1").await.unwrap();
    assert_eq!(rows, [vec![Some(Bytes::from_static(b"ROW")), None]]);
    assert_eq!(server.receive().await, (0, b"\x03SELECT 1".to_vec()));

    server.send(1, b"\xFF\x28\x04#42000syntax").await;
    assert!(matches!(
        client.query("SELECT").await,
        Err(ClientError::Server { code: 1064, .. })
    ));
    server.send(1, OK_MESSAGE).await;
    assert!(client.first("SET x = 1").await.unwrap().is_none());
}

#[tokio::test]
async fn an_answer_that_was_not_read_ends_the_connection() {
    let (mut client, mut server) = signed_in().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(5), client.query("SELECT 1"))
            .await
            .is_err()
    );
    server.send(1, OK_MESSAGE).await;
    assert!(matches!(
        client.query("SELECT 2").await,
        Err(ClientError::Broken)
    ));

    let (mut client, mut server) = signed_in().await;
    server.send(1, b"\xFB/etc/passwd").await;
    assert!(matches!(
        client.query("SELECT 1").await,
        Err(ClientError::Protocol(_))
    ));
    assert!(matches!(
        client.query("SELECT 1").await,
        Err(ClientError::Broken)
    ));
}

#[tokio::test]
async fn the_log_is_asked_for_from_a_place() {
    let (client, mut server) = signed_in().await;
    server.send(1, OK_MESSAGE).await;
    let mut stream = client
        .binlog(77, "binlog.000003", 4, Duration::from_secs(10), 100)
        .await
        .unwrap();
    let (_, settings) = server.receive().await;
    let settings = String::from_utf8(settings).unwrap();
    assert!(
        settings.contains("@source_heartbeat_period = 10000000000"),
        "{settings}"
    );
    let (number, request) = server.receive().await;
    assert_eq!(
        (number, &request[..]),
        (0, &b"\x12\x04\0\0\0\0\0\x4D\0\0\0binlog.000003"[..])
    );
    server.send(1, b"\0event").await;
    server.send(2, END_MESSAGE).await;
    assert_eq!(stream.next().await.unwrap().unwrap(), &b"event"[..]);
    assert!(stream.next().await.unwrap().is_none());
    assert!(matches!(stream.next().await, Err(ClientError::Broken)));
}

#[test]
fn a_message_cut_anywhere_is_an_error() {
    let whole = b"\x0A8.4.3\0\x01\0\0\0abcdefgh\0\xFF\xFF\x2D\x02\0\xFF\xFF\x15\0\0\0\0\0\0\0\0\0\0ijklmnopqrst\0name\0";
    assert!(greeting(Bytes::from_static(whole)).is_ok());
    for end in 0..whole.len() {
        assert!(
            greeting(Bytes::from_static(&whole[..end])).is_err(),
            "{end}"
        );
    }
    for bytes in [
        &b"\xFC\x01"[..],
        b"\xFE\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFFx",
        b"\x05four",
        b"\xFF",
    ] {
        assert!(value(&mut Bytes::copy_from_slice(bytes)).is_err());
    }
}

#[tokio::test]
async fn a_column_count_of_zero_is_refused() {
    let (mut client, mut server) = signed_in().await;
    // Zero as a two-byte number. Every empty packet after it would be a row that takes no room.
    for (number, message) in (1..).zip([&b"\xFC\x00\x00"[..], END_MESSAGE, b"", END_MESSAGE]) {
        server.send(number, message).await;
    }
    assert!(matches!(
        client.query("SELECT 1").await,
        Err(ClientError::Protocol(_))
    ));
}

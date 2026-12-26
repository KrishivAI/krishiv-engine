// SPDX-License-Identifier: Apache-2.0
//! The client against a real Postgres in Docker: sign-in, a snapshot-exporting slot, the stream, and where a
//! second connection resumes. `KRISHIV_TEST_POSTGRES_MAJOR` picks the server version (default 16).
#![cfg(feature = "postgres-cdc")]
#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::panic,
    reason = "a test fails by panicking"
)]

use std::hash::{BuildHasher, Hasher, RandomState};
use std::process::Command;
use std::time::Duration;

use krishiv_connectors_cdc::postgres::Lsn;
use krishiv_connectors_cdc::postgres::client::{
    Client, ClientError, ReplicationStream, Row, SignIn,
};
use krishiv_connectors_cdc::postgres::frame::ServerFrame;
use krishiv_connectors_cdc::postgres::pgoutput::{Message, Value};
use tokio::net::TcpStream;

/// A server that is stopped, and with `--rm` removed, when the test ends.
struct Server {
    name: String,
    address: String,
    password: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = docker(&["stop", "-t", "2", &self.name]);
    }
}

/// A new value on each call, so that no password stands in the source.
fn random() -> String {
    format!("{:016x}", RandomState::new().build_hasher().finish())
}

fn docker(args: &[&str]) -> Result<String, String> {
    let out = Command::new("docker").args(args).output().unwrap();
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).into_owned());
    }
    Ok(String::from_utf8(out.stdout).unwrap().trim().to_owned())
}

impl Server {
    async fn start() -> Self {
        let major = std::env::var("KRISHIV_TEST_POSTGRES_MAJOR").unwrap_or_else(|_| "16".into());
        let name = format!("krishiv-cdc-live-{}", std::process::id());
        let image = format!("postgres:{major}");
        // With a space, which SCRAM must keep.
        let password = [random(), random()].join(" ");
        docker(&[
            "run",
            "--rm",
            "-d",
            "--name",
            &name,
            "-p",
            "127.0.0.1::5432",
            "-e",
            &format!("POSTGRES_PASSWORD={password}"),
            &image,
            "-c",
            "wal_level=logical",
        ])
        .unwrap();
        let mut server = Self {
            name,
            address: String::new(),
            password,
        };
        server.address = docker(&["port", &server.name, "5432/tcp"]).unwrap();
        // Over TCP: the image's init server listens on the socket only.
        for _ in 0..240 {
            let ready = ["exec", &server.name, "pg_isready", "-h", "127.0.0.1"];
            if docker(&ready).is_ok() {
                return server;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("Postgres did not start");
    }

    async fn sign_in(&self, password: &str) -> Result<Client<TcpStream>, ClientError> {
        let stream = TcpStream::connect(&self.address).await.unwrap();
        let who = SignIn {
            user: "postgres",
            password: password.as_bytes(),
            database: "postgres",
            application_name: "krishiv-live",
        };
        Client::sign_in(stream, who).await
    }

    fn sql(&self, sql: &str) {
        docker(&[
            "exec",
            &self.name,
            "psql",
            "-U",
            "postgres",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            sql,
        ])
        .unwrap();
    }
}

fn text(row: &Row, column: usize) -> &str {
    std::str::from_utf8(row[column].as_ref().unwrap()).unwrap()
}

/// Reads to the next commit: the first column of its inserts, and the commit's end.
async fn transaction(stream: &mut ReplicationStream<TcpStream>) -> (Vec<String>, Lsn) {
    let mut ids = Vec::new();
    let read = async {
        loop {
            match stream.next().await.unwrap().unwrap() {
                ServerFrame::Keepalive { .. } => {}
                ServerFrame::Data { payload, .. } => match Message::decode(payload).unwrap() {
                    Message::Insert { new, .. } => match &new[0] {
                        Value::Text(t) => ids.push(String::from_utf8(t.to_vec()).unwrap()),
                        other => panic!("{other:?}"),
                    },
                    Message::Commit { end, .. } => return (ids, end),
                    _ => {}
                },
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), read)
        .await
        .unwrap_or_else(|_| panic!("reading a transaction timed out"))
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn streams_and_resumes_from_a_real_server() {
    let server = Server::start().await;
    assert!(matches!(
        server.sign_in(&random()).await,
        Err(ClientError::Server { code, .. }) if code == "28P01"
    ));

    let mut client = server.sign_in(&server.password).await.unwrap();
    server.sql("create table t (id int primary key); create publication \"it's p\" for table t");
    // The settings hold although the database's defaults say otherwise.
    server.sql("alter database postgres set datestyle = 'German'");
    let mut later = server.sign_in(&server.password).await.unwrap();
    let shown = later.query("SHOW datestyle").await.unwrap();
    assert_eq!(text(&shown[0], 0), "ISO, YMD");
    drop(later);

    assert!(matches!(
        client.query("SELECT nothing").await,
        Err(ClientError::Server { code, .. }) if code == "42703"
    ));
    let slot = client
        .query("CREATE_REPLICATION_SLOT s LOGICAL pgoutput (SNAPSHOT 'export')")
        .await
        .unwrap();
    assert_eq!(text(&slot[0], 0), "s");
    let consistent: Lsn = text(&slot[0], 1).parse().unwrap();
    assert!(!text(&slot[0], 2).is_empty(), "no snapshot was exported");

    server.sql("insert into t values (1), (2)");
    server.sql("insert into t values (3)");
    let mut stream = client
        .start_replication("s", consistent, &["it's p"])
        .await
        .unwrap();
    let (ids, first_end) = transaction(&mut stream).await;
    assert_eq!(ids, ["1", "2"]);
    let (ids, second_end) = transaction(&mut stream).await;
    assert_eq!(ids, ["3"]);

    // Both were received, only the first is durable: a new connection gets the second again.
    stream.confirm(second_end, first_end).await.unwrap();
    let mut reader = server.sign_in(&server.password).await.unwrap();
    let confirmed = "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 's'";
    for attempt in 0.. {
        let rows = reader.query(confirmed).await.unwrap();
        if text(&rows[0], 0).parse::<Lsn>().unwrap() == first_end {
            break;
        }
        assert!(attempt < 100, "the slot did not move to {first_end}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(stream);
    let resume = async {
        loop {
            let client = server.sign_in(&server.password).await.unwrap();
            match client.start_replication("s", Lsn(0), &["it's p"]).await {
                Ok(stream) => break stream,
                // The server has not noticed yet that the first reader is gone.
                Err(ClientError::Server { code, .. }) if code == "55006" => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("{e}"),
            }
        }
    };
    let mut stream = tokio::time::timeout(Duration::from_secs(60), resume)
        .await
        .expect("resuming replication timed out");
    let (ids, end) = transaction(&mut stream).await;
    assert_eq!((ids, end), (vec!["3".to_owned()], second_end));
}

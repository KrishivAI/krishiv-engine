// SPDX-License-Identifier: Apache-2.0
//! A scripted Postgres server for tests.

use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio_postgres::tls::NoTlsStream;
use tokio_postgres::{Client, Config, Connection, NoTls};

/// What a scripted server does with a statement that contains the text.
#[derive(Clone, Copy)]
pub(crate) enum Answer {
    Refuse(&'static str),
    HangUp,
    /// Never answers.
    Stall,
    /// Describes a result with these `text` columns, and runs the statement.
    Columns(&'static [&'static str]),
}

pub(crate) type Script = &'static [(&'static str, Answer)];
pub(crate) type Log = Arc<Mutex<Vec<String>>>;

fn reply(out: &mut Vec<u8>, kind: u8, body: &[u8]) {
    out.push(kind);
    out.extend(u32::try_from(body.len() + 4).unwrap().to_be_bytes());
    out.extend(body);
}

fn refusal(out: &mut Vec<u8>, state: &str) {
    let body = format!("SERROR\0C{state}\0Mrefused\0Dsecret value\0\0");
    reply(out, b'E', body.as_bytes());
}

fn columns(out: &mut Vec<u8>, names: &[&str]) {
    let mut body = u16::try_from(names.len()).unwrap().to_be_bytes().to_vec();
    for name in names {
        body.extend(name.as_bytes());
        // The end of the name, no table and no column number, then the type.
        body.extend([0; 7]);
        body.extend(25_u32.to_be_bytes());
        body.extend((-1_i16).to_be_bytes());
        body.extend((-1_i32).to_be_bytes());
        body.extend([0; 2]);
    }
    reply(out, b'T', &body);
}

fn text(body: &[u8]) -> (String, &[u8]) {
    let end = body.iter().position(|b| *b == 0).unwrap();
    (
        String::from_utf8(body[..end].to_vec()).unwrap(),
        &body[end + 1..],
    )
}

/// Whether `statement` has `part` as words of its own: `COMMIT` is not in `READ COMMITTED`.
fn names(statement: &str, part: &str) -> bool {
    statement
        .match_indices(part)
        .any(|(at, _)| !statement[at + part.len()..].starts_with(char::is_alphanumeric))
}

/// Speaks just enough of the protocol; logs each statement it runs.
async fn serve(mut stream: DuplexStream, script: Script, log: Log) {
    let length = stream.read_u32().await.unwrap() as usize;
    stream.read_exact(&mut vec![0; length - 4]).await.unwrap();
    let mut out = Vec::new();
    reply(&mut out, b'R', &0_u32.to_be_bytes());
    reply(&mut out, b'Z', b"I");
    let (mut parsed, mut types) = (String::new(), Vec::new());
    let mut skipping = false;
    loop {
        stream.write_all(&out).await.unwrap();
        out.clear();
        let Ok(kind) = stream.read_u8().await else {
            return;
        };
        let length = stream.read_u32().await.unwrap() as usize;
        let mut body = vec![0; length - 4];
        stream.read_exact(&mut body).await.unwrap();
        if skipping && kind != b'S' {
            continue;
        }
        let run = match kind {
            b'P' => {
                let (_, rest) = text(&body);
                let (statement, rest) = text(rest);
                parsed = statement;
                types = rest.to_vec();
                reply(&mut out, b'1', &[]);
                None
            }
            b'D' => {
                reply(&mut out, b't', &types);
                match script.iter().find(|(part, _)| names(&parsed, part)) {
                    Some((_, Answer::Columns(names))) => columns(&mut out, names),
                    _ => reply(&mut out, b'n', &[]),
                }
                None
            }
            b'B' => {
                reply(&mut out, b'2', &[]);
                None
            }
            b'C' => {
                reply(&mut out, b'3', &[]);
                None
            }
            b'S' => {
                skipping = false;
                reply(&mut out, b'Z', b"I");
                None
            }
            b'E' => Some(parsed.clone()),
            b'Q' => Some(text(&body).0),
            _ => return,
        };
        let Some(run) = run else { continue };
        let answer = script.iter().find(|(part, _)| names(&run, part));
        log.lock().unwrap().push(run);
        match answer {
            None | Some((_, Answer::Columns(_))) => reply(&mut out, b'C', b"DONE 1\0"),
            Some((_, Answer::Refuse(state))) => {
                refusal(&mut out, state);
                skipping = kind == b'E';
            }
            Some((_, Answer::HangUp)) => return,
            Some((_, Answer::Stall)) => std::future::pending().await,
        }
        if kind == b'Q' {
            reply(&mut out, b'Z', b"I");
        }
    }
}

/// The two halves of a session with a server that follows `script`, and what the server ran.
pub(crate) async fn session(
    script: Script,
) -> (Client, Connection<DuplexStream, NoTlsStream>, Log) {
    let (ours, theirs) = tokio::io::duplex(1 << 16);
    let log = Log::default();
    tokio::spawn(serve(theirs, script, Arc::clone(&log)));
    let (client, connection) = Config::new()
        .user("u")
        .ssl_mode(tokio_postgres::config::SslMode::Disable)
        .connect_raw(ours, NoTls)
        .await
        .unwrap();
    (client, connection, log)
}

/// As [`session`], with a task that drives the connection.
pub(crate) async fn client(script: Script) -> (Client, Log) {
    let (client, connection, log) = session(script).await;
    tokio::spawn(connection);
    (client, log)
}

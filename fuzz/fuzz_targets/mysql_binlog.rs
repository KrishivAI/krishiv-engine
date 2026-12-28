// SPDX-License-Identifier: Apache-2.0
//! The binary log a MySQL server sends, read by the event loop of the change capture (MYSQL-CDC). The harness plays
//! the server: it lets the reader sign in, describes the file, then sends the input as events. Every input must end
//! in segments or an error, never in an uncaught panic, and memory stays within the limits given here.
//!
//! The input is a list of `[kind, flags, length (u16, lowest byte first), body]`. The harness writes each header,
//! end position and checksum, so that the fuzzer reaches the bodies. Flags: 1, the event is made up for the reader
//! and in no file; 2, it is kept for the next compressed transaction; 4, a transaction event made of those kept; 8, the
//! end position is wrong; 16, the checksum is wrong. Seeds: `seeds/mysql_binlog`.
#![no_main]

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind, set_hook};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use krishiv_connectors_cdc::mysql::client::{Greeted, SignIn};
use krishiv_connectors_cdc::mysql::feed::{Feed, FeedLimits, Progress, Start, Watched};
use krishiv_connectors_cdc::mysql::position::{FileNames, Place};
use krishiv_connectors_cdc::spool::Lsn;
use krishiv_connectors_cdc::spool::segment::Spool;
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use libfuzzer_sys::fuzz_target;
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio::runtime::Runtime;
use tokio::sync::watch;

const TIME: u32 = 1_766_000_000;
const FIRST: &str = "binlog.000001";
const FILE_START: u32 = 4;
const ROTATE: u8 = 4;
const PAYLOAD: u8 = 40;
const OK: &[u8] = &[0, 0, 0, 2, 0, 0, 0];
const LIMITS: FeedLimits = FeedLimits {
    segment_log_bytes: 1 << 10,
    batch_bytes: 1 << 10,
    spool_bytes: 16 << 20,
    transaction_bytes: 1 << 20,
    linger: Duration::from_secs(60),
    silence: Duration::from_secs(60),
};

/// What the last panic said.
static PANIC: Mutex<String> = Mutex::new(String::new());

/// The reader catches the panics of the decoder it uses and reports them as errors. The hook of `libfuzzer-sys` would
/// end the process before that, so it is replaced; `run` ends it for a panic that nothing caught.
fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        set_hook(Box::new(|info| {
            *PANIC.lock().unwrap_or_else(PoisonError::into_inner) = info.to_string();
        }));
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    })
}

struct Server {
    stream: DuplexStream,
    number: u8,
    at: u32,
}

impl Server {
    /// Sends one packet. The reader hangs up after an error, which is no failure of the harness.
    async fn send(&mut self, body: &[u8]) -> Option<()> {
        let mut head = u32::try_from(body.len()).ok()?.to_le_bytes();
        head[3] = self.number;
        self.number = self.number.wrapping_add(1);
        self.stream.write_all(&head).await.ok()?;
        self.stream.write_all(body).await.ok()
    }

    /// Reads one packet, and answers with the number after it.
    async fn hear(&mut self) -> Option<()> {
        let mut head = [0; 4];
        self.stream.read_exact(&mut head).await.ok()?;
        self.number = head[3].wrapping_add(1);
        let mut body = vec![0; u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize];
        self.stream.read_exact(&mut body).await.ok()?;
        Some(())
    }

    async fn event(&mut self, kind: u8, flags: u8, body: &[u8]) -> Option<()> {
        let size = u32::try_from(body.len()).ok()? + 19 + 4;
        let made_up = flags & 1 != 0;
        if !made_up {
            self.at = self.at.saturating_add(size);
        }
        let end = match (made_up, flags & 8 != 0) {
            (true, _) => 0,
            (false, false) => self.at,
            (false, true) => self.at ^ 1,
        };
        let mut event = vec![0];
        event.extend(header(kind, size, end, if made_up { 0x20 } else { 0 }));
        event.extend(body);
        let sum = crc32(&event[1..]) ^ u32::from(flags & 16 != 0);
        event.extend(sum.to_le_bytes());
        self.send(&event).await
    }

    async fn play(mut self, input: &[u8]) -> Option<()> {
        self.send(&greeting()).await?;
        self.hear().await?;
        self.send(OK).await?;
        // The settings of the stream, then the request for it.
        self.hear().await?;
        self.send(OK).await?;
        self.hear().await?;
        let name = [&u64::from(FILE_START).to_le_bytes()[..], FIRST.as_bytes()].concat();
        self.event(ROTATE, 1, &name).await?;
        self.event(15, 0, &description()).await?;
        let (mut input, mut kept) = (input, Vec::new());
        while let Some((&[kind, flags, low, high], rest)) = input.split_first_chunk() {
            let length = usize::from(u16::from_le_bytes([low, high]));
            let (body, rest) = rest.split_at(length.min(rest.len()));
            input = rest;
            if flags & 2 != 0 {
                let size = u32::try_from(body.len()).ok()? + 19;
                kept.extend(header(kind, size, 0, 0));
                kept.extend(body);
            } else if flags & 4 != 0 {
                let body = transaction(&std::mem::take(&mut kept))?;
                self.event(PAYLOAD, flags, &body).await?;
            } else {
                self.event(kind, flags, body).await?;
                if let (ROTATE, 1, Some(offset)) = (kind, flags & 1, body.first_chunk()) {
                    // The next events are in another file.
                    self.at = u32::from_le_bytes(*offset);
                }
            }
        }
        // The server shuts down.
        self.send(&[0xFE, 0, 0, 2, 0]).await
    }
}

fn header(kind: u8, size: u32, end: u32, flags: u16) -> Vec<u8> {
    let mut header = TIME.to_le_bytes().to_vec();
    header.push(kind);
    header.extend(7_u32.to_le_bytes());
    header.extend(size.to_le_bytes());
    header.extend(end.to_le_bytes());
    header.extend(flags.to_le_bytes());
    header
}

/// The greeting of a server with `mysql_native_password`, which needs no TLS.
fn greeting() -> Vec<u8> {
    let mut body = b"\x0a8.4.3\0\x01\0\0\0abcdefgh\0".to_vec();
    // The capabilities, in two halves around the character set and the status.
    body.extend([0xff, 0xff, 45, 2, 0, 0xff, 0xff, 21]);
    body.extend([0; 10]);
    body.extend(b"ijklmnopqrst\0mysql_native_password\0");
    body
}

/// The description at the start of a file, by a server that writes checksums.
fn description() -> Vec<u8> {
    let mut body = vec![4, 0];
    let mut version = b"8.4.3".to_vec();
    version.resize(50, 0);
    body.extend(version);
    body.extend([0; 4]);
    body.push(19);
    let mut lengths = [0; 0x2a];
    lengths[0x12] = 8;
    body.extend(lengths);
    body.push(1);
    body
}

/// Whole events as the body of a transaction event that is not compressed.
fn transaction(events: &[u8]) -> Option<Vec<u8>> {
    let size = u32::try_from(events.len()).ok()?.to_le_bytes();
    let length = [0xfd, size[0], size[1], size[2]];
    let mut body = vec![1, 4];
    body.extend(length);
    body.extend([2, 3, 0xfc, 255, 0, 3, 4]);
    body.extend(length);
    body.push(0);
    body.extend(events);
    Some(body)
}

/// The checksum of an event (CRC-32 as in zlib), bit by bit: inputs are small.
fn crc32(data: &[u8]) -> u32 {
    !data.iter().fold(u32::MAX, |sum, byte| {
        (0..8).fold(sum ^ u32::from(*byte), |sum, _| {
            (sum >> 1) ^ (0xEDB8_8320 * (sum & 1))
        })
    })
}

/// Signs in and reads until the server or an error ends the stream.
async fn read(stream: DuplexStream) -> Option<()> {
    let who = SignIn {
        user: "cdc".to_owned(),
        password: "secret".to_owned(),
    };
    let client = Greeted::new(stream)
        .await
        .unwrap()
        .sign_in(&who)
        .await
        .unwrap();
    let heartbeat = Duration::from_secs(30);
    let stream = client
        .binlog(7, FIRST, FILE_START, heartbeat, 1 << 20)
        .await
        .unwrap();
    let place = Place::new(1, FILE_START.into()).unwrap();
    let start = Start {
        names: FileNames::split(FIRST).unwrap().0,
        place,
        files: BTreeMap::new(),
    };
    let tables =
        [("t1", 1), ("t2", 2)].map(|(name, number)| ("shop".to_owned(), name.to_owned(), number));
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(64 << 20),
        ..MemoryConfig::default()
    });
    let id = pool.register("mysql-cdc", None);
    let (_progress, seen) = watch::channel(Progress {
        freed: 0,
        // No segment is ever given back, so the reader must not wait for room.
        wanted: Lsn(u64::MAX),
    });
    let mut feed = Feed::new(
        stream,
        start,
        Watched::new(false, tables),
        LIMITS,
        Spool::new(Arc::new(InMemory::new()), Path::from("spool")),
        Reservation::new(pool, id),
        seen,
    );
    let mut end = place.position();
    while let Some(delivery) = feed.next().await.ok()? {
        assert_eq!(delivery.segment.from, end, "segments follow each other");
        assert!(delivery.segment.end >= end, "a segment does not go back");
        end = delivery.segment.end;
    }
    Some(())
}

fuzz_target!(|data: &[u8]| {
    let runtime = runtime();
    let (near, far) = duplex(1 << 16);
    let server = Server {
        stream: far,
        number: 0,
        at: FILE_START,
    };
    let run = || runtime.block_on(async { tokio::join!(read(near), server.play(data)) });
    if catch_unwind(AssertUnwindSafe(run)).is_err() {
        eprintln!("{}", PANIC.lock().unwrap_or_else(PoisonError::into_inner));
        std::process::abort();
    }
});

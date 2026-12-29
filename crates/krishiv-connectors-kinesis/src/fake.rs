// SPDX-License-Identifier: Apache-2.0
//! A small Kinesis in memory, behind a local HTTP server, for the tests.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use arrow_cast::base64::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
use krishiv_common::secret::SecretString;
use krishiv_store::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};
use krishiv_store::{PolicyConnector, Redirects};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::client::{ClientConfig, Credentials, CredentialsProvider, KinesisClient};
use crate::source::now_ms;

const ARN: &str = "arn:aws:kinesis:eu-west-1:000000000001:stream/orders";

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(u32::MAX, |crc, b| {
        (0..8).fold(crc ^ u32::from(*b), |crc, _| {
            (crc >> 1) ^ (0xEDB8_8320 & 0_u32.wrapping_sub(crc & 1))
        })
    })
}

/// One message of an event stream, with two text headers.
fn frame(kind: &str, name: &str, value: &str, body: &Value) -> Vec<u8> {
    let mut headers = Vec::new();
    for (name, value) in [("message-type", kind), (name, value)] {
        headers.push(u8::try_from(name.len() + 1).unwrap());
        headers.push(b':');
        headers.extend(name.as_bytes());
        headers.push(7);
        headers.extend(u16::try_from(value.len()).unwrap().to_be_bytes());
        headers.extend(value.as_bytes());
    }
    let body = body.to_string();
    let total = u32::try_from(16 + headers.len() + body.len()).unwrap();
    let mut out = total.to_be_bytes().to_vec();
    out.extend(u32::try_from(headers.len()).unwrap().to_be_bytes());
    out.extend(crc32(&out).to_be_bytes());
    out.extend(headers);
    out.extend(body.as_bytes());
    out.extend(crc32(&out).to_be_bytes());
    out
}

pub(crate) fn answer(status: u16, body: &Value) -> String {
    let body = body.to_string();
    format!(
        "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// One request: the head in lower case, and the body. None when the client hung up, as it does when a request that was
/// made with others is dropped because one of them failed.
pub(crate) async fn request(socket: &mut TcpStream) -> Option<(String, Value)> {
    let mut bytes = Vec::new();
    loop {
        if !matches!(socket.read_buf(&mut bytes).await, Ok(1..)) {
            return None;
        }
        let text = String::from_utf8_lossy(&bytes).into_owned();
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let head = head.to_lowercase();
        let length = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length: "))
            .unwrap();
        if body.len() == length.parse::<usize>().unwrap() {
            return Some((head, serde_json::from_str(body).unwrap()));
        }
    }
}

pub(crate) fn keys(id: &str) -> Credentials {
    Credentials {
        access_key_id: id.to_owned(),
        secret_access_key: SecretString::new("hunter2"),
        session_token: Some(SecretString::new("token-1")),
    }
}

pub(crate) fn connector() -> PolicyConnector {
    let policy = EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    PolicyConnector::new(policy.scope(Vec::<String>::new()), Redirects::None, None)
        .without_provider_literals()
}

pub(crate) fn client_with(
    endpoint: String,
    credentials: Arc<dyn CredentialsProvider>,
    change: impl FnOnce(&mut ClientConfig),
) -> KinesisClient {
    let mut config = ClientConfig::new("eu-west-1");
    config.endpoint = Some(endpoint);
    config.allow_http = true;
    change(&mut config);
    KinesisClient::new(&config, &connector(), credentials).unwrap()
}

#[derive(Debug, Default)]
pub(crate) struct FakeShard {
    pub(crate) id: &'static str,
    pub(crate) parent: Option<&'static str>,
    pub(crate) closed: bool,
    /// Sequence number, arrival time and data.
    pub(crate) records: Vec<(u64, i64, Bytes)>,
}

#[derive(Debug)]
pub(crate) struct Stream {
    pub(crate) shards: Vec<FakeShard>,
    pub(crate) retention_hours: u64,
    /// Records in a page at most.
    pub(crate) page: usize,
    /// So many of the next pages are empty although records follow.
    pub(crate) empty: usize,
    /// So many of the next `GetRecords` find their iterator expired.
    pub(crate) expired: usize,
    /// How far the service's clock is behind this machine's.
    pub(crate) clock_behind_ms: i64,
    /// `MaxRecordSizeInKiB`, when the service names it.
    pub(crate) max_record_kib: Option<u64>,
    /// `DescribeStreamSummary` fails with this code.
    pub(crate) refuse_describe: Option<&'static str>,
    /// What becomes of the next records of `PutRecords`: an error code, or written. Past the end all are written.
    pub(crate) refuse: VecDeque<Option<&'static str>>,
    /// The next `PutRecords` requests fail as a whole with these codes.
    pub(crate) refuse_requests: VecDeque<&'static str>,
    /// The entries of each `PutRecords` request, refused ones included.
    pub(crate) puts: Vec<Vec<Value>>,
    /// The registered consumer: its name, and how many more times it is described as `CREATING`.
    pub(crate) consumer: Option<(String, usize)>,
    /// The next `SubscribeToShard` calls fail with these codes.
    pub(crate) refuse_subscriptions: VecDeque<&'static str>,
    /// How the next subscriptions go; past the end they stay open.
    pub(crate) subscriptions: VecDeque<Pushed>,
    /// The operations called.
    pub(crate) calls: Vec<String>,
}

/// What a subscription does after a number of events.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Pushed {
    Ends(usize),
    BreaksInAnEvent(usize),
    Fails(usize, &'static str),
}

/// The server; it serves until the test's runtime ends.
#[derive(Debug, Clone)]
pub(crate) struct Fake {
    pub(crate) endpoint: String,
    stream: Arc<Mutex<Stream>>,
}

impl Fake {
    pub(crate) async fn start(shards: Vec<FakeShard>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fake = Self {
            endpoint: format!("http://{}", listener.local_addr().unwrap()),
            stream: Arc::new(Mutex::new(Stream {
                shards,
                retention_hours: 24,
                page: 1_000,
                empty: 0,
                refuse_describe: None,
                expired: 0,
                clock_behind_ms: 0,
                max_record_kib: None,
                refuse: VecDeque::new(),
                refuse_requests: VecDeque::new(),
                puts: Vec::new(),
                consumer: None,
                refuse_subscriptions: VecDeque::new(),
                subscriptions: VecDeque::new(),
                calls: Vec::new(),
            })),
        };
        let server = fake.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let Some((head, body)) = request(&mut socket).await else {
                    continue;
                };
                let operation = head
                    .lines()
                    .find_map(|l| l.strip_prefix("x-amz-target: "))
                    .and_then(|t| t.split_once('.'))
                    .unwrap()
                    .1;
                if operation == "subscribetoshard" {
                    let opened = server.stream().subscribe(&body);
                    match opened {
                        Ok((iterator, plan)) => {
                            tokio::spawn(server.clone().push(socket, iterator, plan));
                        }
                        Err(code) => {
                            let text = answer(400, &json!({ "__type": code }));
                            let _ = socket.write_all(text.as_bytes()).await;
                            let _ = socket.shutdown().await;
                        }
                    }
                    continue;
                }
                let text = match server.stream().call(operation, &body) {
                    Ok(body) => answer(200, &body),
                    Err(code) => answer(400, &json!({ "__type": code })),
                };
                // The client may have hung up.
                let _ = socket.write_all(text.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
        });
        fake
    }

    /// Pushes the shard's pages until the client hangs up, the shard ends or `plan` says so.
    async fn push(self, mut socket: TcpStream, mut iterator: String, plan: Option<Pushed>) {
        let head = "HTTP/1.1 200 X\r\ncontent-type: application/vnd.amazon.eventstream\r\nconnection: close\r\n\r\n";
        let mut out = head.as_bytes().to_vec();
        out.extend(frame("event", "event-type", "initial-response", &json!({})));
        for sent in 0.. {
            match plan {
                Some(Pushed::Ends(n)) if n == sent => break,
                Some(Pushed::BreaksInAnEvent(n)) if n == sent => {
                    let event = frame("event", "event-type", "SubscribeToShardEvent", &json!({}));
                    out.extend(&event[..20]);
                    break;
                }
                Some(Pushed::Fails(n, code)) if n == sent => {
                    let body = json!({ "message": "account 123456789012" });
                    out.extend(frame("exception", "exception-type", code, &body));
                    break;
                }
                _ => {}
            }
            let body = json!({ "ShardIterator": iterator, "Limit": 10_000 });
            let mut page = self.stream().records(&body).unwrap();
            let next = page["NextShardIterator"].take();
            let number = next.as_str().and_then(|n| n.split_once('/')).map(|n| n.1);
            page["ContinuationSequenceNumber"] = json!(number);
            let quiet = page["Records"].as_array().unwrap().is_empty();
            out.extend(frame("event", "event-type", "SubscribeToShardEvent", &page));
            if socket.write_all(&out).await.is_err() {
                return;
            }
            out.clear();
            let Some(next) = next.as_str() else { break };
            next.clone_into(&mut iterator);
            if quiet {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        // The client may have hung up.
        let _ = socket.write_all(&out).await;
        let _ = socket.shutdown().await;
    }

    pub(crate) fn stream(&self) -> MutexGuard<'_, Stream> {
        self.stream.lock().unwrap()
    }

    /// Adds a record that arrives now.
    pub(crate) fn put(&self, shard: usize, number: u64, data: impl Into<Bytes>) {
        let record = (number, now_ms(), data.into());
        self.stream().shards[shard].records.push(record);
    }

    /// The operations called since the last time.
    pub(crate) fn calls(&self) -> Vec<String> {
        std::mem::take(&mut self.stream().calls)
    }
}

impl Stream {
    /// `operation` is in lower case, as the head is.
    fn call(&mut self, operation: &str, body: &Value) -> Result<Value, &'static str> {
        self.calls.push(operation.to_owned());
        match operation {
            "describestreamsummary" if self.refuse_describe.is_some() => {
                Err(self.refuse_describe.unwrap())
            }
            "describestreamsummary" => Ok(json!({ "StreamDescriptionSummary": {
                "StreamARN": ARN,
                "StreamStatus": "ACTIVE",
                "RetentionPeriodHours": self.retention_hours,
                "MaxRecordSizeInKiB": self.max_record_kib,
            }})),
            "listshards" => Ok(json!({ "Shards": self.shards.iter().map(|s| json!({
                "ShardId": s.id,
                "ParentShardId": s.parent,
                "HashKeyRange": { "StartingHashKey": "0", "EndingHashKey": u128::MAX.to_string() },
            })).collect::<Vec<_>>() })),
            "getsharditerator" => self.iterator(body),
            "getrecords" => self.records(body),
            "putrecords" => self.put_records(body),
            "registerstreamconsumer" => {
                assert_eq!(body["StreamARN"], ARN);
                self.consumer = Some((body["ConsumerName"].as_str().unwrap().to_owned(), 1));
                Ok(json!({ "Consumer": {} }))
            }
            "describestreamconsumer" => match &mut self.consumer {
                Some((name, creating)) if body["ConsumerName"] == name.as_str() => {
                    let status = if *creating > 0 { "CREATING" } else { "ACTIVE" };
                    *creating = creating.saturating_sub(1);
                    Ok(json!({ "ConsumerDescription": {
                        "ConsumerARN": format!("{ARN}/consumer/{name}:1"),
                        "ConsumerStatus": status,
                    }}))
                }
                _ => Err("ResourceNotFoundException"),
            },
            _ => Err("UnknownOperationException"),
        }
    }

    /// Where the subscription starts, as an iterator, and how it goes.
    fn subscribe(&mut self, body: &Value) -> Result<(String, Option<Pushed>), &'static str> {
        self.calls.push("subscribetoshard".to_owned());
        if let Some(code) = self.refuse_subscriptions.pop_front() {
            return Err(code);
        }
        let (name, _) = self.consumer.as_ref().ok_or("ResourceNotFoundException")?;
        assert_eq!(body["ConsumerARN"], format!("{ARN}/consumer/{name}:1"));
        let start = &body["StartingPosition"];
        let mut iterator = self.iterator(&json!({
            "ShardId": body["ShardId"],
            "ShardIteratorType": start["Type"],
            "StartingSequenceNumber": start["SequenceNumber"],
            "Timestamp": start["Timestamp"],
        }))?;
        let Value::String(iterator) = iterator["ShardIterator"].take() else {
            panic!("{iterator}")
        };
        Ok((iterator, self.subscriptions.pop_front()))
    }

    fn put_records(&mut self, body: &Value) -> Result<Value, &'static str> {
        let entries = body["Records"].as_array().unwrap().clone();
        let results: Vec<Value> = if let Some(code) = self.refuse_requests.pop_front() {
            self.puts.push(entries);
            return Err(code);
        } else {
            entries
                .iter()
                .map(|_| match self.refuse.pop_front().flatten() {
                    Some(code) => {
                        json!({ "ErrorCode": code, "ErrorMessage": "account 123456789012" })
                    }
                    None => json!({ "SequenceNumber": "1", "ShardId": "shardId-000000000000" }),
                })
                .collect()
        };
        self.puts.push(entries);
        Ok(json!({ "FailedRecordCount": 0, "Records": results }))
    }

    /// An iterator is `<shard>/<smallest sequence number>`.
    fn iterator(&self, body: &Value) -> Result<Value, &'static str> {
        let id = body["ShardId"].as_str().unwrap();
        let shard = self.shards.iter().find(|s| s.id == id);
        let shard = shard.ok_or("ResourceNotFoundException")?;
        let number = || -> u64 {
            let text = body["StartingSequenceNumber"].as_str().unwrap();
            text.parse().unwrap()
        };
        let end = shard.records.last().map_or(0, |r| r.0 + 1);
        let first = match body["ShardIteratorType"].as_str().unwrap() {
            "TRIM_HORIZON" => 0,
            "AT_SEQUENCE_NUMBER" => number(),
            "AFTER_SEQUENCE_NUMBER" => number() + 1,
            "AT_TIMESTAMP" => {
                let seconds = body["Timestamp"].as_f64().unwrap();
                if seconds * 1000.0 > (now_ms() - self.clock_behind_ms) as f64 + 1.0 {
                    return Err("InvalidArgumentException");
                }
                let from = shard
                    .records
                    .iter()
                    .find(|r| r.1 as f64 >= (seconds * 1000.0).round());
                from.map_or(end, |r| r.0)
            }
            other => panic!("{other}"),
        };
        Ok(json!({ "ShardIterator": format!("{id}/{first}") }))
    }

    fn records(&mut self, body: &Value) -> Result<Value, &'static str> {
        if self.expired > 0 {
            self.expired -= 1;
            return Err("ExpiredIteratorException");
        }
        let iterator = body["ShardIterator"].as_str().unwrap();
        let (id, first) = iterator.split_once('/').unwrap();
        let first: u64 = first.parse().ok().unwrap();
        let shard = self.shards.iter().find(|s| s.id == id);
        let shard = shard.ok_or("ResourceNotFoundException")?;
        let mut left = shard.records.iter().filter(|r| r.0 >= first).peekable();
        let limit = body["Limit"].as_u64();
        let limit = limit.and_then(|limit| usize::try_from(limit).ok());
        let mut size = self.page.min(limit.unwrap());
        if self.empty > 0 && left.peek().is_some() {
            self.empty -= 1;
            size = 0;
        }
        let page: Vec<_> = left.by_ref().take(size).collect();
        let next = page.last().map_or(first, |r| r.0 + 1);
        let more = left.peek().is_some();
        let records: Vec<Value> = page
            .iter()
            .map(|(number, arrival, data)| {
                json!({
                    "SequenceNumber": number.to_string(),
                    "PartitionKey": "k",
                    "Data": BASE64_STANDARD.encode(data),
                    "ApproximateArrivalTimestamp": *arrival as f64 / 1000.0,
                })
            })
            .collect();
        Ok(json!({
            "Records": records,
            "NextShardIterator": (more || !shard.closed).then(|| format!("{id}/{next}")),
            "MillisBehindLatest": if more { 1_000 } else { 0 },
        }))
    }
}

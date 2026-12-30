// SPDX-License-Identifier: Apache-2.0
//! The calls against a local HTTP server that gives scripted answers and records what it was sent.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::client::{Credentials, CredentialsProvider};
use crate::fake::{answer, client_with, keys, request};

/// The request head, lower case, and the body.
type Seen = Arc<Mutex<Vec<(String, Value)>>>;

fn failure(code: &str) -> String {
    answer(
        400,
        &json!({ "__type": format!("com.amazonaws#{code}"), "message": "secret" }),
    )
}

/// Serves one connection for each answer.
async fn serve(answers: Vec<String>) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let seen = Seen::default();
    let log = Arc::clone(&seen);
    tokio::spawn(async move {
        for answer in answers {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (head, body) = request(&mut socket).await.unwrap();
            log.lock().unwrap().push((head, body));
            socket.write_all(answer.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        }
    });
    (endpoint, seen)
}

async fn scripted(answers: Vec<String>) -> (KinesisClient, Seen) {
    let (endpoint, seen) = serve(answers).await;
    (client_with(endpoint, Arc::new(keys("AKID")), |_| ()), seen)
}

fn stream() -> StreamRef {
    StreamRef::parse("orders").unwrap()
}

fn number(text: &str) -> SequenceNumber {
    SequenceNumber::parse(text).unwrap()
}

#[test]
fn a_stream_is_a_name_or_an_arn() {
    let arn = "arn:aws:kinesis:eu-west-1:123456789012:stream/orders";
    assert_eq!(StreamRef::parse(arn).unwrap().name(), "orders");
    assert_eq!(stream().name(), "orders");
    for bad in [
        "",
        "a b",
        "arn:aws:sqs:eu-west-1:1:stream/orders",
        "arn:aws:kinesis:eu-west-1:123456789012:orders",
        "arn:aws:kinesis:eu-west-1:1:stream/orders",
        "arn:aws:kinesis::123456789012:stream/orders",
    ] {
        assert_eq!(
            StreamRef::parse(bad).unwrap_err(),
            KinesisError::Config("the stream is neither a stream name nor a stream ARN"),
            "{bad}"
        );
    }
}

#[test]
fn times_keep_their_milliseconds() {
    assert_eq!(milliseconds(1_766_400_000.123), Some(1_766_400_000_123));
    assert_eq!(milliseconds(1_766_400_000.0), Some(1_766_400_000_000));
    assert_eq!(milliseconds(f64::NAN), None);
    assert_eq!(seconds(1_005).unwrap(), json!(1.005));
    assert_eq!(seconds(-5).unwrap(), json!(0.0));
}

#[tokio::test]
async fn a_request_is_signed_with_its_action_and_session_token() {
    let summary = json!({ "StreamDescriptionSummary": {
        "StreamARN": "arn:x", "StreamStatus": "ACTIVE", "RetentionPeriodHours": 24 } });
    let (client, seen) = scripted(vec![answer(200, &summary)]).await;
    let got = client.describe_stream(&stream()).await.unwrap();
    assert_eq!((got.status.as_str(), got.retention_hours), ("ACTIVE", 24));
    let seen = seen.lock().unwrap();
    let (head, body) = &seen[0];
    assert_eq!(body, &json!({ "StreamName": "orders" }));
    for part in [
        "x-amz-target: kinesis_20131202.describestreamsummary",
        "content-type: application/x-amz-json-1.1",
        "x-amz-security-token: token-1",
        "authorization: aws4-hmac-sha256 credential=akid/",
        "/eu-west-1/kinesis/aws4_request",
        "signedheaders=content-type;host;x-amz-date;x-amz-security-token;x-amz-target",
    ] {
        assert!(head.contains(part), "{part} in {head}");
    }
    assert!(!head.contains("hunter2"));
}

#[tokio::test]
async fn all_pages_of_shards_are_listed() {
    let shard = |id: &str, parent: Option<&str>| {
        json!({ "ShardId": id, "ParentShardId": parent,
            "HashKeyRange": { "StartingHashKey": "0", "EndingHashKey": u128::MAX.to_string() } })
    };
    let (client, seen) = scripted(vec![
        answer(
            200,
            &json!({ "Shards": [shard("s0", None)], "NextToken": "t" }),
        ),
        answer(200, &json!({ "Shards": [shard("s1", Some("s0"))] })),
    ])
    .await;
    let shards = client.list_shards(&stream()).await.unwrap();
    assert_eq!(shards.len(), 2);
    assert_eq!(shards[0].range, HashKeyRange::ALL);
    assert_eq!(shards[1].parent.as_deref(), Some("s0"));
    // The API refuses a request with both the token and the stream name.
    assert_eq!(seen.lock().unwrap()[1].1, json!({ "NextToken": "t" }));
}

#[tokio::test]
async fn iterators_start_where_asked() {
    let ok = || answer(200, &json!({ "ShardIterator": "it" }));
    let cases = [
        (
            IteratorStart::TrimHorizon,
            json!({ "ShardIteratorType": "TRIM_HORIZON" }),
        ),
        (
            IteratorStart::Latest,
            json!({ "ShardIteratorType": "LATEST" }),
        ),
        (
            IteratorStart::AtTimestamp(1_500),
            json!({ "ShardIteratorType": "AT_TIMESTAMP", "Timestamp": 1.5 }),
        ),
        (
            IteratorStart::At(number("7")),
            json!({ "ShardIteratorType": "AT_SEQUENCE_NUMBER", "StartingSequenceNumber": "7" }),
        ),
        (
            IteratorStart::After(number("7")),
            json!({ "ShardIteratorType": "AFTER_SEQUENCE_NUMBER", "StartingSequenceNumber": "7" }),
        ),
    ];
    let (client, seen) = scripted(cases.iter().map(|_| ok()).collect()).await;
    for (i, (start, mut expected)) in cases.into_iter().enumerate() {
        let got = client.shard_iterator(&stream(), "s0", &start).await;
        assert_eq!(got.unwrap(), "it");
        expected["StreamName"] = "orders".into();
        expected["ShardId"] = "s0".into();
        assert_eq!(seen.lock().unwrap()[i].1, expected);
    }
}

#[tokio::test]
async fn records_are_decoded_and_the_last_page_has_no_iterator() {
    let page = json!({
        "Records": [{ "SequenceNumber": "49", "PartitionKey": "k", "Data": "aGk=",
            "ApproximateArrivalTimestamp": 1_766_400_000.123 }],
        "MillisBehindLatest": 0, "NextShardIterator": null });
    let (client, seen) = scripted(vec![answer(200, &page)]).await;
    let got = client.get_records(&stream(), "it", 1_000_000).await;
    assert_eq!(
        got.unwrap(),
        RecordsPage {
            records: vec![Record {
                sequence_number: number("49"),
                partition_key: "k".to_owned(),
                data: Bytes::from_static(b"hi"),
                arrival_ms: Some(1_766_400_000_123),
            }],
            next: None,
            millis_behind_latest: Some(0),
        }
    );
    let sent = &seen.lock().unwrap()[0].1;
    assert_eq!(sent, &json!({ "ShardIterator": "it", "Limit": 10_000 }));
}

#[tokio::test]
async fn each_record_written_has_its_own_outcome() {
    let result = json!({ "FailedRecordCount": 1, "Records": [
        { "ShardId": "s0", "SequenceNumber": "5" },
        { "ErrorCode": "ProvisionedThroughputExceededException", "ErrorMessage": "m" }] });
    let short = json!({ "Records": [] });
    let (client, seen) = scripted(vec![answer(200, &result), answer(200, &short)]).await;
    let record = |hash| PutRecord {
        data: Bytes::from_static(b"hi"),
        partition_key: "k".to_owned(),
        explicit_hash_key: hash,
    };
    let records = [record(None), record(Some(u128::MAX))];
    let got = client.put_records(&stream(), &records).await.unwrap();
    assert_eq!(
        got,
        [
            PutOutcome::Written {
                shard_id: "s0".to_owned(),
                sequence_number: number("5")
            },
            PutOutcome::Failed("ProvisionedThroughputExceededException".to_owned()),
        ]
    );
    assert_eq!(
        seen.lock().unwrap()[0].1["Records"],
        json!([{ "Data": "aGk=", "PartitionKey": "k" },
            { "Data": "aGk=", "PartitionKey": "k", "ExplicitHashKey": u128::MAX.to_string() }])
    );
    let missing = client.put_records(&stream(), &records).await;
    let message = "it does not have one result for each record";
    assert_eq!(missing, Err(KinesisError::Protocol(message)));
    assert_eq!(client.put_records(&stream(), &[]).await, Ok(Vec::new()));
}

#[tokio::test]
async fn a_throttled_call_is_sent_again_and_a_refused_one_is_not() {
    let (client, seen) = scripted(vec![
        failure("ProvisionedThroughputExceededException"),
        answer(200, &json!({ "ShardIterator": "it" })),
        failure("ResourceNotFoundException"),
    ])
    .await;
    let start = IteratorStart::Latest;
    let first = client.shard_iterator(&stream(), "s0", &start).await;
    assert_eq!(first.unwrap(), "it");
    let second = client.shard_iterator(&stream(), "s0", &start).await;
    let error = second.unwrap_err();
    assert_eq!(error.code(), Some("ResourceNotFoundException"));
    assert!(!error.to_string().contains("secret"));
    assert_eq!(seen.lock().unwrap().len(), 3);
}

/// Hands out `old` until it is told that the service refused it.
#[derive(Debug)]
struct Rotating;

impl CredentialsProvider for Rotating {
    fn credentials(&self, refused: bool) -> BoxFuture<'_, Result<Credentials, String>> {
        let id = if refused { "new" } else { "old" };
        Box::pin(async move { Ok(keys(id)) })
    }
}

#[tokio::test]
async fn a_subscription_offers_http2() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("https://{}", listener.local_addr().unwrap());
    let client = client_with(endpoint, Arc::new(keys("AKID")), |_| ());
    let call = tokio::spawn(async move { client.open_subscription(&json!({})).await.is_ok() });
    let hello = tokio::time::timeout(Duration::from_secs(20), async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut header = [0u8; 5];
        socket.read_exact(&mut header).await.unwrap();
        let mut hello = vec![0u8; usize::from(u16::from_be_bytes([header[3], header[4]]))];
        socket.read_exact(&mut hello).await.unwrap();
        hello
    })
    .await
    .expect("the client connects");
    call.abort();
    let offer = b"\x02h2\x08http/1.1";
    assert!(hello.windows(offer.len()).any(|w| w == offer));
}

#[tokio::test]
async fn expired_credentials_are_asked_for_again_once() {
    let expired = || failure("ExpiredTokenException");
    let (endpoint, seen) = serve(vec![expired(), expired()]).await;
    let client = client_with(endpoint, Arc::new(Rotating), |_| ());
    let error = client.describe_stream(&stream()).await.unwrap_err();
    assert!(error.is_expired_credentials());
    let seen = seen.lock().unwrap();
    assert!(seen[0].0.contains("credential=old/"));
    assert!(seen[1].0.contains("credential=new/"));
}

#[tokio::test]
async fn answers_that_are_not_the_apis_are_errors() {
    let (client, _) = scripted(vec![
        "HTTP/1.1 302 X\r\nlocation: http://evil/\r\ncontent-length: 0\r\n\r\n".to_owned(),
        "HTTP/1.1 200 X\r\ncontent-encoding: gzip\r\ncontent-length: 2\r\n\r\n{}".to_owned(),
        "HTTP/1.1 200 X\r\ncontent-length: 1\r\n\r\n<".to_owned(),
        answer(200, &json!({ "Shards": 1 })),
        "HTTP/1.1 403 X\r\nx-amzn-errortype: AccessDeniedException:x\r\ncontent-length: 1\r\n\r\n<"
            .to_owned(),
    ])
    .await;
    for message in [
        "a redirect, which is not followed",
        "it is compressed, which was not asked for",
        "it is not JSON",
        "a list is missing",
    ] {
        let error = client.list_shards(&stream()).await.unwrap_err();
        assert_eq!(error, KinesisError::Protocol(message));
    }
    let error = client.list_shards(&stream()).await.unwrap_err();
    assert_eq!(error.code(), Some("AccessDeniedException"));
}

#[tokio::test]
async fn an_answer_without_the_described_object_is_an_error() {
    let bodies = [
        json!([]),
        json!({}),
        json!("x"),
        json!({ "StreamDescriptionSummary": 1, "ConsumerDescription": [] }),
    ];
    let answers = bodies.iter().flat_map(|b| [answer(200, b), answer(200, b)]);
    let (client, _) = scripted(answers.collect()).await;
    for body in &bodies {
        let error = client.describe_stream(&stream()).await.unwrap_err();
        let missing = KinesisError::Protocol("an object is missing");
        assert_eq!(error, missing, "{body}");
        let error = client.describe_consumer("arn", "c").await.unwrap_err();
        assert_eq!(error, missing, "{body}");
    }
}

#[tokio::test]
async fn more_records_than_a_request_holds_are_not_sent() {
    let (client, seen) = scripted(Vec::new()).await;
    let record = PutRecord {
        data: Bytes::new(),
        partition_key: "k".to_owned(),
        explicit_hash_key: None,
    };
    let records = vec![record; MAX_PUT_RECORDS + 1];
    let error = client.put_records(&stream(), &records).await.unwrap_err();
    let message = "one request can write 500 records at most";
    assert_eq!(error, KinesisError::Config(message));
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_text_field_that_is_empty_or_not_a_text_is_an_error() {
    for code in [json!(""), json!(1)] {
        let result = json!({ "Records": [{ "ErrorCode": code }] });
        let (client, _) = scripted(vec![answer(200, &result)]).await;
        let record = PutRecord {
            data: Bytes::new(),
            partition_key: "k".to_owned(),
            explicit_hash_key: None,
        };
        let error = client.put_records(&stream(), &[record]).await.unwrap_err();
        let message = "a text field is empty or not a text";
        assert_eq!(error, KinesisError::Protocol(message), "{code}");
    }
}

#[tokio::test]
async fn a_server_that_does_not_answer_is_a_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let client = client_with(endpoint, Arc::new(keys("AKID")), |c| {
        c.request_timeout = Duration::from_millis(100);
        c.attempts = 1;
    });
    let error = client.list_shards(&stream()).await.unwrap_err();
    assert_eq!(error, KinesisError::Timeout);
}

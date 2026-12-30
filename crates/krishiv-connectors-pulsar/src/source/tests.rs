// SPDX-License-Identifier: Apache-2.0
//! The source and its readers against the in-memory broker of `crate::fake`.

use arrow_array::Array as _;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, TimestampMicrosecondType};
use krishiv_common::error::ErrorClass;
use krishiv_stream::source::SplitEvent;
use krishiv_types::batch::Batch;

use super::*;
use crate::compression::compress;
use crate::entries::now_ms;
use crate::fake::{Fake, METADATA_ERROR, full, scope, single};
use crate::proto::base_command::Type;
use crate::proto::{CompressionType, KeyValue};

type Offsets = BTreeMap<SplitId, SourceOffset>;

const TOPIC: (&str, &str) = ("topic", "orders");
const EARLIEST: (&str, &str) = ("startingOffsets", "earliest");
const MAY_LOSE: (&str, &str) = ("failOnDataLoss", "false");

fn source(fake: &Fake, options: &[(&str, &str)]) -> PulsarSource {
    PulsarSource::try_new(SourceId(1), "q", &fake.options(options), scope()).unwrap()
}

async fn starts(source: &PulsarSource) -> Result<Offsets> {
    let mut offsets = Offsets::new();
    for split in source.splits().await? {
        let start = source.initial_offset(split.clone(), true).await?;
        offsets.insert(split, start);
    }
    Ok(offsets)
}

async fn cut(source: &PulsarSource, start: &Offsets) -> Offsets {
    source
        .latest_offset(start, &ReadLimit::SourceDefault)
        .await
        .unwrap()
}

fn at(ledger: u64, entry: u64, batch: u32) -> Position {
    Position {
        ledger,
        entry,
        batch,
    }
}

fn of(offsets: &Offsets, topic: &str) -> Position {
    Position::decode(&offsets[&SplitId::new(&full(topic))]).unwrap()
}

fn one(topic: &str, position: Position) -> Offsets {
    Offsets::from([(SplitId::new(&full(topic)), position.encode())])
}

/// The batches of `[from, to)` of a topic, and the reader's last position.
async fn batches(
    source: &PulsarSource,
    topic: &str,
    from: Position,
    to: Position,
) -> Result<(Vec<Batch>, Position)> {
    let units = source
        .read_units(SplitId::new(&full(topic)), from.encode(), Some(to.encode()))
        .await?;
    let mut found = Vec::new();
    let mut position = from;
    for unit in units {
        let mut reader = source.reader(unit).await?;
        loop {
            match reader.next().await? {
                SplitEvent::Data(batch) => found.push(batch),
                SplitEvent::End => break,
                other => panic!("{other:?}"),
            }
        }
        position = Position::decode(&reader.position())?;
    }
    Ok((found, position))
}

fn values(batches: &[Batch]) -> Vec<String> {
    let texts = batches.iter().flat_map(|b| {
        let column = b.data().column(1).as_binary_view();
        column
            .iter()
            .map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap())
    });
    texts.collect()
}

async fn read(source: &PulsarSource, topic: &str, from: Position, to: Position) -> Vec<String> {
    let (found, position) = batches(source, topic, from, to).await.unwrap();
    assert_eq!(position, to);
    values(&found)
}

/// Everything in `orders`, by one epoch of a new query.
async fn all(source: &PulsarSource) -> Vec<String> {
    let start = starts(source).await.unwrap();
    let end = cut(source, &start).await;
    read(source, "orders", of(&start, "orders"), of(&end, "orders")).await
}

#[tokio::test]
async fn an_epoch_has_the_messages_of_each_partition() {
    let fake = Fake::start().await;
    fake.broker().partitioned("orders", 3);
    fake.add("orders-partition-0", &["a", "b"]);
    fake.add("orders-partition-1", &["c"]);
    let source = source(&fake, &[TOPIC, EARLIEST]);
    let start = starts(&source).await.unwrap();
    assert_eq!(start.len(), 3);
    let end = cut(&source, &start).await;
    for (partition, expected) in [(0, vec!["a", "b"]), (1, vec!["c"]), (2, vec![])] {
        let topic = format!("orders-partition-{partition}");
        let (from, to) = (of(&start, &topic), of(&end, &topic));
        assert_eq!(read(&source, &topic, from, to).await, expected);
    }

    // The next epoch goes on where this one ended, and its data is not yet in a cut made before.
    fake.add("orders-partition-0", &["d"]);
    let next = cut(&source, &end).await;
    let topic = "orders-partition-0";
    assert_eq!(
        read(&source, topic, of(&end, topic), of(&next, topic)).await,
        ["d"]
    );
    assert_eq!(
        read(&source, topic, of(&start, topic), of(&end, topic)).await,
        ["a", "b"]
    );
    assert_eq!(
        of(&end, "orders-partition-1"),
        of(&next, "orders-partition-1")
    );
}

#[tokio::test]
async fn a_row_has_all_parts_of_a_message() {
    let fake = Fake::start().await;
    fake.broker().partitioned("orders", 1);
    let topic = "orders-partition-0";
    let mut entry = single("v", 1_700_000_000_123);
    entry.metadata.partition_key = Some("azE=".to_owned());
    entry.metadata.partition_key_b64_encoded = Some(true);
    entry.metadata.event_time = Some(1_600_000_000_000);
    entry.metadata.schema_version = Some(vec![0, 1].into());
    entry.metadata.properties = vec![KeyValue {
        key: "h".to_owned(),
        value: "x".to_owned(),
    }];
    let mut empty = single("", 1);
    empty.metadata.null_value = Some(true);
    fake.broker().topic(topic).push(entry);
    fake.broker().topic(topic).push(empty);

    let source = source(&fake, &[TOPIC, EARLIEST, ("includeHeaders", "true")]);
    let end = cut(&source, &starts(&source).await.unwrap()).await;
    let (found, _) = batches(&source, topic, Position::BEGINNING, of(&end, topic))
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    let rows = found[0].data();
    assert_eq!(rows.schema(), source.schema());
    assert_eq!(rows.num_rows(), 2);
    assert_eq!(rows.column(0).as_binary_view().value(0), b"k1");
    assert!(rows.column(0).is_null(1));
    assert_eq!(rows.column(1).as_binary_view().value(0), b"v");
    assert!(rows.column(1).is_null(1));
    assert_eq!(rows.column(2).as_string_view().value(0), full("orders"));
    assert_eq!(rows.column(3).as_primitive::<Int32Type>().value(0), 0);
    assert_eq!(rows.column(4).as_string_view().value(1), "5:1:0");
    let times = |column: usize| {
        rows.column(column)
            .as_primitive::<TimestampMicrosecondType>()
    };
    assert_eq!(times(5).value(0), 1_700_000_000_123_000);
    assert_eq!(times(6).value(0), 1_600_000_000_000_000);
    assert!(times(6).is_null(1));
    assert_eq!(rows.column(7).as_binary_view().value(0), [0, 1]);
    let headers = rows.column(8).as_list::<i32>();
    assert_eq!((headers.value_length(0), headers.value_length(1)), (1, 0));
}

#[tokio::test]
async fn compressed_messages_are_read() {
    let fake = Fake::start().await;
    let text = "a text that is long enough to become shorter ".repeat(20);
    for codec in [
        CompressionType::Lz4,
        CompressionType::Zlib,
        CompressionType::Zstd,
        CompressionType::Snappy,
    ] {
        let mut entry = single(&text, now_ms());
        entry.payload = compress(codec, entry.payload).unwrap();
        entry.metadata.compression = Some(codec as i32);
        fake.broker().topic("orders").push(entry);
    }
    let found = all(&source(&fake, &[TOPIC, EARLIEST])).await;
    assert_eq!(found, [text.clone(), text.clone(), text.clone(), text]);
}

#[tokio::test]
async fn a_query_without_a_start_reads_what_comes_later() {
    let fake = Fake::start().await;
    fake.add("orders", &["old"]);
    let source = source(&fake, &[TOPIC]);
    let start = starts(&source).await.unwrap();
    assert_eq!(of(&start, "orders"), at(5, 1, 0));
    fake.add("orders", &["new"]);
    let end = cut(&source, &start).await;
    let found = read(&source, "orders", at(5, 1, 0), of(&end, "orders")).await;
    assert_eq!(found, ["new"]);

    // A topic found after the start is read whole.
    let late = SplitId::new(&full("orders"));
    let start = source.initial_offset(late, false).await.unwrap();
    assert_eq!(Position::decode(&start).unwrap(), Position::BEGINNING);
}

#[tokio::test]
async fn a_start_can_be_a_time_or_a_position() {
    let fake = Fake::start().await;
    for (value, ms) in [("a", 1_000), ("b", 2_000), ("c", 3_000)] {
        fake.broker().topic("orders").push(single(value, ms));
    }
    let by_time = source(&fake, &[TOPIC, ("startingTimestamp", "2000")]);
    assert_eq!(all(&by_time).await, ["b", "c"]);
    let list = format!(r#"{{"{}":"5:2"}}"#, full("orders"));
    let by_position = source(&fake, &[TOPIC, ("startingOffsets", &list)]);
    assert_eq!(all(&by_position).await, ["c"]);

    let other = source(&fake, &[TOPIC, ("startingOffsets", r#"{"other":"5:2"}"#)]);
    let error = starts(&other).await.unwrap_err().to_string();
    assert!(error.contains("no such partition"), "{error}");
}

#[tokio::test]
async fn an_epoch_has_no_more_messages_than_the_option_says() {
    let fake = Fake::start().await;
    fake.add("orders", &["a", "b", "c"]);
    let source = source(&fake, &[TOPIC, EARLIEST, ("maxOffsetsPerTrigger", "2")]);
    let start = starts(&source).await.unwrap();
    let first = cut(&source, &start).await;
    let (from, to) = (of(&start, "orders"), of(&first, "orders"));
    assert_eq!(read(&source, "orders", from, to).await, ["a", "b"]);
    let second = cut(&source, &first).await;
    assert_eq!(
        read(&source, "orders", to, of(&second, "orders")).await,
        ["c"]
    );
    assert_eq!(cut(&source, &second).await, second);
}

#[tokio::test]
async fn a_pattern_finds_topics() {
    let fake = Fake::start().await;
    fake.add("orders-a", &["a"]);
    fake.add("users", &["u"]);
    let source = source(
        &fake,
        &[("topicsPattern", "public/default/orders-.*"), EARLIEST],
    );
    let splits = source.splits().await.unwrap();
    assert_eq!(splits, [SplitId::new(&full("orders-a"))]);
    fake.add("orders-b", &["b"]);
    assert_eq!(source.splits().await.unwrap().len(), 2);
}

#[tokio::test]
async fn deleted_messages_are_an_error_or_are_reported() {
    let fake = Fake::start().await;
    fake.add("orders", &["a", "b"]);
    fake.broker().topic("orders").roll();
    fake.add("orders", &["c", "d"]);
    let to = at(15, 2, 0);
    let strict = source(&fake, &[TOPIC, EARLIEST]);
    // Without a gap, a step into the next ledger is no loss.
    assert_eq!(
        read(&strict, "orders", at(5, 1, 0), to).await,
        ["b", "c", "d"]
    );
    assert_eq!(read(&strict, "orders", at(5, 2, 0), to).await, ["c", "d"]);

    fake.broker()
        .topic("orders")
        .entries
        .retain(|at, _| at.0 != 5);
    let error = batches(&strict, "orders", at(5, 1, 0), to)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("KRISHIV_STREAM_SOURCE_DATA_LOSS"), "{error}");
    assert!(error.contains("orders"), "{error}");

    let loose = source(&fake, &[TOPIC, EARLIEST, MAY_LOSE]);
    assert!(!loose.data_lost());
    assert_eq!(read(&loose, "orders", at(5, 1, 0), to).await, ["c", "d"]);
    assert!(loose.data_lost());
}

#[tokio::test]
async fn a_read_of_messages_that_are_all_gone_ends() {
    let fake = Fake::start().await;
    fake.add("orders", &["a", "b"]);
    fake.broker().topic("orders").entries.clear();
    let to = at(5, 2, 0);
    let strict = source(&fake, &[TOPIC]);
    let error = batches(&strict, "orders", at(5, 1, 0), to).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("KRISHIV_STREAM_SOURCE_DATA_LOSS"), "{error}");
    let loose = source(&fake, &[TOPIC, MAY_LOSE]);
    assert!(read(&loose, "orders", at(5, 1, 0), to).await.is_empty());
    assert!(loose.data_lost());
}

#[tokio::test]
async fn a_topic_that_was_deleted_is_lost_data() {
    let fake = Fake::start().await;
    fake.add("orders", &["a"]);
    let start = one("orders", at(5, 1, 0));
    fake.broker().topics.clear();
    let strict = source(&fake, &[TOPIC]);
    let error = strict.latest_offset(&start, &ReadLimit::All).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("KRISHIV_STREAM_SOURCE_DATA_LOSS"), "{error}");
    let loose = source(&fake, &[TOPIC, MAY_LOSE]);
    assert_eq!(cut(&loose, &start).await, start);
    assert!(loose.data_lost());
}

#[tokio::test]
async fn a_query_holds_its_messages_until_an_epoch_has_committed() {
    let fake = Fake::start().await;
    fake.add("orders", &["a", "b", "c"]);
    let source = source(&fake, &[TOPIC, EARLIEST]);
    assert!(source.replayable() && source.committed_is_destructive() && !source.may_lose());
    let start = starts(&source).await.unwrap();
    let holds = |fake: &Fake| fake.broker().topic("orders").holds.clone();
    let name = holds(&fake).keys().next().cloned().unwrap();
    assert!(name.starts_with("krishiv-q-"), "{name}");
    assert_eq!(holds(&fake)[&name], None);

    let end = cut(&source, &start).await;
    assert_eq!(holds(&fake)[&name], None);
    source.committed(&end).await.unwrap();
    // The last message that was read stays, so the next read can tell that nothing is missing.
    assert_eq!(holds(&fake)[&name], Some((5, 1)));
    source.committed(&end).await.unwrap();
    assert_eq!(fake.broker().count(Type::Ack), 1);
}

#[tokio::test]
async fn a_broken_connection_repeats_and_loses_nothing() {
    let fake = Fake::start().await;
    let names: Vec<String> = (0..50).map(|n| n.to_string()).collect();
    fake.add(
        "orders",
        &names.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    let source = source(&fake, &[TOPIC, EARLIEST, ("receiverQueueSize", "7")]);
    let start = starts(&source).await.unwrap();
    let end = cut(&source, &start).await;
    fake.broker().break_after = Some(23);
    let found = read(&source, "orders", of(&start, "orders"), of(&end, "orders")).await;
    assert_eq!(found, names);
    assert_eq!(fake.broker().break_after, None);
}

#[tokio::test]
async fn a_passing_error_is_tried_again() {
    let fake = Fake::start().await;
    fake.add("orders", &["a"]);
    for kind in [Type::Lookup, Type::Subscribe, Type::GetLastMessageId] {
        fake.broker().refuse.push_back((kind, METADATA_ERROR));
    }
    assert_eq!(all(&source(&fake, &[TOPIC, EARLIEST])).await, ["a"]);
    assert!(fake.broker().refuse.is_empty());
}

#[tokio::test]
async fn an_error_names_a_code_and_no_secret() {
    let fake = Fake::start().await;
    fake.add("orders", &["a"]);
    fake.broker().token = Some("right".to_owned());
    let refused = source(&fake, &[TOPIC, ("token", "hunter2")]);
    let error = starts(&refused).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivPulsarClientError);
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(text.contains("AuthenticationError"), "{text}");
        assert!(!text.contains("hunter2"), "{text}");
        assert!(!text.contains("server's own words"), "{text}");
    }
    let accepted = source(&fake, &[TOPIC, EARLIEST, ("token", "right")]);
    assert_eq!(all(&accepted).await, ["a"]);
}

#[tokio::test]
async fn a_terminated_topic_is_read_to_its_end() {
    let fake = Fake::start().await;
    fake.add("orders", &["a", "b"]);
    fake.broker().topic("orders").ended = true;
    let source = source(&fake, &[TOPIC, EARLIEST]);
    assert_eq!(all(&source).await, ["a", "b"]);
}

#[test]
fn everything_available_overrides_the_option() {
    assert_eq!(row_limit(&ReadLimit::SourceDefault, Some(5)), Some(5));
    assert_eq!(row_limit(&ReadLimit::SourceDefault, None), None);
    assert_eq!(row_limit(&ReadLimit::MaxRows(7), Some(5)), Some(5));
    assert_eq!(row_limit(&ReadLimit::All, Some(5)), None);
    let composite = ReadLimit::Composite(vec![ReadLimit::MaxRows(4), ReadLimit::All]);
    assert_eq!(row_limit(&composite, Some(5)), None);
}

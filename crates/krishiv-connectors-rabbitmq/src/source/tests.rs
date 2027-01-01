// SPDX-License-Identifier: Apache-2.0
//! The stream source against the in-memory broker of `crate::fake`.

use arrow_array::Array as _;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use bytes::Bytes;
use krishiv_common::error::ErrorClass;
use krishiv_stream::source::SplitEvent;
use krishiv_types::batch::Batch;

use super::*;
use crate::fake::{Fake, Fault, Kind, record, scope};
use crate::stream::client::{Step, Subscription};

type Offsets = BTreeMap<SplitId, SourceOffset>;

const ORDERS: (&str, &str) = ("stream", "orders");
const EARLIEST: (&str, &str) = ("startingOffsets", "earliest");
const GO_ON: (&str, &str) = ("failOnDataLoss", "false");

fn source(fake: &Fake, options: &[(&str, &str)]) -> RabbitmqStreamSource {
    RabbitmqStreamSource::try_new(SourceId(1), &fake.stream_options(options), scope()).unwrap()
}

async fn orders() -> Fake {
    let fake = Fake::start().await;
    fake.stream("orders");
    fake
}

fn add(fake: &Fake, stream: &str, time: i64, bodies: &[&str]) {
    let records: Vec<_> = bodies.iter().map(|body| record(body)).collect();
    fake.append(stream, time, &records);
}

async fn starts(source: &RabbitmqStreamSource) -> Result<Offsets> {
    let mut found = Offsets::new();
    for split in source.splits().await? {
        let start = source.initial_offset(split.clone(), true).await?;
        found.insert(split, start);
    }
    Ok(found)
}

async fn cut(source: &RabbitmqStreamSource, start: &Offsets) -> Offsets {
    source
        .latest_offset(start, &ReadLimit::SourceDefault)
        .await
        .unwrap()
}

fn of(offsets: &Offsets, split: &str) -> u64 {
    Position::decode(&offsets[&SplitId::new(split)]).unwrap().0
}

fn at(offset: u64) -> Offsets {
    [(SplitId::new("orders"), Position(offset).encode())].into()
}

/// The batches of `split` from `from` to `to`, and the position after them.
async fn batches(
    source: &RabbitmqStreamSource,
    split: &str,
    from: u64,
    to: u64,
) -> Result<(Vec<Batch>, u64)> {
    let (from, to) = (Position(from).encode(), Position(to).encode());
    let units = source
        .read_units(SplitId::new(split), from, Some(to))
        .await?;
    let [unit] = <[ReadUnit; 1]>::try_from(units).unwrap();
    let mut reader = source.reader(unit).await?;
    let mut found = Vec::new();
    loop {
        match reader.next().await? {
            SplitEvent::Data(batch) => found.push(batch),
            SplitEvent::End => break,
            _ => {}
        }
    }
    Ok((found, Position::decode(&reader.position())?.0))
}

fn values(batches: &[Batch]) -> Vec<String> {
    let values = batches
        .iter()
        .flat_map(|b| b.data()["value"].as_binary_view().iter());
    values
        .map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap())
        .collect()
}

/// The values of `orders` from `from` to `to`.
async fn read(source: &RabbitmqStreamSource, from: u64, to: u64) -> Vec<String> {
    let (found, end) = batches(source, "orders", from, to).await.unwrap();
    assert_eq!(end, to);
    values(&found)
}

#[tokio::test]
async fn an_epoch_has_the_messages_up_to_its_end_and_the_next_one_goes_on() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b"]);
    add(&fake, "orders", 2, &["c", "d", "e"]);
    let source = source(&fake, &[ORDERS, EARLIEST]);
    let start = starts(&source).await.unwrap();
    assert_eq!(of(&start, "orders"), 0);
    let end = cut(&source, &start).await;
    assert_eq!(of(&end, "orders"), 5);
    add(&fake, "orders", 3, &["f"]);
    assert_eq!(read(&source, 0, 5).await, ["a", "b", "c", "d", "e"]);
    let next = cut(&source, &end).await;
    assert_eq!(read(&source, 5, of(&next, "orders")).await, ["f"]);
    assert!(!source.data_lost());
}

#[tokio::test]
async fn a_position_inside_a_chunk_skips_the_messages_before_it() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b", "c", "d"]);
    let source = source(&fake, &[ORDERS]);
    assert_eq!(read(&source, 1, 3).await, ["b", "c"]);
}

#[tokio::test]
async fn a_row_has_the_parts_of_its_message() {
    let fake = orders().await;
    add(&fake, "orders", 1_700_000_000_123, &["a", "b"]);
    let source = source(&fake, &[ORDERS, ("includeHeaders", "true")]);
    let (found, _) = batches(&source, "orders", 0, 2).await.unwrap();
    let batch = found[0].data();
    assert_eq!(batch.schema(), StreamSource::schema(&source));
    assert_eq!(
        batch["offset"].as_primitive::<Int64Type>().values(),
        &[0, 1]
    );
    let time = batch["timestamp"].as_primitive::<TimestampMicrosecondType>();
    assert_eq!(time.value(1), 1_700_000_000_123_000);
    assert_eq!(batch["stream"].as_string_view().value(0), "orders");
    assert!(batch["messageId"].is_null(0) && batch["contentType"].is_null(0));
    assert_eq!(batch["headers"].as_list::<i32>().value(0).len(), 0);
}

#[tokio::test]
async fn offsets_that_the_broker_used_for_itself_are_passed_over() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a"]);
    fake.track("orders", 2);
    add(&fake, "orders", 3, &["b"]);
    fake.track("orders", 4);
    let source = source(&fake, &[ORDERS, EARLIEST]);
    let end = cut(&source, &starts(&source).await.unwrap()).await;
    // The last chunk has no message, so the epoch must not wait for it.
    assert_eq!(of(&end, "orders"), 3);
    assert_eq!(read(&source, 0, 3).await, ["a", "b"]);
}

#[tokio::test]
async fn a_super_stream_has_one_split_for_each_partition() {
    let fake = Fake::start().await;
    fake.super_stream("orders", &["orders-0", "orders-1"]);
    add(&fake, "orders-0", 1, &["a", "b"]);
    add(&fake, "orders-1", 1, &["c"]);
    let source = source(&fake, &[("superStream", "orders"), EARLIEST]);
    let start = starts(&source).await.unwrap();
    let end = cut(&source, &start).await;
    assert_eq!((of(&end, "orders-0"), of(&end, "orders-1")), (2, 1));
    let (found, _) = batches(&source, "orders-1", 0, 1).await.unwrap();
    assert_eq!(values(&found), ["c"]);
    // A partition that is added later is read from its first message.
    fake.super_stream("orders", &["orders-0", "orders-1", "orders-2"]);
    add(&fake, "orders-2", 1, &["d"]);
    assert_eq!(source.splits().await.unwrap().len(), 3);
    let late = source.initial_offset(SplitId::new("orders-2"), false).await;
    assert_eq!(Position::decode(&late.unwrap()).unwrap().0, 0);
}

#[tokio::test]
async fn a_query_without_a_start_reads_what_comes_later() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b"]);
    let source = source(&fake, &[ORDERS]);
    let start = starts(&source).await.unwrap();
    assert_eq!(of(&start, "orders"), 2);
    let end = cut(&source, &start).await;
    assert_eq!(end, start);
    add(&fake, "orders", 2, &["c"]);
    let end = cut(&source, &start).await;
    assert_eq!(read(&source, 2, of(&end, "orders")).await, ["c"]);
}

#[tokio::test]
async fn an_empty_stream_starts_at_zero() {
    let fake = orders().await;
    for start in ["latest", "earliest"] {
        let source = source(&fake, &[ORDERS, ("startingOffsets", start)]);
        let start = starts(&source).await.unwrap();
        assert_eq!(of(&start, "orders"), 0);
        assert_eq!(cut(&source, &start).await, start);
    }
}

#[tokio::test]
async fn a_start_can_be_an_offset_or_a_time() {
    let fake = orders().await;
    add(&fake, "orders", 1_000, &["a", "b"]);
    add(&fake, "orders", 2_000, &["c"]);
    let of_option = async |name: &str, value: &str| {
        let source = source(&fake, &[ORDERS, (name, value)]);
        starts(&source).await.map(|start| of(&start, "orders"))
    };
    let offsets = "startingOffsets";
    assert_eq!(of_option(offsets, r#"{"orders": 1}"#).await.unwrap(), 1);
    assert_eq!(of_option("startingTimestamp", "1500").await.unwrap(), 2);
    assert_eq!(of_option("startingTimestamp", "9000").await.unwrap(), 3);
    for (wrong, text) in [
        (r#"{"orders": 4}"#, "ends at 3"),
        (r#"{"other": 1}"#, "no such stream"),
        (r#"{"orders": 1, "other": 1}"#, "no such stream"),
    ] {
        let error = of_option(offsets, wrong).await.unwrap_err().to_string();
        assert!(error.contains(offsets) && error.contains(text), "{error}");
    }
}

#[tokio::test]
async fn an_epoch_has_at_most_as_many_messages_as_allowed() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b", "c", "d", "e"]);
    let source = source(&fake, &[ORDERS, EARLIEST, ("maxOffsetsPerTrigger", "3")]);
    let start = starts(&source).await.unwrap();
    let end = cut(&source, &start).await;
    assert_eq!(of(&end, "orders"), 3);
    assert_eq!(of(&cut(&source, &end).await, "orders"), 5);
    let two = source
        .latest_offset(&start, &ReadLimit::MaxRows(2))
        .await
        .unwrap();
    assert_eq!(of(&two, "orders"), 2);
}

#[test]
fn a_limit_is_shared_out_among_the_splits() {
    assert_eq!(share_out(6, &[10, 10, 10], 0), [2, 2, 2]);
    assert_eq!(share_out(9, &[1, 10, 10], 0), [1, 4, 4]);
    assert_eq!(share_out(1, &[5, 5, 5], 0), [1, 0, 0]);
    assert_eq!(share_out(1, &[5, 5, 5], 4), [0, 1, 0]);
    assert_eq!(share_out(2, &[0, 5, 5], 0), [0, 1, 1]);
    assert_eq!(share_out(0, &[5, 5], 0), [0, 0]);
    assert_eq!(share_out(9, &[], 3), Vec::<u64>::new());
    assert_eq!(share_out(u64::MAX, &[3, 4], 1), [3, 4]);
}

#[tokio::test]
async fn removed_messages_are_an_error_or_are_reported() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b"]);
    add(&fake, "orders", 2, &["c"]);
    fake.trim("orders", 1);
    let strict = source(&fake, &[ORDERS]);
    let error = batches(&strict, "orders", 0, 3).await.err().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
    assert!(error.to_string().contains("orders"), "{error}");
    assert!(!strict.may_lose());

    let tolerant = source(&fake, &[ORDERS, GO_ON]);
    assert!(tolerant.may_lose() && !tolerant.data_lost());
    assert_eq!(read(&tolerant, 0, 3).await, ["c"]);
    assert!(tolerant.data_lost());
}

#[tokio::test]
async fn an_epoch_whose_messages_are_all_gone_ends() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b"]);
    add(&fake, "orders", 2, &["c"]);
    fake.trim("orders", 1);
    let source = source(&fake, &[ORDERS, GO_ON]);
    assert!(read(&source, 0, 2).await.is_empty());
    assert!(source.data_lost());
}

#[tokio::test]
async fn a_stream_that_was_created_again_is_lost_data() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["new"]);
    let strict = source(&fake, &[ORDERS]);
    let error = strict
        .latest_offset(&at(7), &ReadLimit::All)
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
    let tolerant = source(&fake, &[ORDERS, GO_ON]);
    assert_eq!(of(&cut(&tolerant, &at(7)).await, "orders"), 1);
    assert!(tolerant.data_lost());
    // Without the advertised addresses it may be a replica that is behind, until the time to connect again is over.
    let replica = [
        ORDERS,
        ("advertisedAddresses", "false"),
        ("reconnectTimeoutMs", "200"),
    ];
    let waiting = source(&fake, &replica);
    let asked = std::time::Instant::now();
    let error = waiting.latest_offset(&at(7), &ReadLimit::All).await;
    assert_eq!(
        error.unwrap_err().error_class(),
        ErrorClass::KrishivStreamSourceDataLoss
    );
    // Not before: a success would say that nothing is new.
    assert!(asked.elapsed() >= std::time::Duration::from_millis(200));
}

#[tokio::test]
async fn a_replica_that_stays_behind_is_reported_to_the_reader_as_lost_data() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["new"]);
    // As long as the first pause, so that waiting for the replica leaves no time to connect again.
    let behind = source(
        &fake,
        &[
            ORDERS,
            ("advertisedAddresses", "false"),
            ("reconnectTimeoutMs", "100"),
        ],
    );
    let broker = Arc::clone(&behind.shared.broker);
    let mut reading = Subscription::new(broker, false, "orders".into(), 1_000);
    // Only a chunk that ends before the offset shows that the broker does not have it. One comes, then no more.
    // The first quiet step says that the subscription is there, so that the chunk is sent to it.
    assert!(matches!(reading.next().await.unwrap(), Step::Quiet));
    add(&fake, "orders", 2, &["more"]);
    let step = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let step = reading.next().await.unwrap();
            if !matches!(step, Step::Quiet) {
                return step;
            }
        }
    })
    .await
    .unwrap();
    assert!(matches!(step, Step::Lost { wanted: 1_000, .. }), "{step:?}");
}

#[tokio::test]
async fn a_replica_that_catches_up_is_not_lost_data() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a"]);
    let replica = [ORDERS, ("advertisedAddresses", "false")];
    let waiting = source(&fake, &replica);
    let start = at(3);
    let (end, ()) = tokio::join!(cut(&waiting, &start), async {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        add(&fake, "orders", 2, &["b", "c", "d"]);
    });
    assert_eq!(of(&end, "orders"), 4);
    assert!(!waiting.data_lost());
}

#[tokio::test]
async fn a_stream_created_again_that_reaches_the_offset_during_the_grace_is_lost_data() {
    let replica = [ORDERS, ("advertisedAddresses", "false")];
    // The same messages again are a replica that caught up; other ones are another stream. A restarted query has the
    // checkpoint only.
    for (again, lost, restart) in [
        (1, false, false),
        (9, true, false),
        (1, false, true),
        (9, true, true),
    ] {
        let fake = orders().await;
        add(&fake, "orders", 1, &["a", "b"]);
        let mut reading = source(&fake, &replica);
        let start = cut(&reading, &at(0)).await;
        assert_eq!(of(&start, "orders"), 2);
        if restart {
            reading = source(&fake, &replica);
        }
        fake.delete("orders");
        fake.stream("orders");
        let (end, ()) = tokio::join!(reading.latest_offset(&start, &ReadLimit::All), async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            add(&fake, "orders", again, &["a", "b"]);
        });
        if lost {
            assert_eq!(
                end.unwrap_err().error_class(),
                ErrorClass::KrishivStreamSourceDataLoss
            );
        } else {
            assert_eq!(of(&end.unwrap(), "orders"), 2);
        }
    }
}

#[tokio::test]
async fn a_shorter_stream_than_the_one_seen_is_lost_data_also_past_the_position() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b", "c"]);
    let source = source(
        &fake,
        &[
            ORDERS,
            ("advertisedAddresses", "false"),
            ("reconnectTimeoutMs", "100"),
        ],
    );
    assert_eq!(of(&cut(&source, &at(0)).await, "orders"), 3);
    fake.delete("orders");
    add(&fake, "orders", 2, &["d", "e"]);
    let error = source.latest_offset(&at(1), &ReadLimit::All).await;
    assert_eq!(
        error.unwrap_err().error_class(),
        ErrorClass::KrishivStreamSourceDataLoss
    );
}

#[tokio::test]
async fn a_shorter_stream_is_lost_data_with_the_advertised_addresses_too() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b", "c"]);
    let source = source(&fake, &[ORDERS]);
    assert_eq!(of(&cut(&source, &at(0)).await, "orders"), 3);
    fake.delete("orders");
    add(&fake, "orders", 2, &["d", "e"]);
    let error = source.latest_offset(&at(1), &ReadLimit::All).await;
    assert_eq!(
        error.unwrap_err().error_class(),
        ErrorClass::KrishivStreamSourceDataLoss
    );
}

#[tokio::test]
async fn an_accepted_loss_leaves_no_time_that_has_run_out() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["new"]);
    let options = [
        ORDERS,
        GO_ON,
        ("advertisedAddresses", "false"),
        ("reconnectTimeoutMs", "200"),
    ];
    let source = source(&fake, &options);
    for _ in 0..2 {
        let asked = std::time::Instant::now();
        assert_eq!(of(&cut(&source, &at(7)).await, "orders"), 1);
        // A later lag waits as long as the first.
        assert!(asked.elapsed() >= std::time::Duration::from_millis(200));
    }
}

#[tokio::test]
async fn retention_that_leaves_no_message_is_not_a_new_stream() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a"]);
    let source = source(&fake, &[ORDERS]);
    assert_eq!(of(&cut(&source, &at(0)).await, "orders"), 1);
    fake.track("orders", 2);
    fake.trim("orders", 1);
    assert_eq!(of(&cut(&source, &at(1)).await, "orders"), 1);
    assert!(!source.data_lost());
}

#[tokio::test]
async fn a_time_is_not_looked_up_on_a_broker_that_is_behind_the_end() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a"]);
    let source = source(&fake, &[ORDERS, ("reconnectTimeoutMs", "2000")]);
    // Without a message of the time, the end answers, when it reaches what the read needs.
    assert_eq!(source.shared.at_time("orders", 100, 1).await.unwrap(), 1);
    let lookup = source.shared.at_time("orders", 100, 3);
    let catch_up = async {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        add(&fake, "orders", 2, &["b", "c"]);
    };
    assert_eq!(tokio::join!(lookup, catch_up).0.unwrap(), 3);
    assert!(source.shared.at_time("orders", 100, 9).await.is_err());
}

#[tokio::test]
async fn a_time_lookup_goes_on_to_the_next_broker_when_one_stays_behind() {
    let (behind, ahead) = (orders().await, orders().await);
    add(&behind, "orders", 1, &["a"]);
    add(&ahead, "orders", 1, &["a", "b", "c"]);
    let address = |fake: &Fake| fake.stream_options(&[])["url"].clone();
    let both = format!(
        "{},{}",
        address(&behind),
        address(&ahead).trim_start_matches("rabbitmq-stream://")
    );
    let options = [
        ORDERS,
        ("url", both.as_str()),
        ("advertisedAddresses", "false"),
        ("reconnectTimeoutMs", "2000"),
    ];
    let source = source(&behind, &options);
    assert_eq!(source.shared.at_time("orders", 100, 3).await.unwrap(), 3);
}

#[tokio::test]
async fn a_broken_connection_repeats_and_loses_nothing() {
    let fake = orders().await;
    let source = source(&fake, &[ORDERS]);
    let bodies: Vec<String> = (0..200).map(|n| n.to_string()).collect();
    for (time, body) in (1..).zip(&bodies[..100]) {
        add(&fake, "orders", time, &[body]);
    }
    let units = source
        .read_units(
            SplitId::new("orders"),
            Position(0).encode(),
            Some(Position(200).encode()),
        )
        .await
        .unwrap();
    let mut reader = source.reader(units[0].clone()).await.unwrap();
    let mut found = Vec::new();
    let mut cuts = 0;
    loop {
        match reader.next().await.unwrap() {
            SplitEvent::Data(batch) => {
                found.push(batch);
                if cuts == 0 {
                    cuts += 1;
                    fake.cut();
                    for (time, body) in (101..).zip(&bodies[100..]) {
                        add(&fake, "orders", time, &[body]);
                    }
                }
            }
            SplitEvent::End => break,
            _ => {}
        }
    }
    assert_eq!(values(&found), bodies);
    assert_eq!(cuts, 1);
}

#[tokio::test]
async fn a_passing_error_is_tried_again() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a"]);
    // 6: the stream is not available.
    for kind in [Kind::Metadata, Kind::Stats, Kind::Subscribe, Kind::Login] {
        fake.fault(kind, Fault::Lost);
        if kind != Kind::Login {
            fake.fault(kind, Fault::Code(6));
        }
    }
    let source = source(&fake, &[ORDERS, EARLIEST]);
    let end = cut(&source, &starts(&source).await.unwrap()).await;
    assert_eq!(read(&source, 0, of(&end, "orders")).await, ["a"]);
    assert!(fake.faultless());
}

#[tokio::test]
async fn an_error_names_a_code_and_no_secret() {
    let fake = orders().await;
    let missing = source(&fake, &[("stream", "missing")]);
    let mut options = fake.stream_options(&[ORDERS]);
    options.insert("password".to_owned(), "hunter2".to_owned());
    let wrong = RabbitmqStreamSource::try_new(SourceId(1), &options, scope()).unwrap();
    for (source, code) in [
        (missing, "2 (stream does not exist)"),
        (wrong, "8 (authentication failure)"),
    ] {
        let error = starts(&source).await.unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::KrishivRabbitmqClientError);
        let text = format!("{error} {error:?}");
        assert!(text.contains(code), "{text}");
        for secret in ["hunter2", "secret", "server text"] {
            assert!(!text.contains(secret), "{text}");
        }
        assert!(!format!("{source:?}").contains("hunter2"));
    }
}

#[tokio::test]
async fn a_damaged_chunk_is_an_error() {
    let fake = orders().await;
    fake.append("orders", 1, &[Bytes::from_static(b"no AMQP 1.0 message")]);
    let source = source(&fake, &[ORDERS]);
    let error = batches(&source, "orders", 0, 1).await.err().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivRabbitmqClientError);
}

#[tokio::test]
async fn a_limit_smaller_than_a_super_stream_reaches_every_partition() {
    let fake = Fake::start().await;
    let partitions = ["orders-0", "orders-1", "orders-2"];
    fake.super_stream("orders", &partitions);
    for name in partitions {
        add(&fake, name, 1, &["a", "b"]);
    }
    let source = source(&fake, &[("superStream", "orders"), EARLIEST]);
    let mut from = starts(&source).await.unwrap();
    for _ in 0..6 {
        let next = source
            .latest_offset(&from, &ReadLimit::MaxRows(1))
            .await
            .unwrap();
        let moved: u64 = partitions
            .iter()
            .map(|name| of(&next, name) - of(&from, name))
            .sum();
        assert_eq!(moved, 1);
        from = next;
    }
    assert!(partitions.iter().all(|name| of(&from, name) == 2));
}

#[tokio::test]
async fn a_replay_of_a_stream_that_was_created_again_is_lost_data() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b"]);
    let first = source(&fake, &[ORDERS]);
    let end = cut(&first, &at(0)).await;
    fake.delete("orders");
    fake.stream("orders");
    add(&fake, "orders", 9, &["c", "d"]);
    // A restart replays the epoch without asking for an end first.
    let restarted = source(&fake, &[ORDERS]);
    let split = SplitId::new("orders");
    let units = restarted
        .read_units(
            split.clone(),
            at(0)[&split].clone(),
            Some(end[&split].clone()),
        )
        .await
        .unwrap();
    let [unit] = <[ReadUnit; 1]>::try_from(units).unwrap();
    let mut reader = restarted.reader(unit).await.unwrap();
    let error = reader.next().await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
}

#[tokio::test]
async fn a_start_has_what_was_seen_of_the_stream_before_the_position() {
    let fake = orders().await;
    add(&fake, "orders", 7, &["a", "b"]);
    let latest = source(&fake, &[ORDERS]);
    let start = starts(&latest).await.unwrap();
    let (position, seen) = Position::decode_seen(&start[&SplitId::new("orders")]).unwrap();
    assert_eq!((position, seen), (Position(2), Some((2, 7))));
}

#[tokio::test]
async fn a_split_that_waits_for_its_share_keeps_what_was_seen_of_it() {
    let fake = Fake::start().await;
    fake.super_stream("events", &["events-0", "events-1"]);
    add(&fake, "events-0", 1, &["a"]);
    add(&fake, "events-1", 2, &["b"]);
    let options = [
        ("superStream", "events"),
        EARLIEST,
        ("maxOffsetsPerTrigger", "1"),
    ];
    let source = source(&fake, &options);
    let start = starts(&source).await.unwrap();
    let end = cut(&source, &start).await;
    let waiting: Vec<_> = end
        .values()
        .map(|offset| Position::decode_seen(offset).unwrap())
        .filter(|(position, _)| position.0 == 0)
        .collect();
    assert_eq!(waiting.len(), 1);
    assert!(waiting[0].1.is_some());
}

#[tokio::test]
async fn a_stream_created_again_as_the_replay_subscribes_is_lost_data() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b"]);
    let first = source(&fake, &[ORDERS]);
    let end = cut(&first, &at(0)).await;
    let restarted = source(&fake, &[ORDERS]);
    let split = SplitId::new("orders");
    let units = restarted
        .read_units(
            split.clone(),
            at(0)[&split].clone(),
            Some(end[&split].clone()),
        )
        .await
        .unwrap();
    let [unit] = <[ReadUnit; 1]>::try_from(units).unwrap();
    let mut reader = restarted.reader(unit).await.unwrap();
    // After the third subscription: a look before the read has its two answered by then, and the read is the third.
    fake.after(Kind::Subscribe, |_| {});
    fake.after(Kind::Subscribe, |_| {});
    fake.swap_after(Kind::Subscribe, "orders", 9, vec![record("c"), record("d")]);
    let error = reader.next().await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
}

#[tokio::test]
async fn a_replay_that_cannot_tell_which_stream_it_read_is_lost_data() {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b"]);
    let first = source(&fake, &[ORDERS]);
    let end = cut(&first, &at(0)).await;
    let restarted = source(&fake, &[ORDERS]);
    let split = SplitId::new("orders");
    let units = restarted
        .read_units(
            split.clone(),
            at(0)[&split].clone(),
            Some(end[&split].clone()),
        )
        .await
        .unwrap();
    let [unit] = <[ReadUnit; 1]>::try_from(units).unwrap();
    let mut reader = restarted.reader(unit).await.unwrap();
    // The read gets the messages of another stream, which has dropped them when the read looks.
    fake.delete("orders");
    add(&fake, "orders", 9, &["c", "d"]);
    add(&fake, "orders", 9, &["e"]);
    fake.after(Kind::Subscribe, |_| {});
    fake.after(Kind::Subscribe, |state| state.trim("orders", 1));
    let error = reader.next().await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
}

#[tokio::test]
async fn a_start_of_a_stream_with_only_chunks_of_the_broker_does_not_wait() {
    let fake = orders().await;
    fake.track("orders", 1);
    fake.track("orders", 2);
    fake.trim("orders", 1);
    let latest = source(&fake, &[ORDERS]);
    let start = tokio::time::timeout(std::time::Duration::from_secs(10), starts(&latest))
        .await
        .expect("the start is found")
        .unwrap();
    let (position, seen) = Position::decode_seen(&start[&SplitId::new("orders")]).unwrap();
    assert_eq!((position, seen), (Position(1), Some((1, -1))));
    // The stream is created again and gets past the position before the next look.
    fake.delete("orders");
    add(&fake, "orders", 3, &["a", "b"]);
    let error = latest
        .latest_offset(&start, &ReadLimit::SourceDefault)
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
    // One that has dropped its first message begins where the old one did, with a message there.
    fake.delete("orders");
    add(&fake, "orders", 4, &["a"]);
    add(&fake, "orders", 4, &["b"]);
    fake.trim("orders", 1);
    let error = latest
        .latest_offset(&start, &ReadLimit::SourceDefault)
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
    // One that drops its first message only after it has delivered it for the check.
    fake.delete("orders");
    add(&fake, "orders", 5, &["a"]);
    add(&fake, "orders", 5, &["b"]);
    fake.before(Kind::Stats, |_| {});
    fake.before(Kind::Stats, |state| state.trim("orders", 1));
    let error = latest
        .latest_offset(&start, &ReadLimit::SourceDefault)
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
}

#[tokio::test]
async fn a_replay_up_to_chunks_of_the_broker_does_not_take_another_stream() {
    replay_up_to_chunks_of_the_broker(false).await;
    replay_up_to_chunks_of_the_broker(true).await;
}

/// With `moved` the other stream drops the messages of the read while the read looks.
async fn replay_up_to_chunks_of_the_broker(moved: bool) {
    let fake = orders().await;
    add(&fake, "orders", 1, &["a", "b"]);
    let first = source(&fake, &[ORDERS]);
    let checkpoint = cut(&first, &at(0)).await;
    for time in 2..5 {
        fake.track("orders", time);
    }
    fake.trim("orders", 3);
    let end = cut(&first, &checkpoint).await;
    assert_eq!(of(&end, "orders"), 4);
    let restarted = source(&fake, &[ORDERS]);
    let split = SplitId::new("orders");
    let units = restarted
        .read_units(
            split.clone(),
            checkpoint[&split].clone(),
            Some(end[&split].clone()),
        )
        .await
        .unwrap();
    let [unit] = <[ReadUnit; 1]>::try_from(units).unwrap();
    // Another stream has messages at these offsets, and has dropped what was before them.
    fake.delete("orders");
    add(&fake, "orders", 9, &["x", "y"]);
    add(&fake, "orders", 9, &["c", "d"]);
    fake.track("orders", 9);
    add(&fake, "orders", 9, &["e"]);
    fake.trim("orders", 1);
    let mut reader = restarted.reader(unit).await.unwrap();
    if moved {
        fake.after(Kind::Subscribe, |_| {});
        fake.after(Kind::Subscribe, |state| state.trim("orders", 1));
    }
    let error = reader.next().await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
}

#[tokio::test]
async fn a_start_of_a_stream_that_was_empty_when_first_asked_has_what_was_seen() {
    let fake = orders().await;
    let latest = source(&fake, &[ORDERS]);
    fake.swap_after(Kind::Stats, "orders", 7, vec![record("a"), record("b")]);
    let start = starts(&latest).await.unwrap();
    let (position, seen) = Position::decode_seen(&start[&SplitId::new("orders")]).unwrap();
    assert_eq!((position, seen), (Position(2), Some((2, 7))));
}

/// A continuous checkpoint has positions without what was seen of the stream.
#[tokio::test]
async fn a_continuous_query_is_refused() {
    let fake = orders().await;
    let refused = source(&fake, &[ORDERS]).check_continuous().unwrap_err();
    assert_eq!(refused.error_class(), ErrorClass::KrishivUnsupportedFeature);
}

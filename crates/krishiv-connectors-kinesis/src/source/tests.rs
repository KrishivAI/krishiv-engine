// SPDX-License-Identifier: Apache-2.0
//! The source and its readers against the in-memory Kinesis of `crate::fake`.

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use bytes::Bytes;
use krishiv_stream::source::SplitEvent;
use krishiv_types::batch::Batch;

use super::*;
use crate::aggregation::tests::aggregate_of;
use crate::fake::{Fake, FakeShard, Pushed, client_with, connector, keys};
use crate::sequence::SequenceNumber;

type Offsets = BTreeMap<SplitId, SourceOffset>;

const HOUR: i64 = 3_600_000;

/// A shard whose records arrived `age_ms` ago.
fn shard(id: &'static str, age_ms: i64, records: &[(u64, &'static str)]) -> FakeShard {
    FakeShard {
        id,
        records: records
            .iter()
            .map(|(n, data)| (*n, now_ms() - age_ms, Bytes::from_static(data.as_bytes())))
            .collect(),
        ..FakeShard::default()
    }
}

fn source(fake: &Fake, options: &[(&str, &str)]) -> KinesisSource {
    let options = [("streamName", "orders"), ("region", "eu-west-1")]
        .iter()
        .chain(options)
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let options = KinesisOptions::parse(&options).unwrap();
    let client = client_with(fake.endpoint.clone(), Arc::new(keys("AKID")), |_| ());
    KinesisSource::with_client(SourceId(1), client, options, Duration::ZERO)
}

const EARLIEST: (&str, &str) = ("startingOffsets", "earliest");
const MAY_LOSE: (&str, &str) = ("failOnDataLoss", "false");

async fn starts(source: &KinesisSource) -> Result<Offsets> {
    let mut offsets = Offsets::new();
    for split in source.splits().await? {
        let start = source.initial_offset(split.clone(), true).await?;
        offsets.insert(split, start);
    }
    Ok(offsets)
}

async fn cut(source: &KinesisSource, start: &Offsets) -> Offsets {
    source
        .latest_offset(start, &ReadLimit::SourceDefault)
        .await
        .unwrap()
}

fn at(offsets: &Offsets, shard: &str) -> Offset {
    Offset::decode(&offsets[&SplitId::new(shard)]).unwrap()
}

fn one(shard: &str, offset: &Offset) -> Offsets {
    Offsets::from([(SplitId::new(shard), offset.encode())])
}

fn number(n: u64) -> SequenceNumber {
    SequenceNumber::parse(&n.to_string()).unwrap()
}

/// After record `n`, which arrived just now.
fn past(n: u64) -> Offset {
    Offset::After {
        number: number(n),
        arrival_ms: now_ms(),
    }
}

/// The sequence number an offset stands after.
fn read_to(offset: &Offset) -> Option<&str> {
    match offset {
        Offset::After { number, .. } => Some(number.as_str()),
        _ => None,
    }
}

/// The batches of `[from, to)` of a shard, and the reader's last position.
async fn batches(
    source: &KinesisSource,
    shard: &str,
    from: &Offset,
    to: &Offset,
) -> Result<(Vec<Batch>, Offset)> {
    let units = source
        .read_units(SplitId::new(shard), from.encode(), Some(to.encode()))
        .await?;
    let mut found = Vec::new();
    let mut position = from.clone();
    for unit in units {
        let mut reader = source.reader(unit).await?;
        loop {
            match reader.next().await? {
                SplitEvent::Data(batch) => found.push(batch),
                SplitEvent::End => break,
                other => panic!("{other:?}"),
            }
        }
        position = Offset::decode(&reader.position())?;
    }
    Ok((found, position))
}

fn data(batches: &[Batch]) -> Vec<String> {
    let texts = batches.iter().flat_map(|b| {
        let column = b.data().column(0).as_binary_view();
        column
            .iter()
            .map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap())
    });
    texts.collect()
}

async fn read(source: &KinesisSource, shard: &str, from: &Offset, to: &Offset) -> Vec<String> {
    let (found, position) = batches(source, shard, from, to).await.unwrap();
    assert_eq!(position, *to);
    data(&found)
}

#[tokio::test]
async fn an_epoch_has_the_records_of_each_shard() {
    let fake = Fake::start(vec![
        shard("s0", 5_000, &[(1, "a"), (2, "b"), (3, "c")]),
        shard("s1", 5_000, &[]),
    ])
    .await;
    fake.stream().page = 2;
    let source = source(&fake, &[EARLIEST]);
    assert!(source.replayable() && !source.may_lose() && !source.committed_is_destructive());
    let start = starts(&source).await.unwrap();
    assert_eq!(at(&start, "s0"), Offset::Horizon);
    let end = cut(&source, &start).await;
    assert_eq!(read_to(&at(&end, "s0")), Some("3"));
    assert_eq!(at(&end, "s1"), Offset::Horizon);

    let (found, _) = batches(&source, "s0", &at(&start, "s0"), &at(&end, "s0"))
        .await
        .unwrap();
    assert_eq!(data(&found), ["a", "b", "c"]);
    let batch = found[0].data();
    assert_eq!(batch.schema(), source.schema());
    assert_eq!(batch.column(1).as_string_view().value(0), "k");
    assert_eq!(batch.column(2).as_string_view().value(1), "2");
    assert_eq!(batch.column(3).as_primitive::<Int64Type>().value(1), 0);
    assert_eq!(batch.column(4).as_string_view().value(0), "s0");
    assert_eq!(batch.column(5).as_string_view().value(0), "orders");
    let arrival = batch.column(6).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(
        arrival.value(0),
        fake.stream().shards[0].records[0].1 * 1000
    );
    source.committed(&end).await.unwrap();
}

#[tokio::test]
async fn a_quiet_shard_is_asked_once_an_epoch() {
    let fake = Fake::start(vec![shard("s0", 5_000, &[(1, "a")])]).await;
    let source = source(&fake, &[EARLIEST]);
    let first = cut(&source, &starts(&source).await.unwrap()).await;
    fake.calls();
    assert_eq!(cut(&source, &first).await, first);
    fake.put(0, 2, "b");
    let second = cut(&source, &first).await;
    assert_eq!(read_to(&at(&second, "s0")), Some("2"));
    let calls = fake.calls();
    assert_eq!(
        calls.iter().filter(|c| *c == "getrecords").count(),
        2,
        "{calls:?}"
    );
    assert!(!calls.contains(&"getsharditerator".to_owned()), "{calls:?}");
    assert_eq!(
        read(&source, "s0", &at(&first, "s0"), &at(&second, "s0")).await,
        ["b"]
    );
}

#[tokio::test]
async fn an_empty_page_is_not_the_end() {
    let fake = Fake::start(vec![shard("s0", HOUR, &[(1, "a"), (2, "b")])]).await;
    let source = source(&fake, &[EARLIEST]);
    let start = starts(&source).await.unwrap();
    fake.stream().empty = 20;
    let end = cut(&source, &start).await;
    assert_eq!(read_to(&at(&end, "s0")), Some("2"));
    fake.stream().empty = 20;
    assert_eq!(
        read(&source, "s0", &Offset::Horizon, &at(&end, "s0")).await,
        ["a", "b"]
    );
}

#[tokio::test]
async fn a_window_without_records_is_not_taken_for_the_whole_shard() {
    let fake = Fake::start(vec![shard("s0", HOUR, &[(1, "a")])]).await;
    let source = source(&fake, &[EARLIEST]);
    let start = starts(&source).await.unwrap();
    // The first window ends well; the search then fails on a shard that is gone for a moment.
    let gone = std::mem::take(&mut fake.stream().shards);
    source
        .latest_offset(&start, &ReadLimit::All)
        .await
        .unwrap_err();
    fake.stream().shards = gone;
    let end = cut(&source, &start).await;
    assert_eq!(read_to(&at(&end, "s0")), Some("1"));
}

#[tokio::test]
async fn latest_starts_at_the_query() {
    let fake = Fake::start(vec![shard("s0", 5_000, &[(1, "old")])]).await;
    let source = source(&fake, &[]);
    let start = starts(&source).await.unwrap();
    // The service's clock is behind: the start is still to come there.
    fake.stream().clock_behind_ms = 60_000;
    assert_eq!(cut(&source, &start).await, start);
    fake.stream().clock_behind_ms = 0;
    fake.put(0, 2, "new");
    let end = cut(&source, &start).await;
    assert_eq!(
        read(&source, "s0", &at(&start, "s0"), &at(&end, "s0")).await,
        ["new"]
    );
}

#[tokio::test]
async fn a_child_shard_waits_for_its_parent() {
    let child = |id| FakeShard {
        parent: Some("s0"),
        ..shard(id, 5_000, &[(9, "child")])
    };
    let parent = FakeShard {
        closed: true,
        ..shard("s0", 9_000, &[(1, "parent")])
    };
    let fake = Fake::start(vec![parent, child("s1"), child("s2")]).await;
    let source = source(&fake, &[EARLIEST]);
    let start = starts(&source).await.unwrap();
    let first = cut(&source, &start).await;
    assert_eq!(at(&first, "s0"), Offset::Ended);
    assert_eq!(
        (at(&first, "s1"), at(&first, "s2")),
        (Offset::Horizon, Offset::Horizon)
    );
    assert_eq!(
        read(&source, "s0", &Offset::Horizon, &Offset::Ended).await,
        ["parent"]
    );
    let second = cut(&source, &first).await;
    assert_eq!(at(&second, "s0"), Offset::Ended);
    assert_eq!(
        read(&source, "s2", &Offset::Horizon, &at(&second, "s2")).await,
        ["child"]
    );
    // A shard found later is new from its beginning, whatever the query's start is.
    let found = source
        .initial_offset(SplitId::new("s1"), false)
        .await
        .unwrap();
    assert_eq!(Offset::decode(&found).unwrap(), Offset::Horizon);
}

#[tokio::test]
async fn a_limit_is_shared_and_keeps_aggregates_whole() {
    let mut first = shard("s0", 5_000, &[(1, "a"), (3, "e"), (4, "f")]);
    first
        .records
        .insert(1, (2, now_ms() - 5_000, aggregate_of(&["b", "c", "d"])));
    let fake = Fake::start(vec![
        first,
        shard("s1", 5_000, &[(1, "x"), (2, "y"), (3, "z")]),
    ])
    .await;
    let source = source(&fake, &[EARLIEST, ("maxOffsetsPerTrigger", "4")]);
    let start = starts(&source).await.unwrap();
    let one = cut(&source, &start).await;
    assert_eq!(read_to(&at(&one, "s0")), Some("2"));
    assert_eq!(read_to(&at(&one, "s1")), Some("2"));
    let rows = read(&source, "s0", &Offset::Horizon, &at(&one, "s0")).await;
    assert_eq!(rows, ["a", "b", "c", "d"]);
    // The smaller limit counts.
    let limit = ReadLimit::Composite(vec![ReadLimit::MaxFiles(1), ReadLimit::MaxRows(2)]);
    let two = source.latest_offset(&one, &limit).await.unwrap();
    assert_eq!(read_to(&at(&two, "s0")), Some("3"));
    let three = cut(&source, &two).await;
    assert_eq!(
        read(&source, "s0", &at(&two, "s0"), &at(&three, "s0")).await,
        ["f"]
    );
    assert_eq!(cut(&source, &three).await, three);
}

#[tokio::test]
async fn an_offset_older_than_the_retention_is_data_loss() {
    let fake = Fake::start(vec![shard("s0", HOUR, &[(8, "left")])]).await;
    let old = Offset::After {
        number: number(5),
        arrival_ms: now_ms() - 25 * HOUR,
    };
    let strict = source(&fake, &[]);
    let error = strict
        .latest_offset(&one("s0", &old), &ReadLimit::All)
        .await
        .unwrap_err();
    assert!(
        error.message().contains("s0") && error.message().contains("24 hours"),
        "{error}"
    );
    assert!(batches(&strict, "s0", &old, &past(8)).await.is_err());
    assert!(!strict.data_lost());

    let lenient = source(&fake, &[MAY_LOSE]);
    assert!(lenient.may_lose());
    let end = cut(&lenient, &one("s0", &old)).await;
    assert!(lenient.data_lost());
    assert_eq!(read(&lenient, "s0", &old, &at(&end, "s0")).await, ["left"]);
}

#[tokio::test]
async fn the_offset_of_a_quiet_shard_moves_on() {
    let fake = Fake::start(vec![shard("s0", 0, &[])]).await;
    let source = source(&fake, &[]);
    let old = one("s0", &Offset::Time(now_ms() - 13 * HOUR));
    let before = now_ms();
    let moved = cut(&source, &old).await;
    let time = at(&moved, "s0").time_ms().unwrap();
    let expected = before - CLOCK_SKEW_MS..=now_ms() - CLOCK_SKEW_MS;
    assert!(expected.contains(&time), "{time} not in {expected:?}");
    assert_eq!(cut(&source, &moved).await, moved);
    // Such an epoch has nothing to read.
    assert!(
        read(&source, "s0", &at(&moved, "s0"), &at(&moved, "s0"))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn a_planned_end_that_is_gone_is_data_loss() {
    // Records follow it, the shard goes on without it, or the shard is closed.
    for (records, closed) in [(&[(7, "g")][..], false), (&[][..], false), (&[][..], true)] {
        let fake = Fake::start(vec![FakeShard {
            closed,
            ..shard("s0", 5_000, records)
        }])
        .await;
        let error = batches(&source(&fake, &[]), "s0", &past(1), &past(5))
            .await
            .unwrap_err();
        assert!(error.message().contains("up to 5"), "{error}");
        let lenient = source(&fake, &[MAY_LOSE]);
        let end = past(5);
        assert!(read(&lenient, "s0", &past(1), &end).await.is_empty());
        assert!(lenient.data_lost());
    }
}

#[tokio::test]
async fn a_shard_that_is_not_listed_is_data_loss() {
    let fake = Fake::start(vec![shard("s0", 5_000, &[])]).await;
    let start = one("s9", &past(1));
    let strict = source(&fake, &[]);
    assert!(strict.latest_offset(&start, &ReadLimit::All).await.is_err());
    assert!(batches(&strict, "s9", &past(1), &past(2)).await.is_err());
    let lenient = source(&fake, &[MAY_LOSE]);
    assert_eq!(at(&cut(&lenient, &start).await, "s9"), Offset::Ended);
    assert!(
        read(&lenient, "s9", &past(1), &Offset::Ended)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn starting_offsets_name_a_user_record() {
    let mut records = shard("s0", 5_000, &[(6, "d")]);
    records
        .records
        .insert(0, (5, now_ms() - 5_000, aggregate_of(&["a", "b", "c"])));
    let fake = Fake::start(vec![records]).await;
    let from_b = source(&fake, &[("startingOffsets", r#"{"s0":"5:1"}"#)]);
    let start = starts(&from_b).await.unwrap();
    let end = cut(&from_b, &start).await;
    let (found, _) = batches(&from_b, "s0", &at(&start, "s0"), &at(&end, "s0"))
        .await
        .unwrap();
    assert_eq!(data(&found), ["b", "c", "d"]);
    let subs = found[0]
        .data()
        .column(3)
        .as_primitive::<Int64Type>()
        .values()
        .to_vec();
    assert_eq!(subs, [1, 2, 0]);

    // The record is gone.
    let start = at(&start, "s0");
    fake.stream().shards[0].records.remove(0);
    assert!(
        batches(&from_b, "s0", &start, &at(&end, "s0"))
            .await
            .is_err()
    );
    let lenient = source(&fake, &[MAY_LOSE]);
    assert_eq!(read(&lenient, "s0", &start, &at(&end, "s0")).await, ["d"]);
}

#[tokio::test]
async fn starting_offsets_name_every_shard_and_no_other() {
    let fake = Fake::start(vec![shard("s0", 0, &[]), shard("s1", 0, &[])]).await;
    let of = |json| source(&fake, &[("startingOffsets", json)]);
    let good = starts(&of(r#"{"s0":"earliest","s1":"latest"}"#))
        .await
        .unwrap();
    assert_eq!(at(&good, "s0"), Offset::Horizon);
    assert!(matches!(at(&good, "s1"), Offset::Time(_)));
    let missing = starts(&of(r#"{"s0":"earliest"}"#)).await.unwrap_err();
    assert!(missing.message().contains("s1"), "{missing}");
    let unknown = starts(&of(r#"{"s0":"latest","s1":"latest","s7":"latest"}"#))
        .await
        .unwrap_err();
    assert!(unknown.message().contains("s7"), "{unknown}");
}

#[tokio::test]
async fn a_starting_time_before_the_retention_is_the_oldest_record() {
    let fake = Fake::start(vec![shard("s0", HOUR, &[(1, "a")])]).await;
    let old = source(&fake, &[("startingTimestamp", "1000")]);
    assert_eq!(at(&starts(&old).await.unwrap(), "s0"), Offset::Horizon);
    let recent = (now_ms() - HOUR / 2).to_string();
    let recent = source(&fake, &[("startingTimestamp", &recent)]);
    let start = starts(&recent).await.unwrap();
    assert_eq!(cut(&recent, &start).await, start);
}

#[tokio::test]
async fn an_expired_iterator_is_opened_again() {
    let fake = Fake::start(vec![shard("s0", 5_000, &[(1, "a"), (2, "b")])]).await;
    let source = source(&fake, &[EARLIEST]);
    let end = cut(&source, &starts(&source).await.unwrap()).await;
    fake.stream().expired = 1;
    fake.put(0, 3, "c");
    let next = cut(&source, &end).await;
    assert_eq!(read_to(&at(&next, "s0")), Some("3"));
    fake.stream().expired = 3;
    let all = read(&source, "s0", &Offset::Horizon, &at(&next, "s0")).await;
    assert_eq!(all, ["a", "b", "c"]);
    fake.stream().expired = 4;
    let error = batches(&source, "s0", &Offset::Horizon, &at(&next, "s0"))
        .await
        .unwrap_err();
    assert!(
        error.message().contains("ExpiredIteratorException"),
        "{error}"
    );
}

#[tokio::test]
async fn a_quiet_shard_with_an_expired_iterator_is_opened_once_more() {
    let fake = Fake::start(vec![shard("s0", 5_000, &[(1, "a")])]).await;
    let source = source(&fake, &[EARLIEST]);
    let end = cut(&source, &starts(&source).await.unwrap()).await;
    fake.stream().expired = 1;
    fake.calls();
    assert_eq!(cut(&source, &end).await, end);
    let calls = fake.calls();
    let opened = calls.iter().filter(|c| *c == "getsharditerator").count();
    assert_eq!(opened, 1, "{calls:?}");
}

#[tokio::test]
async fn an_old_start_moves_on_only_after_the_shard_was_read_to_its_end() {
    let fake = Fake::start(vec![shard("s0", HOUR, &[(1, "a")])]).await;
    let source = source(&fake, &[]);
    let old = one("s0", &Offset::Time(now_ms() - 13 * HOUR));
    fake.stream().expired = 100;
    assert_eq!(cut(&source, &old).await, old);
    fake.stream().expired = 0;
    assert_eq!(read_to(&at(&cut(&source, &old).await, "s0")), Some("1"));
}

/// The stream drops a shard that is closed and older than the retention, also between a listing and a read.
#[tokio::test]
async fn a_shard_dropped_after_it_was_listed_is_data_loss() {
    for mode in [&[][..], &EFO[1..]] {
        for lenient in [false, true] {
            let fake =
                Fake::start(vec![shard("s0", 5_000, &[(1, "a")]), shard("s1", 0, &[])]).await;
            let mut options = mode.to_vec();
            options.extend(lenient.then_some(MAY_LOSE));
            let source = source(&fake, &options);
            let listed = source.shared.list_shards().await.unwrap();
            fake.stream().shards.remove(0);
            let end = source.shared.cut(&listed[0], &past(1), None).await;
            // As before the cut found out.
            *lock(&source.shared.shards) = listed;
            let found = batches(&source, "s0", &past(1), &Offset::Ended).await;
            assert_eq!(source.data_lost(), lenient);
            if lenient {
                assert_eq!(end.unwrap(), Offset::Ended);
                let (found, position) = found.unwrap();
                assert!(found.is_empty());
                assert_eq!(position, Offset::Ended);
            } else {
                for error in [end.unwrap_err(), found.unwrap_err()] {
                    assert!(error.message().contains(NOT_LISTED), "{error}");
                }
            }
        }
    }
}

#[tokio::test]
async fn an_unbounded_unit_follows_the_shard() {
    let fake = Fake::start(vec![shard("s0", 5_000, &[(1, "a")])]).await;
    let source = source(&fake, &[EARLIEST]);
    let units = source
        .read_units(SplitId::new("s0"), Offset::Horizon.encode(), None)
        .await
        .unwrap();
    let [unit] = units.as_slice() else {
        panic!("{units:?}")
    };
    let mut reader = source.reader(unit.clone()).await.unwrap();
    let SplitEvent::Data(batch) = reader.next().await.unwrap() else {
        panic!("no data")
    };
    assert_eq!(data(&[batch]), ["a"]);
    assert!(matches!(reader.next().await.unwrap(), SplitEvent::Idle));
    fake.put(0, 2, "b");
    let SplitEvent::Data(batch) = reader.next().await.unwrap() else {
        panic!("no data")
    };
    assert_eq!(data(&[batch]), ["b"]);
    fake.stream().shards[0].closed = true;
    assert!(matches!(reader.next().await.unwrap(), SplitEvent::End));
    let position = reader.position();
    assert_eq!(Offset::decode(&position).unwrap(), Offset::Ended);
    let split = SplitId::new("s0");
    let combined = source.combine_positions(split.clone(), &[(unit.clone(), position.clone())]);
    assert_eq!(combined.unwrap(), position);
    assert!(source.combine_positions(split, &[]).is_err());
}

#[tokio::test]
async fn the_source_needs_credentials() {
    let mut options = BTreeMap::from(
        [("streamName", "orders"), ("region", "eu-west-1")].map(|(k, v)| (k.into(), v.into())),
    );
    let new = |options: &BTreeMap<String, String>, provider| {
        KinesisSource::try_new(SourceId(1), options, &connector(), provider)
    };
    let error = new(&options, None).unwrap_err();
    assert!(error.message().contains("awsAccessKey"), "{error}");
    let provider: Arc<dyn CredentialsProvider> = Arc::new(keys("AKID"));
    assert_eq!(new(&options, Some(provider)).unwrap().id(), SourceId(1));
    options.insert("awsAccessKey".into(), "AKID".into());
    options.insert("awsSecretKey".into(), "hunter2".into());
    assert!(!format!("{:?}", new(&options, None).unwrap()).contains("hunter2"));
}

const EFO: [(&str, &str); 3] = [
    EARLIEST,
    ("consumerMode", "efo"),
    ("consumerName", "krishiv"),
];

fn subscribed(fake: &Fake) -> usize {
    let calls = fake.calls();
    calls.iter().filter(|c| *c == "subscribetoshard").count()
}

#[tokio::test]
async fn fan_out_registers_its_consumer_and_keeps_the_subscription_between_epochs() {
    let fake = Fake::start(vec![shard("s", HOUR, &[(1, "a"), (2, "b"), (3, "c")])]).await;
    let source = source(&fake, &EFO);
    let (read, position) = batches(&source, "s", &Offset::Horizon, &past(2))
        .await
        .unwrap();
    assert_eq!(data(&read), ["a", "b"]);
    assert!(matches!(&position, Offset::After { number: n, .. } if *n == number(2)));
    let calls = fake.calls();
    assert!(
        calls.iter().any(|c| c == "registerstreamconsumer"),
        "{calls:?}"
    );
    assert!(!calls.iter().any(|c| c == "getrecords"), "{calls:?}");

    // The rest of the page was not lost, and new records come over the same subscription.
    fake.put(0, 4, "d");
    let (read, _) = batches(&source, "s", &position, &past(4)).await.unwrap();
    assert_eq!(data(&read), ["c", "d"]);
    assert_eq!(subscribed(&fake), 0);

    // Another position needs another one.
    let (read, _) = batches(&source, "s", &past(1), &past(3)).await.unwrap();
    assert_eq!(data(&read), ["b", "c"]);
    assert_eq!(subscribed(&fake), 1);
}

#[tokio::test]
async fn fan_out_goes_on_after_a_subscription_ends_breaks_or_is_taken() {
    let fake = Fake::start(vec![shard(
        "s",
        HOUR,
        &[(1, "a"), (2, "b"), (3, "c"), (4, "d")],
    )])
    .await;
    {
        let mut stream = fake.stream();
        stream.page = 1;
        stream.refuse_subscriptions = ["ResourceInUseException", "LimitExceededException"].into();
        stream.subscriptions = [
            Pushed::Ends(1),
            Pushed::BreaksInAnEvent(1),
            Pushed::Fails(1, "ResourceInUseException"),
        ]
        .into();
    }
    let source = source(&fake, &EFO);
    let (read, _) = batches(&source, "s", &Offset::Horizon, &past(4))
        .await
        .unwrap();
    assert_eq!(data(&read), ["a", "b", "c", "d"]);
    assert_eq!(subscribed(&fake), 6);
}

#[tokio::test]
async fn fan_out_errors_name_the_code_only() {
    let fake = Fake::start(vec![shard("s", HOUR, &[(1, "a")])]).await;
    fake.stream().subscriptions = [Pushed::Fails(0, "KMSDisabledException")].into();
    let source = source(&fake, &EFO);
    let error = batches(&source, "s", &Offset::Horizon, &past(1))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("KMSDisabledException"), "{error}");
    assert!(!error.contains("123456789012"), "{error}");

    fake.stream().refuse_subscriptions = ["AccessDeniedException"].into();
    let error = batches(&source, "s", &Offset::Horizon, &past(1))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("AccessDeniedException"), "{error}");
}

#[tokio::test]
async fn fan_out_reads_a_closed_shard_to_its_end_across_epochs() {
    let mut closed = shard("s", HOUR, &[(1, "a"), (2, "b")]);
    closed.closed = true;
    let fake = Fake::start(vec![closed]).await;
    let source = source(&fake, &EFO);
    let (read, position) = batches(&source, "s", &Offset::Horizon, &past(2))
        .await
        .unwrap();
    assert_eq!(data(&read), ["a", "b"]);
    let (read, position) = batches(&source, "s", &position, &Offset::Ended)
        .await
        .unwrap();
    assert!(read.is_empty());
    assert_eq!(position, Offset::Ended);
    assert_eq!(subscribed(&fake), 1);
}

#[tokio::test]
async fn an_epoch_with_fan_out_is_cut_and_read() {
    let fake = Fake::start(vec![shard("s", HOUR, &[(1, "a"), (2, "b")])]).await;
    let source = source(&fake, &EFO);
    let start = starts(&source).await.unwrap();
    let end = cut(&source, &start).await;
    let (read, position) = batches(&source, "s", &at(&start, "s"), &at(&end, "s"))
        .await
        .unwrap();
    assert_eq!(data(&read), ["a", "b"]);
    assert_eq!(position, at(&end, "s"));
}

#[tokio::test]
async fn a_reopened_iterator_past_the_retention_is_data_loss() {
    let fake = Fake::start(vec![shard("s0", 5_000, &[(1, "a")])]).await;
    let source = source(&fake, &[EARLIEST]);
    let units = source
        .read_units(SplitId::new("s0"), Offset::Horizon.encode(), None)
        .await
        .unwrap();
    let mut reader = source.reader(units[0].clone()).await.unwrap();
    assert!(matches!(reader.next().await.unwrap(), SplitEvent::Data(_)));
    // The retention has not been asked for yet, so the reopening sees the new value.
    fake.stream().retention_hours = 0;
    fake.stream().expired = 1;
    let mut result = reader.next().await;
    while matches!(result, Ok(SplitEvent::Idle)) {
        result = reader.next().await;
    }
    let Err(error) = result else {
        panic!("the records after the position may be gone")
    };
    assert!(
        error
            .to_string()
            .contains("KRISHIV_STREAM_SOURCE_DATA_LOSS"),
        "{error}"
    );
}

#[tokio::test]
async fn a_continuous_query_refuses_a_child_of_a_listed_shard() {
    let parent = FakeShard {
        closed: true,
        ..shard("s0", 9_000, &[(1, "parent")])
    };
    let child = FakeShard {
        parent: Some("s0"),
        ..shard("s1", 5_000, &[(9, "child")])
    };
    let fake = Fake::start(vec![parent, child]).await;
    let source = source(&fake, &[EARLIEST]);
    source.splits().await.unwrap();
    let units = source
        .read_units(SplitId::new("s1"), Offset::Horizon.encode(), None)
        .await
        .unwrap();
    let Err(error) = source.reader(units[0].clone()).await else {
        panic!("the child of a listed shard was read")
    };
    assert!(error.to_string().contains("continuous query"), "{error}");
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

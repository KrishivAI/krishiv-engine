// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the Kafka source's pure helpers: rate limit, chunking, names and offset codecs.

use krishiv_common::error::ErrorClass;

use super::*;

fn parameter(e: &KrishivError, name: &str) -> String {
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

fn assert_internal<T: std::fmt::Debug>(result: Result<T>, message: &str) {
    let e = result.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    assert_eq!(parameter(&e, "message"), message);
}

fn tp(topic: &str, partition: i32) -> Tp {
    (topic.to_owned(), partition)
}

#[test]
fn rate_limit_shares_in_proportion() {
    // Spark's KafkaMicroBatchStream.rateLimit: 10 records over sizes 30 and 10 -> 7.5 floor 7, 2.5 floor 2.
    let from = BTreeMap::from([(tp("t", 0), 0), (tp("t", 1), 100)]);
    let until = BTreeMap::from([(tp("t", 0), 30), (tp("t", 1), 110)]);
    let out = rate_limit(10, &from, until);
    assert_eq!(out, BTreeMap::from([(tp("t", 0), 7), (tp("t", 1), 102)]));
}

#[test]
fn rate_limit_rounds_small_shares_up() {
    // A share below 1 is rounded up, so every partition with data moves.
    let from = BTreeMap::from([(tp("t", 0), 0), (tp("t", 1), 0)]);
    let until = BTreeMap::from([(tp("t", 0), 1000), (tp("t", 1), 1)]);
    let out = rate_limit(2, &from, until);
    assert_eq!(out[&tp("t", 0)], 1);
    assert_eq!(out[&tp("t", 1)], 1);
}

#[test]
fn rate_limit_leaves_empty_and_unknown_partitions() {
    let from = BTreeMap::from([(tp("t", 0), 5)]);
    let until = BTreeMap::from([(tp("t", 0), 5), (tp("t", 1), 9)]);
    // Nothing to read at all: `until` unchanged.
    assert_eq!(rate_limit(1, &from, until.clone()), until);
    let from = BTreeMap::from([(tp("t", 0), 0), (tp("t", 1), 9)]);
    let until = BTreeMap::from([(tp("t", 0), 100), (tp("t", 1), 9), (tp("t", 2), 4)]);
    let out = rate_limit(10, &from, until);
    assert_eq!(out[&tp("t", 0)], 10);
    assert_eq!(out[&tp("t", 1)], 9);
    assert_eq!(out[&tp("t", 2)], 4);
}

#[test]
fn rate_limit_saturates() {
    let from = BTreeMap::from([(tp("t", 0), i64::MAX - 1)]);
    let until = BTreeMap::from([(tp("t", 0), i64::MAX)]);
    assert_eq!(rate_limit(i64::MAX, &from, until)[&tp("t", 0)], i64::MAX);
}

#[test]
fn row_limit_takes_the_smaller() {
    assert_eq!(row_limit(None, &ReadLimit::All), None);
    assert_eq!(row_limit(None, &ReadLimit::SourceDefault), None);
    assert_eq!(row_limit(Some(5), &ReadLimit::SourceDefault), Some(5));
    assert_eq!(row_limit(None, &ReadLimit::MaxRows(7)), Some(7));
    assert_eq!(row_limit(Some(9), &ReadLimit::MaxRows(7)), Some(7));
    let composite = ReadLimit::Composite(vec![
        ReadLimit::MaxRows(4),
        ReadLimit::MaxRows(3),
        ReadLimit::MaxFiles(1),
    ]);
    assert_eq!(row_limit(Some(9), &composite), Some(3));
    assert_eq!(row_limit(None, &ReadLimit::MaxFiles(2)), None);
}

#[test]
fn everything_available_overrides_the_option() {
    assert_eq!(row_limit(Some(5), &ReadLimit::All), None);
    let composite = ReadLimit::Composite(vec![ReadLimit::MaxRows(4), ReadLimit::All]);
    assert_eq!(row_limit(Some(5), &composite), None);
}

#[test]
fn a_split_is_cut_into_a_bounded_number_of_units() {
    let source = |max: &str| {
        let options = [
            ("kafka.bootstrap.servers", "h:9092"),
            ("subscribe", "t"),
            ("maxRecordsPerPartition", max),
        ];
        let options = options.map(|(k, v)| (k.to_owned(), v.to_owned())).into();
        KafkaSource::try_new(SourceId(7), &options).unwrap()
    };
    let units = |max: &str, from: i64, to: i64| {
        let (from, to) = (encode_offset(from), encode_offset(to));
        source(max).units(&SplitId::new("t-0"), &from, Some(&to))
    };
    assert_eq!(units("1", 5, 5 + MAX_UNITS).unwrap().len(), 1_000_000);
    let e = units("1", 5, 6 + MAX_UNITS).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
    assert_eq!(
        parameter(&e, "reason"),
        "it cuts the records to read into 1000001 parts, and Krishiv plans at most 1000000; \
         set a higher value, or read less at a time with maxOffsetsPerTrigger"
    );
    // A read without an end is one unit.
    let whole = source("1").units(&SplitId::new("t-0"), &encode_offset(0), None);
    assert_eq!(whole.unwrap().len(), 1);
    assert_internal(
        units("1", i64::MIN, 5),
        "a Kafka offset to read from is negative",
    );
}

#[test]
fn names_render_as_spark() {
    assert_eq!(name(&tp("a-b", 3)), "a-b-3");
    assert_eq!(scala_set(&[tp("t", 0)]), "Set(t-0)");
    let five: Vec<Tp> = (0..5).map(|p| tp("t", p)).collect();
    assert_eq!(scala_set(&five), "HashSet(t-0, t-1, t-2, t-3, t-4)");
    assert_eq!(scala_set(&five[..4]), "Set(t-0, t-1, t-2, t-3)");
}

#[test]
fn splits_parse_on_the_last_dash() {
    assert_eq!(
        parse_split(&SplitId::new("a-b-12")).ok(),
        Some(tp("a-b", 12))
    );
    assert_internal(
        parse_split(&SplitId::new("nodash")),
        "not a Kafka split: nodash",
    );
    assert_internal(parse_split(&SplitId::new("t-x")), "not a Kafka split: t-x");
}

#[test]
fn offsets_round_trip_and_refuse_other_versions() {
    for offset in [0, 42, i64::MAX] {
        assert_eq!(decode_offset(&encode_offset(offset)).ok(), Some(offset));
    }
    assert_internal(
        decode_offset(&SourceOffset::new(2, &0_i64.to_le_bytes())),
        "Kafka offset version 2 is not 1",
    );
    for bytes in [&[1, 2, 3][..], &[0; 9]] {
        assert_internal(
            decode_offset(&SourceOffset::new(OFFSET_VERSION, bytes)),
            "a Kafka offset is not 8 bytes",
        );
    }
}

#[test]
fn units_decode_only_their_own_version() {
    let mut descriptor = 3_i64.to_le_bytes().to_vec();
    descriptor.extend_from_slice(&9_i64.to_le_bytes());
    let unit = ReadUnit {
        split: SplitId::new("t-0"),
        index: 0,
        version: UNIT_VERSION,
        descriptor: descriptor.clone().into(),
    };
    assert_eq!(decode_unit(&unit).ok(), Some((3, 9)));
    let other = ReadUnit {
        version: UNIT_VERSION + 1,
        ..unit.clone()
    };
    assert_internal(decode_unit(&other), "not a Kafka read unit");
    let short = ReadUnit {
        descriptor: descriptor[..8].to_vec().into(),
        ..unit
    };
    assert_internal(decode_unit(&short), "not a Kafka read unit");
}

/// A position may pass an offset that was the newest when it was asked.
#[test]
fn a_position_at_or_past_an_offset_has_reached_it() {
    let options = [("kafka.bootstrap.servers", "h:9092"), ("subscribe", "t")];
    let options = options.map(|(k, v)| (k.to_owned(), v.to_owned())).into();
    let source = KafkaSource::try_new(SourceId(7), &options).unwrap();
    let split = SplitId::new("t-0");
    let reached = |at, head| source.reached(&split, &encode_offset(at), &encode_offset(head));
    assert!(reached(5, 5));
    assert!(reached(6, 5));
    assert!(!reached(4, 5));
    let other = SourceOffset {
        version: 9,
        ..encode_offset(5)
    };
    assert!(!source.reached(&split, &other, &encode_offset(5)));
    // Past the newest offset there is: the log was cut, or the topic created again.
    let cut_back = |at, latest| source.cut_back(&split, &encode_offset(at), &encode_offset(latest));
    assert!(cut_back(6, 5));
    assert!(!cut_back(5, 5) && !cut_back(4, 5));
    assert!(!source.cut_back(&split, &other, &encode_offset(5)));
}

#[test]
fn a_barrier_position_is_where_the_read_stopped() {
    let split = SplitId::new("t-0");
    // Each unit as (from, to, position).
    let at = |units: &[(i64, i64, i64)]| {
        let units: Vec<_> = units
            .iter()
            .map(|(from, to, at)| (unit(&split, 0, *from, *to), encode_offset(*at)))
            .collect();
        combined(&split, &units, true)
    };
    assert_eq!(at(&[(5, i64::MAX, 5)]).ok(), Some(5));
    assert_eq!(at(&[(5, i64::MAX, 42)]).ok(), Some(42));
    assert_eq!(at(&[(0, 10, 10), (10, 20, 20)]).ok(), Some(20));
    assert_eq!(at(&[(0, 10, 4), (10, 20, 10)]).ok(), Some(4));
    // The order they are listed in does not matter.
    assert_eq!(at(&[(10, 20, 13), (0, 10, 10)]).ok(), Some(13));
    // A replay's bounded unit, then the open-ended one after it.
    assert_eq!(at(&[(0, 10, 10), (10, i64::MAX, 17)]).ok(), Some(17));
}

/// The reader of a truncated log goes back to the earliest offset: a position below the unit's
/// start, which is an error unless `failOnDataLoss` is `false`.
#[test]
fn a_position_below_an_open_ended_unit_needs_fail_on_data_loss_off() {
    let split = SplitId::new("t-0");
    let at = |from, to, at, fail| {
        combined(
            &split,
            &[(unit(&split, 0, from, to), encode_offset(at))],
            fail,
        )
    };
    assert_eq!(at(40, i64::MAX, 3, false).ok(), Some(3));
    for (to, fail) in [(i64::MAX, true), (50, false)] {
        assert_internal(
            at(40, to, 3, fail),
            "Kafka split t-0: a position lies outside its read unit",
        );
    }
    let replayed = [
        (unit(&split, 0, 0, 40), encode_offset(40)),
        (unit(&split, 1, 40, i64::MAX), encode_offset(3)),
    ];
    assert_eq!(combined(&split, &replayed, false).ok(), Some(3));
}

#[test]
fn positions_that_give_no_single_offset_are_refused() {
    let split = SplitId::new("t-0");
    let at = |units: &[(i64, i64, i64)]| {
        let units: Vec<_> = units
            .iter()
            .map(|(from, to, at)| (unit(&split, 0, *from, *to), encode_offset(*at)))
            .collect();
        combined(&split, &units, true)
    };
    assert_internal(at(&[]), "Kafka split t-0: no read unit gives the position");
    for outside in [(5, 10, 4), (5, 10, 11)] {
        assert_internal(
            at(&[outside]),
            "Kafka split t-0: a position lies outside its read unit",
        );
    }
    for apart in [[(0, 10, 10), (11, 20, 11)], [(0, 10, 10), (9, 20, 9)]] {
        assert_internal(
            at(&apart),
            "Kafka split t-0: the read units do not follow each other",
        );
    }
    assert_internal(
        at(&[(0, 10, 4), (10, 20, 11)]),
        "Kafka split t-0: a read unit was read before the one it follows ended",
    );
    let other = [(unit(&SplitId::new("t-1"), 0, 0, 10), encode_offset(3))];
    assert_internal(
        combined(&split, &other, true),
        "Kafka split t-0: a read unit of another split is among its own",
    );
}

#[test]
fn schema_follows_include_headers() {
    let plain = kafka_schema(false);
    let names: Vec<&str> = plain.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        [
            "key",
            "value",
            "topic",
            "partition",
            "offset",
            "timestamp",
            "timestampType"
        ]
    );
    assert!(plain.fields().iter().all(|f| f.is_nullable()));
    let with = kafka_schema(true);
    assert_eq!(with.fields().len(), 8);
    assert_eq!(with.field(7).data_type(), &headers_type().to_arrow());
}

/// Spark 4.2.0, `KafkaMicroBatchStream.planInputPartitions(start)`: the order of its checks and their texts.
#[test]
fn options_that_bound_an_epoch_are_refused_in_real_time_mode() {
    let check = |given: &[(&str, &str)]| {
        let mut options = BTreeMap::from([
            ("kafka.bootstrap.servers".to_owned(), "h:9092".to_owned()),
            ("subscribe".to_owned(), "t".to_owned()),
        ]);
        options.extend(
            given
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        );
        KafkaSource::try_new(SourceId(0), &options)
            .expect("options")
            .check_continuous()
    };
    check(&[("maxRecordsPerPartition", "5")]).expect("ignored, as in Spark");
    for (option, value, named) in [
        ("maxOffsetsPerTrigger", "5", "maxOffsetsPerTrigger"),
        ("minOffsetsPerTrigger", "5", "minOffsetsPerTrigger"),
        ("minPartitions", "5", "minpartitions"),
        ("endingTimestamp", "5", "endingtimestamp"),
        ("maxTriggerDelay", "5s", "maxtriggerdelay"),
    ] {
        let e = check(&[(option, value)]).expect_err(option);
        assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
        assert_eq!(
            parameter(&e, "reason"),
            format!("{named} is not compatible with real time mode")
        );
    }
    let e = check(&[("minpartitions", "5"), ("maxoffsetspertrigger", "7")]).expect_err("both");
    assert_eq!(parameter(&e, "option"), "\"maxOffsetsPerTrigger\"");
}

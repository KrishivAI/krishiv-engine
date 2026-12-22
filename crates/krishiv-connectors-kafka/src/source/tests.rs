// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the Kafka source's pure helpers: rate limit, chunking, names and offset codecs.

use krishiv_common::error::ErrorClass;

use super::*;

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
    assert_eq!(row_limit(Some(5), &ReadLimit::All), Some(5));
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
fn cut_matches_spark_divided_partition() {
    assert_eq!(cut(0, 10, 0), vec![(0, 10)]);
    assert_eq!(cut(0, 10, 10), vec![(0, 10)]);
    assert_eq!(cut(0, 10, 3), vec![(0, 2), (2, 4), (4, 7), (7, 10)]);
    assert_eq!(cut(0, 10, 4), vec![(0, 3), (3, 6), (6, 10)]);
    assert_eq!(cut(5, 12, 2), vec![(5, 6), (6, 8), (8, 10), (10, 12)]);
    let pieces = cut(100, 1100, 300);
    assert_eq!(pieces.first().map(|p| p.0), Some(100));
    assert_eq!(pieces.last().map(|p| p.1), Some(1100));
    assert_eq!(pieces.len(), 4);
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
    let err = parse_split(&SplitId::new("nodash")).err();
    assert_eq!(
        err.map(|e| e.error_class()),
        Some(ErrorClass::InternalError)
    );
    assert!(parse_split(&SplitId::new("t-x")).is_err());
}

#[test]
fn offsets_round_trip_and_refuse_other_versions() {
    for offset in [0, 42, i64::MAX] {
        assert_eq!(decode_offset(&encode_offset(offset)).ok(), Some(offset));
    }
    assert!(decode_offset(&SourceOffset::new(2, &0_i64.to_le_bytes())).is_err());
    assert!(decode_offset(&SourceOffset::new(OFFSET_VERSION, &[1, 2, 3])).is_err());
    assert!(decode_offset(&SourceOffset::new(OFFSET_VERSION, &[0; 9])).is_err());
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
    assert!(decode_unit(&other).is_err());
    let short = ReadUnit {
        descriptor: descriptor[..8].to_vec().into(),
        ..unit
    };
    assert!(decode_unit(&short).is_err());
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

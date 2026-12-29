// SPDX-License-Identifier: Apache-2.0
//! Records aggregated by the Kinesis Producer Library: many user records in one Kinesis record
//! (`aggregation-format.md` of `awslabs/amazon-kinesis-producer`).
//!
//! `magic (4 bytes) | protobuf AggregatedRecord | MD5 of the protobuf bytes`. The rules follow the Kinesis Client
//! Library's `AggregatorUtil`: data that does not decode as an aggregate is a plain record, even with a right checksum.
//! An aggregate that decodes but that the library would drop with a log line is an error here.

use bytes::Bytes;
use md5::{Digest, Md5};
use prost::Message;

use crate::shards::HashKeyRange;

const MAGIC: [u8; 4] = [0xF3, 0x89, 0x9A, 0xC2];
const DIGEST: usize = 16;

// The proto2 messages. `required` fields are optional here so that a missing one can be told from a default, and
// strings are bytes because proto2 does not check their UTF-8.
#[derive(Clone, PartialEq, Message)]
struct AggregatedRecord {
    #[prost(bytes = "bytes", repeated, tag = "1")]
    partition_keys: Vec<Bytes>,
    #[prost(bytes = "bytes", repeated, tag = "2")]
    explicit_hash_keys: Vec<Bytes>,
    #[prost(message, repeated, tag = "3")]
    records: Vec<Record>,
}

#[derive(Clone, PartialEq, Message)]
struct Record {
    #[prost(uint64, optional, tag = "1")]
    partition_key_index: Option<u64>,
    #[prost(uint64, optional, tag = "2")]
    explicit_hash_key_index: Option<u64>,
    #[prost(bytes = "bytes", optional, tag = "3")]
    data: Option<Bytes>,
}

/// One record as the producer's application wrote it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserRecord {
    /// The partition key.
    pub partition_key: String,
    /// The payload.
    pub data: Bytes,
}

/// What one Kinesis record holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unpacked {
    /// Not an aggregate: the record is itself the user record.
    Plain,
    /// The user records; the index is the sub-sequence number.
    Aggregate(Vec<UserRecord>),
    /// The aggregate holds a key of another shard. This happens when the stream is resharded while the producer
    /// sends: the producer then sends these records again to the right shard, so this copy must not be read.
    OtherShard,
}

/// The aggregate decodes but its content breaks the format: a key index outside its table or an explicit hash key
/// that is not a 128-bit decimal number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("malformed Kinesis Producer Library aggregate")]
pub struct MalformedAggregate;

/// Unpacks the data of a Kinesis record read from a shard with `range`.
///
/// # Errors
/// [`MalformedAggregate`]. Data that starts like an aggregate but has a wrong checksum, does not decode or lacks a
/// required field is [`Unpacked::Plain`], so it is delivered as it is.
pub fn unpack(data: &Bytes, range: HashKeyRange) -> Result<Unpacked, MalformedAggregate> {
    let Some((body, digest)) = data
        .strip_prefix(&MAGIC)
        .and_then(<[u8]>::split_last_chunk::<DIGEST>)
    else {
        return Ok(Unpacked::Plain);
    };
    if body.is_empty() || md5(body) != *digest {
        return Ok(Unpacked::Plain);
    }
    let Ok(aggregate) = AggregatedRecord::decode(data.slice_ref(body)) else {
        return Ok(Unpacked::Plain);
    };
    let complete = |r: &Record| r.partition_key_index.is_some() && r.data.is_some();
    if !aggregate.records.iter().all(complete) {
        return Ok(Unpacked::Plain);
    }
    let mut out = Vec::with_capacity(aggregate.records.len());
    let mut other_shard = false;
    for record in aggregate.records {
        let key = lookup(&aggregate.partition_keys, record.partition_key_index)?;
        let partition_key = String::from_utf8_lossy(key).into_owned();
        let hash = match record.explicit_hash_key_index {
            None => u128::from_be_bytes(md5(partition_key.as_bytes())),
            index => std::str::from_utf8(lookup(&aggregate.explicit_hash_keys, index)?)
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or(MalformedAggregate)?,
        };
        other_shard |= !range.contains(hash);
        out.push(UserRecord {
            partition_key,
            data: record.data.unwrap_or_default(),
        });
    }
    if other_shard {
        return Ok(Unpacked::OtherShard);
    }
    Ok(Unpacked::Aggregate(out))
}

fn lookup(table: &[Bytes], index: Option<u64>) -> Result<&Bytes, MalformedAggregate> {
    index
        .and_then(|i| usize::try_from(i).ok())
        .and_then(|i| table.get(i))
        .ok_or(MalformedAggregate)
}

fn md5(data: &[u8]) -> [u8; DIGEST] {
    Md5::digest(data).into()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn seal(body: &[u8]) -> Bytes {
        [&MAGIC[..], body, &md5(body)].concat().into()
    }

    fn record(key: u64, hash: Option<u64>, data: &'static str) -> Record {
        Record {
            partition_key_index: Some(key),
            explicit_hash_key_index: hash,
            data: Some(data.into()),
        }
    }

    fn aggregate(keys: &[&'static str], hashes: &[&'static str], records: Vec<Record>) -> Bytes {
        let table =
            |t: &[&'static str]| t.iter().map(|s| Bytes::from_static(s.as_bytes())).collect();
        seal(
            &AggregatedRecord {
                partition_keys: table(keys),
                explicit_hash_keys: table(hashes),
                records,
            }
            .encode_to_vec(),
        )
    }

    /// An aggregate of these data, all with the partition key `a`.
    pub(crate) fn aggregate_of(data: &[&'static str]) -> Bytes {
        aggregate(
            &["a"],
            &[],
            data.iter().map(|d| record(0, None, d)).collect(),
        )
    }

    fn user(key: &str, data: &'static str) -> UserRecord {
        UserRecord {
            partition_key: key.into(),
            data: data.into(),
        }
    }

    /// Bytes written out by hand from the format document, not by this module's own message types.
    #[test]
    fn the_documented_layout_is_unpacked() {
        let body = b"\x0a\x01a\x0a\x01b\x1a\x06\x08\x00\x1a\x02hi\x1a\x05\x08\x01\x1a\x01!";
        assert_eq!(
            unpack(&seal(body), HashKeyRange::ALL),
            Ok(Unpacked::Aggregate(vec![user("a", "hi"), user("b", "!")]))
        );
    }

    #[test]
    fn records_share_keys_and_keep_their_order() {
        let data = aggregate(
            &["a"],
            &["7"],
            vec![
                record(0, None, "1"),
                record(0, Some(0), "2"),
                record(0, None, ""),
            ],
        );
        assert_eq!(
            unpack(&data, HashKeyRange::ALL),
            Ok(Unpacked::Aggregate(vec![
                user("a", "1"),
                user("a", "2"),
                user("a", "")
            ]))
        );
    }

    #[test]
    fn anything_else_is_a_plain_record() {
        let good = aggregate(&["a"], &[], vec![record(0, None, "1")]);
        let mut bad_digest = good.to_vec();
        *bad_digest.last_mut().unwrap() ^= 1;
        let mut no_data = record(0, None, "");
        no_data.data = None;
        for data in [
            Bytes::new(),
            Bytes::from_static(b"{\"a\":1}"),
            Bytes::copy_from_slice(&MAGIC),
            seal(b""),
            bad_digest.into(),
            good.slice(..good.len() - 1),
            seal(b"\xff\xff"),
            aggregate(&["a"], &[], vec![no_data]),
        ] {
            assert_eq!(
                unpack(&data, HashKeyRange::ALL),
                Ok(Unpacked::Plain),
                "{data:?}"
            );
        }
    }

    #[test]
    fn an_aggregate_with_a_key_of_another_shard_is_left_to_that_shard() {
        // MD5("a") = 0cc175b9..., in the lower half of the hash keys.
        let half = u128::MAX / 2;
        let lower = HashKeyRange {
            start: 0,
            end: half,
        };
        let upper = HashKeyRange {
            start: half + 1,
            end: u128::MAX,
        };
        let implicit = aggregate(&["a"], &[], vec![record(0, None, "1")]);
        assert_eq!(unpack(&implicit, upper), Ok(Unpacked::OtherShard));
        assert_eq!(
            unpack(&implicit, lower),
            Ok(Unpacked::Aggregate(vec![user("a", "1")]))
        );
        // The explicit hash key wins over the partition key; one record outside is enough.
        let max = "340282366920938463463374607431768211455";
        let mixed = aggregate(
            &["a"],
            &[max],
            vec![record(0, None, "1"), record(0, Some(0), "2")],
        );
        assert_eq!(unpack(&mixed, lower), Ok(Unpacked::OtherShard));
    }

    #[test]
    fn broken_content_with_a_valid_checksum_is_an_error() {
        for data in [
            aggregate(&["a"], &[], vec![record(1, None, "1")]),
            aggregate(&["a"], &[], vec![record(0, Some(0), "1")]),
            aggregate(&["a"], &["x"], vec![record(0, Some(0), "1")]),
            aggregate(
                &["a"],
                &["340282366920938463463374607431768211456"],
                vec![record(0, Some(0), "1")],
            ),
        ] {
            assert_eq!(unpack(&data, HashKeyRange::ALL), Err(MalformedAggregate));
        }
    }
}

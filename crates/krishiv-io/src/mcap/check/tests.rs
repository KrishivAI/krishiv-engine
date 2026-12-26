// SPDX-License-Identifier: Apache-2.0

//! Tests of the record checks.

use super::{agrees, record};
use crate::mcap::meta::Catalog;

#[test]
fn length_prefixes_must_fit_in_the_record() {
    let mut schema = 1u16.to_le_bytes().to_vec();
    for f in [&b"Imu"[..], b"jsonschema", b"{}"] {
        schema.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
        schema.extend_from_slice(f);
    }
    assert!(record(0x03, &schema).is_ok());
    let mut huge = schema.clone();
    huge[2..6].copy_from_slice(&0xFF00_0003_u32.to_le_bytes());
    assert!(record(0x03, &huge).is_err());
    assert!(record(0x03, &schema[..schema.len() - 1]).is_err());
    // A schema name that is not UTF-8; schema data may hold any bytes.
    let mut bad_name = schema.clone();
    bad_name[6] = 0xFF;
    assert!(record(0x03, &bad_name).is_err());
    let mut binary_data = schema.clone();
    let last = binary_data.len() - 1;
    binary_data[last] = 0xFF;
    assert!(record(0x03, &binary_data).is_ok());
    assert!(record(0x05, &[0; 21]).is_err());
    assert!(record(0x05, &[0; 22]).is_ok());
    // A map whose byte length is not a whole number of entries.
    let mut stats = vec![0; 42];
    stats.extend_from_slice(&7u32.to_le_bytes());
    stats.extend_from_slice(&[0; 7]);
    assert!(record(0x0B, &stats).is_err());
    // Private and future records are not parsed; opcode 0x00 is invalid.
    assert!(record(0x80, &[1, 2, 3]).is_ok());
    assert!(record(0x10, &[]).is_ok());
    assert!(record(0x00, &[]).is_err());
    // Data end and footer are never extended: their exact lengths only.
    // Other records may carry fields after theirs.
    assert!(record(0x0F, &[0; 4]).is_ok());
    assert_eq!(
        record(0x0F, &[0; 5]),
        Err("a data end record longer than its fields".to_owned())
    );
    assert!(record(0x02, &[0; 20]).is_ok());
    assert!(record(0x02, &[0; 21]).is_err());
    assert!(record(0x0E, &[0; 18]).is_ok());
}

/// A Channel record (id 1, schema 1, topic `/a`, encoding `json`) with
/// the map entries `keys`, each with the value `v`.
fn channel(keys: &[String]) -> Vec<u8> {
    let mut b = vec![1, 0, 1, 0];
    for f in ["/a", "json"] {
        b.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
        b.extend_from_slice(f.as_bytes());
    }
    let mut map = Vec::new();
    for k in keys {
        for f in [k.as_str(), "v"] {
            map.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
            map.extend_from_slice(f.as_bytes());
        }
    }
    b.extend_from_slice(&u32::try_from(map.len()).unwrap().to_le_bytes());
    b.extend_from_slice(&map);
    b
}

#[test]
fn a_channel_map_must_name_each_key_once() {
    use super::{distinct_keys, distinct_scratch};

    // Small maps (compared pair by pair) and large ones (sorted).
    for n in [0, 1, 2, 16, 17, 1000] {
        let mut keys: Vec<String> = (0..n).map(|i| format!("k{i}")).collect();
        let ok = channel(&keys);
        assert!(record(0x04, &ok).is_ok());
        assert!(distinct_keys(&ok).is_ok(), "{n} keys");
        if n >= 2 {
            // The first key again, last; and a pair of empty keys.
            keys.push("k0".to_owned());
            let twice = channel(&keys);
            assert!(record(0x04, &twice).is_ok());
            assert!(distinct_keys(&twice).is_err(), "{n} keys and a repeat");
            keys.pop();
            keys[0] = String::new();
            keys[n - 1] = String::new();
            assert!(
                distinct_keys(&channel(&keys)).is_err(),
                "{n} keys, two empty"
            );
        }
    }
    // Ascending keys need no scratch; keys out of order past 16 do.
    let sorted: Vec<String> = (0..1000).map(|i| format!("k{i:04}")).collect();
    assert_eq!(distinct_scratch(&channel(&sorted)), Ok(0));
    let mut shuffled = sorted;
    shuffled.swap(3, 900);
    assert_eq!(distinct_scratch(&channel(&shuffled)), Ok(4000));
    assert!(distinct_keys(&channel(&shuffled)).is_ok());
    shuffled[3] = shuffled[900].clone();
    assert!(distinct_keys(&channel(&shuffled)).is_err());
    assert_eq!(distinct_scratch(&channel(&shuffled[..16])), Ok(0));
    // The keys `unit` and `units` differ; a key equal to another's value
    // is no repeat.
    let keys = ["unit".to_owned(), "units".to_owned(), "v".to_owned()];
    assert!(distinct_keys(&channel(&keys)).is_ok());
}

#[test]
fn a_records_map_memory_counts_its_entries_and_text() {
    use super::{MAP_ENTRY_BYTES, map_bound};

    // Three keys of 2 bytes and values of 1: 3 * (4 + 2 + 4 + 1) bytes.
    let keys: Vec<String> = (0..3).map(|i| format!("k{i}")).collect();
    assert_eq!(record(0x04, &channel(&keys)), Ok(3 * MAP_ENTRY_BYTES + 33));
    assert_eq!(record(0x04, &channel(&[])), Ok(0));
    // A metadata record: name `m`, then the same map.
    let map = &channel(&keys)[18..];
    let mut meta = 1u32.to_le_bytes().to_vec();
    meta.push(b'm');
    meta.extend_from_slice(map);
    assert_eq!(record(0x0C, &meta), Ok(3 * MAP_ENTRY_BYTES + 33));
    // Records without a map take none.
    assert_eq!(record(0x05, &[0; 30]), Ok(0));
    // The bound for a record not yet read holds the parsed record: each
    // entry takes at least 8 bytes.
    assert!(map_bound(meta.len() as u64) >= 3 * MAP_ENTRY_BYTES + 33);
    assert_eq!(map_bound(0), 0);
}

#[test]
fn a_chunk_definition_must_agree_with_the_catalog() {
    let field = |out: &mut Vec<u8>, f: &[u8]| {
        out.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
        out.extend_from_slice(f);
    };
    let channel = |id: u16, topic: &str, map: &[(&str, &str)]| {
        let mut body = id.to_le_bytes().to_vec();
        body.extend_from_slice(&0_u16.to_le_bytes());
        field(&mut body, topic.as_bytes());
        field(&mut body, b"json");
        let mut entries = Vec::new();
        for (k, v) in map {
            field(&mut entries, k.as_bytes());
            field(&mut entries, v.as_bytes());
        }
        field(&mut body, &entries);
        body
    };
    let mut catalog = Catalog::default();
    catalog
        .add_channel(mcap::records::Channel {
            id: 1,
            schema_id: 0,
            topic: "/imu".to_owned(),
            message_encoding: "json".to_owned(),
            metadata: [("a".to_owned(), "b".to_owned())].into(),
        })
        .unwrap();
    assert_eq!(
        agrees(&catalog, 0x04, &channel(1, "/imu", &[("a", "b")])),
        Ok(())
    );
    // An id the catalog lacks has nothing to differ from.
    assert_eq!(agrees(&catalog, 0x04, &channel(2, "/x", &[])), Ok(()));
    let differs = Err("the channel 1 defined twice, differently".to_owned());
    for body in [
        channel(1, "/other", &[("a", "b")]),
        channel(1, "/imu", &[("a", "c")]),
        channel(1, "/imu", &[]),
    ] {
        assert_eq!(agrees(&catalog, 0x04, &body), differs);
    }
}

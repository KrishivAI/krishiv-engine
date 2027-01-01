// SPDX-License-Identifier: Apache-2.0
use std::io::Write as _;

use super::*;
use crate::fake;

fn plain(bodies: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    for body in bodies {
        out.extend_from_slice(&u32::try_from(body.len()).unwrap().to_be_bytes());
        out.extend_from_slice(body.as_bytes());
    }
    out
}

/// An entry that holds `bodies` packed in the way `kind`, with `length` as their announced size.
fn packed(kind: u8, bodies: &[&str], length: Option<usize>) -> Vec<u8> {
    let inner = plain(bodies);
    let data = match kind {
        1 => {
            let mut writer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            writer.write_all(&inner).unwrap();
            writer.finish().unwrap()
        }
        2 => {
            let mut writer = snap::write::FrameEncoder::new(Vec::new());
            writer.write_all(&inner).unwrap();
            writer.into_inner().unwrap()
        }
        3 => {
            let mut writer = lz4_flex::frame::FrameEncoder::new(Vec::new());
            writer.write_all(&inner).unwrap();
            writer.finish().unwrap()
        }
        4 => zstd::stream::encode_all(inner.as_slice(), 1).unwrap(),
        _ => inner.clone(),
    };
    let mut out = vec![0x80 | kind << 4];
    out.extend_from_slice(&u16::try_from(bodies.len()).unwrap().to_be_bytes());
    out.extend_from_slice(
        &u32::try_from(length.unwrap_or(inner.len()))
            .unwrap()
            .to_be_bytes(),
    );
    out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
    out.extend_from_slice(&data);
    out
}

fn read(chunk: Bytes, from: u64) -> Result<Vec<(u64, String)>, RabbitError> {
    let messages = Chunk::decode(chunk)?.messages(from)?;
    Ok(messages
        .into_iter()
        .map(|(offset, body)| (offset, String::from_utf8(body.to_vec()).unwrap()))
        .collect())
}

fn numbered(first: u64, bodies: &[&str]) -> Vec<(u64, String)> {
    (first..)
        .zip(bodies.iter().map(|body| (*body).to_owned()))
        .collect()
}

#[test]
fn a_chunk_is_read_from_its_bytes() {
    let mut bytes = vec![0x51, 0, 0, 1, 0, 0, 0, 1];
    bytes.extend_from_slice(&1_700_000_000_123_i64.to_be_bytes());
    bytes.extend_from_slice(&3_u64.to_be_bytes());
    bytes.extend_from_slice(&40_u64.to_be_bytes());
    // CRC-32 of the seven bytes of data.
    let data = [0, 0, 0, 3, b'a', b'b', b'c'];
    let mut crc = flate2::Crc::new();
    crc.update(&data);
    bytes.extend_from_slice(&crc.sum().to_be_bytes());
    bytes.extend_from_slice(&[0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0]);
    bytes.extend_from_slice(&data);
    let chunk = Chunk::decode(bytes.into()).unwrap();
    assert_eq!(
        (chunk.first, chunk.next, chunk.time),
        (40, 41, 1_700_000_000_123)
    );
    assert_eq!(
        chunk.messages(0).unwrap(),
        [(40, Bytes::from_static(b"abc"))]
    );
}

#[test]
fn every_way_of_packing_is_read() {
    for kind in 0..=4 {
        let mut data = plain(&["one"]);
        data.extend(packed(kind, &["two", "", "four"], None));
        data.extend(plain(&["five"]));
        let chunk = fake::raw_chunk(0, 10, 0, (3, 5), &data);
        assert_eq!(
            read(chunk, 0).unwrap(),
            numbered(10, &["one", "two", "", "four", "five"]),
            "kind {kind}"
        );
    }
}

#[test]
fn messages_before_the_wanted_offset_are_left_out() {
    let mut data = packed(1, &["a", "b"], None);
    data.extend(packed(4, &["c", "d", "e"], None));
    data.extend(plain(&["f"]));
    let all = numbered(100, &["a", "b", "c", "d", "e", "f"]);
    for from in 100..=106 {
        let chunk = fake::raw_chunk(0, 100, 0, (3, 6), &data);
        let skipped = usize::try_from(from - 100).unwrap();
        assert_eq!(read(chunk, from).unwrap(), all[skipped..], "from {from}");
    }
}

#[test]
fn a_chunk_of_the_broker_has_no_messages_and_uses_its_offsets() {
    let chunk = Chunk::decode(fake::raw_chunk(1, 7, 0, (1, 1), b"tracking")).unwrap();
    assert_eq!(chunk.next, 8);
    assert!(chunk.messages(0).unwrap().is_empty());
}

#[test]
fn the_compressed_entries_of_a_chunk_share_one_limit() {
    let first = packed(1, &["abc"], None);
    let second = packed(1, &["abc"], Some(LARGEST_ENTRY));
    let data = [first, second].concat();
    let error = read(fake::raw_chunk(0, 0, 0, (2, 2), &data), 0)
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        RabbitError::Protocol("the compressed entries of a chunk are too large").to_string()
    );
}

#[test]
fn damaged_chunks_are_errors() {
    let good = fake::chunk(
        5,
        0,
        &[Bytes::from_static(b"abc"), Bytes::from_static(b"d")],
    );
    for end in 0..good.len() {
        assert!(read(good.slice(..end), 0).is_err(), "cut at {end}");
    }
    let mut flipped = good.to_vec();
    *flipped.last_mut().unwrap() ^= 1;
    let error = read(flipped.into(), 0).unwrap_err();
    assert!(
        matches!(
            error,
            RabbitError::Protocol("the checksum of a chunk is wrong")
        ),
        "{error:?}"
    );
    let mut unknown = good.to_vec();
    unknown[0] = 0x61;
    assert!(matches!(
        read(unknown.into(), 0),
        Err(RabbitError::Protocol(_))
    ));

    let data = plain(&["abc"]);
    let short = packed(1, &["abc"], Some(3));
    let long = packed(4, &["abc"], Some(900));
    let large = packed(3, &["abc"], Some(LARGEST_ENTRY + 1));
    let other = packed(5, &["abc"], None);
    let mut miscounted = packed(0, &["abc"], None);
    miscounted[2] = 2;
    for (name, first, count, data) in [
        ("more messages than announced", 0, (1, 0), &data),
        ("fewer messages than announced", 0, (1, 2), &data),
        ("fewer entries than announced", 0, (2, 1), &data),
        ("an offset past the last one", u64::MAX, (1, 1), &data),
        ("larger than announced", 0, (1, 1), &short),
        ("smaller than announced", 0, (1, 1), &long),
        ("too large", 0, (1, 1), &large),
        ("an unknown way of packing", 0, (1, 1), &other),
        (
            "fewer packed messages than announced",
            0,
            (1, 2),
            &miscounted,
        ),
    ] {
        let result = read(fake::raw_chunk(0, first, 0, count, data), 0);
        assert!(
            matches!(result, Err(RabbitError::Protocol(_))),
            "{name}: {result:?}"
        );
    }
}

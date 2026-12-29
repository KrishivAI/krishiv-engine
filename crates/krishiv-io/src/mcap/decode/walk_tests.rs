// SPDX-License-Identifier: Apache-2.0

//! Tests of the linear chunk walk.

use super::*;

fn linear() -> Linear {
    Linear {
        reader: LinearReader::new(),
        pos: 8,
        window: None,
        catalog: Catalog::default(),
        keep_schemas: false,
        codecs: Box::new(decompressors()),
        inflated: None,
        counts: BTreeMap::new(),
        finished: false,
        next_record: Some(8),
        plain_checked: None,
        copies: 0,
    }
}

/// Magic, a 4-byte header record, then an lz4 chunk record of 100
/// inflated bytes whose data is 10 bytes.
fn file() -> Vec<u8> {
    let mut b = mcap::MAGIC.to_vec();
    b.push(0x01);
    b.extend_from_slice(&4u64.to_le_bytes());
    b.extend_from_slice(&[0; 4]);
    let mut chunk = [0u8; 16].to_vec();
    chunk.extend_from_slice(&100u64.to_le_bytes());
    chunk.extend_from_slice(&0u32.to_le_bytes());
    chunk.extend_from_slice(&3u32.to_le_bytes());
    chunk.extend_from_slice(b"lz4");
    chunk.extend_from_slice(&10u64.to_le_bytes());
    chunk.extend_from_slice(&[0; 10]);
    b.push(0x06);
    b.extend_from_slice(&(chunk.len() as u64).to_le_bytes());
    b.extend_from_slice(&chunk);
    b
}

#[test]
fn grown_bounds_a_reused_buffer() {
    assert_eq!(grown(0, 5), 5);
    assert_eq!(grown(64, 40), 64);
    // A 32-byte buffer given 40 bytes doubles.
    assert_eq!(grown(32, 40), 64);
    assert_eq!(grown(32, 100), 100);
    // The model is at least what std does (past its 8-byte minimum).
    for (cap, need) in [(32_usize, 40_usize), (32, 100), (1000, 1001), (0, 70)] {
        let mut v: Vec<u8> = Vec::with_capacity(cap);
        let start = v.capacity();
        v.extend_from_slice(&vec![1; cap]);
        v.clear();
        v.extend_from_slice(&vec![2; need]);
        assert!(v.capacity() <= grown(start, need), "{cap} {need}");
    }
    assert_eq!(linear_buffer(0), 8192);
    assert_eq!(linear_buffer(1 << 20), ((1 << 20) + 4096) * 2);
}

#[test]
fn a_header_the_window_cuts_blocks_the_walk_there() {
    let f = file();
    let chunk_at = 8 + 9 + 4;
    // Every window from the start that cuts a header stops the walk at
    // that header; a window holding the chunk's header finds it.
    for end in 9..f.len() {
        let mut lin = linear();
        let b = Bytes::copy_from_slice(&f[..end]);
        let got = next_chunk(&mut lin, 0, &b, usize::MAX, None, usize::MAX);
        let header_end = chunk_at + 9 + 32 + 3;
        match got {
            Some(Walk::Blocked(at)) if end < 8 + 9 => assert_eq!(at, 8),
            Some(Walk::Blocked(at)) => {
                assert_eq!(at, chunk_at as u64, "{end}");
                assert!(end < header_end, "{end}");
            }
            Some(Walk::Chunk(at, size, codec, len)) => {
                assert!(end >= header_end, "{end}");
                assert_eq!((at, size, codec.as_str()), (chunk_at as u64, 100, "lz4"));
                assert_eq!(len, (f.len() - chunk_at - 9) as u64);
            }
            Some(Walk::Record(..) | Walk::Body(..)) | None => panic!("the walk ended at {end}"),
        }
    }
    // A window that starts at the cut header reads it.
    let mut lin = linear();
    lin.pos = chunk_at as u64;
    lin.next_record = Some(chunk_at as u64);
    let b = Bytes::copy_from_slice(&f[chunk_at..]);
    assert!(matches!(
        next_chunk(&mut lin, chunk_at as u64, &b, usize::MAX, None, usize::MAX),
        Some(Walk::Chunk(..))
    ));
}

#[test]
fn the_walk_stops_at_a_record_longer_than_the_window() {
    // Magic, a 4-byte header record, then an attachment whose length
    // passes the window: the walk names it (only its header is needed),
    // as it names any record the reader's reserved buffer cannot hold.
    let mut f = mcap::MAGIC.to_vec();
    f.push(0x01);
    f.extend_from_slice(&4u64.to_le_bytes());
    f.extend_from_slice(&[0; 4]);
    f.push(0x09);
    f.extend_from_slice(&(LINEAR_WINDOW + 1).to_le_bytes());
    let mut lin = linear();
    let b = Bytes::copy_from_slice(&f);
    assert!(matches!(
        next_chunk(&mut lin, 0, &b, 0, None, usize::MAX),
        Some(Walk::Record(8, 4, false, 0))
    ));
    let share = linear_buffer(LINEAR_WINDOW_BYTES);
    assert!(matches!(
        next_chunk(&mut lin, 0, &b, share, None, usize::MAX),
        Some(Walk::Record(21, n, false, 0)) if n == LINEAR_WINDOW + 1
    ));
    // Once the reader is past its first byte, the walk moves past it.
    lin.pos = 22;
    assert!(matches!(
        next_chunk(&mut lin, 0, &b, share, None, usize::MAX),
        Some(Walk::Blocked(at)) if at == 21 + 9 + LINEAR_WINDOW + 1
    ));
}

#[test]
fn the_walk_marks_the_records_the_read_copies() {
    // Magic, a short message record, then an attachment: copied records
    // are marked; an attachment the read copies stops the walk however
    // short it is, a message only when the reader's buffer cannot hold it.
    let mut f = mcap::MAGIC.to_vec();
    f.push(0x05);
    f.extend_from_slice(&4u64.to_le_bytes());
    f.extend_from_slice(&[0; 4]);
    f.push(0x09);
    f.extend_from_slice(&4u64.to_le_bytes());
    f.extend_from_slice(&[0; 4]);
    let b = Bytes::copy_from_slice(&f);
    let share = usize::MAX;
    let mut lin = linear();
    assert!(matches!(
        next_chunk(&mut lin, 0, &b, share, Some(0x09), usize::MAX),
        Some(Walk::Record(21, 4, true, 0))
    ));
    let mut lin = linear();
    assert!(matches!(
        next_chunk(&mut lin, 0, &b, share, Some(0x05), usize::MAX),
        Some(Walk::Blocked(34))
    ));
    let mut lin = linear();
    assert!(matches!(
        next_chunk(&mut lin, 0, &b, 0, Some(0x05), usize::MAX),
        Some(Walk::Record(8, 4, true, 0))
    ));
    let mut lin = linear();
    assert!(matches!(
        next_chunk(&mut lin, 0, &b, 0, Some(0x03), usize::MAX),
        Some(Walk::Record(8, 4, false, 0))
    ));
}

#[test]
fn catalog_batches_stop_at_the_row_limit() {
    use super::super::meta::{ChannelInfo, SchemaInfo};

    let mut catalog = Catalog::default();
    let total = u16::try_from(BATCH_ROWS * 2 + 5).unwrap();
    for id in 1..=total {
        catalog.channels.insert(
            id,
            ChannelInfo {
                topic: "/t".into(),
                message_encoding: "json".into(),
                schema_id: 0,
                metadata: BTreeMap::new(),
            },
        );
        catalog.schemas.insert(
            id,
            SchemaInfo {
                name: "s".into(),
                encoding: "jsonschema".into(),
                data: Bytes::from_static(b"{}"),
            },
        );
    }
    for table in [Table::Channels, Table::Schemas] {
        let (mut from, mut sizes, mut ids) = (Some(1_u32), Vec::new(), Vec::new());
        while let Some(f) = from {
            let (cols, rows, next) = catalog_columns(table, &catalog, &BTreeMap::new(), f).unwrap();
            sizes.push(rows);
            let id = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int32Type>(
                &cols[0].1,
            );
            ids.extend(id.values().iter().copied());
            from = next;
        }
        assert_eq!(sizes, [BATCH_ROWS, BATCH_ROWS, 5], "{table:?}");
        assert_eq!(ids, (1..=i32::from(total)).collect::<Vec<_>>(), "{table:?}");
    }
}

#[test]
fn a_catalog_batch_of_few_rows_stays_within_its_reservation() {
    let mut one = Catalog::default();
    one.add_schema(1, "s", "jsonschema", b"{}", true).unwrap();
    one.add_channel(mcap::records::Channel {
        id: 1,
        schema_id: 1,
        topic: "/t".into(),
        message_encoding: "json".into(),
        metadata: BTreeMap::from([("k".into(), "v".into())]),
    })
    .unwrap();
    for catalog in [Catalog::default(), one] {
        for table in [Table::Channels, Table::Schemas] {
            let (columns, ..) = catalog_columns(table, &catalog, &BTreeMap::new(), 0).unwrap();
            let held: usize = columns
                .iter()
                .map(|(_, a)| a.to_data().get_buffer_memory_size())
                .sum();
            let need = catalog_batch_need(table, &catalog, 0);
            assert!(held <= need, "{table:?}: {held} held, {need} reserved");
        }
    }
}

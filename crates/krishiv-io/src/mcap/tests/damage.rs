// SPDX-License-Identifier: Apache-2.0
//! Damaged files: truncated, with flipped bytes, or with a chunk that claims
//! to be huge. Each is a normal error, never a panic, and a huge chunk is
//! refused before anything is allocated for it.

use arrow_array::cast::AsArray;
use krishiv_common::error::{ErrorClass, KrishivError};

use super::build::{Layout, robot};
use super::{Env, rows};
use crate::io::ByteRange;
use crate::request::{ColumnPath, ScanRequest};

/// The ways a file is read: every table, and `count(*)`.
fn read_every_way(env: &Env, name: &str, bytes: Vec<u8>) -> Vec<Result<usize, KrishivError>> {
    let file = env.put(name, bytes);
    let mut out = Vec::new();
    for table in ["messages", "channels", "schemas", "attachments", "metadata"] {
        let o = env.options(&[("table", table)]);
        out.push(env.read(&file, &o).map(|b| b.num_rows()));
    }
    let o = env.options(&[]);
    let count = ScanRequest::new(env.schema(&o), Vec::new());
    out.push(env.scan(&file, &count, &o).map(|b| rows(&b)));
    let o = env.options(&[("topics", "/cam"), ("startTime", "1250")]);
    out.push(env.read(&file, &o).map(|b| b.num_rows()));
    out
}

fn samples() -> Vec<(&'static str, Vec<u8>)> {
    let conformance = std::fs::read(format!(
        "{}/TenMessages-ch-chx-mx-pad-rch-rsh-st-sum.mcap",
        super::FIXTURES
    ))
    .unwrap();
    vec![
        ("indexed zstd", robot(Layout::indexed("zstd", 10)).bytes),
        ("indexed lz4", robot(Layout::indexed("lz4", 20)).bytes),
        ("bare lz4", robot(Layout::bare("lz4", 10)).bytes),
        ("bare plain", robot(Layout::bare("", 40)).bytes),
        ("conformance", conformance),
    ]
}

/// Every cut of every sample is an error: the end magic is gone.
#[test]
fn a_truncated_file_is_an_error_at_every_length() {
    let env = Env::new();
    for (name, bytes) in samples() {
        for len in 0..bytes.len() {
            for r in read_every_way(&env, "cut.mcap", bytes[..len].to_vec()) {
                let e = r.expect_err(&format!("{name} cut at {len}"));
                assert!(
                    matches!(
                        e.error_class(),
                        ErrorClass::FailedReadFileCannotReadFileFooter
                            | ErrorClass::FailedReadFileNoHint
                    ),
                    "{name} cut at {len}: {e}"
                );
            }
        }
    }
}

/// Flips every byte of the sample `which` three ways: each read is rows or
/// a normal error, never a panic, a huge allocation or an internal error.
fn flip_every_byte(which: &str) {
    let env = Env::new();
    let Some((name, bytes)) = samples().into_iter().find(|(n, _)| *n == which) else {
        panic!("no sample {which}");
    };
    for at in 0..bytes.len() {
        for mask in [0xFF_u8, 0x01, 0x80] {
            let mut b = bytes.clone();
            b[at] ^= mask;
            for r in read_every_way(&env, "flip.mcap", b) {
                if let Err(e) = r {
                    assert!(
                        !matches!(e.error_class(), ErrorClass::InternalError),
                        "{name} flip {mask:#x} at {at}: {e}"
                    );
                }
            }
        }
    }
}

#[test]
fn flipped_bytes_in_an_indexed_zstd_file_never_panic() {
    flip_every_byte("indexed zstd");
}

#[test]
fn flipped_bytes_in_an_indexed_lz4_file_never_panic() {
    flip_every_byte("indexed lz4");
}

#[test]
fn flipped_bytes_in_a_bare_lz4_file_never_panic() {
    flip_every_byte("bare lz4");
}

#[test]
fn flipped_bytes_in_a_bare_uncompressed_file_never_panic() {
    flip_every_byte("bare plain");
}

#[test]
fn flipped_bytes_in_a_conformance_file_never_panic() {
    flip_every_byte("conformance");
}

fn set_u64(bytes: &mut [u8], at: usize, v: u64) {
    bytes[at..at + 8].copy_from_slice(&v.to_le_bytes());
}

fn messages(env: &Env, bytes: Vec<u8>, kv: &[(&str, &str)]) -> Result<usize, KrishivError> {
    let file = env.put("huge.mcap", bytes);
    env.read(&file, &env.options(kv)).map(|b| b.num_rows())
}

#[test]
fn a_chunk_claiming_a_huge_size_is_refused_before_it_is_allocated() {
    let env = Env::new();
    for codec in ["zstd", "lz4", ""] {
        let w = robot(Layout::indexed(codec, 10));
        let (record_field, index_field) = w.chunk_size_fields[1];
        let index_field = index_field.unwrap();
        for huge in [1u64 << 40, u64::MAX, 1 << 30] {
            // In the chunk index: refused when the metadata is read or the
            // unit opens, without fetching the chunk.
            let mut b = w.bytes.clone();
            set_u64(&mut b, index_field, huge);
            let e = messages(&env, b, &[]).expect_err(&format!("{codec} index {huge}"));
            assert!(
                matches!(
                    e.error_class(),
                    ErrorClass::KrishivCompressedChunkTooLarge
                        | ErrorClass::FailedReadFileCannotReadFileFooter
                        | ErrorClass::FailedReadFileNoHint
                ),
                "{codec} index {huge}: {e}"
            );
            // In the chunk record of a file read linearly: the record
            // length limit refuses it.
            let mut b = robot(Layout::bare(codec, 10)).bytes;
            let field = robot(Layout::bare(codec, 10)).chunk_size_fields[1].0;
            set_u64(&mut b, field, huge);
            let e = messages(&env, b, &[]).expect_err(&format!("{codec} record {huge}"));
            assert!(
                matches!(
                    e.error_class(),
                    ErrorClass::KrishivCompressedChunkTooLarge | ErrorClass::FailedReadFileNoHint
                ),
                "{codec} record {huge}: {e}"
            );
        }
        // The chunk record itself, in a file whose chunk index has the
        // right size: the index decides what is reserved and inflated, and
        // the record must agree with it.
        assert_eq!(messages(&env, w.bytes.clone(), &[]).unwrap(), 40, "{codec}");
        let mut b = w.bytes.clone();
        set_u64(&mut b, record_field, 1 << 40);
        let e = messages(&env, b, &[]).expect_err(&format!("{codec} record in an indexed file"));
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileNoHint,
            "{codec} record in an indexed file: {e}"
        );
    }
}

#[test]
fn a_chunk_record_must_agree_with_its_chunk_index() {
    let env = Env::new();
    for codec in ["zstd", "lz4", ""] {
        let w = robot(Layout::indexed(codec, 10));
        let (chunk, _) = w.chunks[1];
        // The records' length, after the compression string; the record's
        // own length; and its opcode. Each read with its CRC field cleared
        // and the data and index left as they are.
        let records_len = chunk + 9 + 28 + 4 + codec.len();
        let crc = w.chunk_size_fields[1].0 + 8;
        let mut cases: Vec<(&str, Vec<u8>)> = Vec::new();
        let mut b = w.bytes.clone();
        let n = u64::from_le_bytes(b[records_len..records_len + 8].try_into().unwrap());
        set_u64(&mut b, records_len, n - 1);
        cases.push(("records length", b));
        let mut b = w.bytes.clone();
        let n = u64::from_le_bytes(b[chunk + 1..chunk + 9].try_into().unwrap());
        set_u64(&mut b, chunk + 1, n + 1);
        cases.push(("record length", b));
        let mut b = w.bytes.clone();
        b[chunk] = 0x80;
        cases.push(("opcode", b));
        for (what, mut b) in cases {
            b[crc..crc + 4].fill(0);
            let e = messages(&env, b, &[]).expect_err(&format!("{codec} {what}"));
            assert_eq!(
                e.error_class(),
                ErrorClass::FailedReadFileNoHint,
                "{codec} {what}: {e}"
            );
        }
    }
}

#[test]
fn a_record_of_the_reserved_opcode_in_a_chunk_fails_the_read() {
    let env = Env::new();
    for layout in [Layout::indexed("", 10), Layout::bare("", 10)] {
        let w = robot(layout);
        let (chunk, _) = w.chunks[0];
        // The chunk's first message, behind its 49-byte header, with the
        // chunk's CRC cleared.
        let mut b = w.bytes.clone();
        assert_eq!(b[chunk + 49], 0x05);
        b[chunk + 49] = 0x00;
        let crc = w.chunk_size_fields[0].0 + 8;
        b[crc..crc + 4].fill(0);
        // The record check names the opcode (not a short message count).
        assert!(
            says(&env, &b, "a record of the reserved opcode 0x00"),
            "{layout:?}"
        );
        let e = messages(&env, b, &[]).expect_err(&format!("{layout:?}"));
        assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    }
}

#[test]
fn a_schema_name_that_is_not_utf8_in_a_chunk_fails_every_read() {
    let env = Env::new();
    for layout in [Layout::indexed("", 10), Layout::bare("", 10)] {
        let w = robot(layout);
        let (chunk, _) = w.chunks[0];
        // The chunk's first message becomes a schema record of the same
        // length whose name is not UTF-8 (schema id 9, empty encoding and
        // data), with the chunk's CRC cleared. The indexed reader skips
        // schema records in chunks, so only the record check catches it.
        let mut b = w.bytes.clone();
        let at = chunk + 49;
        assert_eq!(b[at], 0x05);
        let body =
            usize::try_from(u64::from_le_bytes(b[at + 1..at + 9].try_into().unwrap())).unwrap();
        let name = body - 14;
        let mut schema = 9_u16.to_le_bytes().to_vec();
        schema.extend_from_slice(&u32::try_from(name).unwrap().to_le_bytes());
        schema.extend(std::iter::repeat_n(0xFF, name));
        schema.extend_from_slice(&[0; 8]);
        b[at] = 0x03;
        b[at + 9..at + 9 + body].copy_from_slice(&schema);
        let crc = w.chunk_size_fields[0].0 + 8;
        b[crc..crc + 4].fill(0);
        // The record check names the field (not a short message count).
        assert!(
            says(&env, &b, "a string field that is not UTF-8"),
            "{layout:?}"
        );
        let e = messages(&env, b, &[]).expect_err(&format!("{layout:?}"));
        assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    }
}

#[test]
fn an_uncompressed_chunk_whose_sizes_disagree_fails_the_read() {
    let env = Env::new();
    let w = robot(Layout::bare("", 10));
    // The second chunk's uncompressed size, one byte off either way, with
    // its CRC cleared: refused before the reader is handed its records.
    let (size, _) = w.chunk_size_fields[1];
    let n = u64::from_le_bytes(w.bytes[size..size + 8].try_into().unwrap());
    for claim in [n - 1, n + 1] {
        let mut b = w.bytes.clone();
        set_u64(&mut b, size, claim);
        b[size + 8..size + 12].fill(0);
        assert!(says(&env, &b, "a chunk whose sizes disagree"), "{claim}");
        let e = messages(&env, b, &[]).expect_err(&format!("size {claim}"));
        assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
    }
}

#[test]
fn a_large_message_in_a_compressed_chunk_reserves_the_readers_buffer() {
    let env = Env::new();
    // One 12 MiB message in a chunk that compresses to almost nothing, read
    // linearly: the reader is fed the inflated chunk and keeps a buffer as
    // large as the message (up to twice that) after the chunk. The message
    // is large enough that this later grant, not the chunk's first one (with
    // the decompressor's scratch), is the larger.
    let mut m = super::build::robot_messages()[0].clone();
    m.data = vec![7; 12 << 20];
    let mut records = Vec::new();
    super::build::message_record(&mut records, &m);
    for codec in ["zstd", "lz4"] {
        let file = env.put(
            "one.mcap",
            super::build::bare_with_chunk(codec, &records, (1000, 1000)),
        );
        let o = env.options(&[]);
        let req = ScanRequest::all(env.schema(&o));
        let scan =
            |limit: usize| env.scan_in(&file, &req, &o, ByteRange::whole(file.size), Some(limit));
        // The chunk's first grant (two copies of it, the scratch, and room
        // for the payload copied out of it) is at most about 44 MiB; the
        // inflated copy, the reader's buffer for the message and the
        // payload's room, more than 48 MiB.
        let e = scan(46 << 20).expect_err(codec);
        assert!(out_of_memory(&e), "{codec}: {e}");
        assert_eq!(rows(&scan(56 << 20).unwrap()), 1, "{codec}");
        // A read without the payload copies none, and reserves no room.
        let topic = ScanRequest::new(env.schema(&o), vec![ColumnPath::new("topic")]);
        let b = env
            .scan_in(
                &file,
                &topic,
                &o,
                ByteRange::whole(file.size),
                Some(46 << 20),
            )
            .unwrap();
        assert_eq!(rows(&b), 1, "{codec}");
    }
}

#[test]
fn a_record_running_past_its_compressed_chunk_fails_before_it_is_buffered() {
    let env = Env::new();
    let mut records = Vec::new();
    for m in &super::build::robot_messages()[..3] {
        super::build::message_record(&mut records, m);
    }
    let good = records.clone();
    // A message header claiming 32 MiB, where 22 bytes are left.
    records.push(0x05);
    records.extend_from_slice(&(32_u64 << 20).to_le_bytes());
    records.extend_from_slice(&[0; 22]);
    for codec in ["zstd", "lz4", ""] {
        let file = env.put(
            "ok.mcap",
            super::build::bare_with_chunk(codec, &good, (1000, 1020)),
        );
        let o = env.options(&[]);
        let req = ScanRequest::all(env.schema(&o));
        let whole = ByteRange::whole(file.size);
        assert_eq!(
            rows(&env.scan_in(&file, &req, &o, whole, Some(4 << 20)).unwrap()),
            3
        );
        // In a pool far smaller than the claim: a damaged file, not a
        // refused reservation, so nothing was reserved for the claim. The
        // chunk's records are checked before the reader is handed any of
        // them: the check, not the reader, reports the damage.
        let bad = super::build::bare_with_chunk(codec, &records, (1000, 1020));
        assert!(
            says(&env, &bad, "a record past the end of its chunk"),
            "{codec}"
        );
        let file = env.put("bad.mcap", bad);
        let e = env
            .scan_in(&file, &req, &o, ByteRange::whole(file.size), Some(4 << 20))
            .expect_err(codec);
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileNoHint,
            "{codec}: {e}"
        );
    }
}

#[test]
fn the_chunk_limit_option_and_the_memory_pool_bound_a_chunk() {
    let env = Env::new();
    // One chunk of 400 messages of 4 KiB each: about 1.6 MiB inflated.
    let mut msgs = super::build::robot_messages();
    for m in &mut msgs {
        m.data = vec![m.sequence.to_le_bytes()[0]; 4096];
    }
    let mut more = Vec::new();
    for k in 0..10u32 {
        more.extend(msgs.iter().cloned().map(|mut m| {
            m.sequence += 40 * k;
            m.log_time += 400 * u64::from(k);
            m
        }));
    }
    for layout in [Layout::indexed("zstd", 400), Layout::bare("zstd", 400)] {
        let w = super::build::write(
            layout,
            super::build::ROBOT_SCHEMAS,
            super::build::ROBOT_CHANNELS,
            &more,
        );
        let file = env.put("big.mcap", w.bytes);
        assert_eq!(env.read(&file, &env.options(&[])).unwrap().num_rows(), 400);

        let small = env.options(&[("krishiv.mcap.maxChunkBytes", "1000000")]);
        let e = env.read(&file, &small).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCompressedChunkTooLarge,
            "{e}"
        );

        let o = env.options(&[]);
        let req = ScanRequest::all(env.schema(&o));
        let e = env
            .scan_in(&file, &req, &o, ByteRange::whole(file.size), Some(1 << 20))
            .expect_err("a 1 MiB pool cannot hold the chunk");
        assert!(
            std::iter::once(&e)
                .chain(e.causes())
                .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory),
            "{e}"
        );
        // The pool that holds it reads it.
        assert_eq!(
            rows(
                &env.scan_in(&file, &req, &o, ByteRange::whole(file.size), Some(64 << 20))
                    .unwrap()
            ),
            400
        );
    }
}

#[test]
fn the_indexed_readers_message_index_is_reserved() {
    let env = Env::new();
    // One uncompressed chunk of 30,000 empty messages: about 0.9 MiB of
    // records, which the indexed reader indexes at 24 bytes a message.
    let msgs: Vec<_> = (0..30_000u32)
        .map(|i| super::build::Msg {
            channel: 1,
            sequence: i,
            log_time: 1_000 + u64::from(i),
            publish_time: 1_000 + u64::from(i),
            data: Vec::new(),
        })
        .collect();
    for message_index in [true, false] {
        let layout = Layout {
            message_index,
            ..Layout::indexed("", 30_000)
        };
        let w = super::build::write(
            layout,
            super::build::ROBOT_SCHEMAS,
            super::build::ROBOT_CHANNELS,
            &msgs,
        );
        let file = env.put(&format!("tiny-{message_index}.mcap"), w.bytes);
        let o = env.options(&[]);
        let req = ScanRequest::all(env.schema(&o));
        let scan =
            |limit: usize| env.scan_in(&file, &req, &o, ByteRange::whole(file.size), Some(limit));
        if !message_index {
            // Without message indexes the chunk indexes do not show that
            // every message is in a chunk: the file is read linearly, with
            // no index of its messages (but room for what is copied out of
            // the chunk, as large as its records).
            assert_eq!(rows(&scan(4 << 20).unwrap()), 30_000);
            continue;
        }
        // The chunk, its fetch and the rows fit in about 2.1 MiB; with the
        // index (twice 30,000 entries of 24 bytes) they need about 3.6 MiB.
        let e = scan(3 << 20).expect_err("the index is reserved");
        assert!(out_of_memory(&e), "{message_index}: {e}");
        assert_eq!(rows(&scan(4 << 20).unwrap()), 30_000, "{message_index}");
    }
}

#[test]
fn the_chunk_limit_holds_the_compressed_records_of_a_linear_read() {
    let env = Env::new();
    // Three messages that do not compress: the LZ4 frame is larger than
    // the records it holds.
    let mut records = Vec::new();
    let mut x: u32 = 0x9E37_79B9;
    for m in &super::build::robot_messages()[..3] {
        let mut m = m.clone();
        m.data = (0..2000)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                x.to_le_bytes()[0]
            })
            .collect();
        super::build::message_record(&mut records, &m);
    }
    let compressed = super::build::compress("lz4", &records).len();
    assert!(compressed > records.len());
    let file = env.put(
        "incompressible.mcap",
        super::build::bare_with_chunk("lz4", &records, (1000, 1020)),
    );
    // A limit the records meet but their compressed field does not.
    let limit = records.len().to_string();
    let e = env
        .read(
            &file,
            &env.options(&[("krishiv.mcap.maxChunkBytes", &limit)]),
        )
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCompressedChunkTooLarge,
        "{e}"
    );
    // A limit the compressed field meets exactly reads.
    let limit = compressed.to_string();
    let b = env
        .read(
            &file,
            &env.options(&[("krishiv.mcap.maxChunkBytes", &limit)]),
        )
        .unwrap();
    assert_eq!(b.num_rows(), 3);
}

#[test]
fn a_chunk_whose_crc_does_not_match_fails_the_read() {
    let env = Env::new();
    for codec in ["", "zstd", "lz4"] {
        for layout in [Layout::indexed(codec, 10), Layout::bare(codec, 10)] {
            let w = robot(layout);
            // The CRC follows each chunk record's uncompressed size.
            let crc = w.chunk_size_fields[2].0 + 8;
            let mut b = w.bytes.clone();
            b[crc] ^= 0x01;
            // Checked before the reader is handed the chunk's records, in
            // every layout.
            assert!(
                says(&env, &b, "a chunk whose CRC does not match its data"),
                "{codec} {layout:?}"
            );
            let e = messages(&env, b, &[]).expect_err(&format!("{codec} {layout:?}"));
            assert_eq!(
                e.error_class(),
                ErrorClass::FailedReadFileNoHint,
                "{codec}: {e}"
            );
            // A CRC of zero is not checked.
            let mut b = w.bytes.clone();
            b[crc..crc + 4].fill(0);
            assert_eq!(messages(&env, b, &[]).unwrap(), 40, "{codec} no CRC");
        }
    }
}

#[test]
fn a_record_over_the_chunk_limit_is_refused() {
    let env = Env::new();
    let big = vec![7_u8; 4000];
    // The builder's summary lists no attachments, so the data section is
    // read: the record length limit refuses the record.
    for layout in [Layout::bare("zstd", 10), Layout::bare("", 0)] {
        let w = super::build::write_with(
            layout,
            super::build::ROBOT_SCHEMAS,
            super::build::ROBOT_CHANNELS,
            &super::build::robot_messages(),
            |out| {
                super::build::attachment_record(
                    out,
                    "big.bin",
                    "application/octet-stream",
                    5,
                    &big,
                );
            },
        );
        let file = env.put("attached.mcap", w.bytes);
        let o = env.options(&[("table", "attachments")]);
        assert_eq!(env.read(&file, &o).unwrap().num_rows(), 1);
        let o = env.options(&[
            ("table", "attachments"),
            ("krishiv.mcap.maxChunkBytes", "2000"),
        ]);
        let e = env.read(&file, &o).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCompressedChunkTooLarge,
            "{layout:?}: {e}"
        );
    }
    // A summary record over the limit: a schema of 4000 bytes.
    let schemas: &[super::build::Sch<'_>] = &[(1, "Big", "jsonschema", &[b' '; 4000])];
    let w = super::build::write(
        Layout::indexed("zstd", 10),
        schemas,
        &[(1, 1, "/big", "json", &[])],
        &super::build::robot_messages()
            .into_iter()
            .map(|mut m| {
                m.channel = 1;
                m
            })
            .collect::<Vec<_>>(),
    );
    let e = messages(&env, w.bytes, &[("krishiv.mcap.maxChunkBytes", "2000")]).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCompressedChunkTooLarge,
        "{e}"
    );
}

/// Whether `e` or one of its causes is a refused memory reservation.
/// Whether the decoder's own error reading `bytes` says `text`.
fn says(env: &Env, bytes: &[u8], text: &str) -> bool {
    let file = env.put("why.mcap", bytes.to_vec());
    env.decode_error(&file, bytes, &env.options(&[]))
        .is_some_and(|e| e.contains(text))
}

fn out_of_memory(e: &KrishivError) -> bool {
    std::iter::once(e)
        .chain(e.causes())
        .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory)
}

#[test]
fn large_records_outside_chunks_are_fed_in_pieces_and_reserved() {
    use arrow_array::{Array, BinaryArray};

    let env = Env::new();
    // Three 6 MiB schemas no channel uses and a 12 MiB attachment, outside
    // chunks, with no summary: the reader holds each record whole while it
    // reads it, and a schemas read keeps every schema.
    let big_schemas: Vec<Vec<u8>> = (0..3_u8).map(|k| vec![b'a' + k; 6 << 20]).collect();
    let mut schemas = super::build::ROBOT_SCHEMAS.to_vec();
    for (k, data) in (0_u16..).zip(&big_schemas) {
        schemas.push((10 + k, "Big", "jsonschema", data));
    }
    let big: Vec<u8> = (0..12_u32 << 20).map(|i| (i % 251) as u8).collect();
    let w = super::build::write_with(
        Layout::bare("zstd", 10),
        &schemas,
        super::build::ROBOT_CHANNELS,
        &super::build::robot_messages(),
        |out| {
            super::build::attachment_record(out, "big.bin", "application/octet-stream", 5, &big);
        },
    );
    let file = env.put("big-records.mcap", w.bytes);
    let scan = |kv: &[(&str, &str)], limit: usize| {
        let o = env.options(kv);
        let req = ScanRequest::all(env.schema(&o));
        env.scan_in(&file, &req, &o, ByteRange::whole(file.size), Some(limit))
    };

    // Messages: the schemas' data is dropped, and each large record is
    // reserved while the reader holds it.
    assert_eq!(rows(&scan(&[], 32 << 20).unwrap()), 40);
    let e = scan(&[], 8 << 20).expect_err("an 8 MiB pool cannot hold the attachment");
    assert!(out_of_memory(&e), "{e}");

    // The attachment arrives whole, over several windows.
    let batches = scan(&[("table", "attachments")], 64 << 20).unwrap();
    assert_eq!(rows(&batches), 1);
    let data = batches[0]
        .column_by_name("data")
        .and_then(|c| c.as_any().downcast_ref::<BinaryArray>())
        .unwrap();
    assert!(data.is_valid(0), "the attachment's data is NULL");
    assert_eq!(data.value(0), &big[..]);

    // The schemas table keeps all 18 MiB of schemas, and reserves them as
    // it meets them: with the window and the record being read, more than
    // 24 MiB.
    let e = scan(&[("table", "schemas")], 24 << 20).expect_err("18 MiB of schemas");
    assert!(out_of_memory(&e), "{e}");
    let batches = scan(&[("table", "schemas")], 128 << 20).unwrap();
    assert_eq!(rows(&batches), 5);
    let sizes: Vec<usize> = batches
        .iter()
        .flat_map(|b| {
            let data = b
                .column_by_name("data")
                .and_then(|c| c.as_any().downcast_ref::<BinaryArray>())
                .unwrap();
            (0..data.len())
                .map(|i| {
                    assert!(data.is_valid(i), "a schema's data is NULL");
                    data.value(i).len()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(sizes, [2, 2, 6 << 20, 6 << 20, 6 << 20]);
    // Every schema once, with its own bytes: no id missing or repeated.
    assert!(
        schema_rows(&batches) == sorted_schemas(&schemas),
        "the schemas read differ from those written"
    );
}

/// The schemas table's (id, data) rows, sorted.
fn schema_rows(batches: &[arrow_array::RecordBatch]) -> Vec<(i32, Vec<u8>)> {
    use arrow_array::{Array, BinaryArray, Int32Array};
    let mut got: Vec<(i32, Vec<u8>)> = batches
        .iter()
        .flat_map(|b| {
            let ids = b
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                .unwrap();
            let data = b
                .column_by_name("data")
                .and_then(|c| c.as_any().downcast_ref::<BinaryArray>())
                .unwrap();
            (0..b.num_rows())
                .map(|i| {
                    assert!(ids.is_valid(i) && data.is_valid(i), "a NULL schema");
                    (ids.value(i), data.value(i).to_vec())
                })
                .collect::<Vec<_>>()
        })
        .collect();
    got.sort();
    got
}

/// The (id, data) of `schemas`, sorted.
fn sorted_schemas(schemas: &[super::build::Sch<'_>]) -> Vec<(i32, Vec<u8>)> {
    let mut want: Vec<(i32, Vec<u8>)> = schemas
        .iter()
        .map(|s| (i32::from(s.0), s.3.to_vec()))
        .collect();
    want.sort();
    want
}

#[test]
fn a_record_outside_chunks_shorter_than_the_window_is_reserved() {
    let env = Env::new();
    // A 3 MiB attachment outside chunks, with no summary: fetched in one
    // window, and buffered whole by the reader, whose buffer grows to about
    // twice the record. Both are reserved.
    let big: Vec<u8> = (0..3_u32 << 20).map(|i| (i % 251) as u8).collect();
    let w = super::build::write_with(
        Layout::bare("zstd", 10),
        super::build::ROBOT_SCHEMAS,
        super::build::ROBOT_CHANNELS,
        &super::build::robot_messages(),
        |out| {
            super::build::attachment_record(out, "big.bin", "application/octet-stream", 5, &big);
        },
    );
    let file = env.put("mid.mcap", w.bytes);
    for table in ["messages", "attachments"] {
        let o = env.options(&[("table", table)]);
        let req = ScanRequest::all(env.schema(&o));
        let scan =
            |limit: usize| env.scan_in(&file, &req, &o, ByteRange::whole(file.size), Some(limit));
        // The window alone fits in about 4 MiB; with the reader's buffer it
        // needs more than 9 MiB, and an attachments read also copies the
        // attachment into its batch: more than 12 MiB.
        let (short, enough) = if table == "messages" {
            (8 << 20, 12 << 20)
        } else {
            (12 << 20, 16 << 20)
        };
        let e = scan(short).expect_err(table);
        assert!(out_of_memory(&e), "{table}: {e}");
        let batches = scan(enough).unwrap_or_else(|e| panic!("{table}: {e}"));
        if table == "messages" {
            // Every message once, in order, with its payload.
            let mut got = Vec::new();
            for b in &batches {
                let seq = super::conformance::message_rows(b).into_iter().map(|r| r.2);
                got.extend(seq.zip(super::conformance::bins(b, "payload")));
            }
            let want: Vec<(i64, Vec<u8>)> = super::build::robot_messages()
                .into_iter()
                .map(|m| (i64::from(m.sequence), m.data))
                .collect();
            assert!(got == want, "the messages read differ from those written");
        } else {
            // The one attachment, whole.
            let got: Vec<Vec<u8>> = batches
                .iter()
                .flat_map(|b| super::conformance::bins(b, "data"))
                .collect();
            assert!(got == [big.clone()], "the attachment read differs");
        }
    }
}

#[test]
fn a_chunk_exactly_at_the_limit_reads() {
    let env = Env::new();
    // The limit is on a chunk's records: its record header and compression
    // name come on top, and every read takes a chunk exactly at the limit.
    for codec in ["", "zstd", "lz4"] {
        for layout in [Layout::indexed(codec, 10), Layout::bare(codec, 10)] {
            let w = robot(layout);
            let most = w
                .chunk_size_fields
                .iter()
                .map(|(at, _)| u64::from_le_bytes(w.bytes[*at..*at + 8].try_into().unwrap()))
                .max()
                .unwrap();
            let at = most.to_string();
            let o = [("krishiv.mcap.maxChunkBytes", at.as_str())];
            assert_eq!(
                messages(&env, w.bytes.clone(), &o).unwrap(),
                40,
                "{codec} {layout:?}"
            );
            let under = (most - 1).to_string();
            let e = messages(&env, w.bytes, &[("krishiv.mcap.maxChunkBytes", &under)])
                .expect_err(codec);
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivCompressedChunkTooLarge,
                "{codec} {layout:?}: {e}"
            );
        }
    }
}

#[test]
fn a_chunk_index_whose_message_indexes_pass_the_end_of_the_file_fails() {
    let env = Env::new();
    for codec in ["", "zstd", "lz4"] {
        let w = robot(Layout::indexed(codec, 10));
        // The chunk index's message_index_length sits before its compression
        // string and its two sizes.
        let at = w.chunk_size_fields[1].1.unwrap() - 8 - codec.len() - 4 - 8;
        let n = u64::from_le_bytes(w.bytes[at..at + 8].try_into().unwrap());
        // The message index records of two channels, five messages each.
        assert_eq!(n, 2 * (15 + 5 * 16), "{codec}");
        // Whole entries still, so the length alone would count the rows.
        let mut b = w.bytes.clone();
        let past = n + 16 * b.len() as u64;
        set_u64(&mut b, at, past);
        let e = messages(&env, b, &[]).expect_err(codec);
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileCannotReadFileFooter,
            "{codec}: {e}"
        );
    }
}

#[test]
fn the_summarys_records_are_reserved_as_they_are_read() {
    let env = Env::new();
    // Eight 1 MiB schemas no channel uses, listed in the summary: the
    // summary reader keeps them all, and the catalog copies them.
    let big_schemas: Vec<Vec<u8>> = (0..8_u8).map(|k| vec![b'a' + k; 1 << 20]).collect();
    let mut schemas = super::build::ROBOT_SCHEMAS.to_vec();
    for (k, data) in (0_u16..).zip(&big_schemas) {
        schemas.push((10 + k, "Big", "jsonschema", data));
    }
    let w = super::build::write(
        Layout::indexed("zstd", 10),
        &schemas,
        super::build::ROBOT_CHANNELS,
        &super::build::robot_messages(),
    );
    let file = env.put("big-summary.mcap", w.bytes.clone());
    let o = env.options(&[("table", "schemas")]);
    let meta = |limit: usize| {
        use crate::format::FileFormat;
        use crate::{McapFormat, MetadataNeeds};
        use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        });
        let io = env.io.clone().with_memory(pool.child("q", None));
        env.rt
            .block_on(McapFormat.read_metadata(&io, &file, MetadataNeeds::default(), &o))
            .map_err(|e| e.into_error("big-summary.mcap"))
    };
    // A window and a record fit in a few MiB; 8 MiB of schemas, twice,
    // do not fit in 12 MiB.
    let e = meta(12 << 20).expect_err("the summary is reserved");
    assert!(out_of_memory(&e), "{e}");
    // In 64 MiB the metadata keeps every schema: the schemas table read
    // through it has each one's id and bytes.
    let m = meta(64 << 20).unwrap();
    let req = ScanRequest::all(env.schema(&o));
    let batches = env.read_through(m, &file, &w.bytes, &req, &o);
    assert!(
        schema_rows(&batches) == sorted_schemas(&schemas),
        "the schemas kept differ from those written"
    );
}

#[test]
fn a_compressed_chunk_ending_just_before_a_window_end_reads() {
    // A linear read inflates a compressed chunk and copies the rest of the
    // window out of it. When that copy is shorter than the next record's
    // header, the window is fetched again from the header; it is not taken
    // for a header longer than the read window.
    let env = Env::new();
    let msgs = super::build::robot_messages();
    let mut records = Vec::new();
    for m in &msgs[..3] {
        super::build::message_record(&mut records, m);
    }
    let mut after = Vec::new();
    super::build::message_record(&mut after, &msgs[3]);
    // The data end record, the footer and the closing magic.
    const TAIL: usize = 13 + 29 + 8;
    const WINDOW: usize = 4 << 20;
    let pad = |len: usize| {
        let mut out = Vec::new();
        super::build::attachment_record(&mut out, "pad", "", 0, &vec![0; len]);
        out
    };
    for codec in ["zstd", "lz4"] {
        let file_with = |len: usize, after: &[u8]| {
            super::build::bare_around_chunk(codec, &records, (1000, 1020), &pad(len), after)
        };
        let end = file_with(0, &[]).len() - TAIL;
        // The first window starts at the file's start or after its magic;
        // the chunk ends 1 to 16 bytes before the window's end.
        for gap in 1..=16 {
            let bytes = file_with(WINDOW - gap - end, &after);
            let file = env.put("near.mcap", bytes);
            let o = env.options(&[]);
            let got = env.scan(&file, &ScanRequest::all(env.schema(&o)), &o);
            let got = got.unwrap_or_else(|e| panic!("{codec}, {gap} bytes: {e}"));
            assert_eq!(rows(&got), 4, "{codec}, {gap} bytes");
            // The three messages of the chunk and the one after it, each
            // once, in order, with its own payload.
            let mut seen = Vec::new();
            for b in &got {
                let seq = super::conformance::message_rows(b).into_iter().map(|r| r.2);
                seen.extend(seq.zip(super::conformance::bins(b, "payload")));
            }
            let want: Vec<(i64, Vec<u8>)> = msgs[..4]
                .iter()
                .map(|m| (i64::from(m.sequence), m.data.clone()))
                .collect();
            assert!(seen == want, "{codec}, {gap} bytes: the messages differ");
        }
    }
}

#[test]
fn a_chunk_index_too_large_for_memory_is_read_linearly() {
    let env = Env::new();
    // 20,000 one-message chunks: the units built from their chunk index
    // take about 14 MiB beyond the summary. In 8 MiB they do not fit, so the
    // metadata is kept without them and the file is read linearly; in
    // 64 MiB it is read chunk by chunk.
    let msgs: Vec<super::build::Msg> = (0..20_000u32)
        .map(|i| super::build::Msg {
            channel: if i % 2 == 0 { 1 } else { 2 },
            sequence: i,
            log_time: 1000 + u64::from(i),
            publish_time: 1000 + u64::from(i),
            data: vec![1],
        })
        .collect();
    let w = super::build::write(
        Layout::indexed("", 1),
        super::build::ROBOT_SCHEMAS,
        super::build::ROBOT_CHANNELS,
        &msgs,
    );
    let file = env.put("many-chunks.mcap", w.bytes.clone());
    let o = env.options(&[]);
    let meta = |limit: usize| {
        use crate::format::FileFormat;
        use crate::{McapFormat, MetadataNeeds};
        use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        });
        let io = env.io.clone().with_memory(pool.child("q", None));
        env.rt
            .block_on(McapFormat.read_metadata(&io, &file, MetadataNeeds::default(), &o))
            .unwrap_or_else(|e| panic!("{limit}: {}", e.into_error("many-chunks.mcap")))
    };
    let low = meta(8 << 20);
    assert_eq!(low.unit_count(), None);
    assert_eq!(meta(64 << 20).unit_count(), Some(20_000));
    // The metadata kept in 8 MiB reads every message, linearly.
    let req = ScanRequest::all(env.schema(&o));
    let got = env.read_through(low, &file, &w.bytes, &req, &o);
    let mut seqs: Vec<i64> = got
        .iter()
        .flat_map(super::conformance::message_rows)
        .map(|r| r.2)
        .collect();
    seqs.sort_unstable();
    assert_eq!(seqs, (0..20_000).collect::<Vec<i64>>());
}

#[test]
fn a_typed_read_lists_missing_channels_without_reading_the_summary_twice() {
    let env = Env::new();
    // Eight 1 MiB schemas in the summary, which leaves out the /imu channel
    // its statistics count (the data section has it): a typed read of /imu
    // lists the channels with a linear read of the file, while the summary
    // (16 MiB reserved: the records and the catalog copied from them) is
    // held. That read keeps the schemas it meets and a window, but not the
    // summary a second time, so 32 MiB is enough.
    let big_schemas: Vec<Vec<u8>> = (0..8_u8).map(|_| vec![b' '; 1 << 20]).collect();
    let mut schemas = super::build::ROBOT_SCHEMAS.to_vec();
    for (k, data) in (0_u16..).zip(&big_schemas) {
        schemas.push((10 + k, "Big", "jsonschema", data));
    }
    let w = super::build::write(
        Layout::indexed("zstd", 10),
        &schemas,
        super::build::ROBOT_CHANNELS,
        &super::build::robot_messages(),
    );
    let mut b = w.bytes.clone();
    // The summary's first channel record is /imu's (id 1): cut it out. The
    // records after it in the summary move; nothing points into it.
    let mut at = w.summary_start.unwrap();
    while b[at] != 0x04 {
        let len = u64::from_le_bytes(b[at + 1..at + 9].try_into().unwrap());
        at += 9 + usize::try_from(len).unwrap();
    }
    assert_eq!(u16::from_le_bytes([b[at + 9], b[at + 10]]), 1);
    let len = usize::try_from(u64::from_le_bytes(b[at + 1..at + 9].try_into().unwrap())).unwrap();
    b.drain(at..at + 9 + len);
    let file = env.put("incomplete-summary.mcap", b);
    let o = env.options(&[
        ("decode", "typed"),
        ("topics", "/imu"),
        ("messageSchema", "i BIGINT"),
    ]);
    let meta = |limit: usize| {
        use crate::format::FileFormat;
        use crate::{McapFormat, MetadataNeeds};
        use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        });
        let io = env.io.clone().with_memory(pool.child("q", None));
        env.rt
            .block_on(McapFormat.read_metadata(&io, &file, MetadataNeeds::default(), &o))
            .map(|m| m.schema())
            .map_err(|e| e.into_error("incomplete-summary.mcap"))
    };
    let e = meta(16 << 20).expect_err("the summary alone takes 16 MiB");
    assert!(out_of_memory(&e), "{e}");
    let schema = meta(32 << 20).unwrap();
    // /imu's messages typed by the schema given for them.
    let message = schema.field_with_name("message").unwrap();
    let arrow_schema::DataType::Struct(fields) = message.data_type() else {
        panic!("{schema}");
    };
    assert_eq!(fields.len(), 1, "{schema}");
    assert_eq!(fields[0].name(), "i");
    assert_eq!(fields[0].data_type(), &arrow_schema::DataType::Int64);
}

#[test]
fn a_summary_that_cannot_be_listed_releases_its_memory_before_the_channel_scan() {
    let env = Env::new();
    // Eight 1 MiB schemas, then a summary that leaves out the schema of
    // /imu's channel: the `mcap` crate cannot list it, so the file is read
    // as if it had no summary. The 16 MiB the summary took as it was read
    // (its records and the catalog copied from them) are released before
    // the typed read lists the channels with a linear read, which needs
    // about 9 MiB.
    let big_schemas: Vec<Vec<u8>> = (0..8_u8).map(|_| vec![b' '; 1 << 20]).collect();
    let mut schemas = super::build::ROBOT_SCHEMAS.to_vec();
    for (k, data) in (0_u16..).zip(&big_schemas) {
        schemas.push((10 + k, "Big", "jsonschema", data));
    }
    let w = super::build::write(
        Layout::indexed("zstd", 10),
        &schemas,
        super::build::ROBOT_CHANNELS,
        &super::build::robot_messages(),
    );
    let mut b = w.bytes.clone();
    // The summary's first schema record is /imu's (id 1): cut it out.
    let mut at = w.summary_start.unwrap();
    while b[at] != 0x03 {
        let len = u64::from_le_bytes(b[at + 1..at + 9].try_into().unwrap());
        at += 9 + usize::try_from(len).unwrap();
    }
    assert_eq!(u16::from_le_bytes([b[at + 9], b[at + 10]]), 1);
    let len = usize::try_from(u64::from_le_bytes(b[at + 1..at + 9].try_into().unwrap())).unwrap();
    b.drain(at..at + 9 + len);
    let file = env.put("unlisted-summary.mcap", b);
    let o = env.options(&[
        ("decode", "typed"),
        ("topics", "/imu"),
        ("messageSchema", "i BIGINT"),
    ]);
    let meta = |limit: usize| {
        use crate::format::FileFormat;
        use crate::{McapFormat, MetadataNeeds};
        use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        });
        let io = env.io.clone().with_memory(pool.child("q", None));
        env.rt
            .block_on(McapFormat.read_metadata(&io, &file, MetadataNeeds::default(), &o))
            .map(|m| m.schema())
            .map_err(|e| e.into_error("unlisted-summary.mcap"))
    };
    let e = meta(4 << 20).expect_err("the channel scan holds 8 MiB of schemas");
    assert!(out_of_memory(&e), "{e}");
    let schema = meta(20 << 20).unwrap();
    let message = schema.field_with_name("message").unwrap();
    let arrow_schema::DataType::Struct(fields) = message.data_type() else {
        panic!("{schema}");
    };
    assert_eq!(fields.len(), 1, "{schema}");
    assert_eq!(fields[0].name(), "i");
    assert_eq!(fields[0].data_type(), &arrow_schema::DataType::Int64);
}

#[test]
fn a_data_end_record_longer_than_its_crc_fails_a_linear_read() {
    let env = Env::new();
    // The spec says Data End is never extended: one more byte in it, and
    // its length to match, is a damaged file (the footer is read from the
    // end, so it still points nowhere).
    let w = robot(Layout::bare("zstd", 10));
    let at = w.bytes.len() - 8 - 29 - 13;
    assert_eq!(w.bytes[at], 0x0F);
    assert_eq!(w.bytes[at + 1..at + 9], 4_u64.to_le_bytes());
    assert_eq!(messages(&env, w.bytes.clone(), &[]).unwrap(), 40);
    let mut b = w.bytes;
    b[at + 1..at + 9].copy_from_slice(&5_u64.to_le_bytes());
    b.insert(at + 13, 0);
    assert!(says(&env, &b, "a data end record longer than its fields"));
    let e = messages(&env, b, &[]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
}

#[test]
fn a_time_past_2262_is_unsupported_not_corrupt() {
    let env = Env::new();
    // MCAP times are unsigned; the reader's columns are signed. A message
    // and an attachment at 2^63 ns are valid records this preview cannot
    // return: the read says so, and does not call the file damaged.
    let late = 1_u64 << 63;
    let mut msgs = super::build::robot_messages();
    msgs[39].log_time = late;
    // The indexed file's summary lists no attachment (its statistics count
    // none), so only the bare file's attachment is read.
    let tables: [(Layout, &[&str]); 2] = [
        (Layout::indexed("zstd", 10), &["messages"]),
        (Layout::bare("", 10), &["messages", "attachments"]),
    ];
    for (layout, tables) in tables {
        let w = super::build::write_with(
            layout,
            super::build::ROBOT_SCHEMAS,
            super::build::ROBOT_CHANNELS,
            &msgs,
            |out| super::build::attachment_record(out, "late.bin", "x", late, b"x"),
        );
        let file = env.put("late.mcap", w.bytes);
        for table in tables {
            let o = env.options(&[("table", *table)]);
            let e = env.read(&file, &o).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivUnsupportedFeature,
                "{layout:?} {table}: {e}"
            );
        }
    }
}

#[test]
fn a_channel_or_schema_defined_twice_must_be_defined_alike() {
    let env = Env::new();
    // The data section repeats the robot's /imu channel (id 1) or Imu
    // schema (id 1) ahead of its chunk: an identical repeat is read, a
    // repeat that changes any field is refused, whether or not the read
    // keeps the schema's data.
    let mut records = Vec::new();
    for m in &super::build::robot_messages()[..4] {
        super::build::message_record(&mut records, m);
    }
    let file_with = |before: &dyn Fn(&mut Vec<u8>)| {
        let mut b = Vec::new();
        before(&mut b);
        super::build::bare_around_chunk("", &records, (1000, 1030), &b, &[])
    };
    let channel =
        |c: super::build::Chan| move |out: &mut Vec<u8>| super::build::channel_record(out, &c);
    let schema = |s: super::build::Sch<'static>| {
        move |out: &mut Vec<u8>| super::build::schema_record(out, &s)
    };
    type Record = Box<dyn Fn(&mut Vec<u8>)>;
    let imu = super::build::ROBOT_CHANNELS[0];
    let same: Vec<Record> = vec![
        Box::new(channel(imu)),
        Box::new(schema(super::build::ROBOT_SCHEMAS[0])),
    ];
    let differ: Vec<(&str, Record)> = vec![
        (
            "channel 1",
            Box::new(channel((1, 1, "/other", "json", &[("rate", "100")]))),
        ),
        (
            "channel 1",
            Box::new(channel((1, 1, "/imu", "cbor", &[("rate", "100")]))),
        ),
        (
            "channel 1",
            Box::new(channel((1, 2, "/imu", "json", &[("rate", "100")]))),
        ),
        (
            "channel 1",
            Box::new(channel((1, 1, "/imu", "json", &[("rate", "50")]))),
        ),
        (
            "schema 1",
            Box::new(schema((1, "Other", "jsonschema", b"{}"))),
        ),
        ("schema 1", Box::new(schema((1, "Imu", "protobuf", b"{}")))),
        (
            "schema 1",
            Box::new(schema((1, "Imu", "jsonschema", b"{ }"))),
        ),
    ];
    // What the file holds: the robot's two schemas, each once, and the four
    // messages of its chunk.
    let want_messages: Vec<(i64, Vec<u8>)> = super::build::robot_messages()[..4]
        .iter()
        .map(|m| (i64::from(m.sequence), m.data.clone()))
        .collect();
    for (k, before) in same.iter().enumerate() {
        let file = env.put("same.mcap", file_with(before.as_ref()));
        let read = |table: &str| {
            env.read(&file, &env.options(&[("table", table)]))
                .unwrap_or_else(|e| panic!("{k} {table}: {e}"))
        };
        assert_eq!(
            schema_rows(&[read("schemas")]),
            sorted_schemas(super::build::ROBOT_SCHEMAS),
            "{k}"
        );
        let messages = read("messages");
        let sequence = messages
            .column_by_name("sequence")
            .unwrap()
            .as_primitive::<arrow_array::types::Int64Type>();
        let payload = messages
            .column_by_name("payload")
            .unwrap()
            .as_binary::<i32>();
        let nulls =
            arrow_array::Array::null_count(sequence) + arrow_array::Array::null_count(payload);
        assert_eq!(nulls, 0, "{k}");
        let got: Vec<(i64, Vec<u8>)> = (0..messages.num_rows())
            .map(|i| (sequence.value(i), payload.value(i).to_vec()))
            .collect();
        assert_eq!(got, want_messages, "{k}");
    }
    for (k, (what, before)) in differ.iter().enumerate() {
        let bytes = file_with(before.as_ref());
        let file = env.put("differ.mcap", bytes.clone());
        for table in ["messages", "schemas"] {
            let o = env.options(&[("table", table)]);
            let e = env.read(&file, &o).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::FailedReadFileNoHint,
                "{k} {table}: {e}"
            );
            let why = env.decode_error(&file, &bytes, &o).unwrap();
            assert!(
                why.contains(&format!("{what} defined twice")),
                "{k} {table}: {why}"
            );
        }
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Damaged files: truncated, with flipped bytes, or with a chunk that claims
//! to be huge. Each is a normal error, never a panic, and a huge chunk is
//! refused before anything is allocated for it.

use krishiv_common::error::{ErrorClass, KrishivError};

use super::build::{Layout, robot};
use super::{Env, rows};
use crate::io::ByteRange;
use crate::request::ScanRequest;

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
        // right size: the index decides what is reserved and inflated, so
        // the read either refuses the record or reads the messages.
        let mut b = w.bytes.clone();
        set_u64(&mut b, record_field, 1 << 40);
        if let Ok(n) = messages(&env, b, &[]) {
            assert_eq!(n, 40, "{codec} record in an indexed file");
        }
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

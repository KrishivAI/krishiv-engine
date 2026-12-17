// SPDX-License-Identifier: Apache-2.0
//! What a read asks to reserve before it holds memory: an attachment's copy
//! into its batch, the bytes after a chunk's records, a grant the driver has
//! not yet made, and the scratch that checks a chunk's Channel records. And
//! the summary's own checks: its CRC and the footer's length.

use std::cell::RefCell;

use krishiv_common::error::ErrorClass;

use super::build::{self, Chan, Layout, Msg, robot};
use super::{Env, rows};
use crate::request::{ColumnPath, ScanRequest};

/// One message of `len` bytes on `/imu`.
fn one_message(len: usize) -> Vec<Msg> {
    vec![Msg {
        channel: 1,
        sequence: 0,
        log_time: 1000,
        publish_time: 1000,
        data: (0..len).map(|i| (i % 251).to_le_bytes()[0]).collect(),
    }]
}

#[test]
fn an_attachment_is_reserved_before_it_is_copied_and_starts_a_batch() {
    let env = Env::new();
    // A small attachment, then one larger than a batch's byte budget: the
    // large one is announced before it is copied, and goes in a batch of
    // its own.
    let big: Vec<u8> = (0..33_u32 << 20).map(|i| (i % 251) as u8).collect();
    for summary in [false, true] {
        let at = RefCell::new(Vec::new());
        let layout = if summary {
            Layout::indexed("", 10)
        } else {
            Layout::bare("", 10)
        };
        let w = build::write_side(
            layout,
            build::ROBOT_SCHEMAS,
            build::ROBOT_CHANNELS,
            &build::robot_messages(),
            |out| {
                let mut at = at.borrow_mut();
                for (name, data) in [("small.bin", &b"tiny"[..]), ("big.bin", &big[..])] {
                    let start = out.len();
                    build::attachment_record(out, name, "application/octet-stream", 5, data);
                    at.push((start as u64, (out.len() - start) as u64, data.len() as u64));
                }
            },
            (2, 0),
            |out| {
                for ((offset, len, data), name) in at.borrow().iter().zip(["small.bin", "big.bin"])
                {
                    build::attachment_index(
                        out,
                        (*offset, *len),
                        name,
                        "application/octet-stream",
                        *data,
                    );
                }
            },
        );
        let file = env.put(&format!("big-attachment-{summary}.mcap"), w.bytes.clone());
        let o = env.options(&[("table", "attachments")]);
        let req = ScanRequest::all(env.schema(&o));
        let (asks, batches) = env.asks_held(&file, &w.bytes, &req, &o, 0);
        assert_eq!(batches, [1, 1], "{summary}");
        let most = asks.iter().map(|(a, _)| *a).max().unwrap_or(0);
        assert!(most >= big.len(), "{summary}: {asks:?}");
        // When the copy is asked for, it has not been made: the rows being
        // built hold less than the attachment.
        for (asked, held) in &asks {
            if *asked >= big.len() {
                assert!(*held < big.len(), "{summary}: {asks:?}");
            }
        }
    }
}

#[test]
fn the_payloads_left_in_a_chunk_after_a_batch_closes_are_announced() {
    let env = Env::new();
    // One chunk of forty 1 MiB messages, with a summary: a batch closes at
    // 32 MiB of payloads, inside the chunk, and the next copies the rest of
    // its payloads out of the reader. Room for those copies is announced
    // with the chunk, before any is made: when the first batch is returned,
    // a read of the payloads holds that much more than one without them.
    let msgs: Vec<Msg> = (0..40_u32)
        .map(|i| Msg {
            channel: 1,
            sequence: i,
            log_time: 1000 + u64::from(i),
            publish_time: 1000 + u64::from(i),
            data: vec![7; 1 << 20],
        })
        .collect();
    let w = build::write(
        Layout::indexed("zstd", 40),
        build::ROBOT_SCHEMAS,
        build::ROBOT_CHANNELS,
        &msgs,
    );
    let file = env.put("big-payloads.mcap", w.bytes.clone());
    let o = env.options(&[]);
    let all = ScanRequest::all(env.schema(&o));
    let times = ScanRequest::new(env.schema(&o), vec![ColumnPath::new("log_time")]);
    let with = env.holds_at_batches(&file, &w.bytes, &all, &o);
    let without = env.holds_at_batches(&file, &w.bytes, &times, &o);
    let rows: Vec<usize> = with.iter().map(|(_, r)| *r).collect();
    assert_eq!(rows.iter().sum::<usize>(), 40, "{with:?}");
    let left = (40 - rows[0]) << 20;
    assert!(left > 0, "{with:?}");
    assert!(
        with[0].0 >= without[0].0 + left,
        "{left} bytes of payloads to copy: {with:?} {without:?}"
    );
}

#[test]
fn the_bytes_after_a_plain_chunks_records_are_reserved() {
    let env = Env::new();
    // A plain chunk with 1 MiB after its records: the linear reader buffers
    // them whole, in a buffer that grows to twice what it holds.
    let pad = 1 << 20;
    for layout in [Layout::bare("", 10), Layout::indexed("", 10)] {
        let layout = Layout {
            chunk_padding: pad,
            ..layout
        };
        let w = robot(layout);
        let file = env.put(&format!("padded-{}.mcap", layout.summary), w.bytes.clone());
        let o = env.options(&[]);
        let req = ScanRequest::all(env.schema(&o));
        let (asks, batches) = env.asks(&file, &w.bytes, &req, &o, 0);
        assert_eq!(batches.iter().sum::<usize>(), 40, "{layout:?}");
        if !layout.summary {
            let most = asks.iter().copied().max().unwrap_or(0);
            assert!(most >= 2 * pad, "{asks:?}");
        }
    }
}

#[test]
fn the_padding_of_a_plain_chunk_is_held_to_the_memory_pool() {
    use crate::io::ByteRange;

    let env = Env::new();
    // A plain chunk with 8 MiB after its records and no summary: the linear
    // reader buffers the padding whole. A pool that holds the fetched chunk
    // record (the window) but not the reader's copy of the padding refuses
    // the read; one that holds both reads it.
    let pad = 8 << 20;
    let w = robot(Layout {
        chunk_padding: pad,
        ..Layout::bare("", 10)
    });
    let file = env.put("padded-pool.mcap", w.bytes);
    let o = env.options(&[]);
    let req = ScanRequest::all(env.schema(&o));
    let scan =
        |limit: usize| env.scan_in(&file, &req, &o, ByteRange::whole(file.size), Some(limit));
    // 16 MiB holds the window (a read that leaves the padding unreserved
    // gets through in 13 MiB); the reader's buffer then grows to about
    // twice the padding.
    let e = scan(2 * pad).expect_err("the window, but not the reader's copy");
    assert!(
        std::iter::once(&e)
            .chain(e.causes())
            .any(|c| c.error_class() == ErrorClass::UnableToAcquireMemory),
        "{e}"
    );
    assert_eq!(rows(&scan(6 * pad).unwrap()), 40);
}

#[test]
fn an_ask_the_driver_has_not_granted_is_made_again() {
    let env = Env::new();
    // One 1 MiB message outside chunks, with no summary. A driver that
    // steps the decoder again without granting its ask is asked the same
    // again: the reader's buffer is not grown on the strength of an ask.
    let layout = Layout {
        per_chunk: 0,
        ..Layout::bare("", 0)
    };
    let w = build::write(
        layout,
        build::ROBOT_SCHEMAS,
        build::ROBOT_CHANNELS,
        &one_message(1 << 20),
    );
    let file = env.put("one-big-message.mcap", w.bytes.clone());
    let o = env.options(&[]);
    let req = ScanRequest::all(env.schema(&o));
    let (granted, rows_granted) = env.asks(&file, &w.bytes, &req, &o, 0);
    let (ignored, rows_ignored) = env.asks(&file, &w.bytes, &req, &o, 1);
    assert_eq!(rows_granted, [1]);
    assert_eq!(rows_ignored, [1]);
    assert!(
        granted.iter().copied().max().unwrap_or(0) >= 2 << 20,
        "{granted:?}"
    );
    assert_eq!(ignored.len(), granted.len() + 1, "{ignored:?} {granted:?}");
    assert_eq!(ignored[0], ignored[1], "{ignored:?}");
    assert_eq!(ignored[1..], granted[..], "{ignored:?} {granted:?}");
}

/// Eighteen keys in descending order: distinct, but not sorted, so their
/// check takes scratch memory.
const UNSORTED: &[(&str, &str)] = &[
    ("r", "v"),
    ("q", "v"),
    ("p", "v"),
    ("o", "v"),
    ("n", "v"),
    ("m", "v"),
    ("l", "v"),
    ("k", "v"),
    ("j", "v"),
    ("i", "v"),
    ("h", "v"),
    ("g", "v"),
    ("f", "v"),
    ("e", "v"),
    ("d", "v"),
    ("c", "v"),
    ("b", "v"),
    ("a", "v"),
];

/// [`UNSORTED`] with its last key the same as its first.
const REPEATED: &[(&str, &str)] = &[
    ("r", "v"),
    ("q", "v"),
    ("p", "v"),
    ("o", "v"),
    ("n", "v"),
    ("m", "v"),
    ("l", "v"),
    ("k", "v"),
    ("j", "v"),
    ("i", "v"),
    ("h", "v"),
    ("g", "v"),
    ("f", "v"),
    ("e", "v"),
    ("d", "v"),
    ("c", "v"),
    ("b", "v"),
    ("r", "v"),
];

/// [`UNSORTED`]'s keys in ascending order: their check takes no scratch.
const SORTED: &[(&str, &str)] = &[
    ("a", "v"),
    ("b", "v"),
    ("c", "v"),
    ("d", "v"),
    ("e", "v"),
    ("f", "v"),
    ("g", "v"),
    ("h", "v"),
    ("i", "v"),
    ("j", "v"),
    ("k", "v"),
    ("l", "v"),
    ("m", "v"),
    ("n", "v"),
    ("o", "v"),
    ("p", "v"),
    ("q", "v"),
    ("r", "v"),
];

const UNSORTED_CHANNEL: &[Chan] = &[(7, 0, "/extra", "raw", UNSORTED)];
const SORTED_CHANNEL: &[Chan] = &[(7, 0, "/extra", "raw", SORTED)];
const REPEATED_CHANNEL: &[Chan] = &[(7, 0, "/extra", "raw", REPEATED)];
const SMALL_REPEATED_CHANNEL: &[Chan] =
    &[(7, 0, "/extra", "raw", &[("a", "1"), ("b", "2"), ("a", "3")])];

#[test]
fn a_chunks_channel_that_repeats_a_key_fails_every_reader() {
    let env = Env::new();
    for codec in ["", "zstd"] {
        for base in [Layout::indexed(codec, 10), Layout::bare(codec, 10)] {
            // A channel declared in every chunk (and listed in the
            // summary): the indexed reader skips the chunks' copies, so
            // their keys are checked before.
            let ok = robot(Layout {
                chunk_channels: UNSORTED_CHANNEL,
                ..base
            });
            let file = env.put("unsorted-keys.mcap", ok.bytes);
            let o = env.options(&[]);
            let read = env.scan(&file, &ScanRequest::all(env.schema(&o)), &o);
            assert_eq!(rows(&read.unwrap()), 40, "{base:?}");
            for channels in [REPEATED_CHANNEL, SMALL_REPEATED_CHANNEL] {
                // The summary lists the channel with keys that are fine;
                // the chunks' copies repeat one.
                let bad = robot(Layout {
                    chunk_channels: channels,
                    summary_chunk_channels: Some(UNSORTED_CHANNEL),
                    ..base
                });
                let file = env.put("repeated-key.mcap", bad.bytes);
                let e = env
                    .scan(&file, &ScanRequest::all(env.schema(&o)), &o)
                    .expect_err(&format!("{base:?}"));
                assert_eq!(e.error_class(), ErrorClass::FailedReadFileNoHint, "{e}");
            }
        }
    }
}

#[test]
fn the_scratch_for_a_chunks_channel_keys_is_reserved_before_the_check() {
    let env = Env::new();
    // The chunk's channel takes scratch to check when its keys are out of
    // order: the read asks for it after it first inflates the chunk, then
    // reads the chunk again. The same channel with its keys in order, and
    // no channel in the chunk, take no such ask.
    let none = robot(Layout::indexed("zstd", 40));
    let sorted = robot(Layout {
        chunk_channels: SORTED_CHANNEL,
        ..Layout::indexed("zstd", 40)
    });
    let unsorted = robot(Layout {
        chunk_channels: UNSORTED_CHANNEL,
        ..Layout::indexed("zstd", 40)
    });
    let o = env.options(&[]);
    let req = ScanRequest::all(env.schema(&o));
    let a = env.put("none.mcap", none.bytes.clone());
    let s = env.put("sorted.mcap", sorted.bytes.clone());
    let b = env.put("unsorted.mcap", unsorted.bytes.clone());
    let (plain, rows_plain) = env.asks(&a, &none.bytes, &req, &o, 0);
    let (in_order, rows_in_order) = env.asks(&s, &sorted.bytes, &req, &o, 0);
    let (checked, rows_checked) = env.asks(&b, &unsorted.bytes, &req, &o, 0);
    assert_eq!(rows_plain, [40]);
    assert_eq!(rows_in_order, [40]);
    assert_eq!(rows_checked, [40]);
    assert_eq!(in_order.len(), plain.len(), "{in_order:?} {plain:?}");
    assert_eq!(
        checked.len(),
        in_order.len() + 1,
        "{checked:?} {in_order:?}"
    );
}

#[test]
fn the_scratch_check_of_a_chunks_channel_waits_for_its_grant() {
    use crate::format::{FileFormat, Step};
    use crate::io::ByteRange;

    let env = Env::new();
    // The chunk's copy of the channel repeats a key (the summary's does
    // not): the check that finds it takes scratch, so it fails only once
    // that scratch is granted. A decoder that checked before its grant
    // would fail while its ask was still withheld.
    let bad = robot(Layout {
        chunk_channels: REPEATED_CHANNEL,
        summary_chunk_channels: Some(UNSORTED_CHANNEL),
        ..Layout::indexed("zstd", 40)
    });
    let file = env.put("repeated-key.mcap", bad.bytes.clone());
    let o = env.options(&[]);
    let req = ScanRequest::all(env.schema(&o));
    // Each step until the read fails: `Some(true)` for an ask to reserve,
    // `Some(false)` for one for bytes. At the ask numbered `hold`, the
    // decoder is stepped `times` more without a grant first, and each of
    // those steps is returned too.
    let run = |hold: usize, times: usize| {
        env.rt.block_on(async {
            let m = env
                .io
                .read_metadata(
                    &crate::McapFormat,
                    &file,
                    crate::MetadataNeeds::default(),
                    &o,
                )
                .await
                .unwrap();
            let units = crate::McapFormat
                .plan_units(m.as_ref(), &ByteRange::whole(file.size), &req)
                .unwrap();
            let mut d = crate::McapFormat
                .open(&env.io, m, units, &req, &o)
                .await
                .unwrap();
            let (mut asks, mut held) = (0, Vec::new());
            loop {
                match d.step() {
                    Ok(Step::NeedData(ranges)) if ranges.is_empty() => {
                        if asks == hold {
                            for _ in 0..times {
                                held.push(matches!(
                                    d.step(),
                                    Ok(Step::NeedData(r)) if r.is_empty()
                                ));
                            }
                        }
                        asks += 1;
                        d.push(Vec::new()).unwrap();
                    }
                    Ok(Step::NeedData(ranges)) => {
                        let data = ranges
                            .into_iter()
                            .map(|r| {
                                let at = |o: u64| usize::try_from(o).unwrap();
                                let b = bytes::Bytes::copy_from_slice(
                                    &bad.bytes[at(r.start)..at(r.end)],
                                );
                                (r, b)
                            })
                            .collect();
                        d.push(data).unwrap();
                    }
                    Ok(Step::Batch(_)) => panic!("a batch from a chunk that repeats a key"),
                    Ok(Step::Done) => panic!("the read ended without its error"),
                    Err(e) => return (asks, held, e),
                }
            }
        })
    };
    let (asks, _, e) = run(usize::MAX, 0);
    let sorted = robot(Layout {
        chunk_channels: SORTED_CHANNEL,
        ..Layout::indexed("zstd", 40)
    });
    let s = env.put("sorted.mcap", sorted.bytes.clone());
    let (in_order, _) = env.asks(&s, &sorted.bytes, &req, &o, 0);
    // The same chunk with its keys in order asks once, for the chunk; this
    // one asks once more, for the scratch, before it fails.
    assert_eq!(asks, in_order.len() + 1, "{in_order:?}");
    assert!(
        matches!(e, crate::error::FormatError::Corrupt(ref m) if m.contains("key")),
        "{e}"
    );
    // The last ask before the error is the scratch's; withheld, the
    // decoder asks again and does not check.
    let scratch = asks - 1;
    let (again, held, e) = run(scratch, 3);
    assert_eq!(held, [true, true, true]);
    assert_eq!(again, asks);
    assert!(
        matches!(e, crate::error::FormatError::Corrupt(ref m) if m.contains("key")),
        "{e}"
    );
}

/// The footer's offset in `bytes`.
fn footer(bytes: &[u8]) -> usize {
    bytes.len() - 8 - 29
}

#[test]
fn a_summary_crc_is_checked_when_the_footer_records_one() {
    let env = Env::new();
    let w = robot(Layout::indexed("zstd", 10));
    let start = w.summary_start.unwrap();
    let at = footer(&w.bytes);
    let crc = build::crc32(&w.bytes[start..at + 25]);
    let read = |crc: u32| {
        let mut b = w.bytes.clone();
        b[at + 25..at + 29].copy_from_slice(&crc.to_le_bytes());
        let file = env.put("summary-crc.mcap", b);
        let o = env.options(&[]);
        env.scan(&file, &ScanRequest::all(env.schema(&o)), &o)
    };
    assert_eq!(rows(&read(crc).unwrap()), 40);
    let e = read(crc ^ 1).expect_err("a wrong summary CRC");
    assert_eq!(
        e.error_class(),
        ErrorClass::FailedReadFileCannotReadFileFooter,
        "{e}"
    );
    // A damaged summary byte under a correct footer CRC.
    let mut b = w.bytes.clone();
    b[at + 25..at + 29].copy_from_slice(&crc.to_le_bytes());
    let last = at - 1;
    b[last] ^= 0x01;
    let file = env.put("summary-crc-damaged.mcap", b);
    let o = env.options(&[]);
    let e = env
        .scan(&file, &ScanRequest::all(env.schema(&o)), &o)
        .expect_err("a damaged summary");
    assert_eq!(
        e.error_class(),
        ErrorClass::FailedReadFileCannotReadFileFooter,
        "{e}"
    );
}

#[test]
fn a_footer_must_be_twenty_bytes_long() {
    let env = Env::new();
    for layout in [Layout::indexed("", 10), Layout::bare("", 10)] {
        let mut b = robot(layout).bytes;
        let at = footer(&b);
        assert_eq!(b[at], 0x02);
        b[at + 1..at + 9].copy_from_slice(&21_u64.to_le_bytes());
        let file = env.put("long-footer.mcap", b);
        let o = env.options(&[]);
        let e = env
            .scan(&file, &ScanRequest::all(env.schema(&o)), &o)
            .expect_err(&format!("{layout:?}"));
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileCannotReadFileFooter,
            "{e}"
        );
    }
}

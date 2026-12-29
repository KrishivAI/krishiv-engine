// SPDX-License-Identifier: Apache-2.0
//! MCAP files written byte by byte from the specification, so a test can
//! pick the chunk codec, which indexes exist, and what is damaged.

use std::collections::BTreeMap;

use crate::mcap::codec::tests::lz4_frame;

/// One message to write.
#[derive(Debug, Clone)]
pub(super) struct Msg {
    pub channel: u16,
    pub sequence: u32,
    pub log_time: u64,
    pub publish_time: u64,
    pub data: Vec<u8>,
}

impl Msg {
    /// A message on `channel` whose log and publish times are both `time`.
    pub(super) fn at(channel: u16, sequence: u32, time: u64, data: Vec<u8>) -> Self {
        Self {
            channel,
            sequence,
            log_time: time,
            publish_time: time,
            data,
        }
    }
}

/// One channel: (id, schema id, topic, message encoding, metadata).
pub(super) type Chan = (
    u16,
    u16,
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
);

/// One schema: (id, name, encoding, data).
pub(super) type Sch<'a> = (u16, &'a str, &'a str, &'a [u8]);

/// How a file is laid out.
#[derive(Debug, Clone, Copy)]
pub(super) struct Layout {
    /// Chunk compression: "", "zstd" or "lz4". Unused without chunks.
    pub compression: &'static str,
    /// Messages per chunk; 0 writes messages outside chunks.
    pub per_chunk: usize,
    /// Message index records after each chunk.
    pub message_index: bool,
    /// A summary section: schemas, channels, statistics and chunk indexes.
    pub summary: bool,
    /// Chunk indexes in the summary.
    pub chunk_index: bool,
    /// Bytes after the entries of the file's first message index record
    /// (fields a later version of the format may add).
    pub index_padding: usize,
    /// Channel records written at the start of every chunk, before its
    /// messages (the data section's channels are written outside chunks).
    /// The summary lists them too, unless `summary_chunk_channels` names
    /// other records for their ids.
    pub chunk_channels: &'static [Chan],
    /// Schema records written at the start of every chunk, before those of
    /// `chunk_channels`.
    pub chunk_schemas: &'static [Sch<'static>],
    /// The summary's records for the channels of `chunk_channels`, when they
    /// differ from the chunks' (a chunk's copy damaged).
    pub summary_chunk_channels: Option<&'static [Chan]>,
    /// Zero bytes after every chunk's records, within the chunk record
    /// (fields a later version of the format may add).
    pub chunk_padding: usize,
    /// Two channels each named as the other in every message index record
    /// and chunk index: the indexes list each chunk's messages of one under
    /// the other.
    pub index_swap: Option<(u16, u16)>,
}

impl Layout {
    /// Chunked, indexed, with a full summary.
    pub(super) fn indexed(compression: &'static str, per_chunk: usize) -> Self {
        Self {
            compression,
            per_chunk,
            message_index: true,
            summary: true,
            chunk_index: true,
            index_padding: 0,
            chunk_channels: &[],
            chunk_schemas: &[],
            summary_chunk_channels: None,
            chunk_padding: 0,
            index_swap: None,
        }
    }

    /// Chunked, with no summary and no indexes.
    pub(super) fn bare(compression: &'static str, per_chunk: usize) -> Self {
        Self {
            compression,
            per_chunk,
            message_index: false,
            summary: false,
            chunk_index: false,
            index_padding: 0,
            chunk_channels: &[],
            chunk_schemas: &[],
            summary_chunk_channels: None,
            chunk_padding: 0,
            index_swap: None,
        }
    }
}

/// Where the parts of a written file are.
#[derive(Debug, Default)]
pub(super) struct Written {
    pub bytes: Vec<u8>,
    /// Each chunk record: (start, end) byte offsets.
    pub chunks: Vec<(usize, usize)>,
    /// Offsets of the `uncompressed_size` field of each chunk record and of
    /// its chunk index record (when there is one).
    pub chunk_size_fields: Vec<(usize, Option<usize>)>,
    pub summary_start: Option<usize>,
}

pub(super) const MAGIC: &[u8] = b"\x89MCAP0\r\n";

fn s(out: &mut Vec<u8>, v: &str) {
    out.extend_from_slice(&u32::try_from(v.len()).unwrap().to_le_bytes());
    out.extend_from_slice(v.as_bytes());
}

fn string_map(out: &mut Vec<u8>, kv: &[(&str, &str)]) {
    let mut body = Vec::new();
    for (k, v) in kv {
        s(&mut body, k);
        s(&mut body, v);
    }
    out.extend_from_slice(&u32::try_from(body.len()).unwrap().to_le_bytes());
    out.extend_from_slice(&body);
}

fn record(out: &mut Vec<u8>, op: u8, body: &[u8]) {
    out.push(op);
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    out.extend_from_slice(body);
}

pub(super) fn schema_record(out: &mut Vec<u8>, (id, name, encoding, data): &Sch<'_>) {
    let mut b = id.to_le_bytes().to_vec();
    s(&mut b, name);
    s(&mut b, encoding);
    b.extend_from_slice(&u32::try_from(data.len()).unwrap().to_le_bytes());
    b.extend_from_slice(data);
    record(out, 0x03, &b);
}

pub(super) fn channel_record(out: &mut Vec<u8>, (id, schema, topic, encoding, meta): &Chan) {
    let mut b = id.to_le_bytes().to_vec();
    b.extend_from_slice(&schema.to_le_bytes());
    s(&mut b, topic);
    s(&mut b, encoding);
    string_map(&mut b, meta);
    record(out, 0x04, &b);
}

pub(super) fn message_record(out: &mut Vec<u8>, m: &Msg) {
    let mut b = m.channel.to_le_bytes().to_vec();
    b.extend_from_slice(&m.sequence.to_le_bytes());
    b.extend_from_slice(&m.log_time.to_le_bytes());
    b.extend_from_slice(&m.publish_time.to_le_bytes());
    b.extend_from_slice(&m.data);
    record(out, 0x05, &b);
}

/// An attachment record (written in the data section by [`write_with`]).
pub(super) fn attachment_record(out: &mut Vec<u8>, name: &str, media: &str, t: u64, data: &[u8]) {
    let mut b = t.to_le_bytes().to_vec();
    b.extend_from_slice(&(t + 1).to_le_bytes());
    s(&mut b, name);
    s(&mut b, media);
    b.extend_from_slice(&(data.len() as u64).to_le_bytes());
    b.extend_from_slice(data);
    b.extend_from_slice(&0u32.to_le_bytes());
    record(out, 0x09, &b);
}

/// An attachment index: the record at `at` (offset, length) named `name`,
/// of media type `media`.
pub(super) fn attachment_index(
    out: &mut Vec<u8>,
    at: (u64, u64),
    name: &str,
    media: &str,
    data_len: u64,
) {
    let mut b = at.0.to_le_bytes().to_vec();
    b.extend_from_slice(&at.1.to_le_bytes());
    b.extend_from_slice(&5u64.to_le_bytes());
    b.extend_from_slice(&6u64.to_le_bytes());
    b.extend_from_slice(&data_len.to_le_bytes());
    s(&mut b, name);
    s(&mut b, media);
    record(out, 0x0A, &b);
}

/// A metadata index: the record at `at` (offset, length) named `name`.
pub(super) fn metadata_index(out: &mut Vec<u8>, at: (u64, u64), name: &str) {
    let mut b = at.0.to_le_bytes().to_vec();
    b.extend_from_slice(&at.1.to_le_bytes());
    s(&mut b, name);
    record(out, 0x0D, &b);
}

/// A metadata record.
pub(super) fn metadata_record(out: &mut Vec<u8>, name: &str, kv: &[(&str, &str)]) {
    let mut b = Vec::new();
    s(&mut b, name);
    string_map(&mut b, kv);
    record(out, 0x0C, &b);
}

/// CRC-32 (IEEE), as the specification checks a chunk's records with.
pub(super) fn crc32(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for b in data {
        crc ^= u32::from(*b);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

pub(super) fn compress(codec: &str, data: &[u8]) -> Vec<u8> {
    match codec {
        "" => data.to_vec(),
        "zstd" => zstd::bulk::compress(data, 3).unwrap(),
        "lz4" => lz4_frame(data, 64, true),
        other => panic!("no codec {other}"),
    }
}

/// A file with no summary whose one chunk, compressed with `codec`, holds
/// the raw `records` (which may be damaged) logged over `times` (the
/// chunk's earliest and latest message log times), after the robot's
/// schemas and channels.
pub(super) fn bare_with_chunk(codec: &str, records: &[u8], times: (u64, u64)) -> Vec<u8> {
    bare_around_chunk(codec, records, times, &[], &[])
}

/// [`bare_with_chunk`], with the raw records `before` written ahead of the
/// chunk and `after` written after it, outside chunks.
pub(super) fn bare_around_chunk(
    codec: &str,
    records: &[u8],
    times: (u64, u64),
    before: &[u8],
    after: &[u8],
) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    let mut header = Vec::new();
    s(&mut header, "");
    s(&mut header, "krishiv-tests");
    record(&mut out, 0x01, &header);
    for sc in ROBOT_SCHEMAS {
        schema_record(&mut out, sc);
    }
    for c in ROBOT_CHANNELS {
        channel_record(&mut out, c);
    }
    out.extend_from_slice(before);
    let compressed = compress(codec, records);
    let mut b = times.0.to_le_bytes().to_vec();
    b.extend_from_slice(&times.1.to_le_bytes());
    b.extend_from_slice(&(records.len() as u64).to_le_bytes());
    b.extend_from_slice(&crc32(records).to_le_bytes());
    s(&mut b, codec);
    b.extend_from_slice(&(compressed.len() as u64).to_le_bytes());
    b.extend_from_slice(&compressed);
    record(&mut out, 0x06, &b);
    out.extend_from_slice(after);
    record(&mut out, 0x0F, &0u32.to_le_bytes());
    let mut footer = 0u64.to_le_bytes().to_vec();
    footer.extend_from_slice(&0u64.to_le_bytes());
    footer.extend_from_slice(&0u32.to_le_bytes());
    record(&mut out, 0x02, &footer);
    out.extend_from_slice(MAGIC);
    out
}

/// A file of `messages` on `channels` and `schemas`, laid out as `layout`.
pub(super) fn write(
    layout: Layout,
    schemas: &[Sch<'_>],
    channels: &[Chan],
    messages: &[Msg],
) -> Written {
    write_with(layout, schemas, channels, messages, |_| {})
}

/// [`write`], with `extra` records (attachments, metadata) appended to the
/// data section after the messages.
pub(super) fn write_with(
    layout: Layout,
    schemas: &[Sch<'_>],
    channels: &[Chan],
    messages: &[Msg],
    extra: impl FnOnce(&mut Vec<u8>),
) -> Written {
    write_side(layout, schemas, channels, messages, extra, (0, 0), |_| {})
}

/// [`write_with`], with `side` records (attachment and metadata indexes)
/// appended to the summary after the chunk indexes, and the statistics
/// counting `counts` (attachments, metadata).
pub(super) fn write_side(
    layout: Layout,
    schemas: &[Sch<'_>],
    channels: &[Chan],
    messages: &[Msg],
    extra: impl FnOnce(&mut Vec<u8>),
    counts: (u32, u32),
    side: impl FnOnce(&mut Vec<u8>),
) -> Written {
    let mut w = Written::default();
    let out = &mut w.bytes;
    out.extend_from_slice(MAGIC);
    let mut header = Vec::new();
    s(&mut header, "");
    s(&mut header, "krishiv-tests");
    record(out, 0x01, &header);
    for sc in schemas {
        schema_record(out, sc);
    }
    for c in channels {
        channel_record(out, c);
    }
    // Chunk index records, written later into the summary.
    let mut indexes: Vec<Vec<u8>> = Vec::new();
    let mut index_size_fields = Vec::new();
    if layout.per_chunk == 0 {
        for m in messages {
            message_record(out, m);
        }
    } else {
        for group in messages.chunks(layout.per_chunk) {
            let mut records = Vec::new();
            for sc in layout.chunk_schemas {
                schema_record(&mut records, sc);
            }
            for c in layout.chunk_channels {
                channel_record(&mut records, c);
            }
            let mut offsets: BTreeMap<u16, Vec<(u64, u64)>> = BTreeMap::new();
            for m in group {
                offsets
                    .entry(m.channel)
                    .or_default()
                    .push((m.log_time, records.len() as u64));
                message_record(&mut records, m);
            }
            let start_time = group.iter().map(|m| m.log_time).min().unwrap_or(0);
            let end_time = group.iter().map(|m| m.log_time).max().unwrap_or(0);
            let compressed = compress(layout.compression, &records);
            let chunk_start = out.len();
            let mut b = start_time.to_le_bytes().to_vec();
            b.extend_from_slice(&end_time.to_le_bytes());
            let size_field = chunk_start + 9 + b.len();
            b.extend_from_slice(&(records.len() as u64).to_le_bytes());
            b.extend_from_slice(&crc32(&records).to_le_bytes());
            s(&mut b, layout.compression);
            b.extend_from_slice(&(compressed.len() as u64).to_le_bytes());
            b.extend_from_slice(&compressed);
            b.resize(b.len() + layout.chunk_padding, 0);
            record(out, 0x06, &b);
            let chunk_end = out.len();
            w.chunks.push((chunk_start, chunk_end));
            let mut index_offsets = Vec::new();
            let named = |c: u16| match layout.index_swap {
                Some((a, b)) if c == a => b,
                Some((a, b)) if c == b => a,
                _ => c,
            };
            if layout.message_index {
                for (channel, entries) in &offsets {
                    let channel = named(*channel);
                    index_offsets.push((channel, out.len() as u64));
                    let mut b = channel.to_le_bytes().to_vec();
                    b.extend_from_slice(&u32::try_from(entries.len() * 16).unwrap().to_le_bytes());
                    for (t, o) in entries {
                        b.extend_from_slice(&t.to_le_bytes());
                        b.extend_from_slice(&o.to_le_bytes());
                    }
                    if w.chunks.len() == 1 && index_offsets.len() == 1 {
                        b.resize(b.len() + layout.index_padding, 0);
                    }
                    record(out, 0x07, &b);
                }
            }
            let index_length = (out.len() - chunk_end) as u64;
            let mut ci = start_time.to_le_bytes().to_vec();
            ci.extend_from_slice(&end_time.to_le_bytes());
            ci.extend_from_slice(&(chunk_start as u64).to_le_bytes());
            ci.extend_from_slice(&((chunk_end - chunk_start) as u64).to_le_bytes());
            let mut map = Vec::new();
            for (c, o) in &index_offsets {
                map.extend_from_slice(&c.to_le_bytes());
                map.extend_from_slice(&o.to_le_bytes());
            }
            ci.extend_from_slice(&u32::try_from(map.len()).unwrap().to_le_bytes());
            ci.extend_from_slice(&map);
            ci.extend_from_slice(&index_length.to_le_bytes());
            s(&mut ci, layout.compression);
            ci.extend_from_slice(&(compressed.len() as u64).to_le_bytes());
            // Offset of uncompressed_size within the chunk index body.
            index_size_fields.push(ci.len());
            ci.extend_from_slice(&(records.len() as u64).to_le_bytes());
            indexes.push(ci);
            w.chunk_size_fields.push((size_field, None));
        }
    }
    extra(out);
    record(out, 0x0F, &0u32.to_le_bytes());
    let mut summary_start = 0u64;
    if layout.summary {
        summary_start = out.len() as u64;
        w.summary_start = Some(out.len());
        for sc in schemas {
            schema_record(out, sc);
        }
        // Every channel of the file, once by id: the data section's, then
        // those only its chunks declare.
        let mut listed: Vec<&Chan> = channels.iter().collect();
        for c in layout
            .summary_chunk_channels
            .unwrap_or(layout.chunk_channels)
        {
            if !listed.iter().any(|l| l.0 == c.0) {
                listed.push(c);
            }
        }
        for c in &listed {
            channel_record(out, c);
        }
        let mut st = (messages.len() as u64).to_le_bytes().to_vec();
        st.extend_from_slice(&u16::try_from(schemas.len()).unwrap().to_le_bytes());
        st.extend_from_slice(&u32::try_from(listed.len()).unwrap().to_le_bytes());
        st.extend_from_slice(&counts.0.to_le_bytes());
        st.extend_from_slice(&counts.1.to_le_bytes());
        st.extend_from_slice(&u32::try_from(indexes.len()).unwrap().to_le_bytes());
        st.extend_from_slice(
            &messages
                .iter()
                .map(|m| m.log_time)
                .min()
                .unwrap_or(0)
                .to_le_bytes(),
        );
        st.extend_from_slice(
            &messages
                .iter()
                .map(|m| m.log_time)
                .max()
                .unwrap_or(0)
                .to_le_bytes(),
        );
        let mut counts: BTreeMap<u16, u64> = BTreeMap::new();
        for m in messages {
            *counts.entry(m.channel).or_default() += 1;
        }
        let mut map = Vec::new();
        for (c, n) in counts {
            map.extend_from_slice(&c.to_le_bytes());
            map.extend_from_slice(&n.to_le_bytes());
        }
        st.extend_from_slice(&u32::try_from(map.len()).unwrap().to_le_bytes());
        st.extend_from_slice(&map);
        record(out, 0x0B, &st);
        if layout.chunk_index {
            for (i, ci) in indexes.iter().enumerate() {
                let at = out.len() + 9 + index_size_fields[i];
                w.chunk_size_fields[i].1 = Some(at);
                record(out, 0x08, ci);
            }
        }
        side(out);
    }
    let mut footer = summary_start.to_le_bytes().to_vec();
    footer.extend_from_slice(&0u64.to_le_bytes());
    footer.extend_from_slice(&0u32.to_le_bytes());
    record(out, 0x02, &footer);
    out.extend_from_slice(MAGIC);
    w
}

/// Two topics on three schemas' worth of channels, 40 messages in log-time
/// order, ten per chunk: `/imu` on channel 1, `/gps` on channel 2 for the
/// first half and `/cam` on channel 3 for the second, so a topic filter can
/// prune whole chunks.
pub(super) fn robot(layout: Layout) -> Written {
    write(layout, ROBOT_SCHEMAS, ROBOT_CHANNELS, &robot_messages())
}

pub(super) const ROBOT_SCHEMAS: &[Sch<'static>] = &[
    (1, "Imu", "jsonschema", b"{}"),
    (2, "Fix", "jsonschema", b"{}"),
];

pub(super) const ROBOT_CHANNELS: &[Chan] = &[
    (1, 1, "/imu", "json", &[("rate", "100")]),
    (2, 2, "/gps", "json", &[]),
    (3, 0, "/cam", "raw", &[]),
];

pub(super) fn robot_messages() -> Vec<Msg> {
    (0..40u32)
        .map(|i| Msg {
            channel: if i % 2 == 0 {
                1
            } else if i < 20 {
                2
            } else {
                3
            },
            sequence: i,
            log_time: 1_000 + u64::from(i) * 10,
            publish_time: 900 + u64::from(i) * 10,
            data: format!("{{\"i\":{i}}}").into_bytes(),
        })
        .collect()
}

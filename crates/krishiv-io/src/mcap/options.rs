// SPDX-License-Identifier: Apache-2.0
//! The options of the MCAP format and the parsed [`McapOptions`] the reader
//! uses. Spark has no MCAP source, so every name here is a Krishiv extension
//! (preview): `topics`, `startTime`, `endTime`, `decode`, `table`,
//! `messageSchema` and the internal `krishiv.mcap.maxChunkBytes`. `timeZone`
//! is the JSON reader's, for typed JSON channels, and `ignoreCorruptFiles`
//! and `ignoreMissingFiles` Spark's file-source options, which typed
//! inference honours too.
//!
//! The options that change what a file's metadata says (its schema, its row
//! count under the filters) join the metadata cache key.

use std::sync::LazyLock;

use crate::error::Result;
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};
use crate::text::invalid_option;

/// How message payloads are returned.
const DECODES: &[&str] = &["envelope", "typed"];

/// What a read returns.
const TABLES: &[&str] = &["messages", "channels", "schemas", "attachments", "metadata"];

/// The default of `krishiv.mcap.maxChunkBytes`: 256 MiB.
pub(crate) const DEFAULT_MAX_CHUNK: i64 = 256 << 20;

fn spec(name: &'static str, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::String,
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: true,
        doc,
    }
}

static SPECS: LazyLock<Vec<OptionSpec>> = LazyLock::new(|| {
    vec![
        spec(
            "topics",
            "A comma-separated list of topics to read, each the exact topic name (spaces are not trimmed: `/a,/b` names `/a` and `/b`, while `/a, /b` names `/a` and a topic that starts with a space); unset reads every topic. Chunks without a listed topic are skipped. A topic whose name holds a comma, or the empty topic name, cannot be listed here: in an envelope read, select it with `WHERE topic = ...`, which also skips the chunks without it. A typed read infers its message type from the channels `topics` selects (every channel when unset), before any `WHERE`, so `WHERE topic` does not narrow that choice.",
        ),
        spec(
            "startTime",
            "The earliest `log_time` to read, inclusive: nanoseconds since the epoch, or a timestamp: RFC 3339 with `Z` or a numeric offset, or `yyyy-MM-dd[ HH:mm:ss[.fff]]` read as UTC (named time zones are not accepted). Chunks that end before it are skipped.",
        ),
        spec(
            "endTime",
            "The `log_time` to stop before, exclusive: nanoseconds since the epoch, or a timestamp: RFC 3339 with `Z` or a numeric offset, or `yyyy-MM-dd[ HH:mm:ss[.fff]]` read as UTC (named time zones are not accepted). Chunks that start at or after it are skipped.",
        ),
        OptionSpec {
            name: "decode",
            kind: OptionKind::Enum(DECODES),
            default: OptionDefault::Str("envelope"),
            conf_fallback: None,
            metadata_key: true,
            doc: "How message payloads are returned: envelope (the default) keeps the raw bytes in `payload`; typed decodes protobuf and JSON channels into a `message` struct.",
        },
        OptionSpec {
            name: "table",
            kind: OptionKind::Enum(TABLES),
            default: OptionDefault::Str("messages"),
            conf_fallback: None,
            metadata_key: true,
            doc: "What to read: messages (the default, one row per message), or the side tables channels, schemas, attachments or metadata.",
        },
        OptionSpec {
            name: "timeZone",
            kind: OptionKind::String,
            default: OptionDefault::Str("UTC"),
            conf_fallback: Some("spark.sql.session.timeZone"),
            metadata_key: false,
            doc: "With decode=typed on JSON channels: the time zone of timestamps without an offset, as the JSON reader's timeZone.",
        },
        OptionSpec {
            name: "ignoreCorruptFiles",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: Some("spark.sql.files.ignoreCorruptFiles"),
            metadata_key: false,
            doc: "With decode=typed: inference skips a file whose footer or summary cannot be read, as the scan does (`spark.sql.files.ignoreCorruptFiles`).",
        },
        OptionSpec {
            name: "ignoreMissingFiles",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: Some("spark.sql.files.ignoreMissingFiles"),
            metadata_key: false,
            doc: "With decode=typed: inference skips a file deleted after it was listed, as the scan does (`spark.sql.files.ignoreMissingFiles`).",
        },
        spec(
            "messageSchema",
            "With decode=typed on JSON channels: the message struct as a DDL string (e.g. `x DOUBLE, label STRING`), instead of one derived from the channel's JSON Schema.",
        ),
        OptionSpec {
            name: "includeSchema",
            kind: OptionKind::Bool,
            default: OptionDefault::Bool(false),
            conf_fallback: None,
            metadata_key: true,
            doc: "Whether the messages table also has `schema_encoding` and `schema_data`, the channel's schema as stored. A write needs them for a channel with a schema.",
        },
        OptionSpec {
            metadata_key: false,
            ..spec(
                "topic",
                "The topic of every message of a typed write (rows with a `message` struct and no `topic` column).",
            )
        },
        OptionSpec {
            metadata_key: false,
            ..spec(
                "schemaName",
                "The Protobuf message name of a typed write, `package.Name` of at most 255 bytes (default `krishiv.Message`). Foxglove picks its panels by this name, such as `foxglove.CompressedImage` or `foxglove.LocationFix`; the `message` struct's fields must be that schema's.",
            )
        },
        OptionSpec {
            name: "compression",
            kind: OptionKind::Enum(&["zstd", "none"]),
            default: OptionDefault::Str("zstd"),
            conf_fallback: None,
            metadata_key: false,
            doc: "The chunk compression of a write. A read takes each chunk's own.",
        },
        OptionSpec {
            name: "krishiv.mcap.maxChunkBytes",
            kind: OptionKind::Int {
                min: 1,
                max: 1 << 30,
            },
            default: OptionDefault::Int(DEFAULT_MAX_CHUNK),
            conf_fallback: None,
            metadata_key: true,
            doc: "The most bytes one chunk (its records, compressed and uncompressed) or record may hold; a larger one fails with KRISHIV_COMPRESSED_CHUNK_TOO_LARGE before it is inflated.",
        },
    ]
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "mcap",
    options: SPECS.as_slice(),
});

/// How message payloads are returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decode {
    Envelope,
    Typed,
}

/// What a read returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Table {
    Messages,
    Channels,
    Schemas,
    Attachments,
    Metadata,
}

/// The parsed options of a read.
#[derive(Debug, Clone)]
pub(crate) struct McapOptions {
    /// The topics to read; `None` reads all.
    pub topics: Option<Vec<String>>,
    /// The earliest `log_time`, inclusive.
    pub start: Option<u64>,
    /// The `log_time` to stop before.
    pub end: Option<u64>,
    pub decode: Decode,
    pub table: Table,
    /// Whether messages have `schema_encoding` and `schema_data`.
    pub include_schema: bool,
    /// The most bytes a chunk or record may hold.
    pub max_chunk: usize,
    /// `messageSchema`: the struct of typed JSON messages, as DDL.
    pub message_schema: Option<String>,
}

/// `value` as nanoseconds since the epoch: a non-negative integer, or a
/// timestamp (RFC 3339, or `yyyy-MM-dd[ HH:mm:ss[.fff]]` in UTC).
fn parse_time(option: &str, value: &str) -> Result<u64> {
    let v = value.trim();
    let bad = |reason: &str| invalid_option("mcap", option, value, reason);
    if !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()) {
        return v
            .parse::<u64>()
            .map_err(|_| bad("the nanoseconds do not fit in 64 bits"));
    }
    let ts = chrono::DateTime::parse_from_rfc3339(v)
        .map(|t| t.to_utc())
        .or_else(|_| {
            ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
                .iter()
                .find_map(|f| chrono::NaiveDateTime::parse_from_str(v, f).ok())
                .or_else(|| {
                    chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d")
                        .ok()
                        .and_then(|d| d.and_hms_opt(0, 0, 0))
                })
                .map(|t| t.and_utc())
                .ok_or(())
        })
        .map_err(|()| {
            bad("expected nanoseconds since the epoch or a timestamp such as 2026-01-31 12:00:00")
        })?;
    // Seconds and nanoseconds apart, so the whole unsigned range (to
    // 2554) is reached, not only the signed one.
    u64::try_from(ts.timestamp())
        .ok()
        .and_then(|secs| secs.checked_mul(1_000_000_000))
        .and_then(|n| n.checked_add(u64::from(ts.timestamp_subsec_nanos())))
        .ok_or_else(|| bad("the timestamp is before 1970 or after 2554-07-21 23:34:33.709551615"))
}

impl McapOptions {
    /// The options of a read.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that cannot be
    /// honoured.
    pub(crate) fn new(o: &FormatOptions) -> Result<Self> {
        let topics = match o.str("topics") {
            None => None,
            Some(raw) => {
                // Topic names are taken exactly: MCAP allows any text,
                // spaces included.
                let list: Vec<String> = raw
                    .split(',')
                    .filter(|t| !t.is_empty())
                    .map(str::to_owned)
                    .collect();
                if list.is_empty() {
                    return Err(invalid_option("mcap", "topics", raw, "no topic is named"));
                }
                Some(list)
            }
        };
        let start = o
            .str("startTime")
            .map(|v| parse_time("startTime", v))
            .transpose()?;
        let end = o
            .str("endTime")
            .map(|v| parse_time("endTime", v))
            .transpose()?;
        if let (Some(s), Some(e), Some(raw)) = (start, end, o.str("endTime"))
            && e < s
        {
            return Err(invalid_option(
                "mcap",
                "endTime",
                raw,
                "endTime is before startTime",
            ));
        }
        let decode = match o.str("decode") {
            Some("typed") => Decode::Typed,
            _ => Decode::Envelope,
        };
        let table = match o.str("table") {
            Some("channels") => Table::Channels,
            Some("schemas") => Table::Schemas,
            Some("attachments") => Table::Attachments,
            Some("metadata") => Table::Metadata,
            _ => Table::Messages,
        };
        if decode == Decode::Typed && table != Table::Messages {
            return Err(invalid_option(
                "mcap",
                "decode",
                "typed",
                "typed decoding applies to the messages table only",
            ));
        }
        if let Some(s) = o.str("messageSchema")
            && decode != Decode::Typed
        {
            return Err(invalid_option(
                "mcap",
                "messageSchema",
                s,
                "messageSchema applies with decode=typed only",
            ));
        }
        let max_chunk = o
            .int("krishiv.mcap.maxChunkBytes")
            .unwrap_or(DEFAULT_MAX_CHUNK);
        Ok(Self {
            topics,
            start,
            end,
            decode,
            table,
            include_schema: o.bool("includeSchema").unwrap_or(false),
            max_chunk: usize::try_from(max_chunk).unwrap_or(usize::MAX),
            message_schema: o.str("messageSchema").map(str::to_owned),
        })
    }

    /// Whether a message with this `log_time` and topic is read.
    pub(crate) fn keeps(&self, log_time: u64, topic: &str) -> bool {
        self.start.is_none_or(|s| log_time >= s)
            && self.end.is_none_or(|e| log_time < e)
            && self
                .topics
                .as_ref()
                .is_none_or(|t| t.iter().any(|x| x == topic))
    }
}

#[cfg(test)]
mod tests;

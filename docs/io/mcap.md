---
description: "Read MCAP robot logs (ROS 2, Foxglove): the message envelope, the side tables, topic and time filters, and the options Krishiv accepts. Preview."
---

# MCAP (preview)

**Source (read): yes. Sink (write): no.** Batch only. Every wheel, binary and image. **Preview:** the format name and every
option below are a Krishiv extension, since Spark has no MCAP source, and they may change before the reader is stable.

[MCAP](https://mcap.dev/spec) is the container format ROS 2 and Foxglove use for robot logs. A file holds schemas, channels
(each with a topic; several channels may share one) and messages, usually in `zstd` or `lz4` compressed chunks, and an optional summary section at the end that
indexes the chunks by time and channel. Krishiv reads files with or without a summary; uncompressed, `zstd` and `lz4` chunks.

```python
df = spark.read.format("mcap").load("run-42.mcap")
imu = (spark.read.format("mcap")
       .option("topics", "/imu,/gps")
       .option("startTime", "2026-11-01T10:00:00Z")
       .option("endTime", "2026-11-01T10:05:00Z")
       .load("s3://logs/run-42.mcap"))
channels = spark.read.format("mcap").option("table", "channels").load("run-42.mcap")
```

## Tables

A read returns one row per message, with the payload as bytes:

| Column | Type | Meaning |
|---|---|---|
| `topic` | string | the channel's topic |
| `channel_id` | int | the channel id |
| `sequence` | bigint | the message's sequence number |
| `log_time` | bigint | when the message was logged, in nanoseconds since the epoch |
| `publish_time` | bigint | when the message was published, in nanoseconds since the epoch |
| `message_encoding` | string | the channel's message encoding, such as `protobuf`, `json` or `cdr` |
| `schema_name` | string | the name of the channel's schema; NULL for a channel without one |
| `payload` | binary | the message bytes |

Times stay nanoseconds in a `bigint`, because Spark's `timestamp` holds microseconds and robot logs use the finer precision.
Where the log's times count from the Unix epoch, convert with `timestamp_micros(log_time div 1000)` if microseconds are
enough. Some producers count from another origin, such as the robot's boot; the reader keeps the number as stored, so
convert those with the producer's own time reference.

With `table`, a read returns one of the side tables instead. They come from the summary section when it holds what the
table needs (every channel and schema for `channels` and `schemas`, the attachment or metadata indexes for `attachments`
and `metadata`), and otherwise from a read of the whole file.

| `table` | Columns |
|---|---|
| `channels` | `id`, `topic`, `message_encoding`, `schema_id`, `schema_name`, `metadata` (map), `message_count` |
| `schemas` | `id`, `name`, `encoding`, `data` (binary) |
| `attachments` | `name`, `media_type`, `log_time`, `create_time`, `data` (binary) |
| `metadata` | `name`, `metadata` (map) |

`message_count` comes from the summary's statistics, or is counted when the whole file is read. A count from the
statistics is NULL when their per-channel counts do not add up to their total, or when every chunk has message
indexes and they count that channel differently (also when the file is then read from start to end, and when the
difference is a message outside the chunks: the file does not say which, so the count is left unknown).

## Typed messages

With `decode` set to `typed`, the `payload` column is replaced by `message`, a struct decoded from the payload:

- **Protobuf channels** decode with the channel's schema, a serialized `FileDescriptorSet`, the way `from_protobuf` does.
  As there, a proto3 scalar left at its default reads as NULL.
- **JSON channels** decode the way `from_json` does, into the struct the channel's JSON Schema describes. Its fields
  come in name order, as Spark's JSON schema inference orders them. A property without a type reads as its JSON text,
  and an object without `properties` as `map<string, string>`. `messageSchema` gives the struct instead, as DDL; a
  JSON channel without a schema needs it. Timestamps without an offset are read in `timeZone`, as `from_json` reads them.
- A protobuf schema may name a nested message by its full name, such as `pkg.Outer.Inner`.

Every selected channel must share one schema, so a file that mixes message types is read one type at a time, with
`topics`. A malformed message, or one with text after its JSON document, fails a read of the `message` column
(`FAILFAST`); read it with `decode` left at `envelope` to see the bytes. Payloads are decoded only for that column, so a
typed read that leaves `message` out, such as `count(*)` or a read of `topic` alone, does not check them, as a
Spark file source checks only the columns it reads.
Other encodings, such as ROS 2 `cdr`, are not decoded yet, and neither is a recursive protobuf message (`from_protobuf`
options cannot be given here). A typed read of a file without a summary section reads the file once to find its
channels before it reads the messages.

When a read covers several files, the type of `message` comes from the first file, in the order listed, that has a
selected channel; a file with none adds no rows. A file whose messages have another type is read into that type the
way Spark's file sources read an evolved schema: a field the file lacks is NULL.

## Filters and splits

- `topics` and `WHERE topic = ...` or `topic IN (...)` skip the chunks that hold none of those topics.
- `startTime`, `endTime` and `WHERE log_time ...` skip the chunks whose time range, from the chunk index, lies outside.
- A file is read through its chunk indexes, and split by chunk so one large file is read in parallel, when its
  summary section has statistics, lists every channel and schema, and has a chunk index for every chunk, and the
  chunks' message index records count every message the statistics count (so no message sits outside a chunk), and
  the chunk index fits in the read's memory. The counts come from the records' lengths in the chunk index when every
  record is just long enough for a whole number of entries and they add up to the statistics, with no read; otherwise
  the head of each record is read for the length of its entries. A file whose records carry extra bytes (a later
  version of the format may add fields) worth exactly as many entries as it has messages outside its chunks is refused
  when its messages are read, never read with those messages missing. Any other file is read whole by one task,
  from start to end.
- `count(*)` of the `messages` table without a time filter can be answered from the file's statistics, without
  reading a chunk, when the file is read through its chunk indexes and the per-channel counts add up to the total. With
  `topics`, each chunk's message indexes must also give the same count for each selected channel. A chunk larger
  than `krishiv.mcap.maxChunkBytes` turns this off: the messages are then read, and the read fails only if it must
  read that chunk (with `topics` or a filter that skips it, it does not). Otherwise the messages are read and
  counted. The count trusts the file's statistics and message indexes where they agree, as a Parquet count trusts
  its footer: a file whose chunks hold fewer messages than both claim fails a read of its messages, not its count.

A file without a summary section is read from start to end, in windows of a few MiB, so memory stays bounded. On both
paths each chunk is read and decompressed whole, and its CRC (when the chunk records one) and its records are checked
before any message is read from it, so memory follows the chunk's declared size (and, read through the chunk
index, an index of its messages, reserved too).

## Errors

| Situation | Error class |
|---|---|
| no MCAP magic, a truncated file, or a damaged footer or summary | `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` |
| a chunk or record that does not decode, such as a bad checksum or a message on an unknown channel | `FAILED_READ_FILE.NO_HINT` |
| a chunk or record larger than `krishiv.mcap.maxChunkBytes`, refused before it is read | `KRISHIV_COMPRESSED_CHUNK_TOO_LARGE` |
| a chunk compression other than none, `zstd` or `lz4`, or a write | `KRISHIV_UNSUPPORTED_FEATURE` |
| an option value that is not valid, such as `startTime` after `endTime` | `KRISHIV_INVALID_FORMAT_OPTION_VALUE` |

**Not available yet:** writing MCAP, and decoding ROS 2 CDR, `ros1msg`, FlatBuffers, CBOR or MessagePack payloads (read them
as bytes from `payload`).

## Options

Every option is read from `spark.read.option(key, value)`, matched without regard to case. An unknown option is accepted with a
warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `decode` | `envelope`, `typed` | `envelope` | — | How message payloads are returned: envelope (the default) keeps the raw bytes in `payload`; typed decodes protobuf and JSON channels into a `message` struct. |
| `endTime` | string | unset | — | The `log_time` to stop before, exclusive: nanoseconds since the epoch, or a timestamp: RFC 3339 with `Z` or a numeric offset, or `yyyy-MM-dd[ HH:mm:ss[.fff]]` read as UTC (named time zones are not accepted). Chunks that start at or after it are skipped. |
| `ignoreCorruptFiles` | boolean | `false` | `spark.sql.files.ignoreCorruptFiles` | With decode=typed: inference skips a file whose footer or summary cannot be read, as the scan does (`spark.sql.files.ignoreCorruptFiles`). |
| `ignoreMissingFiles` | boolean | `false` | `spark.sql.files.ignoreMissingFiles` | With decode=typed: inference skips a file deleted after it was listed, as the scan does (`spark.sql.files.ignoreMissingFiles`). |
| `krishiv.mcap.maxChunkBytes` | integer 1 to 1073741824 | `268435456` | — | The most bytes one chunk (its records, compressed and uncompressed) or record may hold; a larger one fails with KRISHIV_COMPRESSED_CHUNK_TOO_LARGE before it is inflated. |
| `messageSchema` | string | unset | — | With decode=typed on JSON channels: the message struct as a DDL string (e.g. `x DOUBLE, label STRING`), instead of one derived from the channel's JSON Schema. |
| `startTime` | string | unset | — | The earliest `log_time` to read, inclusive: nanoseconds since the epoch, or a timestamp: RFC 3339 with `Z` or a numeric offset, or `yyyy-MM-dd[ HH:mm:ss[.fff]]` read as UTC (named time zones are not accepted). Chunks that end before it are skipped. |
| `table` | `messages`, `channels`, `schemas`, `attachments`, `metadata` | `messages` | — | What to read: messages (the default, one row per message), or the side tables channels, schemas, attachments or metadata. |
| `timeZone` | string | `UTC` | `spark.sql.session.timeZone` | With decode=typed on JSON channels: the time zone of timestamps without an offset, as the JSON reader's timeZone. |
| `topics` | string | unset | — | A comma-separated list of topics to read, each the exact topic name (spaces are not trimmed: `/a,/b` names `/a` and `/b`, while `/a, /b` names `/a` and a topic that starts with a space); unset reads every topic. Chunks without a listed topic are skipped. A topic whose name holds a comma, or the empty topic name, cannot be listed here: in an envelope read, select it with `WHERE topic = ...`, which also skips the chunks without it. A typed read infers its message type from the channels `topics` selects (every channel when unset), before any `WHERE`, so `WHERE topic` does not narrow that choice. |

<!-- docs-io:options:end -->

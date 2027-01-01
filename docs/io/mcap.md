---
description: "Read and write MCAP robot logs (ROS 2, Foxglove): the message envelope, the side tables, topic and time filters, and the options Krishiv accepts. Preview."
---

# MCAP (preview)

**Source (read): yes. Sink (write): yes, message rows or struct columns as Protobuf.** Batch only. Every wheel, binary and image. **Preview:** the format name and every
option below are a Krishiv extension, since Apache Spark has no MCAP source, and they may change before the format is stable.

[MCAP](https://mcap.dev/spec) is the container format ROS 2 and Foxglove use for robot logs. A file holds schemas, channels
(each with a topic; several channels may share one) and messages, usually in `zstd` or `lz4` compressed chunks, and an optional summary section at the end that
indexes the chunks by time and channel. Krishiv reads files with or without a summary; uncompressed, `zstd` and `lz4` chunks.

<!-- no-run: needs your own MCAP file and an S3 bucket -->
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
convert those with the producer's own time reference. MCAP stores times as unsigned 64-bit numbers and `bigint` is
signed, so a time of 2^63 nanoseconds or more (after 2262-04-11 counted from the epoch) does not fit: a read that
selects such a message or attachment fails with
`KRISHIV_UNSUPPORTED_FEATURE` rather than return a wrong number.

With `table`, a read returns one of the side tables instead. They come from the summary section when it holds what the
table needs (every channel and schema for `channels` and `schemas`, the attachment or metadata indexes for `attachments`
and `metadata`), and otherwise from a read of the whole file.

| `table` | Columns |
|---|---|
| `channels` | `id`, `topic`, `message_encoding`, `schema_id`, `schema_name`, `metadata` (map), `message_count` |
| `schemas` | `id`, `name`, `encoding`, `data` (binary) |
| `attachments` | `name`, `media_type`, `log_time`, `create_time`, `data` (binary) |
| `metadata` | `name`, `metadata` (map) |

`message_count` comes from the summary's statistics when every chunk has message indexes to check them against, and
is otherwise counted by a read of the whole file (a `channels` read that leaves `message_count` out, and has no
filter, still reads the summary alone). A count from the statistics is NULL when their per-channel counts do not add
up to their total, or when the chunks' message indexes count that channel differently (also when the file is then
read from start to end, and when the difference is a message outside the chunks: the file does not say which, so the
count is left unknown).

A channel or schema id may be defined more than once, in the summary and in the chunks, as writers repeat them; every
definition must be the same, and a file that defines one id two ways fails with `FAILED_READ_FILE.NO_HINT`. The
`channels` and `schemas` tables list their rows in order of id, whatever order the file defines them in; the
`attachments` and `metadata` tables list theirs in the order the file holds them.

## Typed messages

With `decode` set to `typed`, the `payload` column is replaced by `message`, a struct decoded from the payload:

- **Protobuf channels** decode with the channel's schema, a serialized `FileDescriptorSet`, the way `from_protobuf` does.
  As there, a proto3 scalar left at its default reads as NULL.
- **JSON channels** decode the way `from_json` does, into the struct the channel's JSON Schema describes. Its fields
  come in name order, as Spark's JSON schema inference orders them. A property without a type reads as its JSON text,
  and an object without `properties` as `map<string, string>`. `messageSchema` gives the struct instead, as DDL; a
  JSON channel without a schema needs it. A protobuf descriptor set or JSON Schema above 4 MiB is refused with decode=typed (read such a file with decode=envelope), as is a protobuf schema whose messages expand to more than 16,384 fields (a message reached by two paths counts twice) or whose full message and enum names total more than 2 MiB (a long package name repeats in each) or whose expanded field names total more than 1 MiB. Timestamps without an offset are read in `timeZone`, as `from_json` reads them.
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

## Writing

A write takes message rows, the columns of the `messages` table, and copies each `payload` into the file unchanged:

<!-- no-run: needs your own MCAP file -->
```python
(spark.read.format("mcap").option("includeSchema", "true").load("run-42.mcap")
      .where("topic = '/imu'")
      .coalesce(1)
      .sortWithinPartitions("log_time")
      .write.format("mcap").save("imu-slice"))
```

Read with `includeSchema` = `true` when the output must be decodable: it adds the `schema_encoding` and `schema_data`
columns, and a row that names a schema (`schema_name` not NULL) is refused without them.

| Column | Required | Written as |
|---|---|---|
| `topic` | yes | the channel's topic |
| `log_time` | yes | `bigint` nanoseconds, or a `timestamp`; negative values are refused |
| `message_encoding` | yes | the channel's message encoding |
| `payload` | yes | the message bytes |
| `publish_time` | no | as `log_time`; `log_time` when absent or NULL |
| `sequence` | no | 0 when absent or NULL; 0 to 4294967295 |
| `schema_name`, `schema_encoding`, `schema_data` | no | the channel's schema; no schema when `schema_name` is NULL |
| `channel_id` | no | ignored: the writer numbers channels itself |

Any other column is refused. Rows with the same topic, message encoding and schema share one channel.

Each task writes one file, in the order its rows arrive, and there is no order across files: use `coalesce(1)` and
`sortWithinPartitions("log_time")` for one time-ordered file. Chunks are compressed with `zstd` (`compression` =
`none` turns that off), and every file has a summary section with chunk indexes.

### Typed messages (Protobuf)

Rows with a `message` struct column and no `payload` are encoded as Protobuf, one message per row, and the descriptor
built from the struct's type is stored as the channel's schema, so a viewer can decode the file:

```python
from krishiv.sql import functions as F

poses = spark.createDataFrame([(1000, 1.0, 2.0, "map")], ["t_ns", "x", "y", "frame"])
(poses.select(F.col("t_ns").alias("log_time"), F.struct("x", "y", "frame").alias("message"))
      .coalesce(1)
      .sortWithinPartitions("log_time")
      .write.format("mcap").option("topic", "/pose").save("poses"))
```

| Column | Required | Written as |
|---|---|---|
| `message` | yes | a `struct`, the message; NULL is refused |
| `log_time` | yes | as above |
| `topic` | or the `topic` option, not both | the channel's topic |
| `publish_time`, `sequence` | no | as above |

The message is `krishiv.Message` (`message_encoding` and `schema_encoding` are `protobuf`), a proto3 descriptor with
every singular field `optional`, so a NULL field is left out and a zero is written. The `schemaName` option gives the
message another full name (`package.Name`), which is how Foxglove picks a panel: write columns that have the fields of
a [Foxglove schema](https://docs.foxglove.dev/docs/sdk/schemas) and name it, for example
`.option("schemaName", "foxglove.LocationFix")`. The writer does not check the columns against that schema.

| Spark type | Protobuf type |
|---|---|
| `boolean`; `tinyint`, `smallint`, `int`, `date` (day number); `bigint` | `bool`; `int32`; `int64` |
| `float`, `double`, `string`, `binary` | `float`, `double`, `string`, `bytes` |
| `timestamp` | `google.protobuf.Timestamp` |
| `struct`, `array`, `map` (string, integer or boolean keys) | a nested message, a repeated field, a map field |

A type outside this table (such as `decimal`, `timestamp_ntz`, an interval or `variant`), an array or map directly
inside an array or as a map's value, a field name that is not a Protobuf identifier, and two field names that differ
only in case or `_` (Protobuf's JSON names would collide) are refused when the write is planned.

`tests/scripts/check_mcap_written.py` reads written files, both message rows and typed, with the MCAP Python library
(checking the CRCs), runs `mcap doctor` on them and converts them with `rerun mcap convert`. The nightly
`mcap-interop` job runs it.

## Viewing in Rerun and Foxglove

A written file opens in Foxglove as it is. Rerun reads it too, and converts it with `rerun mcap convert out.mcap -o
out.rrd`. Write one file (`df.coalesce(1)`) when you want one recording.

Python can also make a Rerun recording from any table with an Arrow stream, without an MCAP file. Install
`pip install rerun-sdk numpy pyarrow`, then:

<!-- no-run: needs rerun-sdk -->
```python
from krishiv.rerun import to_rrd

rows = to_rrd(df, "run.rrd", time="log_time", entity="robot", by="topic")
```

A struct of `x`, `y`, `z` is logged as a point, `position` and `orientation` as a transform, `format` and `data` as an
image, `latitude` and `longitude` as a geographic point, numbers as scalars and strings as text. Nulls are not logged.

Keep `TMPDIR` and the output folder writable only by people you trust: another user with write access to either can
read, replace or leave behind the recording while it is being exported.

## Filters and splits

- `topics` and `WHERE topic = ...` or `topic IN (...)` skip the chunks that hold none of those topics.
- `startTime`, `endTime` and `WHERE log_time ...` skip the chunks whose time range, from the chunk index, lies outside.
- A file is read through its chunk indexes, and split by chunk so one large file is read in parallel, when its
  summary section has statistics, lists every channel and schema, and has a chunk index for every chunk, and the
  chunks' message index records count every message the statistics count (so no message sits outside a chunk), and
  the chunk index fits in the read's memory. The message index regions must not overlap, and the chunk indexes'
  time ranges must cover the statistics' time range. The counts come from the records' lengths in the chunk index when every
  record is just long enough for a whole number of entries and they add up to the statistics, with no read; otherwise
  the head of each record is read for the length of its entries. A file whose records carry extra bytes (a later
  version of the format may add fields) worth exactly as many entries as it has messages outside its chunks is refused
  when all its messages are read, never read with those messages missing. A read with `topics` or a time filter
  reads only the chunks it selects, so it does not see that the counts disagree, and can leave out such a message if
  its time lies inside the chunks' time range; a writer that follows the specification puts no message outside a
  chunk when it writes chunks. Any other file is read whole by one task, from start to end.
- Each chunk read through the chunk index is checked against its message indexes: each channel must have as many
  messages in the chunk as its index lists, or the read fails with `FAILED_READ_FILE.NO_HINT`. Only the counts are
  checked, not each listed message's time or offset. A chunk that topic or time pruning
  skips is not read, so it is not checked; the pruning trusts the chunk index there, as a Parquet reader trusts its
  footer's statistics. Statistics without per-channel counts give the pruning nothing more to check against.
- `count(*)` of the `messages` table without a time filter can be answered from the file's statistics, without
  reading a chunk, when the file is read through its chunk indexes and the per-channel counts add up to the total. With
  `topics`, each chunk's message indexes must also give the same count for each selected channel. A chunk larger
  than `krishiv.mcap.maxChunkBytes` turns this off: the messages are then read, and the read fails only if it must
  read that chunk (with `topics` or a filter that skips it, it does not). Otherwise the messages are read and
  counted. The count trusts the file's statistics and message indexes where they agree, as a Parquet count trusts
  its footer: a file whose chunks hold fewer messages than both claim fails a read of its messages, not its count.

A file without a summary section is read from start to end, in windows of a few MiB: the window bounds each fetch,
not the whole read. The read also holds every channel and schema it has met so far, with their metadata (a file that
defines new channels as it goes grows this), the chunk it is reading and the batch it is building; all of it is
reserved from the read's memory, and a read that needs more than it is granted fails rather than exceed it. On both
paths each chunk is read and decompressed whole, and its CRC (when the chunk records one) and its records are checked
before any message is read from it, so memory follows the chunk's declared size (and, read through the chunk
index, an index of its messages, reserved too). Room for the payloads and schema data a batch copies out of a chunk is
reserved before they are copied. So is room for what is built from a record beyond its bytes: the key-value maps of
Channel and Metadata records, before they are parsed, and with `decode=typed` the `message` column, bounded from each
payload (its list and map elements, each as wide as its type) before the batch is decoded. A batch also closes when
that bound reaches its size, so a message with many wide elements makes a smaller batch. For a JSON payload the bound
also counts its text twice: once for its strings, and once for the copy of a malformed message that fails the read.
Before a typed read decodes a message, room for parsing the channels' schema is reserved too, tens of times the size of
the descriptor set or JSON Schema. A Channel or Metadata record that a linear read meets past its window is fetched
whole, so its map is measured before it is parsed rather than bounded from the record's length.

## Errors

| Situation | Error class |
|---|---|
| no MCAP magic, a truncated file, or a damaged footer or summary | `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` |
| a chunk or record that does not decode, such as a bad checksum or a message on an unknown channel | `FAILED_READ_FILE.NO_HINT` |
| a chunk or record larger than `krishiv.mcap.maxChunkBytes`, refused before it is read | `KRISHIV_COMPRESSED_CHUNK_TOO_LARGE` |
| a chunk compression other than none, `zstd` or `lz4`, a time that does not fit in `bigint`, or a write of a column the format does not take | `KRISHIV_UNSUPPORTED_FEATURE` |
| an option value that is not valid, such as `startTime` after `endTime` | `KRISHIV_INVALID_FORMAT_OPTION_VALUE` |

**Not available yet:** ROS 2 or FlatBuffers output on write, and decoding ROS 2 CDR, `ros1msg`, FlatBuffers, CBOR or MessagePack payloads (read them
as bytes from `payload`). The side tables cannot be written.

## Options

Every option is read from `spark.read.option(key, value)`, matched without regard to case. An unknown option is accepted with a
warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `compression` | `zstd`, `none` | `zstd` | — | The chunk compression of a write. A read takes each chunk's own. |
| `decode` | `envelope`, `typed` | `envelope` | — | How message payloads are returned: envelope (the default) keeps the raw bytes in `payload`; typed decodes protobuf and JSON channels into a `message` struct. |
| `endTime` | string | unset | — | The `log_time` to stop before, exclusive: nanoseconds since the epoch, or a timestamp: RFC 3339 with `Z` or a numeric offset, or `yyyy-MM-dd[ HH:mm:ss[.fff]]` read as UTC (named time zones are not accepted). Chunks that start at or after it are skipped. |
| `ignoreCorruptFiles` | boolean | `false` | `spark.sql.files.ignoreCorruptFiles` | With decode=typed: inference skips a file whose footer or summary cannot be read, as the scan does (`spark.sql.files.ignoreCorruptFiles`). |
| `ignoreMissingFiles` | boolean | `false` | `spark.sql.files.ignoreMissingFiles` | With decode=typed: inference skips a file deleted after it was listed, as the scan does (`spark.sql.files.ignoreMissingFiles`). |
| `includeSchema` | boolean | `false` | — | Whether the messages table also has `schema_encoding` and `schema_data`, the channel's schema as stored. A write needs them for a channel with a schema. |
| `krishiv.mcap.maxChunkBytes` | integer 1 to 1073741824 | `268435456` | — | The most bytes one chunk (its records, compressed and uncompressed) or record may hold; a larger one fails with KRISHIV_COMPRESSED_CHUNK_TOO_LARGE before it is inflated. |
| `messageSchema` | string | unset | — | With decode=typed on JSON channels: the message struct as a DDL string (e.g. `x DOUBLE, label STRING`), instead of one derived from the channel's JSON Schema. |
| `schemaName` | string | unset | — | The Protobuf message name of a typed write, `package.Name` of at most 255 bytes (default `krishiv.Message`). Foxglove picks its panels by this name, such as `foxglove.CompressedImage` or `foxglove.LocationFix`; the `message` struct's fields must be that schema's. |
| `startTime` | string | unset | — | The earliest `log_time` to read, inclusive: nanoseconds since the epoch, or a timestamp: RFC 3339 with `Z` or a numeric offset, or `yyyy-MM-dd[ HH:mm:ss[.fff]]` read as UTC (named time zones are not accepted). Chunks that end before it are skipped. |
| `table` | `messages`, `channels`, `schemas`, `attachments`, `metadata` | `messages` | — | What to read: messages (the default, one row per message), or the side tables channels, schemas, attachments or metadata. |
| `timeZone` | string | `UTC` | `spark.sql.session.timeZone` | With decode=typed on JSON channels: the time zone of timestamps without an offset, as the JSON reader's timeZone. |
| `topic` | string | unset | — | The topic of every message of a typed write (rows with a `message` struct and no `topic` column). |
| `topics` | string | unset | — | A comma-separated list of topics to read, each the exact topic name (spaces are not trimmed: `/a,/b` names `/a` and `/b`, while `/a, /b` names `/a` and a topic that starts with a space); unset reads every topic. Chunks without a listed topic are skipped. A topic whose name holds a comma, or the empty topic name, cannot be listed here: in an envelope read, select it with `WHERE topic = ...`, which also skips the chunks without it. A typed read infers its message type from the channels `topics` selects (every channel when unset), before any `WHERE`, so `WHERE topic` does not narrow that choice. |

<!-- docs-io:options:end -->

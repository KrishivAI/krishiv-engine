---
description: "Stream rows from a Python program into a Delta or Iceberg table of a Krishiv server, with the producer's offset in the same table commit, so that a restart writes no row twice."
---

# Push rows into a table

A queue consumer, a change feed or a device gateway has new rows all the time. `krishiv.ingest` keeps one stream open to
a Krishiv server and sends the rows as they come. The server commits them every few seconds, together with the
producer's position (its *offset*). After a crash the producer reads that offset back and goes on after it.

The table must exist, in Delta or Iceberg format. The client needs `pyarrow`, and a server that listens on its Connect
port.

## Send rows

<!-- no-run: needs a running server with the table `events` -->
```python
import pyarrow as pa
import krishiv.ingest

schema = pa.schema([("id", pa.int64()), ("name", pa.string())])

with krishiv.ingest.open_stream(
    "grpc://localhost:15002", table="events", stream_id="orders-0", schema=schema
) as stream:
    for offset, batch in source.read_after(stream.committed):
        stream.append(batch, offset)
```

`source` stands for your own reader. It yields record batches with the offset of each batch's last row.

- `stream.committed` is the last offset in the table, or `None` for a new stream. Start after it.
- `append` returns when the batch is queued, not when it is in the table. It waits while more than
  `max_pending_bytes` (256 MiB) are not committed.
- `flush()` waits until every row appended so far is in the table. It does not make the server commit sooner.
- Leaving the `with` block commits the rest. Leaving it with an exception does not wait: read `committed` after the next
  open.
- Columns are matched to the table's by name.
- `token=` is the bearer token of a server with authentication. Use a `grpc+tls://` address with it: with `grpc://` the
  token is sent in plain text.

## When each row is written once

The rows and the offset are one table commit, so the table never holds one without the other. This gives each row once
if your producer keeps two rules:

1. The same rows always have the same offsets. A Kafka offset or a log position works; a counter that restarts does not.
2. It can read again every row after `stream.committed`.

The client keeps each batch until its commit is answered. When the connection or the server goes away, it opens the
stream again and sends what the table does not hold, for up to `retry_timeout` seconds (300) without a commit. Only the
first connection is not tried again: `open_stream` raises at once.

Pass `resume=True` once the stream has written to the table. If the table then has no offset for the stream, for example
because it was dropped and made again, the open fails with `KRISHIV_INGEST_MARK_LOST` instead of starting over.

A Delta table with the property `delta.setTransactionRetentionDuration` takes no stream
(`KRISHIV_INGEST_MARK_EXPIRES`): a checkpoint could drop the offset of a quiet stream and keep its rows, and the rows
would then be sent twice. Krishiv does not change this property; remove it with Spark (`ALTER TABLE ... UNSET
TBLPROPERTIES`). Then open a stream that has written before with `resume=True`.

## Stream ids

A stream id is 1 to 64 letters, digits, `_` or `-`. One program at a time uses it. When a second program opens the same
id on the same server, the older stream ends at once with `KRISHIV_INGEST_FENCED`. On another server both stay open: a
commit fails with that error when the table no longer holds the offset its stream knows, whichever stream opened first. Use one id per partition of the source, and keep it across restarts.

The offset is the last one committed, not the last one visible: after a table is rolled back, the rows the rollback
removed are not sent again.

Push ingest is refused while `krishiv.write.idempotencyKey` is set: the offsets already keep rows from being written
twice.

An Iceberg table holds the offsets of at most 1,000 stream ids. Its rows go to `main` only: while `spark.wap.branch` or `spark.wap.id`
is set on a session and the table has `write.wap.enabled`, push ingest is refused with `KRISHIV_UNSUPPORTED_FEATURE`,
because the offsets belong to the whole table and would outlive a dropped branch.

## How often the server commits

The server commits 5 seconds after the first row that waits, or at 128 MiB. `linger=` sets another time, at least 1
second. Streams into one table on one server that wait at the same moment, with the same user, session settings and
Arrow schema, share a commit, each with its own offset; the
earliest deadline counts for all of them. A stream that closes while others wait gets its answer with that commit. A row
that the table cannot take ends only its own stream.

Every commit adds a table version and at least one file. Use a longer `linger` when nobody reads the rows at once, and
[compact the table](lakehouse-tables.md) from time to time.

## Errors

`append`, `flush` and `close` raise `krishiv.ingest.IngestException` when sending again cannot help. `getCondition()` is
the error class:

| Class | Meaning |
|---|---|
| `KRISHIV_INGEST_FENCED` | Another program uses the stream id. |
| `KRISHIV_INGEST_MARK_EXPIRES` | The Delta table has the property `delta.setTransactionRetentionDuration`, which can drop the stream's offset. |
| `KRISHIV_INGEST_MARK_LOST` | `resume=True`, but the table has no offset of the stream. |
| `KRISHIV_INGEST_UNSUPPORTED_TABLE` | The table is a view, is in a catalog that only reads, or has a format other than Delta or Iceberg. |
| `KRISHIV_INGEST_STREAM_ID` | The stream id is not valid. |
| `KRISHIV_INGEST_LIMIT` | A limit stayed reached for `retry_timeout`: 16 streams a session, 256 a server, or 1,000 stream ids in an Iceberg table. |
| `None` | The server could not be reached. |

The full list is in the [error reference](../reference/errors/krishiv.md).

## See the streams of a server

<!-- no-run: needs a server with ingest streams -->
```sql
SELECT stream_id, state, committed_offset, rows, commits, oldest_uncommitted_at, error_class
FROM system.ingest_streams;
```

One row is one call, so a stream that was opened again has several. You see your own; the `MONITOR` privilege shows all
of them. The columns are in the [system table reference](../reference/system-tables.md).

## Rust

The crate `krishiv-flight-sql` has the same client behind its feature `client`:

```rust,ignore
use krishiv_flight_sql::{IngestOptions, IngestStream};

let channel = tonic::transport::Endpoint::from_static("http://localhost:15002")
    .http2_keep_alive_interval(std::time::Duration::from_secs(20))
    .keep_alive_while_idle(true)
    .connect()
    .await?;
let mut stream = IngestStream::open(channel, schema, IngestOptions::new("events", "orders-0")).await?;
let mut rows = source.read_after(stream.committed());
while let Some((batch, offset)) = rows.next().await {
    stream.append(&batch, offset).await?;
}
let committed = stream.close().await?;
```

The keep-alive lets the client notice a server that is gone without a word. Call `close`: when a
stream is only dropped, the rows that still wait may not reach the table.

## Other languages

Any other Arrow Flight client can send rows. The messages are described in
[Arrow Flight SQL](flight-sql.md#push-streams).

---
description: "Apache Fluss: the options, column types and guarantees of the source and the sink. Not usable from a session yet."
---

# Apache Fluss

**Source: not yet. Sink: not yet.** The `krishiv-connectors-fluss` crate holds a source and a sink for the log tables of Apache
Fluss, but `format("fluss")` is not registered with a session yet, and no release artifact includes it. Until then `format("fluss")`
fails with an error. This page describes what the crate does. It has been tested against a simulated server only, not yet against a
real one.

A Fluss server of version 1.0.0 or newer is required.

**Not supported:** tables with a primary key, lookup joins, rows that Fluss has moved to its remote storage, and rows in a lake table
(Paimon, Iceberg). A read that needs rows from the remote storage fails; it never leaves them out silently.

## Connection

Option names ignore case. An unknown option is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `bootstrapServers` | required | `host:port`. Commas part several servers. |
| `tls` | `true` | `false` allows a connection that is not encrypted. |
| `tlsCaCertificate` | the system's | The certificates to trust, as PEM text. |
| `tlsClientCertificate`, `tlsClientKey` | none | The client's certificate and key, as PEM text. The key is never shown in an error. |
| `username`, `password` | none | The login. The password is never shown in an error. |
| `requestTimeoutMs` | `30000` | How long one request may take; one day at most. |

Fluss 1.0.0 has no TLS. With such a server, set `tls` to `false`, and note that the password and the rows are then sent in plain text.

## Reading

The columns are those of the table. They are read once, when the query starts: a column that is added later is seen after a restart. In
rows older than a column, the column is NULL.

A table must have the log format ARROW, which is Fluss's default. A VARIANT column is refused.

A *split* is a bucket: `0`, `1` and so on. In a partitioned table it is `<partition>/<bucket>`, where the values of several partition
columns are joined with `$`: `2026$eu/0`.

### Stream

| Option | Default | Meaning |
|---|---|---|
| `table` | required | `database.table`. |
| `startingOffsets` | `latest` | `latest`, `earliest`, or a JSON object with a position for each split. |
| `startingTimestamp` | none | Milliseconds since 1970, in place of `startingOffsets`. |
| `maxOffsetsPerTrigger` | none | How many rows a micro-batch takes, divided evenly among the splits; at least one for each. |
| `failOnDataLoss` | `true` | Whether to fail when rows are gone before they were read. |

- **Start.** The starting options count only for a new query; a restarted query continues from its checkpoint. A partition that appears
  later is read from its beginning.
- **Position in a split.** In the JSON object a position is `latest`, `earliest` or an offset, always as a string:
  `{"0": "earliest", "1": "250"}`.
- **`startingTimestamp`** counts the time at which the server stored the rows. A time in the future means `latest`.
- **Order.** Rows of a bucket keep their order.
- **Data loss.** A query fails with `KRISHIV_STREAM_SOURCE_DATA_LOSS` when its next rows were deleted, when their partition was dropped,
  or when the table was dropped and made again. With `failOnDataLoss` = `false` it logs a warning and continues with the oldest rows
  there are.

### Batch

A batch read takes the rows between two positions. Both ends are fixed when the table is opened, so scanning it again gives the same
range.

| Option | Default | Meaning |
|---|---|---|
| `startingOffsets` | `earliest` | `earliest`, `latest`, or a JSON object with a position for each split. |
| `startingTimestamp` | none | Milliseconds since 1970, in place of `startingOffsets`. |
| `endingOffsets` | `latest` | `latest`, or a JSON object with a position for each split. |
| `endingTimestamp` | none | Milliseconds since 1970, in place of `endingOffsets`. |
| `table`, `failOnDataLoss` | as for a stream | |

The end is exclusive. Rows of different splits come in no particular order. The option `maxOffsetsPerTrigger` is refused.

## Writing

Rows are appended to an existing table. The only option besides those of the connection is `table`.

- **Columns.** The rows must have every column of the table and no others, in any order. Names are matched without regard to case. The
  types must be those of the table; a value is never converted to another type.
- **Buckets.** In a table with a bucket key, rows with equal keys go to the same bucket, the one Fluss's own clients choose. Otherwise
  each batch goes to the next bucket in turn.
- **Partitions** must exist: a row for a partition that does not is an error.
- **Delivery is at least once.** A micro-batch is finished only after the server has confirmed all of its rows. When one is run again
  after a failure, its rows can be in the table twice.
- A table with a bucket key that is also tiered to a lake (`table.datalake.format`) is refused, because such tables place rows by
  another rule.

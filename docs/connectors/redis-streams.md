---
description: "Redis Streams: the options, columns and guarantees of the source and the sink. Not usable from a session yet."
---

# Redis Streams

**Source: not yet. Sink: not yet.** The `krishiv-connectors-redis` crate holds a source and a sink for Redis Streams, but
`format("redis-streams")` is not registered with a session yet, and no release artifact includes it. Until then
`format("redis-streams")` fails with an error. This page describes what the crate does.

## Connection

Option names ignore case. An unknown option is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `servers` | required | `host:port`, or several with commas: nodes of one cluster, or the sentinels. |
| `streamKey` | required | The key of the stream. A query reads one key. |
| `username`, `password` | none | The login. The password is never shown in an error. |
| `database` | `0` | The number of the database. |
| `tls` | `true` | `false` connects without TLS. |
| `tlsCaCertificate` | the system's | The certificate authority to trust instead, as PEM text. |
| `tlsClientCertificate`, `tlsClientKey` | none | A client certificate and its key, as PEM text. |
| `sentinelMaster` | none | The name of the master. `servers` are then the sentinels that know it. |
| `sentinelUsername`, `sentinelPassword` | none | The login of the sentinels. |
| `requestTimeoutMs` | `30000` | How long one request may take; one day at most. |

The redirects of a Redis Cluster are followed.

## Reading

Each row is one entry of the stream.

| Column | Type | Content |
|---|---|---|
| `value` | BINARY | The first field named `value`, or as `valueField` says. NULL if the entry has none. |
| `fields` | ARRAY<STRUCT<key: STRING, value: BINARY>> | The other fields, in their order. A name that is not UTF-8 has its wrong bytes replaced. |
| `id` | STRING | The id of the entry. |
| `timestamp` | TIMESTAMP | The time in the id. NULL if it is outside the range of a timestamp. |
| `stream` | STRING | The key of the stream. |

### Stream

| Option | Default | Meaning |
|---|---|---|
| `startingOffsets` | `latest` | `latest`, `earliest`, or a JSON object with the key and the first id to read: `{"orders": "1700000000000-0"}`. |
| `startingTimestamp` | none | Milliseconds since 1970, in place of `startingOffsets`. It is compared with the time in the ids. |
| `maxOffsetsPerTrigger` | none | The most rows a micro-batch takes. |
| `maxRecordsPerFetch` | `1000` | The most entries one request returns; at most 100000. |
| `failOnDataLoss` | `true` | Whether to fail when entries are gone before they were read. |
| `valueField` | `value` | The field that becomes the column `value`. |

- **Start.** The starting options count only for a new query; a restarted query continues from its checkpoint. An id in the future
  waits for entries after it.
- **No consumer groups.** The query keeps its own position, and the server is not told what was read. Nothing removes entries that
  were read: trim the stream yourself, or with `maxLength` where it is written.
- **Missing key.** A key that does not exist is read as an empty stream, with one warning in the log.
- **`maxOffsetsPerTrigger`.** The end of a micro-batch is found by reading its entries, and they are then read again. This doubles
  the reads.

### Data loss

A query fails with `KRISHIV_STREAM_SOURCE_DATA_LOSS` when entries were trimmed or deleted before it read them, or when the key was
deleted or made again. With `failOnDataLoss` = `false` it logs a warning and continues with what is left.

- `failOnDataLoss` = `true` needs Redis 7.0 or later, which counts the entries added to a stream. `false` works from Redis 6.2.
- After a start at an id or a timestamp, entries that are trimmed before they were read are not noticed until the query has once read
  to the end of the stream. Deleted entries are.
- A read with an end (`endingOffsets`) also fails for a deletion after the end when Redis cannot show that it was after it:
  the server keeps only the greatest deleted id and a count of removed entries. `failOnDataLoss` = `false` reads the range.
- Replicas are not always up to date. When a failover loses entries that the query has not seen, nothing shows that they existed.
- After `XSETID`, or after a stream was restored from an older copy, the server's counts may be wrong, and losses can be missed or
  reported when there were none.

### Batch

A batch read takes the entries between two positions. Both ends are fixed when the table is opened, so scanning it again gives the same
range.

| Option | Default | Meaning |
|---|---|---|
| `startingOffsets` | `earliest` | `earliest`, or a JSON object as for a stream. |
| `startingTimestamp` | none | Milliseconds since 1970, in place of `startingOffsets`. |
| `endingOffsets` | `latest` | `latest`, or a JSON object with the key and the id to stop before. |
| `endingTimestamp` | none | Milliseconds since 1970, in place of `endingOffsets`. |
| `maxRecordsPerFetch`, `failOnDataLoss`, `valueField` | as for a stream | |

The end is exclusive. The option `maxOffsetsPerTrigger` is refused.

## Writing

| Column | Type | Content |
|---|---|---|
| `value` | BINARY or STRING | Written as the field `value`, or as `valueField` says. |
| `fields` | ARRAY<STRUCT<key: STRING, value: BINARY>> | More fields, written after it. |
| `stream` | STRING, optional | The key to write to, in place of `streamKey`. |

One of `value` and `fields` is required. Other columns are not written. A NULL `value` is left out; a row without any field is an error.

| Option | Default | Meaning |
|---|---|---|
| `maxLength` | none | Trims the stream to about this many entries as it is written. Redis may keep some more. |
| `deliveryTimeoutMs` | `120000` | How long entries are tried again before the query fails; one day at most. |
| `valueField` | `value` | The field that the column `value` is written to. |

- **At least once.** A micro-batch is complete only after the server has taken each of its entries. After a failure a micro-batch is
  written again, and a request whose answer was lost is sent again, so entries can appear twice.
- **Order.** A task writes its rows in order. After a failed request, later entries of that request can appear twice.
- **Durability.** An entry that the server has taken can still be lost when the server fails: that depends on its persistence and
  replication settings.

## Errors

- `KRISHIV_REDIS_CLIENT_ERROR`: a request to the server failed, or a row cannot be written. It gives the server's error code, never
  its message, an entry's content or a credential.
- `KRISHIV_STREAM_SOURCE_DATA_LOSS`: entries were gone before they were read.
- `KRISHIV_INVALID_FORMAT_OPTION_VALUE`: an option is unknown or has a wrong value.

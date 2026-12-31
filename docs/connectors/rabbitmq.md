---
description: "RabbitMQ: the options, columns and guarantees of the sources for queues and streams and of the sink. Not usable from a session yet."
---

# RabbitMQ

**Source: not yet. Sink: not yet.** The `krishiv-connectors-rabbitmq` crate holds a source for classic and quorum queues, a source
for streams and super streams, and a sink, but `format("rabbitmq")` is not registered with a session yet, and no release artifact
includes it. Until then `format("rabbitmq")` fails with an error. This page describes what the crate does.

A **queue** hands each message out and forgets it once it is acknowledged. A **stream** keeps its messages and is read by offset, so
it can be read again. The connector declares no queue, stream, exchange or binding: they must exist.

## Connection

Option names ignore case. An unknown option is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `url` | required | `amqps://host:5671` or `amqp://host:5672` for a queue and for writing; `rabbitmq-stream+tls://host:5551` or `rabbitmq-stream://host:5552` for a stream. Commas separate several hosts. Credentials and the virtual host are not allowed in it |
| `username`, `password` | required without a client certificate | The login. `password` may be `secret('scope','key')` |
| `virtualHost` | `/` | The virtual host |
| `tls` | `true` | Must agree with the scheme of `url`: a plain connection needs `false` |
| `tlsCaCertificate` | the system's | The authorities to trust, as PEM text (not the name of a file) |
| `tlsClientCertificate`, `tlsClientKey` | none | The client's certificate and key, as PEM text; each needs the other |
| `requestTimeoutMs` | `30000` | How long one request may take |
| `reconnectTimeoutMs` | `300000` | How long a broken connection is retried before the query fails |

Both times are at most one day.

## Reading a queue

Set `queue`. The messages go into an inbox under the query's checkpoint and are acknowledged after that.

| Column | Type | Meaning |
|---|---|---|
| `value` | BINARY | The payload |
| `exchange` | STRING | The exchange it was sent to; empty for the default one |
| `routingKey` | STRING | Its routing key |
| `redelivered` | BOOLEAN | The broker handed it out before |
| `timestamp` | TIMESTAMP | The time the sender set, in whole seconds, or NULL |
| `messageId`, `contentType` | STRING | As the sender set them, or NULL |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>> | With `includeHeaders` |

The payload is not decoded: use `from_json`, `from_avro` or `from_protobuf`.

| Option | Default | Meaning |
|---|---|---|
| `queue` | required | The name of the queue |
| `receivers` | `1` | Consumers, each with its own connection; at most 256 |
| `includeHeaders` | `false` | Adds the column `headers` |
| `inboxMaxBytes` | `8388608` | A segment of the inbox is written at this size |
| `inboxMaxDelay` | `500` | Or after this many milliseconds |
| `inboxMaxBacklogBytes` | `1073741824` | Receiving pauses while this much is not yet processed |

- A queue has no position to start from: `startingOffsets`, `startingTimestamp` and `maxOffsetsPerTrigger` are refused.
- It cannot be read by a batch query, nor with the triggers `Once` and `AvailableNow`.
- With more than one receiver the order of the queue is not kept.

## Reading a stream

Set `stream` or `superStream`. Each stream, and each partition of a super stream, is one split.

| Column | Type | Meaning |
|---|---|---|
| `value` | BINARY | The body, or NULL when the message has none |
| `offset` | BIGINT | Its offset in the stream |
| `timestamp` | TIMESTAMP | When the broker stored it |
| `stream` | STRING | The stream it came from |
| `messageId`, `contentType` | STRING | As the sender set them, or NULL |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>> | With `includeHeaders` |

| Option | Default | Meaning |
|---|---|---|
| `stream` or `superStream` | one is required | The name |
| `startingOffsets` | `latest`; batch `earliest` | `earliest`, `latest`, or JSON by stream: `{"events": 42}`, where a value may also be `"earliest"` or `"latest"`. A batch query cannot start at `latest` |
| `startingTimestamp` | none | Milliseconds since 1970; not together with `startingOffsets`. With no message that new, the query begins at the end of the stream at its start, so it also reads an older time that is written later |
| `endingOffsets`, `endingTimestamp` | `latest` | The end of a batch query, in the same forms |
| `maxOffsetsPerTrigger` | none | At most this many offsets in one micro-batch; streaming only |
| `failOnDataLoss` | `true` | `false` goes on when messages were deleted before they were read |
| `advertisedAddresses` | `true` | Connect to the address the broker gives for the stream's leader. `false` stays with the hosts of `url`, for a load balancer or a container |
| `includeHeaders` | `false` | Adds the column `headers` |

- The position is kept in the query's checkpoint only. The broker is told nothing, so it does not hold messages back for the query:
  set the stream's retention longer than the longest pause of the query.
- Offsets can have gaps, because the broker uses some for its own entries.

### Guarantees

- **Queue:** no message is lost once it is in the queue, and a message can come twice, after a restart or a broken connection. The
  queue's own limits on length and age drop messages without notice.
- **Stream:** each message is read once, in the order of its stream. If the retention deleted messages that were not read, the query
  fails with `KRISHIV_STREAM_SOURCE_DATA_LOSS`, or goes on at the earliest one left with `failOnDataLoss = false`.
- A stream that was deleted and made again is noticed while it is shorter than the position of the query or than an
  end the query has seen since it started. With
  `failOnDataLoss = false` the query then goes on at the new end and skips the messages already there. With
  `advertisedAddresses = false` a replica that is behind looks the same, so the query first waits up to
  `reconnectTimeoutMs` for the stream to reach its position and the end the query saw before; a replica that stays
  behind longer counts as a new stream. A new stream that reaches both in that time is told from a replica by the time
  of the last message the query saw. The checkpoint holds only the position, so after a restart the query has seen
  none: a new stream that reaches the position before the query first looks, or while it waits for it, is read from
  the position on, and its messages below the position are skipped.

### Speed

A queue is limited by one connection for each receiver: raise `receivers`. A super stream is read with one task for each partition.

## Writing

| Column | Type | Meaning |
|---|---|---|
| `value` | BINARY or STRING | The payload; NULL is an error |
| `routingKey` | STRING | Where it goes; needed unless the option is set |
| `messageId`, `contentType` | STRING | Optional |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>> | Optional; a key at most once in a row |

Other columns are not written.

| Option | Default | Meaning |
|---|---|---|
| `exchange` | the default exchange | It routes to the queue or stream that `routingKey` names |
| `routingKey` | the column | Wins over the column |

- **At least once:** a commit waits until the broker confirmed every message. After a failure the rows of the batch are sent again.
- **Nothing goes missing on the way:** a message that no queue takes fails the query.
- Messages are persistent. Whether they survive a restart of the broker also depends on the queue being durable.
- **Order:** the rows of one task keep their order unless a batch is sent again.
- The broker gives the header keys `CC` and `BCC` a meaning of their own: they add routing keys.
- Routing keys, message ids, content types and header keys have at most 255 bytes, a message at most 512 MiB.

## Errors

- `KRISHIV_RABBITMQ_CLIENT_ERROR`: the broker refused a request or could not be reached, or a row cannot be sent. The message has the
  broker's code, never its text.
- `KRISHIV_STREAM_SOURCE_DATA_LOSS`: messages of a stream were deleted before they were read.
- `KRISHIV_INVALID_FORMAT_OPTION_VALUE`: an option has a wrong value.

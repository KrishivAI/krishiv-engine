---
description: "NATS JetStream: the options, columns and guarantees of the source and the sink. Not usable from a session yet."
---

# NATS JetStream

**Source: not yet. Sink: not yet.** The `krishiv-connectors-nats` crate holds a source and a sink for NATS JetStream
streams, but `format("nats")` is not registered with a session yet, and no release artifact includes it. Until then
`format("nats")` fails with an error. This page describes what the crate does.

Core NATS subjects, without a stream, are not read or written: a message sent there is gone once it is delivered, so a
query could not read it again after a failure.

## Connection

Option names ignore case. An unknown option is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `servers` | required | `host:port` of one or more servers, with commas between them. |
| `stream` | required for reading | The name of the stream. For the sink it is optional: the stream that must take the messages. |
| `domain` | none | The JetStream domain. |
| `username`, `password` | none | Login with a user name and a password. Each needs the other. |
| `token` | none | Login with a token. |
| `tls` | `true` | Whether the connection uses TLS. Plain text needs `false`. |
| `tlsCaCertificate` | the system's | The root certificates to trust, as PEM text. |
| `tlsClientCertificate`, `tlsClientKey` | none | The client's certificate and key, as PEM text. Each needs the other. |
| `requestTimeoutMs` | `30000` | How long one request may take. |

Only one of `username` and `token` may be set. Logins that sign with an NKey, such as a credentials file, are not
supported yet. `password`, `token` and `tlsClientKey` are never shown in plans, logs or errors. Krishiv connects only to the servers in `servers`: it ignores other servers that a cluster
announces.

## Reading

| Column | Type | Content |
|---|---|---|
| `value` | BINARY | The payload. |
| `subject` | STRING | The subject the message was sent to. |
| `stream` | STRING | The name of the stream. |
| `sequence` | LONG | The message's sequence in the stream. |
| `timestamp` | TIMESTAMP | When the server stored the message. |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>> | The headers. Only with `includeHeaders`. |

### Stream

| Option | Default | Meaning |
|---|---|---|
| `subjects` | all | Read only these subjects, with commas between them. `*` stands for one part and `>` for all the parts that follow. |
| `startingOffsets` | `latest` | Where a new query starts: `earliest`, `latest`, or a sequence as `{"ORDERS": 123}` with the stream's name. |
| `startingTimestamp` | none | Start at the first message stored at or after this time, in milliseconds since 1970. Not together with `startingOffsets`. |
| `failOnDataLoss` | `true` | Whether the query fails when messages it has not read are gone. |
| `maxOffsetsPerTrigger` | none | The most sequences one micro-batch may cover. |
| `maxRecordsPerFetch` | `1000` | The most messages in one request, up to 100000. |
| `includeHeaders` | `false` | Adds the `headers` column. |

- The position is in the query's checkpoint, not in the server. The source reads with short-lived consumers that
  acknowledge nothing, so it leaves nothing behind and does not disturb other consumers.
- The stream must have the `limits` retention policy. Streams with `interest` or `workqueue` retention delete messages
  that others have acknowledged, so a query could not read them again; the source refuses them.
- `maxOffsetsPerTrigger` counts sequences, so with `subjects` a micro-batch can hold fewer messages.
- The server refuses `subjects` that overlap, such as `orders.*` and `orders.new`.

### Data loss

The source compares its position with the stream at the start of each request. With `failOnDataLoss=true` the query fails
with `KRISHIV_STREAM_SOURCE_DATA_LOSS` when:

- the stream's limits deleted messages the query had not read. With `subjects` this counts every message, also those of
  other subjects, because the server does not say which subjects the deleted messages had;
- the stream ends before the position, for example because it was restored from an older copy, or `startingOffsets` names
  a sequence past its end;
- the stream was deleted and made again.

With `failOnDataLoss=false` the query logs a warning and goes on with the messages that are there.

Messages that are missing from the middle of the stream are not reported: those deleted one by one, and those removed by
the limit on messages per subject. The server does not tell them apart from messages that were never wanted.

### Batch

A batch read takes the same options except `maxOffsetsPerTrigger`, and these:

| Option | Default | Meaning |
|---|---|---|
| `startingOffsets` | `earliest` | `earliest` or a sequence, in the form above. `latest` is refused. |
| `endingOffsets` | `latest` | Where the read ends: `latest` or a sequence, in the same form. `earliest` is refused. The sequence itself is not read. |
| `endingTimestamp` | none | End before the first message stored at or after this time, in milliseconds since 1970. |

The end is fixed when the read starts, so messages that arrive later are not in the result.

## Writing

| Column | Type | Content |
|---|---|---|
| `value` | BINARY or STRING | The payload. Required; NULL is an error. |
| `subject` | STRING | The subject. Rows without one use the `subject` option. |
| `id` | STRING | The `Nats-Msg-Id` of the message. Optional. |
| `headers` | ARRAY<STRUCT<key: STRING, value: STRING or BINARY>> | Headers. Optional. Values must be UTF-8 text without line breaks. |

| Option | Default | Meaning |
|---|---|---|
| `subject` | none | The subject of rows that name none. |
| `deliveryTimeoutMs` | `120000` | How long the sink tries to deliver a group of messages before the query fails. |

- **At least once.** A micro-batch is complete when the server has confirmed every message. A micro-batch that runs again
  after a failure sends its messages again.
- **Message ids.** Every message has a `Nats-Msg-Id`: the `id` column, else a `Nats-Msg-Id` in `headers`, else one that
  the sink makes up. The server drops a second message with the same id inside the stream's duplicate window (2 minutes by
  default). The ids that the sink makes up cover its own resends, not a micro-batch that runs again; for that, set `id`
  from the data.
- **Other `Nats-` headers** are an error, because the server gives them a meaning of its own.
- **Order.** The messages of one task are sent in order. When some are not confirmed, the sink sends only those again, so
  they can be stored behind later ones.
- **Durability.** A confirmation means what the stream's storage and replicas mean. A stream in memory with one replica
  loses its messages when that server stops.
- **Append only.** The sink refuses rows that update or delete.

## Errors

| Error class | When |
|---|---|
| `KRISHIV_NATS_CLIENT_ERROR` | A request to the server failed. It names the operation and a reason, not the server's own text. |
| `KRISHIV_STREAM_SOURCE_DATA_LOSS` | Messages the query had not read are gone. |
| `KRISHIV_INVALID_FORMAT_OPTION_VALUE` | An option has a value that cannot be used. |

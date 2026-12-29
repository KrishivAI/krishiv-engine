---
description: "Apache Pulsar: the options, columns and guarantees of the source and the sink. Not usable from a session yet."
---

# Apache Pulsar

**Source: not yet. Sink: not yet.** The `krishiv-connectors-pulsar` crate holds a source and a sink for Apache Pulsar, but
`format("pulsar")` is not registered with a session yet, and no release artifact includes it. Until then `format("pulsar")` fails with
an error. This page describes what the crate does.

## Connection

Option names ignore case. An unknown option is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `serviceUrl` | required | `pulsar+ssl://host:port`. Commas part several hosts. |
| `tls` | `true` | `false` allows a `pulsar://` address, which is not encrypted. |
| `tlsCaCertificate` | the system's | The certificates to trust, as PEM text. |
| `tlsClientCertificate`, `tlsClientKey` | none | The client's certificate and key, as PEM text. The key is never shown in an error. |
| `token` | none | A token to log in with. Never shown in an error. |
| `requestTimeoutMs` | `30000` | How long one request may take; one day at most. |

With a client certificate and no token, the client logs in with the certificate. OAuth 2.0 is not supported.

## Reading

Each row is one message. The messages of a batch are unpacked, one row for each. All of Pulsar's compression codecs are read.

| Column | Type | Content |
|---|---|---|
| `key` | BINARY | The message key, or NULL. |
| `value` | BINARY | The payload, or NULL for a null message. |
| `topic` | STRING | The full name of the topic, without the partition. |
| `partition` | INT | The partition, or NULL when the topic has none. |
| `messageId` | STRING | `<ledger>:<entry>:<batch index>`. |
| `timestamp` | TIMESTAMP | When the message was published. |
| `eventTimestamp` | TIMESTAMP | The event time its producer gave, or NULL. |
| `schemaVersion` | BINARY | The version of the topic's schema, or NULL. |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>> | The message's properties. Only with `includeHeaders`. |

The payload is not decoded: use `from_json`, `from_avro` or `from_protobuf`.

### Stream

| Option | Default | Meaning |
|---|---|---|
| `topic`, `topics` or `topicsPattern` | required, one of them | One topic, a list parted by commas, or `tenant/namespace/pattern` with a regular expression for the name. |
| `startingOffsets` | `latest` | `latest`, `earliest`, or a JSON object with a position for each topic partition. |
| `startingTimestamp` | none | Milliseconds since 1970, in place of `startingOffsets`. |
| `maxOffsetsPerTrigger` | none | About how many rows a micro-batch takes, divided evenly among the partitions. |
| `failOnDataLoss` | `true` | Whether to fail when messages are gone before they were read. |
| `receiverQueueSize` | `500` | How many messages a broker may send ahead; at most 10000. |
| `includeHeaders` | `false` | Adds the column `headers`. |

- **Topics.** A name without a tenant is in `public/default`. Topics that are not persistent are refused. A pattern leaves out Pulsar's
  own topics, whose names begin with `__`.
- **Start.** The starting options count only for a new query; a restarted query continues from its checkpoint. A topic or partition that
  appears later is read from its beginning.
- **`startingTimestamp`** starts at the first message published at or after the time. Producers set that time with their own clocks, so a
  message from a producer whose clock is more than ten seconds off can be missed. A time in the future means `latest`.
- **Position in a partition.** In the JSON object a position is `latest`, `earliest`, `<ledger>:<entry>` or
  `<ledger>:<entry>:<batch index>`, as a string: `{"persistent://public/default/orders-partition-0": "earliest"}`.
- **Order.** Messages of a partition keep their order. A message sent in chunks has the place of its first chunk. A chunked message with a
  part missing is left out, with a warning in the log. The source holds at most 256 MiB while it waits for chunks. A
  message dropped because of this limit counts as data loss (`failOnDataLoss`).
- **`maxOffsetsPerTrigger`.** Pulsar cannot count messages, so the end of a micro-batch is found by reading them, and they are then read
  again. This doubles the reads.

#### The subscription that keeps messages

Pulsar deletes a message once every subscription has acknowledged it. A streaming query therefore makes a durable subscription on each
partition, named `krishiv-<query>-<source>`, and acknowledges messages only after the micro-batch that holds them is committed.

- **The connector never removes the subscription.** Remove it when the query is retired, for example with
  `pulsar-admin topics unsubscribe --subscription <name> <topic>`. Until then Pulsar keeps every message the query has not read, which
  can fill the namespace's backlog quota.
- A namespace can be set to expire subscriptions that are not used. The messages that a stopped query has not read can then be deleted.
- The message TTL of a namespace deletes messages that were not read in time, whatever the subscription says.
- A topic that matches `topicsPattern` has no subscription until the query finds the topic. Messages deleted before that are not seen.

#### Data loss

A query whose next messages are gone fails with `KRISHIV_STREAM_SOURCE_DATA_LOSS`. With `failOnDataLoss` = `false` it logs a warning and
continues from the oldest message. Pulsar does not say which messages it deleted, so the connector compares the first message it
gets with the last one it read. It can report a loss where there was none when the last entry of a ledger was a transaction marker or a
message of an aborted transaction.

### Batch

A batch read takes the messages between two positions. Both ends are fixed when the table is opened, so scanning it again gives the same
range. It makes no durable subscription.

| Option | Default | Meaning |
|---|---|---|
| `startingOffsets` | `earliest` | `earliest`, or a JSON object with a position for each partition. |
| `startingTimestamp` | none | Milliseconds since 1970, in place of `startingOffsets`. |
| `endingOffsets` | `latest` | `latest`, or a JSON object with a position for each partition. |
| `endingTimestamp` | none | Milliseconds since 1970, in place of `endingOffsets`. |
| `topic`, `topics`, `topicsPattern`, `failOnDataLoss`, `receiverQueueSize`, `includeHeaders` | as for a stream | |

The end is exclusive. Rows of different partitions come in no particular order. The option `maxOffsetsPerTrigger` is refused.

## Writing

| Column | Type | Content |
|---|---|---|
| `value` | BINARY or STRING, required | The payload. NULL writes a null message. |
| `key` | BINARY or STRING, optional | The message key. |
| `topic` | STRING | The topic of the row. Required without the option `topic`, and not used with it. |
| `eventTimestamp` | TIMESTAMP, optional | The event time. |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>>, optional | The message's properties. Values must be UTF-8 text. |

Other columns are not written.

| Option | Default | Meaning |
|---|---|---|
| `topic` | none | The topic all rows go to. The broker makes a topic that does not exist if its settings allow that; reading never makes one. |
| `compression` | `none` | `none`, `lz4`, `zlib`, `zstd` or `snappy`. |
| `chunking` | `false` | Sends a message that is larger than the broker's limit in chunks. Without it such a message is an error. |
| `schemaType` | `bytes` | `bytes`, `string`, `json`, `avro` or `protobuf`: the schema the topic is told. The payload is not changed or checked. |
| `schemaDefinition` | none | The schema, as an Avro schema in JSON. Required with `json`, `avro` and `protobuf`. |
| `deliveryTimeoutMs` | `120000` | How long a message is tried again before the query fails; one day at most. |

- **At least once.** A micro-batch is complete only after the broker has confirmed each of its messages. After a failure a micro-batch is
  written again, and a message whose confirmation was lost is sent again, so messages can appear twice. Pulsar transactions are not used.
- **Partitions.** Rows with the same key go to the same partition, the one that Pulsar's Java client chooses by default. Rows without a key are
  spread evenly. The number of partitions is asked again for each micro-batch.
- **Order.** The order of a key holds within one writer task. Repartition by the key first when it must hold across the micro-batch.

## Errors

- `KRISHIV_PULSAR_CLIENT_ERROR`: a request to the broker failed, or a row cannot be written. It gives the broker's error code, never its
  message, a message's content or a credential.
- `KRISHIV_STREAM_SOURCE_DATA_LOSS`: messages were gone before they were read.
- `KRISHIV_INVALID_FORMAT_OPTION_VALUE`: an option is unknown or has a wrong value.

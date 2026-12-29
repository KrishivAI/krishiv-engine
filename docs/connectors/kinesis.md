---
description: "Amazon Kinesis Data Streams: the options, columns and guarantees of the source and the sink. Not usable from a session yet."
---

# Amazon Kinesis

**Source: not yet. Sink: not yet.** The `krishiv-connectors-kinesis` crate holds a source and a sink for Kinesis Data Streams, but
`format("kinesis")` is not registered with a session yet, and no release artifact includes it. Until then `format("kinesis")` fails with
an error. This page describes what the crate does.

It has been tested against stand-ins for the service, not against AWS itself.

## Connection

Option names ignore case. An unknown option is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `streamName` or `streamARN` | required, one of them | The stream. |
| `region` | from the ARN | The AWS region. Required with `streamName`. |
| `awsAccessKey`, `awsSecretKey` | none | The access key. Never shown in an error. |
| `awsSessionToken` | none | The token of a temporary access key. |
| `endpointUrl` | the region's endpoint | Another endpoint, for example a VPC endpoint. |
| `allowHttp` | `false` | Allows an `endpointUrl` without TLS. |
| `requestTimeoutMs` | `30000` | How long one request may take; one day at most. |

## Reading

Each row is one record. Records packed by the Kinesis Producer Library are unpacked, one row for each.

| Column | Type | Content |
|---|---|---|
| `data` | BINARY | The payload. |
| `partitionKey` | STRING | The partition key. |
| `sequenceNumber` | STRING | The record's sequence number. |
| `subSequenceNumber` | BIGINT | The place inside a packed record, 0 otherwise. |
| `shardId` | STRING | The shard. |
| `streamName` | STRING | The stream. |
| `approximateArrivalTimestamp` | TIMESTAMP | When the service received the record. |

### Stream

| Option | Default | Meaning |
|---|---|---|
| `startingOffsets` | `latest` | `latest`, `earliest`, or a JSON object with a position for each shard. |
| `startingTimestamp` | none | Milliseconds since 1970, in place of `startingOffsets`. |
| `maxOffsetsPerTrigger` | none | About how many rows a micro-batch takes, divided evenly among the shards. |
| `maxRecordsPerFetch` | `10000` | The most records one request returns; at most 10000. |
| `failOnDataLoss` | `true` | Whether to fail when records are gone before they were read. |
| `consumerMode` | `polling` | `polling`, or `efo` for enhanced fan-out. |
| `consumerName` | none | The fan-out consumer. Required with `efo`, refused without it. |

- **Start.** The starting options count only for a new query; a restarted query continues from its checkpoint. A shard that appears
  later is read from its beginning. `latest` and timestamps depend on the clock of the machine that runs the query.
- **Position in a shard.** In the JSON object a position is `latest`, `earliest`, a sequence number, or
  `<sequence number>:<sub-sequence number>`, as a string: `{"shardId-000000000000": "earliest"}`.
- **Order.** Records of a shard keep their order. After a shard is split or merged, the new shards are read only once their parents
  have been read to the end, so the order of each partition key holds.
  A continuous or real-time query cannot do that: it fails on a shard made by a split or merge while the stream still
  lists a parent. Use a micro-batch trigger there.
- **`maxOffsetsPerTrigger`.** Kinesis cannot count records, so the end of a micro-batch is found by reading them, and they are then
  read again. This doubles the reads. Each shard gives at least one record, and a packed record is never divided, so a micro-batch can
  be larger than the limit.
- **Data loss.** A query that falls behind the stream's retention period fails with `KRISHIV_STREAM_SOURCE_DATA_LOSS`. With
  `failOnDataLoss` = `false` it logs a warning and continues from the oldest record. Kinesis does not tell which records it has
  dropped, so a query that was stopped for longer than the retention period fails even if no record arrived in that time. The same
  error is given when `startingOffsets` names a sequence number that the shard does not have.

### Enhanced fan-out

With `consumerMode` = `efo`, the service pushes records over a connection for each shard, with read throughput of its own.

- The consumer `consumerName` is registered if it does not exist. **It is never removed.** What AWS charges for enhanced fan-out
  depends on the stream's capacity mode and can include an hourly charge for each registered consumer: check the Kinesis pricing
  page, and remove the consumer yourself when the query is retired.
- Give each query its own consumer name. Two queries with the same name take the connection from each other.
- The end of each micro-batch is still found with ordinary reads, which count against the shared limit of five reads per second and shard.

### Batch

A batch read takes the records between two positions. Both ends are fixed when the table is opened, so scanning it again gives the same
range.

| Option | Default | Meaning |
|---|---|---|
| `startingOffsets` | `earliest` | `earliest`, or a JSON object with a position for each shard. |
| `startingTimestamp` | none | Milliseconds since 1970, in place of `startingOffsets`. |
| `endingOffsets` | `latest` | `latest`, or a JSON object with a position for each shard. |
| `endingTimestamp` | none | Milliseconds since 1970, in place of `endingOffsets`. |
| `maxRecordsPerFetch`, `failOnDataLoss` | as for a stream | |

The end is exclusive. A JSON object must name every shard of the stream and no other. Rows of different shards come in no particular
order. The options `consumerMode`, `consumerName` and `maxOffsetsPerTrigger` are refused.

## Writing

| Column | Type | Content |
|---|---|---|
| `data` | BINARY or STRING, required | The payload. |
| `partitionKey` | STRING, required | 1 to 256 characters. |
| `explicitHashKey` | STRING, optional | The hash key that chooses the shard, in place of the partition key. |

Other columns are not written. A NULL payload or key is an error that names the column.

| Option | Default | Meaning |
|---|---|---|
| `ordered` | `false` | Writes the records of a partition key one after the other. Slower when few keys have many records. |
| `deliveryTimeoutMs` | `120000` | How long the records of one request are tried again before the query fails; one day at most. With `ordered`, the requests of a key follow each other, and each has this time. |

- **At least once.** A micro-batch is complete only after Kinesis has accepted each of its records. After a failure a micro-batch is
  written again, and a request whose answer was lost is sent again, so records can appear twice.
- **`ordered`** keeps the order of a key within one writer task. Repartition by the key first when the order must hold across the
  whole micro-batch. The order is per partition key, also when different keys have the same `explicitHashKey`. A task writes records of
  one key in one request each, so a key with many records makes the write slow.
- **Size.** A record, its key included, may be as large as the stream allows (1 MiB unless the stream was changed). A larger one is an
  error. The sink asks Kinesis for the limit, which needs the permission `kinesis:DescribeStreamSummary`; without it the limit is 1 MiB.
- **Permissions.** `kinesis:PutRecords`, and `kinesis:DescribeStreamSummary` for a stream with larger records.

## Errors

- `KRISHIV_KINESIS_CLIENT_ERROR`: a request to the service failed, or a row cannot be written. It gives the service's error code, never
  its message, a record's content or a credential.
- `KRISHIV_STREAM_SOURCE_DATA_LOSS`: records were gone before they were read.
- `KRISHIV_INVALID_FORMAT_OPTION_VALUE`: an option is unknown or has a wrong value.

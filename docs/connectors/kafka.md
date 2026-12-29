---
description: "Kafka: a preview streaming source for Rust programs from 0.4; no sink and no batch reads."
---

# Kafka

**Source: `readStream` from Rust, a preview from 0.4. Sink: no. Batch reads: no.** Python, SQL, the CLI and the server cannot read
Kafka yet, and 0.3 has no Kafka support at all.

## Read a topic from Rust

Turn on the `kafka` feature (it turns on `streaming`):

```toml
krishiv = { version = "0.4", features = ["kafka"] }
```

Register the source on the engine runtime, then name it in `read_stream`:

```rust
// Not compiled as a doc test: it needs the `kafka` feature.
use std::sync::Arc;

let runtime = krishiv::EngineRuntime::builder()
    .stream_source(Arc::new(krishiv::kafka::KafkaSourceFactory))
    .build()?;
```

A session of that runtime reads a topic with `format("kafka")` and the options below. Without the registration, `format("kafka")`
fails. [Streaming queries from Rust](../guides/streaming-queries-rust.md) shows how to start, watch and stop a query, and which
operators and sinks run.

The columns are Spark's: `key`, `value`, `topic`, `partition`, `offset`, `timestamp`, `timestampType`, and `headers` with
`includeHeaders`. `key` and `value` are binary.

## Options

The names, checks and messages are those of Spark's Kafka source.

| Option | Meaning |
|---|---|
| `kafka.bootstrap.servers` | the brokers; required |
| `subscribe` | topics, separated by commas |
| `subscribePattern` | a Java regular expression; the topics in whose name it matches some part, as in Spark; write `^logs$` for one whole name |
| `assign` | partitions as JSON, `{"topic":[0,1]}` |
| `startingOffsets` | `latest` (the default), `earliest`, or JSON with an offset per partition |
| `startingTimestamp` | start at the first record at or after this time, in milliseconds since 1970, in every partition |
| `startingOffsetsByTimestamp` | the same with a time per partition, as JSON, `{"topic":{"0":1000}}` |
| `startingOffsetsByTimestampStrategy` | for a partition without a record that late: `error` (the default) fails the query, `latest` starts at its end |
| `minOffsetsPerTrigger` | fewest new records that start a batch |
| `maxTriggerDelay` | longest time `minOffsetsPerTrigger` holds a batch back, `15m` by default |
| `maxOffsetsPerTrigger` | most records in one batch |
| `minPartitions` | fewest offset ranges a batch is cut into; large partitions are split to reach it. One task still reads all ranges of a partition, see [Limits](#limits) |
| `maxRecordsPerPartition` | most records in one offset range of a partition |
| `failOnDataLoss` | `true` (the default) fails the query when records it has not read are gone; `false` goes on without them |
| `includeHeaders` | adds the `headers` column |
| `fetchOffset.numRetries`, `fetchOffset.retryIntervalMs` | retries when offsets are looked up |
| `kafkaConsumer.pollTimeoutMs` | how long a read waits for records |
| `kafka.*` | settings of the Kafka client, such as TLS and SASL; their values never appear in an error |

Give exactly one of `subscribe`, `subscribePattern` and `assign`.

`Trigger.Once` reads everything available in one batch: `minOffsetsPerTrigger` and `maxOffsetsPerTrigger` do not hold, as in
Spark. With `Trigger.AvailableNow`, `minOffsetsPerTrigger` still applies, as in Spark: when fewer records than that are left
and the last batch was less than `maxTriggerDelay` ago, the run ends and the next run reads them.

## Limits

- **A topic that was deleted and created again is not noticed.** With `checkpointLocation`, a query that is started again goes on from
  the offsets in its checkpoint. It does not compare the topic's id, so give a query over a recreated topic a new checkpoint folder.
- **Lost records are only logged.** With `failOnDataLoss=false` the source logs a warning when records are gone. They are not in the
  query's count of lost data.
- **No data time.** The query does not report up to which time its data is complete.
- **Not under an egress policy.** The Kafka client connects to the brokers itself and cannot follow `krishiv.io.egress.*`. In a process
  that enforces that policy the source is refused with `KRISHIV_CONNECTOR_UNAVAILABLE`.
- **One task per partition.** Spark hands the ranges of a divided partition to several tasks; Krishiv reads them one after the other
  in the task that owns the partition. `minPartitions` above the number of partitions therefore does not make a batch faster, nor
  spread a skewed partition. The rows are the same.
- **No schema of your own.** The source has a fixed schema, as in Spark.

## What to do instead

For a sink, a batch read or Python: land the topic as files (Parquet or JSON) with the tool you use today and read them with
[Reading and writing files](../io/index.md), or write a batch reader with a [Python data source](python-data-sources.md) (for example
over `kafka-python`).

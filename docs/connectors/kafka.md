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
| `assign` | partitions as JSON, `{"topic":[0,1]}`; give this or `subscribe`, not both |
| `startingOffsets` | `latest` (the default), `earliest`, or JSON with an offset per partition |
| `maxOffsetsPerTrigger` | most records in one batch |
| `maxRecordsPerPartition` | most records one read task takes from a partition |
| `failOnDataLoss` | `true` (the default) fails the query when records it has not read are gone; `false` goes on without them |
| `includeHeaders` | adds the `headers` column |
| `fetchOffset.numRetries`, `fetchOffset.retryIntervalMs` | retries when offsets are looked up |
| `kafkaConsumer.pollTimeoutMs` | how long a read waits for records |
| `kafka.*` | settings of the Kafka client, such as TLS and SASL; their values never appear in an error |

Refused: `subscribePattern`, `minOffsetsPerTrigger`, `maxTriggerDelay`, `startingTimestamp` and `startingOffsetsByTimestamp`.
`minPartitions` is ignored with a warning.

## Limits

- **Temporary checkpoint only.** `checkpointLocation` is refused, so a query that is started again begins at `startingOffsets`, not where
  it stopped.
- **Not under an egress policy.** The Kafka client connects to the brokers itself and cannot follow `krishiv.io.egress.*`. In a process
  that enforces that policy the source is refused with `KRISHIV_CONNECTOR_UNAVAILABLE`.
- **No schema of your own.** The source has a fixed schema, as in Spark.

## What to do instead

For a sink, a batch read or Python: land the topic as files (Parquet or JSON) with the tool you use today and read them with
[Reading and writing files](../io/index.md), or write a batch reader with a [Python data source](python-data-sources.md) (for example
over `kafka-python`).

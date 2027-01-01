---
description: "Kafka: a preview streaming source for Python, Spark Connect clients and Rust from 0.4; no sink and no batch reads."
---

# Kafka

**Source: `readStream`, a preview from 0.4. Sink: no. Batch reads: no.** The Python wheel, the release binary and the Docker
image have the source. SQL cannot read Kafka, and 0.3 has no Kafka support at all.

## Read a topic from Python

The same code runs in the embedded session of the `krishiv` package and in a PySpark client of a `krishiv server`:

```python
# Not run as a doc test: it needs a broker.
events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "broker-1:9092,broker-2:9092")
    .option("subscribe", "events")
    .option("startingOffsets", "earliest")
    .load()
    .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")
)
query = events.writeStream.format("console").start()
```

[Streaming queries from Python](../guides/streaming-queries-python.md) shows how to watch, stop and restart a query, and which
operators and sinks run. There is no package to add: `spark.jars.packages` is not needed.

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
- **No secret references.** A `kafka.*` option takes its value as text; a secret reference in its place is refused.
- **One task per partition.** Spark hands the ranges of a divided partition to several tasks; Krishiv reads them one after the other
  in the task that owns the partition. `minPartitions` above the number of partitions therefore does not make a batch faster, nor
  spread a skewed partition. The rows are the same.
- **No schema of your own.** The source has a fixed schema, as in Spark.

## On a server

The user of a shared server names the brokers, so the server decides which addresses it connects to. A `krishiv server` enforces
the [egress policy](../reference/config/index.md) by default, and the source follows it:

- Each connection goes only to an address the policy allows. This holds for the brokers in `kafka.bootstrap.servers` and for those the
  cluster names in its answers.
- Brokers on private addresses (`10.0.0.0/8`, `127.0.0.1` and so on) are refused until the administrator allows their network, for
  example with `--conf krishiv.io.egress.allowedCidrs=10.20.0.0/16`. Allow only the brokers' network: the setting opens it for
  every outbound connection of the server.
- With an HTTP proxy in `krishiv.io.egress.proxy` the source is refused, because Kafka does not run over that proxy.

A server also refuses, with `KRISHIV_CONNECTOR_UNAVAILABLE`:

- client options that name a file on its disk, such as `kafka.ssl.truststore.location` or a key tab. Give certificates as text
  (`kafka.ssl.truststore.certificates`, `kafka.ssl.keystore.certificate.chain` and `kafka.ssl.keystore.key` with the type `PEM`);
- `AWS_MSK_IAM`, which would sign in with the server's own AWS credentials.

## What to do instead

For a sink or a batch read: land the topic as files (Parquet or JSON) with the tool you use today and read them with
[Reading and writing files](../io/index.md), or write a batch reader with a [Python data source](python-data-sources.md) (for example
over `kafka-python`).

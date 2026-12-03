---
description: "Kafka: not available in 0.3."
---

# Kafka

**Source: no. Sink: no. Streaming: no.** The `krishiv-connectors-kafka` crate and the `kafka` cargo feature exist as reserved names and hold no code in 0.3;
`format("kafka")` has no reader or writer behind it and fails with an error. No artifact reads or writes Kafka, in batch or in a stream.

**What to do instead.** Land the topic as files (Parquet or JSON) with the tool you use today and read them with [Reading and writing files](../io/index.md),
or write a batch reader with a [Python data source](python-data-sources.md) (for example over `kafka-python`).

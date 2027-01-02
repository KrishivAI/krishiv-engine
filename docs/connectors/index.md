---
description: "Every system Krishiv connects to: what is source and sink, batch or streaming, which release artifact has it, and what is not available in 0.3."
---

# Connectors

For files and file formats (Parquet, CSV, JSON, Avro, text) see [Reading and writing files](../io/index.md). This section covers table
formats, catalogs, object stores and other systems.

**Source** means Krishiv reads from it; **sink** means it writes to it. Everything in 0.3 is **batch**: there is no streaming
source or sink yet. The artifact columns are the 0.3 release builds ([what each artifact includes](../get-started/install.md#what-each-artifact-includes)).

| Connector | Source | Sink | Mode | Python wheel | `krishiv` binary | Docker image | Page |
|---|---|---|---|---|---|---|---|
| Delta Lake tables | yes | yes | batch | yes | yes | yes | [Delta](delta.md) |
| Iceberg tables | yes (through a declared REST catalog) | no | batch | yes (0.3.1) | yes | yes | [Iceberg](iceberg.md) |
| Lance tables (source builds: `lance`) | yes | yes | batch | no | no | no | [Lance](lance.md) |
| Iceberg REST catalog | yes | no | n/a | yes (0.3.1) | yes | yes | [Iceberg REST catalog](iceberg-rest-catalog.md) |
| Hive metastore catalog | declared, not served (source builds: `catalog-hive`) | no | n/a | no | no | no | [Hive metastore](hive-metastore.md) |
| AWS Glue catalog | declared, not served (source builds: `catalog-glue`) | no | n/a | no | no | no | [AWS Glue](aws-glue.md) |
| Lance Namespace catalog | declared, lists tables only (source builds: `catalog-lance`) | no | n/a | no | no | no | [Lance Namespace](lance-namespace.md) |
| Unity Catalog | yes (through a declared catalog) | not yet (the write path exists behind `option.write = true`, but `INSERT` is not routed to declared tables) | n/a | yes | yes | yes | [Unity Catalog](unity-catalog.md) |
| Object stores: S3, GCS, Azure | yes | yes | batch | yes | yes | yes | [Object stores](object-stores.md) |
| `hf://` Hugging Face datasets | yes | no | batch | yes | yes | yes | [Object stores](object-stores.md#hugging-face-datasets-hf) |
| `http://`, `https://` | limited | no | batch | yes | yes | yes | [Object stores](object-stores.md#http-and-https) |
| Connector SDK (Rust, experimental) | yes | yes | batch | no (from 0.4, registered from Rust) | n/a | n/a | [Connector SDK](sdk.md) |
| Python data sources | yes | yes | batch | yes | n/a | n/a | [Python data sources](python-data-sources.md) |
| JDBC (PostgreSQL, MySQL, SQL Server) | no | source builds: `jdbc` | batch | no | no | no | [JDBC](jdbc.md) |
| PostgreSQL upsert sink | no | written, not selectable yet | streaming | no | no | no | [PostgreSQL streaming sink](postgresql-streaming-sink.md) |
| Kafka | no (from 0.4, `readStream` from Rust, preview) | no | from 0.4: micro-batch source | no | no | no | [Kafka](kafka.md) |
| Apache Fluss | not yet | not yet | n/a | no | no | no | [Fluss](fluss.md) |
| Amazon Kinesis | not yet | not yet | n/a | no | no | no | [Kinesis](kinesis.md) |
| Apache Pulsar | not yet | not yet | n/a | no | no | no | [Pulsar](pulsar.md) |
| NATS JetStream | not yet | not yet | n/a | no | no | no | [NATS JetStream](nats.md) |
| Redis Streams | not yet | not yet | n/a | no | no | no | [Redis Streams](redis-streams.md) |
| MQTT | not yet | not yet | n/a | no | no | no | [MQTT](mqtt.md) |
| Google Cloud Pub/Sub | not yet | not yet | n/a | no | no | no | [Pub/Sub](pubsub.md) |
| RabbitMQ | not yet | not yet | n/a | no | no | no | [RabbitMQ](rabbitmq.md) |
| Change data capture | no | no | n/a | no | no | no | [CDC](cdc.md) |

## Not available in 0.3

- **JDBC.** No artifact has it: `format("jdbc")` and `USING jdbc` fail. A source build can [write to PostgreSQL, MySQL and SQL Server](jdbc.md). Use a
  [Python data source](python-data-sources.md) for a database, or export the table to Parquet.
- **Kafka and CDC.** No artifact has them. From 0.4 a Rust program can read Kafka as a stream (source builds); the CDC
  crate has a PostgreSQL source that `readStream` does not reach yet. See [Kafka](kafka.md) and [CDC](cdc.md).
- **`cloudFiles` notifications.** The code to read new files from a queue exists, but no session can use it yet; see
  [cloudFiles: file notifications](cloud-files.md).
- **Apache Fluss.** The connector's code exists, but no session can use it yet; see [Fluss](fluss.md).
- **Amazon Kinesis.** The connector's code exists, but no session can use it yet; see [Kinesis](kinesis.md).
- **Apache Pulsar.** The connector's code exists, but no session can use it yet; see [Pulsar](pulsar.md).
- **NATS JetStream.** The connector's code exists, but no session can use it yet; see [NATS JetStream](nats.md).
- **Redis Streams.** The connector's code exists, but no session can use it yet; see [Redis Streams](redis-streams.md).
- **MQTT.** The connector's code exists, but no session can use it yet; see [MQTT](mqtt.md).
- **Google Cloud Pub/Sub.** The connector's code exists, but no session can use it yet; see [Pub/Sub](pubsub.md).
- **RabbitMQ.** The connector's code exists, but no session can use it yet; see [RabbitMQ](rabbitmq.md).
- **Streaming** sources and sinks of any kind, including Python streaming data sources.
- **Iceberg writes**, **Hive metastore**, **Unity Catalog**, **AWS Glue**: see their pages.

## Which artifact has it

| Artifact | Delta | Iceberg | Iceberg REST catalogs | Cloud stores | Flight SQL |
|---|---|---|---|---|---|
| Python wheel (`pip install krishiv`) | yes | yes, from 0.3.1 (0.3.0: no) | yes, from 0.3.1, declared on the session builder | yes | no |
| `krishiv` release binary (0.3.2) | yes | yes | yes | yes | yes |
| Docker image | yes | yes | yes | yes | yes |

The 0.3.2 release binary is built with `server,ui,connect,flight-sql,cloud,delta,iceberg,catalog-iceberg-rest` (no `oidc`, no Kafka). A build without a feature refuses its tables (`DATA_SOURCE_NOT_FOUND` for Delta). Building the `krishiv` binary from source with the
`delta`, `iceberg`, `catalog-iceberg-rest`, `cloud` and `flight-sql` features gives the Docker image's set.

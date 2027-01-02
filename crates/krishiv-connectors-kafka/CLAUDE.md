# krishiv-connectors-kafka

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Real code arrives:** P4.

## Purpose
Kafka source (P4-T020) and sink on krafka, a pure-Rust Kafka client (no librdkafka, no OpenSSL; rustls with aws-lc-rs).
krafka is `=`-pinned (ADR 0016 update 2026-12-17: rdkafka needs OpenSSL for TLS, which is banned).
The source implements the connector SDK's `StreamSource` (`krishiv-connector-sdk`; the engine reads it through
`krishiv_stream::connector::ConnectorSource`): one split per topic partition (`<topic>-<partition>`), offsets as
little-endian `i64` in a version-1 `SourceOffset`, Spark's Kafka source columns.
The sink (`KafkaSink`, feature `session`) implements `krishiv_stream::StreamSink`: at-least-once as Spark's, exactly-once on
request through Kafka transactions (design `P4-kafka-transactions`).
`readStream.format("kafka")` reaches it through `KafkaSourceFactory` and `writeStream.format("kafka")` through
`KafkaSinkFactory` (feature `session`), registered with `EngineRuntimeBuilder::{stream_source,stream_sink}` or the same
methods of `SessionBuilder`; the facade feature `kafka` re-exports this crate. The Python module, `krishiv server` and
`krishiv sql` register both (their `kafka` features, in every released package).

## Layout
- `src/lib.rs` crate root and re-exports.
- `src/connector.rs` `KafkaConnector`: the SDK `Connector` named `kafka`; it opens streams only.
- `src/error.rs` the crate's error constructors: an SDK `ConnectorError` with a registry class, its SQLSTATE and the
  message parameters, from which the engine rebuilds the same registry error.
- `src/testing.rs` (tests only) a `StreamContext` over the engine's host, and an SDK error as the engine reports it.
- `src/options.rs` Spark's Kafka source options: `subscribe`, `subscribePattern`, `assign`, `startingOffsets`,
  `startingTimestamp`, `startingOffsetsByTimestamp` (and `...Strategy`), `minOffsetsPerTrigger`, `maxTriggerDelay`,
  `maxOffsetsPerTrigger`, `minPartitions`, `maxRecordsPerPartition`, `failOnDataLoss`, `includeHeaders`,
  `fetchOffset.numRetries`, `fetchOffset.retryIntervalMs`, `kafkaConsumer.pollTimeoutMs`,
  `partition.metadata.cache.ttl.ms` (Spark 4.3's, accepted for every Spark version), `kafka.*` client keys, validated
  with Spark's error classes. Patterns are Java regexes from the context (`StreamContext::java_pattern`). Tests in `src/options/tests.rs`.
- `src/ranges.rs` Spark's `KafkaOffsetRangeCalculator`: cuts for `maxRecordsPerPartition`, then `minPartitions`. The
  latter needs all ranges of an epoch, so only `StreamSource::read_epoch_units` applies it, `read_units` does not.
  The cuts of one partition all go to the task that owns it (S2 R3), so they add no parallelism; Spark spreads them.
- `src/client.rs` `Client`: the krafka client of a source and, under an address rule, the relay it dials through.
- `src/relay.rs` `AddressRule` (the engine's egress policy as a function of host and resolved addresses) and `Relay`: a
  SOCKS5 server on loopback inside the process, with a random user and password per source. It resolves a broker's name,
  applies the rule and dials exactly the address it checked, so no second lookup can change it; TLS runs end to end
  through it. Every connection passes it, those to advertised brokers too. Tests in `src/relay/tests.rs`.
- `src/source.rs` `KafkaSource`: partition discovery (a missing topic is an error after the retries), offset
  resolution, read-unit planning, data-loss checks (`failOnDataLoss`), the end offsets
  `Trigger.AvailableNow` fixes at the start (lost ones are `KRISHIV_KAFKA_AVAILABLE_NOW_OFFSETS_LOST`), best-effort group commits that never move the
  group back, also after a restart (the first commit reads the group's offsets); tests in `src/source/tests.rs`.
- `src/sink.rs` (feature `session`, as the next three) `KafkaSink`: the at-least-once task writer, and which writer an epoch
  gets. `engine` turns this crate's SDK errors into the engine's; `Shared::failed` is the one way to report a client error.
- `src/sink/marks.rs` exactly-once: progress topic, fencing, reading of the marks, transactional task writer. The mark is the last
  record before the commit; a failed send or commit fails the attempt and is never sent again blindly.
- `src/sink_options.rs` the sink's options (rows never go to the progress topic: refused here, in `target` for the default name, in the task for a `topic` column); `src/sink_rows.rs` rows to records (Spark's `key`/`value`/`topic`/`headers`/`partition`).
- `src/factory.rs` (feature `session`) `KafkaSinkFactory` and `KafkaSourceFactory`: schema, build, the `KafkaV2[..]` description and read limit.
  Both refuse a secret reference, the HTTP proxy of `krishiv.io.egress.proxy` and, on a server, options that name local
  files and `AWS_MSK_IAM` (krafka takes its credentials from the process's environment); the source also a user schema.
  An enforced egress policy becomes their `AddressRule`. Tests in `src/factory/tests.rs`.
- `src/reader.rs` the split reader: fetches a unit's offset range and builds Spark's columns (key, value, topic,
  partition, offset, timestamp, timestampType, headers); a bounded read that gets nothing for
  `kafkaConsumer.pollTimeoutMs` fails, or is data loss when its partition is gone.
  A read without an end waits at the end of the log and fails only when it stays behind it for two timeouts, or when
  the broker refuses an offset inside the log, or at its end, for as long; after a
  truncation (or a topic created again) with `failOnDataLoss=false` it warns and reads again from the earliest offset,
  so records can be read twice.
  A log that ends before the position is `OffsetOutOfRange`. For one refilled past it krafka only moves its position
  back (KIP-320): `went_back` finds that, `truncated` keeps it.
  Not detected: a log refilled past the position when the client has no leader epoch to compare, which is so from a
  seek (opening the reader, also from a checkpoint, and the reader's own `reseek` and `restart`) until its next records:
  an offset carries no epoch.
- `tests/source.rs` end-to-end tests against krafka's in-process `FakeBroker` (feature `test-broker`, dev only).
- `tests/sink.rs` the sink over the same broker, which never expires a transaction (use `abort_transaction`) and does not compact.
- `tests/session.rs` (feature `session`) `readStream` and `writeStream` over the same `FakeBroker`, with a crash between the Kafka
  commit and the manifest.

## Invariants
- `src/` uses no engine crate but `krishiv-connector-sdk`, except `factory.rs` and the sink (feature `session`); the others
  are dev-dependencies.
- One Cargo feature, `session` (the sink and the factories; pulls in `krishiv-session` and the engine crates they need):
  krafka is pure Rust.
- Every client is opened by `Client::connect`, never by krafka's builder: that is where the address rule applies.
- `kafka.*` option values never appear in errors (they may hold credentials).
- Client failures are `KRISHIV_KAFKA_CLIENT_ERROR`; data loss uses Spark's `KAFKA_DATA_LOSS.*` classes.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0028

## Test
`cargo nextest run -p krishiv-connectors-kafka --no-tests=pass` · `cargo clippy -p krishiv-connectors-kafka --all-targets -- -D warnings`

# krishiv-connectors-kafka

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Real code arrives:** P4.

## Purpose
Kafka source (P4-T020) on krafka, a pure-Rust Kafka client (no librdkafka, no OpenSSL; rustls with aws-lc-rs).
krafka is `=`-pinned (ADR 0016 update 2026-12-17: rdkafka needs OpenSSL for TLS, which is banned).
Implements the connector SDK's `StreamSource` (`krishiv-connector-sdk`; the engine reads it through
`krishiv_stream::connector::ConnectorSource`): one split per topic partition (`<topic>-<partition>`), offsets as
little-endian `i64` in a version-1 `SourceOffset`, Spark's Kafka source columns. The sink is a later task.
`readStream.format("kafka")` reaches it through `KafkaSourceFactory` (feature `session`), registered with
`EngineRuntimeBuilder::stream_source`; the facade feature `kafka` re-exports this crate. The
Python module, `krishiv server` and `krishiv sql` register it (their `kafka` features, in every released package).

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
- `src/factory.rs` (feature `session`) `KafkaSourceFactory`: schema, build, the `KafkaV2[..]` description and read limit.
  Refuses a secret reference, a user schema, the HTTP proxy of `krishiv.io.egress.proxy` and, on a server, options
  that name local files and `AWS_MSK_IAM` (krafka takes its credentials from the process's environment). An enforced
  egress policy becomes the source's `AddressRule`. Tests in `src/factory/tests.rs`.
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
- `tests/session.rs` (feature `session`) `readStream` to a sink over the same `FakeBroker`.

## Invariants
- `src/` uses no engine crate but `krishiv-connector-sdk`, except `factory.rs` (feature `session`); the others are
  dev-dependencies.
- One Cargo feature, `session` (the factory; pulls in `krishiv-session` and the engine crates it needs): krafka is pure
  Rust; exactly-once sinks per ADR 0016 when the sink lands.
- `kafka.*` option values never appear in errors (they may hold credentials).
- Client failures are `KRISHIV_KAFKA_CLIENT_ERROR`; data loss uses Spark's `KAFKA_DATA_LOSS.*` classes.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0028

## Test
`cargo nextest run -p krishiv-connectors-kafka --no-tests=pass` · `cargo clippy -p krishiv-connectors-kafka --all-targets -- -D warnings`

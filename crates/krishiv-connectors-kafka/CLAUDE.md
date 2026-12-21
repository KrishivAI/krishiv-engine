# krishiv-connectors-kafka

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Real code arrives:** P4.

## Purpose
Kafka source (P4-T020) on krafka, a pure-Rust Kafka client (no librdkafka, no OpenSSL; rustls with aws-lc-rs).
Implements `krishiv_stream::StreamSource`: one split per topic partition (`<topic>-<partition>`), offsets as
little-endian `i64` in a version-1 `SourceOffset`, Spark's Kafka source columns. The sink is a later task.
Not yet reachable from `readStream`/sessions (that wiring waits on the S9 secrets and system-connector designs).

## Layout
- `src/lib.rs` crate root and re-exports.
- `src/options.rs` Spark's Kafka source options (`subscribe`/`subscribePattern`/`assign`, `startingOffsets`,
  `maxOffsetsPerTrigger`, `failOnDataLoss`, `kafka.*` client keys), validated with Spark's error classes;
  tests in `src/options/tests.rs`.
- `src/source.rs` `KafkaSource`: partition discovery, offset resolution, read-unit planning, data-loss checks
  (`failOnDataLoss`), monotonic best-effort group commits; tests in `src/source/tests.rs`.
- `src/reader.rs` the split reader: fetches a unit's offset range and builds Spark's columns (key, value, topic,
  partition, offset, timestamp, timestampType, headers).
- `tests/source.rs` end-to-end tests against krafka's in-process `FakeBroker` (feature `test-broker`, dev only).

## Invariants
- No Cargo feature: krafka is pure Rust; exactly-once sinks per ADR 0016 when the sink lands.
- `kafka.*` option values never appear in errors (they may hold credentials).
- Client failures are `KRISHIV_KAFKA_CLIENT_ERROR`; data loss uses Spark's `KAFKA_DATA_LOSS.*` classes.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0028

## Test
`cargo nextest run -p krishiv-connectors-kafka --no-tests=pass` · `cargo clippy -p krishiv-connectors-kafka --all-targets -- -D warnings`

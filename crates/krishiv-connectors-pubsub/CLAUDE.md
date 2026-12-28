# krishiv-connectors-pubsub

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
Google Cloud Pub/Sub source and sink over an own gRPC client on `tonic`. `proto.rs` has the messages we use, written by hand,
`connect.rs` opens a connection through the egress policy, `auth.rs` gets access tokens, `client.rs` makes the calls and retries
them, `subscriber.rs` keeps a streaming pull open and extends the deadlines of the messages it handed out. `source.rs` feeds
the inbox of `krishiv-stream` (`inbox/`), one lane per receiver; `sink.rs` writes; `options.rs` holds the options of both.
`fake.rs` is the service the tests talk to.

## Invariants
- A message is acknowledged only after `confirm`, so after its segment is durable. Until then its deadline is extended.
- The service has no position we could store: the offsets count inbox segments, and a change of `receivers` or of the
  subscription needs no marker.
- The source is `may_duplicate` and never `may_lose`, also with an exactly-once-delivery subscription.
- The sink is at least once: `prepare` returns only after the service gave an id for every message. A writer whose call failed
  refuses further calls. A request holds one ordering key; the requests of a key go out one at a time.
- No message content, credential or text from the service in an error; the status code only.
- An `http://` endpoint (the emulator) refuses credentials, so a token never crosses a plain connection.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network are untrusted and give an error, never a panic.

## Why an own client
We own acknowledgement, deadlines and retries (ADR 0028). `google-cloud-pubsub` 1.9.0 does these itself, adds 12 crates and
brings `anyhow`.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`, the Pub/Sub part of section 8.

## Test
`cargo nextest run -p krishiv-connectors-pubsub` · `cargo clippy -p krishiv-connectors-pubsub --all-targets -- -D warnings`
`tests/scripts/pubsub_server.sh` runs `tests/real_server.rs` against Google's emulator in Docker.

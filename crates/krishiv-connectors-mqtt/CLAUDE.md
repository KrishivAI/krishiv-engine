# krishiv-connectors-mqtt

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
MQTT 5 and 3.1.1 source and sink over an own client. `packet.rs` encodes and decodes packets, `connect.rs` opens a connection
(TLS, login), `client.rs` has the session handshake and the publisher, `subscriber.rs` keeps a subscription across reconnects.
`source.rs` feeds the inbox of `krishiv-stream` (`inbox/`), one lane per client id; `sink.rs` writes; `options.rs` holds the
options of both. `fake.rs` is the broker the tests talk to.

## Invariants
- A message is acknowledged only after `confirm`, so after its segment is durable. The client never acknowledges by itself.
- QoS 1 and 2 use a kept session with a fixed client id per lane; no clean start on a kept session, except to forget the empty
  session a data loss left, so that the next start reports the loss again.
- `mqtt.json` (versioned; an unknown version is refused) pins topics, QoS and protocol version. `mqtt-lane-<n>` is written before a lane's
  first acknowledgement; only with it is a missing session a data loss.
- With QoS 1 and 2 a lane that once ran keeps running: the broker holds messages for it.
- QoS 0 is `may_lose` and not `may_duplicate`: an old and a new process share one client id, so the broker gives a message to one.
- The sink is at least once: `prepare` returns only after every message is acknowledged. A writer whose call failed refuses
  further calls.
- No message content, credential or text from the broker in an error; the reason code only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network are untrusted and give an error, never a panic.

## Why an own client
`rumqttc` 0.25.1 pins `rustls-webpki` 0.102, and `cargo deny` reports five certificate-verification advisories with it (2026-12-25).

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-queues.md`, the MQTT part of section 8.

## Test
`cargo nextest run -p krishiv-connectors-mqtt` · `cargo clippy -p krishiv-connectors-mqtt --all-targets -- -D warnings`
`tests/scripts/mqtt_server.sh` runs `tests/real_server.rs` against Mosquitto in Docker.

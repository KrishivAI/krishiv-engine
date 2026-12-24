# krishiv-connectors-jdbc

Database readers behind Spark's `format("jdbc")`, Postgres first (L5). Design: `design/0.3.3-postgres-reader.md`,
ADR 0068 (krishiv-internal).

## Layout
- `connect.rs` (feature `postgres`): dial, TLS, the two checking streams, then the driver, under one time limit.
- `certhash.rs`: the certificate hash SCRAM-SHA-256-PLUS binds to (RFC 5929).
- `signin.rs`: the stream between the socket and the driver that judges the server's sign-in request (design 1.2).
- `dial.rs`: connects, asking the caller's rule about each address right before it is dialled (design 6.5).
- `limits.rs`: bounds the size of each server message and reserves memory for it before the driver buffers it (design 1.2).
- `tls.rs`: the request that asks the server to switch to TLS, and the handshake with each level of certificate check.
- `url.rs`: a `jdbc:postgresql:` URL and the driver options to connection properties, as pgjdbc (design 4.4).
- `options.rs`: Spark's jdbc options.
- `partition.rs`: Spark's partition `WHERE` clauses (`decimal.rs`: its `BigDecimal` rounding).
- `java.rs`: Java's text parsing rules.

## Rules
- The driver answers any sign-in request, so it never reads the server's first message before `signin.rs` passed it.
- A refusal writes no byte, and no error or log holds the password or the URL's parameters.
- Driver, decoders and SQL text take plain data and Arrow; only one module may name engine types.

# krishiv-connectors-jdbc

Database readers behind Spark's `format("jdbc")`, Postgres first (L5). Design: `design/0.3.3-postgres-reader.md`,
ADR 0068 (krishiv-internal).

## Layout
- `signin.rs`: the stream between the socket and the driver that judges the server's sign-in request (design 1.2).

## Rules
- The driver answers any sign-in request, so it never reads the server's first message before `signin.rs` passed it.
- A refusal writes no byte, and no error or log holds the password or the URL's parameters.
- Driver, decoders and SQL text take plain data and Arrow; only one module may name engine types.

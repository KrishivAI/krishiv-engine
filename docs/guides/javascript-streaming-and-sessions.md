---
description: "JavaScript and TypeScript: read a large result in batches, stop a query early, close sessions, and set timeouts, headers and tokens on a remote session."
---

# JavaScript: streaming results and session lifetime

[Get started with JavaScript](../get-started/javascript.md) shows a first query. This guide covers what you need once
results get large or the process lives longer than one script.

## Read a large result in batches

`df.collect()` and `df.toArrow()` read the whole result into memory. For a result that does not fit, or that you can
act on as it arrives, use `df.stream()`. It is an async iterable of Arrow `RecordBatch` values:

```js
import { Session } from "@krishivai/krishiv";

const spark = await Session.builder().getOrCreate();
let rows = 0;
for await (const batch of spark.sql("SELECT * FROM range(100000000)").stream()) {
  rows += batch.numRows;
}
console.log(rows);
await spark.close();
```

Batches arrive in result order. Each one holds Arrow vectors, so read a column with `batch.getChild("id")` instead of
converting every row to an object.

## Stop a query early

Leaving the `for await` loop with `break`, `return` or a thrown error cancels the query on the engine. The engine does
not finish the query and discard the rest. This is the way to take the first rows of a
large result:

```js
for await (const batch of spark.sql("SELECT * FROM big_table").stream()) {
  console.log(batch.numRows);
  break; // the query is cancelled here
}
```

For a fixed number of rows, `df.limit(n)` is cheaper still: the engine plans the limit and never reads past it.

## Close sessions

A session holds the engine (embedded mode) or a connection (remote mode). `await spark.close()` releases it. Where your
runtime supports explicit resource management, a session closes itself at the end of a block:

```js
{
  await using spark = await Session.builder().getOrCreate();
  console.log(await spark.sql("SELECT 1 AS one").collect());
} // closed here, even if the query threw
```

Otherwise use `try` / `finally`, as the [examples](https://github.com/KrishivAI/krishiv-engine/tree/main/js/examples)
do.

## Remote sessions: timeout, token and headers

A remote session talks to a Krishiv server over Arrow Flight SQL. The builder sets the connection:

```js
const spark = await Session.builder()
  .remote("krishivs://krishiv.example.com:443") // krishiv:// is plaintext, krishivs:// is TLS
  .token(process.env.KRISHIV_SERVER_TOKEN)      // the server's bearer token
  .header("x-request-tag", "nightly-report")    // sent with every call
  .timeoutMs(30_000)                            // per call
  .config("spark.sql.session.timeZone", "UTC")  // applied once the session opens
  .getOrCreate();
```

- `token()` applies to remote sessions only; on an embedded session, `getOrCreate()` rejects it with a `KrishivError`.
- Settings given with `config()` are applied to a remote session as it opens. If one is refused, the session is closed
  and the error is thrown, so you never hold a half-configured session.
- `timeoutMs` is the client's per-call limit; the server's own limits (see [resource groups](../deploy/resource-groups.md))
  are separate.

## Errors while streaming

A failure in the middle of a stream is thrown from the `for await` loop as a `KrishivError`, the same type as a failure
at the start, with `errorClass` and `sqlState` when the engine gave them. Rows already yielded stay valid.

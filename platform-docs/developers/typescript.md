---
description: "The TypeScript SDK of Krishiv Data Platform: build it from a checkout, sign in with a token, start a compute, and handle errors, paging and long work."
---

# TypeScript SDK

> **Draft.** The SDK is in development and not released. It is in no package registry, so you build it from a
> checkout of the platform's repository. Names can still change. It cannot wait for long work by itself yet.

The package `@krishiv/platform` calls the platform's [HTTP API](../reference/api/index.md). Paths, parameters and
answers are typed from the API's own description. It is an ES module: use `import`, not `require`.

## Install

You need Node.js and pnpm. This repository uses Node.js 26. Build it in the checkout:

```bash
cd sdks/typescript
pnpm install
pnpm build
```

Then add that folder to your project:

```bash
pnpm add /path/to/checkout/sdks/typescript
```

The samples read `process.env`, so a TypeScript project also needs the types in `@types/node`.

## Sign in

The client takes the address of your installation and a [token](../reference/identity/tokens.md):

```typescript
import { createKrishivClient } from "@krishiv/platform";

const token = process.env.KRISHIV_TOKEN;
if (!token) throw new Error("KRISHIV_TOKEN is not set");

const client = createKrishivClient({ baseUrl: "https://platform.example.com", token });

const { data: me } = await client.GET("/api/v1/me");
```

`KRISHIV_TOKEN` is a name chosen for this page: the client reads no environment variable itself. Use an `https://`
address, because the token goes with every request.

> Use the SDK on a server. In a web page, everyone who opens the page could read the token.

## Example: list the computes and start one

The routes of a workspace take its id, not its name. This finds the workspace `analytics`, lists its computes, then
starts the one named `etl`. It needs a token with the scope `write`.

```typescript
import { ApiError, paginate } from "@krishiv/platform";

async function findWorkspace(name: string) {
  const workspaces = paginate(async (page_token) => {
    const { data } = await client.GET("/api/v1/org/workspaces", { params: { query: { page_token } } });
    return data!;
  });
  for await (const each of workspaces) if (each.name === name) return each;
  throw new Error(`no workspace ${name}`);
}

const workspace = await findWorkspace("analytics");

const computes = paginate(async (page_token) => {
  const { data } = await client.GET("/api/v1/w/{ws}/computes", {
    params: { path: { ws: workspace.id }, query: { page_token } },
  });
  return data!;
});
for await (const compute of computes) console.log(compute.name, compute.state);

try {
  const { data: operation } = await client.POST("/api/v1/w/{ws}/computes/{compute}:start", {
    params: { path: { ws: workspace.id, compute: "etl" } },
  });
  console.log(operation?.id, operation?.state);
} catch (error) {
  if (!(error instanceof ApiError)) throw error;
  console.error(error.status, error.code, error.message, error.supportId);
}
```

Every call names the method and the path as the API writes them. The answer's JSON is in `data`, and `response` is
the plain `Response`. An error status throws, so you do not need to read the `error` field.

## Paging

`paginate` calls your function with the token of each page and gives you one item at a time. Pass the token on as
`page_token`, as above. The first call gets `undefined`. Add `page_size` to `query` to change how many items each
request reads.

## Wait for long work

An operation that takes time answers `202` with an operation. Ask for it until it ends. With `wait_seconds` (at most
30) the server holds its answer until the work ends or the time is over:

```typescript
import type { Operation } from "@krishiv/platform";

async function finished(ws: string, op: string): Promise<Operation> {
  for (;;) {
    const { data } = await client.GET("/api/v1/w/{ws}/operations/{op}", {
      params: { path: { ws, op }, query: { wait_seconds: 30 } },
    });
    if (["succeeded", "failed", "cancelled"].includes(data!.state)) return data!;
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
}
```

This has no time limit of its own: add one if your program needs it. Work of the organization, such as making a
workspace, is at `/api/v1/org/operations/{op}` instead.

A job's run is not such an operation: [Run jobs from an orchestrator](orchestrators.md) shows how to follow one.

## Errors

An answer with an error status throws `ApiError`:

| Field | What it is |
|---|---|
| `status` | The HTTP status. |
| `code` | The API's [error code](../reference/api/index.md#errors), such as `conflict`. |
| `errorClass` | The error class, if there is one. |
| `message` | What went wrong. |
| `supportId` | Quote it when you ask for help. |
| `retryAfterSeconds` | Seconds to wait before you try again, if the server said so. |
| `body` | The whole error as the server sent it. |

If the server cannot be reached, or answers with a redirect, you get the error that `fetch` throws, not an
`ApiError`.

## Retry safely

The client adds a new `Idempotency-Key` to every `POST`. If a call breaks off, you cannot know whether it ran. Set
your own key and send the same request with the same key again: the server runs it once and repeats its
[first answer](../reference/api/index.md#idempotency).

```typescript
const key = crypto.randomUUID();
// Needs an install with the enterprise features: without them a second workspace answers 409.
await client.POST("/api/v1/org/workspaces", {
  params: { header: { "Idempotency-Key": key } },
  body: { name: "reports" },
});
```

## Change something without overwriting

Read the resource, then send its `ETag` with the change. If someone changed it in between, the call throws an
`ApiError` with status 412: read it again and decide.

```typescript
const path = { ws: workspace.id, compute: "etl" };
const { response } = await client.GET("/api/v1/w/{ws}/computes/{compute}", { params: { path } });
await client.PATCH("/api/v1/w/{ws}/computes/{compute}", {
  params: { path, header: { "If-Match": response.headers.get("ETag") ?? undefined } },
  body: { idle_timeout: 900 },
});
```

## Deprecated operations

The first call of an operation that the server marks as deprecated writes one line with `console.warn`, with the date
it stops working if there is one.

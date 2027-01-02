---
description: "The Krishiv Data Platform API: its roots, errors, paging, idempotency, versions and long-running operations."
---

# API overview

Every route of the Platform API is an entry in one route table. The router mounts the table's entries,
`GET /api/v1/version` lists the deprecated ones, and the OpenAPI documents are generated from it. The rules on
this page apply to every route. Each module's own routes are documented on that module's pages.

## Roots

| Root | What it is |
|---|---|
| `/api/v1/` | The public API. Your programs, the console and the CLI call it. |
| `/internal/v1/` | Program-internal: the platform's own programs. Not for your clients. |
| `/internal/compute/v1/` | Compute-internal: computes call the platform here. Not for your clients. |
| `/livez`, `/readyz`, `/metrics` | Health and metrics. Not part of the API. |

The Iceberg REST catalog has its own root, `/iceberg/v1/`, which follows the Iceberg specification instead of
the rules below. See [Iceberg REST catalog](../iceberg-rest/index.md).

Inside the public API, `/api/v1/org/...` addresses the organization, `/api/v1/w/{ws}/...` a workspace, and
`/api/v1/me/...` the caller.

## Requests

- Request bodies and answers are JSON. A body field that the operation does not know is refused with
  `400 invalid_request`, just like a body or query that does not parse.
- A request body is at most 1 MiB, unless the route sets its own limit. A larger body gets `413`.
- The server spends at most 30 seconds on a request. Work that takes longer becomes an
  [operation](#operations).
- An action that is not one of the ordinary methods is a `POST` with a `:verb` suffix:
  `POST /api/v1/w/{ws}/operations/{op}:cancel`.

## Authentication

Sign-in, sessions and tokens belong to the identity pages. The frame itself adds one rule. A request that
changes state (`POST`, `PUT`, `PATCH`, `DELETE`), carries a session cookie and has no `Authorization` header must
also carry an `Origin` that is one of the console's origins and the header `X-Krishiv-Csrf`. Otherwise it is
refused. A program that sends `Authorization` is not subject to this check.

## Errors

Every error answer, from a handler or from the router itself (an unknown path `404`, a wrong method `405`, a body
over the limit `413`), has the same shape:

```json
{
  "error": {
    "code": "invalid_request",
    "message": "The query parameters do not fit this operation: ...",
    "support_id": "4bf92f3577b34da6a3ce929d0e0e4736",
    "details": [{ "field": "page_size", "problem": "..." }]
  }
}
```

- `code`, `message` and `support_id` are always there. The other fields are left out when they are empty.
- `code` is what a program branches on. `message` is one English sentence for a person: never parse it.
- `support_id` is the request's W3C trace id. Every answer, successful or not, also carries it in the
  `X-Request-Id` header. Quote it when you report a problem.
- `details` is a list of `{field, problem}` for `invalid_request`. For `quota_exceeded` and `rate_limited` it is
  an object with the quota's or the limit's facts.
- `class` and `sqlstate` carry a Krishiv or Spark error class and its SQLSTATE when there is one. `hint` says
  what to do next when that is known. `chain` explains a `permission_denied`.

| `code` | Status | Meaning |
|---|---|---|
| `invalid_request` | 400, 405, 413, 422 | A bad or unknown field, a wrong id prefix, a page token used with other filters (`400`). A wrong method (`405`). A body over the limit (`413`). A well-formed request the object cannot take (`422`). |
| `unauthenticated` | 401 | No credential, or one that is not valid. |
| `permission_denied` | 403 | You can see the object but may not do this to it. |
| `quota_exceeded` | 403 | A quota would be exceeded. `details` names it. |
| `not_found` | 404, 410 | The object does not exist, or you may not see it. Both answers are the same (`404`). The object is gone for good (`410`). |
| `conflict` | 409, 412 | A name is taken, or a request with the same idempotency key is still running (`409`). A stale `If-Match` (`412`). |
| `idempotency_mismatch` | 422 | The idempotency key was used before with a different request. |
| `rate_limited` | 429 | Too many requests. `Retry-After` says when to try again; see [Request limits](#request-limits). |
| `not_ready` | 409 | The object is in a state that does not allow this yet. |
| `unavailable` | 503 | A dependency is down. Try again in a minute. |
| `internal` | 500 | Our fault. The `support_id` finds it. |

The list of codes is open. A later release may add a code, but no code is ever renamed. A client that meets a
code it does not know acts on the HTTP status.

## Paging

Lists use cursor paging only. A request takes `page_size` (default 50, at most 1,000) and `page_token`:

```json
{ "items": [ ... ], "next_page_token": "..." }
```

- Repeat the request with the same filters and `page_token` set to the last answer's `next_page_token`. The last
  page has no `next_page_token`. There is no total count.
- Every list has a fixed total order that ends in the id, so an item inserted or deleted between pages is
  neither repeated nor skipped.
- A `page_size` of 0 or more than 1,000 is refused with `400 invalid_request` on the field `page_size`. A larger
  size is not quietly capped.
- A page token is opaque but not secret: each page is read under your own access check. It is refused with
  `400 invalid_request` on the field `page_token` if it was not issued by the server, if it is used with filters
  other than the ones it was issued for, or if it is older than 24 hours.

## Versions: `ETag` and `If-Match`

A resource that can change has a version. Its read carries that version as a strong `ETag`, for example `"7"`.
A `PATCH`, `PUT` or `DELETE` may send `If-Match` with one or more of these tags. If none of them matches the
current version, the change is refused with `412`. A weak tag (`W/"7"`) never matches. Without `If-Match`, or
with `If-Match: *`, the last write wins. A value that is not `*` or a list of quoted numbers is
`400 invalid_request`.

## Idempotency

A `POST` may carry `Idempotency-Key: <key>` to make a retry safe. The key is 1 to 255 visible ASCII characters
(no spaces or tabs):

- The first request with the key runs. Its answer (the status, the body, `Location` and `ETag`) is stored in the
  same transaction as the change it made.
- The same key again with the same request, after the first one has finished, gets the stored answer with the
  header `Idempotency-Replayed: true`. Nothing is done a second time. For a `202` this is the same operation, so
  no second operation starts.
- A new invitation and a sign-in reset answer with a link that is shown once, so their answer is not stored. The same
  key again gets `409 conflict` with the class `KRISHIV_ANSWER_SHOWN_ONCE` and `Idempotency-Replayed: true`. The
  first link stays valid and no second email is sent. If you lost the link, send the request with another key.
- The same key while the first request is still running gets `409 conflict`. The same key with a different
  request gets `422 idempotency_mismatch`.
- A request whose change did not commit (an error, the 30-second deadline, a client that went away) frees its
  key, so a retry with the same key runs.
- A key is kept for 24 hours. After that it is treated as new.

## Request limits

An install can limit how fast its API is called. The limits are off unless the admin turns them on
(`[limits]` in the [settings file](../install.md)). With them on, a call costs points:

- A read costs 1 point and a change costs 5. To run or cancel a SQL statement costs 1, and so does a batch of the
  console's own usage events. `GET /api/v1/limits` costs nothing.
- A person or a service principal gets 600 points a minute and can save up 60, over all their sessions and tokens.
- An organization gets 3,000 points a minute over everyone in it, and can save up a tenth of that.

These are the defaults; the admin can change them. All the servers of an install count together.

A call that finds too few points left gets `429 rate_limited` and is not carried out. It costs no points and does not
use up its `Idempotency-Key`. The header `Retry-After` gives the seconds to wait, and `details` says which limit it was:

| Fact | Meaning |
|---|---|
| `reason` | `rate_principal`: your own limit. `rate_organization`: your organization's. |
| `limit_per_minute` | The points that come back each minute. |
| `burst` | The most points that can be saved up. |
| `retry_after_seconds` | The same number as `Retry-After`. |

`GET /api/v1/limits` shows both limits and the points left. Sign-in has limits of its own. Calls to the catalog, SQL and
MCP protocols are not counted here.

## Operations

Work that can take long (the design says more than 10 seconds; each module decides) answers `202` with an operation and a `Location` header:

```json
{
  "id": "op_...",
  "kind": "workspace.create",
  "state": "running",
  "created_at": "2026-12-04T10:00:00Z",
  "finished_at": null
}
```

- `state` moves from `pending` to `running` and ends in `succeeded`, `failed` or `cancelled`. An operation can
  also be cancelled while it is still `pending`. Like the error codes, this list of states is open.
- When the operation ends, `result` names what it made, if it made anything, and `error` holds the error object
  above if it failed. `target` names the resource it acts on, and `progress` holds any progress the kind
  reports.
- Poll a workspace's operation with `GET /api/v1/w/{ws}/operations/{op}` and an organization's with
  `GET /api/v1/org/operations/{op}`. Add `wait_seconds` (at most 30) to wait for the operation to end. The call
  answers sooner if it does, and in any case before the request deadline.
- Cancel with `POST .../operations/{op}:cancel` where the operation's kind allows it. The cancel takes an
  `Idempotency-Key`.
- A finished operation is kept for 7 days.

## The version and the reference

`GET /api/v1/version` answers:

```json
{ "api": "v1", "platform": "<release>", "deprecated": [] }
```

Each entry of `deprecated` gives an operation's `method`, `path`, `deprecated_since`, `sunset_at` (when it has
one) and whether it is a `preview`. No operation is deprecated yet. The answer of a preview route carries
`Krishiv-Stability: preview`. See [Deprecations and compatibility](compatibility.md).

The reference for every public route is the OpenAPI 3.1 document `openapi.json` at the root of the repository.
It is generated from the route table, and a test fails when the committed copy differs from the table.

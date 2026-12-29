---
description: "The Python SDK of Krishiv Data Platform: install it from a checkout, sign in with a token, start a compute and wait for it, and handle errors, paging and retries."
---

# Python SDK

> **Draft.** The SDK is in development and not released. It is in no package registry, so you install it from a
> checkout of the platform's repository. Names can still change.

The package `krishiv-platform` calls the platform's [HTTP API](../reference/api/index.md). It needs Python 3.11 or
later and needs no other package at run time.

## Install

From the root of the checkout:

```bash
pip install ./sdks/python
```

`pip` also fetches the build tool `hatchling` from your package index.

## Sign in

The client takes the address of your installation and a [token](../reference/identity/tokens.md):

```python
import os

from krishiv_platform import Client

client = Client("https://platform.example.com", os.environ["KRISHIV_TOKEN"])

me = client.request("get_me").body
```

`KRISHIV_TOKEN` is a name chosen for this page: the client reads no environment variable itself. The address must
start with `https://` or `http://`. Use `https://`, because the token goes with every request.

## Example: start a compute and wait for it

The routes of a workspace take its id, not its name. This finds the id of the workspace `analytics`, lists its
computes, then starts the one named `etl`. It needs a token with the scope `write`. The later examples on this page
use the same `client` and `workspace`.

```python
from krishiv_platform import ApiError, OperationFailed

workspaces = client.paginate("list_workspaces")
workspace = next((each["id"] for each in workspaces if each["name"] == "analytics"), None)
if workspace is None:
    raise SystemExit("no workspace named analytics")

for compute in client.paginate("list_computes", path={"ws": workspace}):
    print(compute["name"], compute["state"])

try:
    started = client.request("start_compute", path={"ws": workspace, "compute": "etl"})
    client.wait(started.body, workspace=workspace, timeout=300)
except ApiError as error:
    print(error.status, error.code, error.message, error.support_id)
except OperationFailed as failure:
    print(failure.operation["state"], failure.operation.get("error"))
except TimeoutError:
    print("still starting")
```

## Call an operation

`client.request` takes the operation's id. `OPERATIONS` lists every id with its method and path:

```python
from krishiv_platform import OPERATIONS

method, path = OPERATIONS["get_compute"]
```

| Argument | What it is |
|---|---|
| `path` | The values of the path, such as `{"ws": workspace}`. The client encodes them. |
| `query` | The query parameters. One that is `None` is left out. |
| `body` | The JSON body. |
| `if_match` | The version you read, for a change that must not overwrite someone else's. |
| `idempotency_key` | Your own key for a `POST`. Without it the client makes a new one for each call. |
| `timeout` | Seconds to wait on the connection for this call. The client's default is 60. |

The answer has `status`, `body` (the decoded JSON) and `etag`.

## Paging

`client.paginate` reads a list page after page and gives you one item at a time. Set `page_size` in `query` to
change how many items each request reads:

```python
computes = list(client.paginate("list_computes", path={"ws": workspace}, query={"page_size": 200}))
```

## Long work

An operation that takes time answers `202` with an operation. `client.wait` waits until it ends:

- For work in a workspace, pass `workspace`.
- For work of the organization, such as making a workspace, leave it out.

```python
# Needs an install with the enterprise features: without them a second workspace answers 409.
started = client.request("create_workspace", body={"name": "reports"})
client.wait(started.body)
```

`wait` raises `OperationFailed` if the work failed or was cancelled, and `TimeoutError` if it has not ended after
`timeout` seconds (600 by default). The work itself goes on after a `TimeoutError`.

A job's run is not such an operation. To follow one, read it with `get_run`:
[Run jobs from an orchestrator](orchestrators.md) has the states.

## Errors

An answer with an error status raises `ApiError`. So does a redirect, which the client does not follow:

| Field | What it is |
|---|---|
| `status` | The HTTP status. |
| `code` | The API's [error code](../reference/api/index.md#errors), such as `conflict`. |
| `error_class`, `sqlstate` | The error class and SQLSTATE, if there is one. |
| `message`, `hint`, `details` | What went wrong, and what to do if the server knows. |
| `support_id` | Quote it when you ask for help. |
| `retry_after` | Seconds to wait before you try again, if the server said so. |

If the server cannot be reached, you get Python's own `urllib.error.URLError` or `TimeoutError`, not an `ApiError`.

## Retry safely

If a `POST` breaks off, you cannot know whether it ran. Pass your own key and send the same request with the same key
again: the server runs it once and repeats its [first answer](../reference/api/index.md#idempotency).

```python
import uuid

key = str(uuid.uuid4())
# Needs an install with the enterprise features: without them a second workspace answers 409.
started = client.request("create_workspace", body={"name": "reports"}, idempotency_key=key)
```

## Change something without overwriting

Read the resource, then send its `etag` with the change. If someone changed it in between, the call raises an
`ApiError` with status 412: read it again and decide.

```python
where = {"ws": workspace, "compute": "etl"}
current = client.request("get_compute", path=where)
client.request("update_compute", path=where, body={"idle_timeout": 900}, if_match=current.etag)
```

## Deprecated operations

The first call of an operation that the server marks as deprecated gives an `ApiDeprecationWarning`, with the date it
stops working if there is one. To make your tests fail on it:

```python
import warnings

from krishiv_platform import ApiDeprecationWarning

warnings.simplefilter("error", ApiDeprecationWarning)
```

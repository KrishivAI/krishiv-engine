---
description: "Computes in the Krishiv Data Platform: kinds and profiles, sizes, starting and idle stop, resizing, limits, Auto, and what separates one compute from another."
---

# Compute

> **Draft.** The console, the statement API and the platform MCP run queries on a compute in this release. The
> connection router, which gives drivers such as PySpark one address and wakes a stopped compute for them, is merged
> but not part of an install yet. The parts below that need it are marked *(router)*.

A compute runs the queries of one workspace. It is one Krishiv engine server, its *member*, with its own memory, disk
space and limits. The data is not in the compute: tables stay in object storage, so a compute can stop, start or change
size without losing a table. Temporary views and session settings do end with the member.

Setup makes one compute, `default`, and starts it. Its size is XS and its profile `sql`. A compute you create later
is stopped until it is started. Its name is 1 to 63 lower-case letters, digits and hyphens.

A query takes this path, and the compute it runs on starts and stops around it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/query-flow-dark.svg">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/query-flow-light.svg" alt="A query from the console, API or MCP goes to platformd, which starts a stopped compute and sends it the statement; the compute asks the catalog in platformd for the table's files and reads them from the storage root. Drivers go through the connection router, which is not in an install yet. A compute goes from stopped to starting to running, and back to stopped after its idle timeout or a stop.">
</picture>

## Kinds and profiles

The kind says how long a compute lives, and the profile what it is for.

| Kind | Use |
|---|---|
| `shared` | The default. Many people and queries use it, and it stops when idle. |
| `job` | It works for job runs and stops after its run. |

| Profile | For | Stops after no work for |
|---|---|---|
| `sql` | Queries from the console, the API and tools. The default for `shared`. | 10 minutes |
| `notebook` | Notebooks | 30 minutes |
| `agent` | Agents | 5 minutes |
| `batch` | Job runs. The default for `job`. | Its run ends |

## Sizes

| Size | CPU | Memory | Disk |
|---|---|---|---|
| XS | 4 | 16 GiB | 50 GB |
| S | 8 | 32 GiB | 100 GB |
| M | 16 | 64 GiB | 200 GB |
| L | 32 | 128 GiB | 400 GB |
| XL | 64 | 256 GiB | 800 GB |

Every size is one machine or process. Start with a small one, and take a larger one when single queries spill to disk
or run out of memory. When queries wait for each other, look at the concurrency limit first.

Whether a size is also a hard limit depends on where computes run: see [What an install starts](../reference/install.md).

## Starting and stopping

| Action | API | Who |
|---|---|---|
| Start | `POST .../computes/{compute}:start` | Anyone with `RUN` on the compute |
| Stop | `:stop` | `MANAGE` |
| Restart | `:restart` | `MANAGE` |
| Resize | `:resize` | `MANAGE` |

A statement from the console, the statement API or the platform MCP also starts a stopped compute, and waits for it.

A start can wait in a queue when many computes start at once. The size of that queue and its wait times are in
[What an install starts](../reference/install.md).

**Idle stop.** A compute stops when it has had no work for its `idle_timeout`. A running query is work, and so is a
query that waits for a slot. An open page or connection without a query is not. The timeout is 60 seconds to
24 hours; `null` keeps the compute on.

**Failures.** A member that crashes is started again after 1 second, then 10 seconds, then 60 seconds. After three
crash restarts within 10 minutes the compute stops, and its page shows the reason. Start it again once the cause is fixed.

## Changing a compute

`PATCH` changes the settings. It needs the `If-Match` header with the version you read, so two people cannot overwrite
each other's change.

`:resize` changes the size. On a stopped compute it takes effect at once. On a running one the answer is `202` with
an operation, and its `mode` says how it is done:

- `stop_start`: the member finishes its running queries and stops, then a new one starts. Connected clients are dropped.
- `replace` *(router)*: a new member starts beside the old one, and new sessions go to the new member.

A size that the owner's compute policy does not allow is refused with `400`.

## Limits

| Limit | Meaning |
|---|---|
| `concurrency` | Queries that run at once; the others wait |
| `max_queued` | Queries that may wait; one more is refused |
| `memory_per_query_bytes` | Memory one query may use |
| `time_limit_seconds` | How long one query may run |

## Auto

A compute's `mode` is `fixed` or `auto`; `fixed` is the default. With `auto` the platform changes two settings from
what it sees, the idle timeout and the concurrency. It never changes the size.

| Setting | Goes down when | Goes up when |
|---|---|---|
| `idle_timeout` | Nobody comes back soon after three idle stops in a row: by a quarter | Work returns soon after an idle stop: by half |
| `concurrency` | Queries run out of memory, or spill all the time: by a quarter | All slots stay full while queries wait: by half |

Concurrency is judged over five minutes with at least five queries. You keep control in three ways:

- **Bounds.** `auto` holds the lowest and highest value of both settings. Without bounds, Auto does not make the idle
  timeout longer than the compute's own, or the concurrency more than twice the compute's own.
- **Pins.** Auto never changes a setting listed in `pinned`.
- **A record.** `GET .../computes/{compute}/decisions` lists each change with its reason, for 30 days.

Changing the mode, the bounds, the pins, the idle timeout or the limits yourself starts the observation again.

## What separates computes

Each compute is its own engine process with its own directory and its own log. A query that uses up the memory of
one compute fails there, and a restart of one compute does not touch the others. Two workspaces never share a compute.

How strong the wall between the processes is depends on where they run. On the one-host install they share a
container and an operating-system user: [What an install starts](../reference/install.md) says what that means.
No compute runs customer code, such as Python functions, in this release.

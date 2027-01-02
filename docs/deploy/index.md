---
description: "The three deployment modes: embedded, single-node and distributed."
---

# Deployment

| Mode | Status in 0.3 |
|---|---|
| Embedded: `pip install krishiv`, the engine runs inside your Python process | Runs today |
| Single-node: one `krishiv server` process that clients reach over Spark Connect | Runs today |
| Distributed: a scheduler and workers | In development |

## Embedded

Nothing to deploy: import the package. Krishiv is on PyPI (`pip install krishiv`). Supported CPUs are
x86-64-v3 (Intel Haswell or AMD Zen and newer) and Armv8.2 (AWS Graviton2 or newer, Apple silicon). On an older x86-64
CPU install `krishiv-compat` instead (the same package, imports as `krishiv`; install one of the two, not both). An
unsupported CPU is detected at import time and reported by name instead of crashing.

Memory use is bounded by `krishiv.*` settings (see [configuration](../reference/config/index.md)); operators spill to
disk when the limit is reached.

### The memory limit in a container

`krishiv.memory.limit` is the limit of the process's memory pool. Left unset, it is 80% of the effective memory limit (lowered so the pool plus what the process may hold beyond it, an
eighth of the pool and 64 MiB, leaves at least 384 MiB for the page cache, but never under half of it: 512 MiB in a 1 GiB
container, about 1.39 GiB in 2 GiB, 80% from about 4.4 GiB):
the tightest cgroup limit that applies to the process (a Docker `--memory`, a Kubernetes memory limit, a systemd
`MemoryMax`), else the machine's physical memory, or 2 GiB where neither can be read; when both a cgroup limit and the
physical memory are known, the smaller of the two. A 4 GiB container on a 62 GB host therefore gets a pool of about
3.2 GiB, not 50 GB. Set `krishiv.memory.limit` (a startup setting) to use another value. A value that leaves less than
384 MiB under the effective limit, once that eighth and 64 MiB are added, is lowered to the largest value that leaves
it, with a warning: `krishiv.memory.limit` equal to a container's `--memory` gives about 1.39 GiB in 2 GiB and 4.94 GiB
in 6 GiB, so the process spills instead of being OOM-killed.

`SET krishiv.memory.limit` answers `<undefined>` while the key is unset, as `SET` does for any unset Spark key; it does
not print the derived value. `EXPLAIN ANALYZE` prints the limit the query ran under (for example `limit 3.2 GiB`).

## Single-node

`krishiv server` (the released `krishiv` binary, or a build with the `server` feature) starts one process that serves Spark Connect, by default on
`127.0.0.1` port `15002` (`--connect-port`, `krishiv.connect.port`), and the admin API on port `8080` (`--port`).
Settings are given as `--conf KEY=VALUE`. The server is standalone: one process plans and runs every query
itself, and there is no coordinator or worker mode yet (see [distributed](#distributed)). See [configuration](../reference/config/index.md) and
[known differences](../concepts/known-differences.md#krishiv-server-spark-connect).
To connect a stock PySpark client to the server, see [Connect PySpark](run-krishiv-in-docker.md#connect-pyspark).

```bash
krishiv server --port 8080 --connect-port 15002
curl -s http://127.0.0.1:8080/healthz     # 200
curl -s http://127.0.0.1:8080/readyz      # 200
```

`/metrics` answers `401` without a token; a token of any role may scrape it. For local use on a loopback address,
`--conf krishiv.server.metrics.public=true` lets it answer without one (aggregate counters only), and
`krishiv server` folds each query's metrics into it by default (`krishiv.metrics.enabled` is true in server mode;
`--conf krishiv.metrics.enabled=false` turns `/metrics` off). The [web console](#the-web-console) is served on
the admin port.

### The cluster record

A server can keep a small record of itself: the id of its cluster and a log with one entry group per start. This
release uses it only to name the cluster in the start message. A later release opens the same folder when the server
becomes a cluster, so set the key now if you plan to grow this server into one. Without the key nothing is written.

```bash
krishiv server --port 8080 --conf krishiv.coordinator.dir=/var/lib/krishiv/coordinator
```

- **Storage.** Use a local disk or a block volume that only this server mounts. A network file system is not
  supported: the folder's lock keeps out a second server on the same machine, not one on another machine.
- **Its own folder.** The server creates the folder when it is missing. It must hold nothing else, and it must be apart
  from every root of `krishiv.io.local.allowedRoots` and from the spill, cache, result, history, event and checkpoint
  folders, in both directions and through links. Otherwise the server does not start and reports
  [`KRISHIV_COORDINATOR_START_REFUSED`](../reference/errors/krishiv.md#krishiv_coordinator_start_refused).
  In the container image `/data` is an allowed root by default, so mount a second volume for the record.
- **Copies.** Never start two servers from copies of one folder: both would claim to be the same cluster.
- **Authentication.** Without `krishiv.auth.*` every client can read and write any file that the server can, this
  record included. The server starts and prints a warning.

### Authentication, roles and TLS

These settings belong to the single-node server. The Spark Connect listener has its own settings; see the [configuration reference](../reference/config/index.md).

Without authentication settings the server binds loopback only, and the admin port (`/metrics`, the web UI) prints a
random token at start. A build without the web UI prints it too, to fetch `/metrics`; it opens the whole admin
API, not only `/metrics`, so keep standard output out of logs that others read, or configure tokens. Loopback does not separate the users of one host: without authentication, any local user can
connect and act with the file rights of the user the server runs as. To serve another address, configure at least one method with `--conf` (these settings are
read by the server itself and never become session configuration):

- **Tokens:** `krishiv.auth.tokens.<name>.secret` (an `env:` or `file:` reference; a file readable by group or others
  is refused), `.principal`, `.role` (`viewer`, `operator` or `admin`). Spark's `spark.connect.authenticate.token` is
  one admin token.
- **OIDC:** `krishiv.auth.oidc.issuer`, `audience` and the role lists `krishiv.auth.oidc.roles.*`. The
  release binary and the Docker image up to 0.3.2 were built without it and refuse these settings at start-up.
  With `krishiv.compute.id` set, a token whose audience is `krishiv:cmp:<that id>` is accepted too (a token bound
  to this compute); the `audience` setting itself may not start with `krishiv:cmp:`.
  The issuer is an `https://` URL, or a plain name such as `platform` when `krishiv.auth.oidc.jwksUri` is set.
  Write the `https://` of a URL issuer: a bare host name counts as a plain name, and tokens that carry the URL are then
  refused. `krishiv.auth.impersonation.assertion.issuer` follows the same rule with its own `jwksUri`.
- **Client certificates:** `krishiv.auth.clientCertificates` (`optional` or `required`), `krishiv.auth.clientCa`,
  `krishiv.auth.mtls.principalFrom`, and the role lists `krishiv.auth.roles.*`.

A viewer sees metadata and its own queries and sessions, an operator also reads data and acts on others' running
work, an admin may also write, create, drop and change the cluster. A caller with no role is refused.

TLS: `krishiv.server.tls.certFile` and `keyFile` (the key file must not be readable by group or others, except that a key owned by root may be readable by its group: 0440 or 0640) turn on TLS for
both ports; clients then connect with `sc://host:15002/;use_ssl=true` and `https://`. Both ports accept
TLS 1.3 only and prefer the post-quantum key exchange X25519MLKEM768; set `krishiv.server.tls.minVersion=1.2` for
clients that have only TLS 1.2. The server refuses to start
when the settings do not fit: a non-loopback address without an authentication method, a token or OIDC on a
non-loopback address without TLS, or client certificates without TLS. The server looks at the certificate, the key and
the client CA file (`krishiv.auth.clientCa`) every 10 seconds and reloads them when one changes, so a renewed
certificate or an updated Kubernetes Secret needs no restart; on Unix, `SIGHUP` reloads them at once. New connections
get the new files, open connections keep theirs, and if any file fails to load, all the old ones stay in use and the
load is tried again. To rotate the client CA, put the old and the new CA in the file, wait for the reload, renew the
client certificates, then remove the old CA. A reload does not close connections, so a client whose CA you removed
keeps the connection it has; to end its access at once, restart the server.

With client certificates on, the server resumes no TLS session, so every new connection makes a full handshake, and it
does not tell clients which CAs it accepts: a client with several certificates must be told which one to use.

The server does not check client certificates for revocation (no CRL or OCSP). A certificate and its key work until
the certificate expires, so issue short-lived certificates. To cut one off sooner, remove its name from the
`krishiv.auth.roles.*` lists and restart the server, or replace the client CA as above and restart.

Every refused request is counted on `/metrics`: `krishiv_auth_failed_total` (unauthenticated or throttled, by port and
method) and `krishiv_auth_denied_total` (permission denied, by port and privilege). The `krishiv::auth` and
`krishiv::audit` log records describe each refusal, but logs are rate limited (`KRISHIV_LOG_RATE`) and best effort:
they are not an audit trail. Use the counters to see how many refusals happened.

A session without `spark.sql.warehouse.dir` keeps its tables in a temporary directory that only the server's user can
open. A warehouse directory you configure is created with the process's umask: set the umask, or create the directory
with the permissions you want, before the server starts.

## The web console

One console, the same pages, runs in three places. It comes with 0.3: the released `krishiv` binary
and the Python wheel both carry it (a build from source needs the `ui` feature, and `server` for `krishiv server`).

| | In your process | On a server | Saved profiles |
|---|---|---|---|
| Start it with | `krishiv.ui()` (Python), `krishiv::ui(&session)` (Rust) | `krishiv server` | `krishiv ui --profiles <dir>` |
| Shows | the one session that started it | every session of every client | the queries a history folder holds |
| Listens on | `127.0.0.1`, a free port | the admin port (`--port`, default `8080`) | `127.0.0.1`, a free port (`--port`) |
| Who may open it | whoever has the URL with its token | a token, by role | whoever has the URL with its token |
| Pages | all but Sessions, Workload and Advisor | all; Environment for an administrator only | History and a query's page |

**In your process.** `krishiv.ui()` starts the console of the active session, prints its URL and returns a handle
(`url`, `port`, `token`, `stop()`); `krishiv::ui(&session)` returns the same handle in Rust and prints nothing, so
show `console.url()` yourself. The token in the URL is generated at each start: treat the URL as a password for the
session. The SQL page runs statements in your session, so it sees your temporary views; you can cancel your own
queries; Environment lists the session's settings and Resources the memory and caches of the process. The console
stops when the session stops.

```python
import krishiv

spark = krishiv.session()
console = krishiv.ui()   # prints: Krishiv console: http://127.0.0.1:<port>/?token=<token>
spark.stop()             # the console stops with the session
```

**On a server.** `krishiv server` serves the console at the admin port's address unless `krishiv.ui.enabled` is
`false`. Without authentication settings it prints a URL with a start-up token; with them, a token's role decides
what its holder sees (the table in [single-node server security](single-node-server-security.md)): an operator
sees and cancels every query and runs SQL as the signed-in user in a session of its own, and only an administrator
opens Environment, where secrets show as `***`. The History page filters by state, principal, client (any part of
the name a client reports, such as `python`), tag (`team` or `team=risk`), session and statement (any part of the
SQL as the list shows it, in either case; literals are masked there, so a literal's value finds nothing); the
Queries page has one filter box over the running queries (principal, client, tag, text or id). A statement run
from the console's SQL editor is listed with its SQL like any other. A client chooses its operation ids, so
two sessions can run queries under one id: a query's link and its **Cancel** carry the row's session
(`/queries/<id>?session=<session id>`), and Cancel ends that session's query only. Operator metrics and the
stored plan are kept by query id alone, so a query's page (and a signed link to it) shows neither while another
session has a query under the same id. A statement that writes (`INSERT`) is listed as the run that wrote, with
its SQL; reading its empty result afterwards is a second run with no SQL. A DataFrame built from two statements
(a `union` of two `sql` results) is listed under the first one's SQL.

The Streams, Materialized views and pipeline pages (experimental) need the operator role; see
[Streams, views and pipelines in the console](../guides/console-streams-and-views.md).

The Sessions page lists the sessions of every client: who opened each, with which client and over which protocol,
its current catalog and namespace, when it was last active and how many queries it runs and has started (the
count opens History on that session). Sessions that ended (closed, expired, killed) are listed on request.
**End session** asks once, then ends the session: its running queries fail with `KRISHIV_QUERY_KILLED` and the
client's next call is refused with `INVALID_HANDLE.SESSION_CLOSED`, so the client must open a new session. Ending
a session needs the operator role, like a cancel, and each writes one `krishiv::audit` record. The session the
console's own editor runs in is listed and cannot be ended from the page. The Workload page lists
the resource groups of `krishiv.workload.resourceGroups.file`, each under its parent, with what runs and waits
against its limits, its memory in use and its scan quota; a server started without that file admits every query
as it arrives, and the page says so.

The Advisor page lists the partition advice of `system.partition_advice`: for each table the query history
covers, the column its finished queries filter on by equality or `IN` that would let them skip the most data, with how
many of the table's queries filter on it, how many partitions it would make and the share of bytes it is expected
to save; other candidate columns follow in the same row. `EXPLAIN` prints the same advice for the tables a query
reads. The advice comes from the stored history, so a server needs `krishiv.history.path` to have any, and the
page reads it when opened and on **Read the history again**, not on a timer. Nothing is applied: to follow a
suggestion, write the table again partitioned by the column.

A server's history is kept in memory unless `krishiv.history.path` names a folder. With it, each finished query's
profile is stored there, and a restarted server lists the newest 1,000 stored queries again. A query from before
the restart has no tags and no client, so the tag and client filters leave it out.

```bash
krishiv server --port 8080 --conf krishiv.history.path=/var/lib/krishiv/history
```

**Saved profiles.** `krishiv ui --profiles /var/lib/krishiv/history` opens the same folder with no engine running:
the History page and each query's page, nothing live and nothing to cancel. Use it to read the profiles of a
server that is stopped, or a folder copied from another machine.

**Python UDF workers.** On a server, Resources also lists the Python UDF worker processes: how many run and how
many of them are busy, against `krishiv.python.worker.maxTotal`, and one row per session that has a worker, with
its principal and tenant: the 500 sessions with the most workers, and a note when there are more. A session runs
at most `krishiv.python.worker.maxPerSession` workers and a tenant `krishiv.python.worker.maxPerTenant`; with
authentication on, that limit also holds for a principal without a tenant (with it off, only the first two
limits apply). A worker starts with a session's first Python UDF call and stops after it
has been idle for `krishiv.python.worker.idleTimeout`, so an idle server lists none. The list is read-only.

## Distributed

A scheduler and workers run one query across machines. It is in development; the mode is not available yet, and
`krishiv server` has no setting or subcommand that selects a coordinator or worker role.

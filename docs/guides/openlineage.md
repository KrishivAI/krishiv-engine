---
description: "Send OpenLineage run events from Krishiv to a file or an HTTP receiver such as Marquez: settings, how tables and jobs are named, and what leaves the machine."
---

# OpenLineage events

Stability: experimental since 0.4. Names of jobs and datasets may still change in a minor release.

Krishiv can report which tables each query read and wrote as [OpenLineage](https://openlineage.io) run events
(specification 2-0-2). A lineage tool such as Marquez then shows how your tables depend on each other. The events go to
a file, to an HTTP receiver, or to both.

## Turn it on

```text
krishiv.openlineage.url            = https://lineage.example.com/api/v1/lineage
krishiv.openlineage.authHeaderFile = /etc/krishiv/lineage-auth
krishiv.openlineage.file.path      = /var/log/krishiv/lineage
```

| Key | Default | Meaning |
|---|---|---|
| `krishiv.openlineage.url` | none | The full URL events are posted to. `https` only, except to this machine. No credentials in it. |
| `krishiv.openlineage.authHeaderFile` | none | A file with the value of the `Authorization` header, such as `Bearer <token>`. Read again for each event, so a new token needs no restart. Needs the URL. |
| `krishiv.openlineage.file.path` | none | Path prefix of a file with one event per line. It must differ from `krishiv.events.file.path`. |
| `krishiv.openlineage.namespace` | `krishiv` | The job namespace. |

These are startup settings: they go on `krishiv server`, on `krishiv sql --conf` or on the embedded session's builder,
not on `SET`. With neither a URL nor a file nothing is sent. The file is rotated by `krishiv.events.file.maxBytes` and
`krishiv.events.file.maxFiles`, the settings of the [query event file](../deploy/query-events.md).

The `krishiv` command can post to a URL. A Rust program that embeds the engine needs the `openlineage` feature of
`krishiv-session` for that; without it a URL is refused at startup, and the file still works.

## Which events are sent

Both events of a run, `START` and the end event, are sent together when the query ends, because its tables are known
only then. `START` carries the time the query really started.

| The query | End event | Outputs |
|---|---|---|
| finished | `COMPLETE` | the tables it changed |
| failed | `FAIL`, with the error class | none |
| was cancelled while it ran | `ABORT` | none |
| was denied, or cancelled before it ran | nothing is sent | |
| names no table, view or path | nothing is sent | |

A write that was skipped, and a `DROP`, name no output. A write of files is reported once its files are committed.

## Names

The run id is a UUID made from the session id and the query id, so sending an event twice gives the same run. A client
that uses a query id again in one session gets the same run id again.

The job name is the value of the tag `krishiv.lineage.job` if the query or its session has one (a request tag is written
`krishiv.lineage.job=<name>`), then `<pipeline_id>.<flow>` if it has those two tags, and `adhoc` otherwise. Tag
your scheduled queries: all queries named `adhoc` are one job to a lineage tool.

A dataset is named by where the data is:

| Location | Namespace | Name |
|---|---|---|
| `s3://`, `s3a://`, `s3n://` | `s3://<bucket>` | the path |
| `gs://` | `gs://<bucket>` | the path |
| `abfs://`, `abfss://` | `abfss://<container>@<host>` | the path |
| a local file | `file` | the path |

- A table's catalog name is added as a symlink, and a view is named by it, if the catalog is declared with a URI. The URI
  is sent without credentials and without its query string.
- An Iceberg or Delta table carries the version that was read or written. A table read at two versions in one query is
  listed once, without a version.
- A path with a wildcard is named by the directory above the first wildcard.

## What leaves the machine

Sent: the names of tables, views, buckets and paths, the job name, the error class of a failed query, and the
engine's name and version.

Never sent: the statement, its literals, error messages, the user, and credentials. A dataset whose name looks as if it
holds a secret is left out.

## Limits

- Delivery never blocks or fails a query. A post is tried three times in all, on a connection error or on status 408,
  429 or 5xx; while the receiver stays down each event is tried once. Redirects are not followed. Events that could not be
  sent are lost, and counted in `krishiv.events.dropped`.
- At shutdown the engine waits up to 5 seconds for each receiver or file to take the events that are left.
- A table whose location the engine does not know, and a relative path, are left out.
- Tables are taken from the engine's record of the running query. If that record was already removed when the query
  ended, the event has no datasets.
- Streaming queries send nothing yet, and there is no column lineage in these events.

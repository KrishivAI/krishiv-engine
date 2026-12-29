---
description: "The krishiv-collector sidecar, which posts a compute member's event file to the platform: its settings, what it counts, and what does not work yet."
---

# Records collector

`krishiv-collector` runs beside one compute member. It reads the member's event file, keeps the lines that are not
yet accepted in a buffer file, and posts them to the platform's compute-internal listener.

**It does not work end to end on Kubernetes yet.** The compute-internal listener serves plain HTTP on loopback,
and the collector posts only over HTTPS. A compute on Kubernetes starts no collector beside its members. The
Docker compute backend writes no event file, and members running in user mode are not
collected.

## Settings

All are required.

| Variable | Value |
|---|---|
| `KRISHIV_MEMBER_ID` | The member's id. |
| `KRISHIV_COLLECTOR_TOKEN_DIR` | The directory holding the member's token in a file named `token`. It is read at every post. |
| `KRISHIV_COLLECTOR_EVENTS` | The member's event file. |
| `KRISHIV_COLLECTOR_BUFFER` | The buffer file, on a volume that outlives a restart of the container. It holds up to 256 MiB. |
| `KRISHIV_COLLECTOR_INGEST_URL` | The compute-internal listener, `https://host[:port]`. |
| `KRISHIV_COLLECTOR_CA_FILE` | The PEM file of the authority that signed the listener's certificate. |

## Running and stopping

When ingest is away, the collector retries and writes one line to its log, and one more when ingest is back. When
the buffer is full it stops reading until lines are accepted. On SIGTERM or SIGINT it keeps posting until the
final batch is accepted, so give the container time to stop.

A batch that ingest refuses for good (a record names another compute, or the records are out of order) is not
retried. The collector writes the reason to its log, reads no further and ends with an error when it is stopped.
When ingest itself refused the
records, the platform marks the rest of the member's time as not read, so it does not count as idle. A request
refused before that (a token of the wrong kind, a body that does not read) leaves no mark.

One post holds at most 500 lines and 1,000,000 bytes. A line too long for one post is counted as not an event and
left out.

## What is counted

The platform counts what ingest did with the records: see the `krishiv_platform_records_*` series in
[platform metrics](../reference/platform-metrics.md). The collector serves no metrics of its own. A full buffer stops it reading; its records posts then
say so, the platform counts them (`krishiv_platform_records_collector_buffer_full_total`), and the
compute's page shows a warning until a post arrives from a buffer with room.

---
description: "Watch streaming queries: the system.streams table, the krishiv_stream_* Prometheus gauges, a Grafana dashboard and alert rules."
---

# Monitor streaming queries

> **Experimental.** The Python wheel and builds with `--features streaming` run streaming queries; the released
> `krishiv server` is built without them, so its `system.streams` is empty. So far a running query reports its state,
> its error, the time of its last progress and its epoch latency. The other measured values below (freshness, lag,
> checkpoints, input rate, backpressure, state size, late rows, backfill and `state_hint`) are not filled yet.

There are two views of the same numbers:

- **`system.streams`** has one row per streaming query, with its id, name, owner and error. A principal sees its own
  streams; `MONITOR` on `system` shows all of them.
- **`/metrics`** has the `krishiv_stream_*` gauges: counts by state, and the worst value over the running streams.
  Every role may scrape `/metrics`, so no gauge names a stream, its owner or its error.

Use the gauges to notice a problem and `system.streams` to find which stream has it. The console of `krishiv server`
shows the same values per stream: see [Streams, views and pipelines in the console](console-streams-and-views.md).

## What to watch

| Question | Gauge | Column in `system.streams` |
|---|---|---|
| Did a stream fail? | `krishiv_stream_queries{state="failed"}` | `state`, `error_class`, `error` |
| How old are the results? | `krishiv_stream_freshness_max_ms` | `freshness_ms` |
| Is event time moving? | `krishiv_stream_watermark_lag_max_ms` | `watermark_lag_ms` |
| Is it keeping up with its source? | `krishiv_stream_source_lag_max` | `source_lag` |
| How long does an epoch take? | `krishiv_stream_epoch_latency_max_ms` | `epoch_latency_ms` |
| Are checkpoints completing? | `krishiv_stream_checkpoint_age_max_ms` | `last_checkpoint_at` |
| Are checkpoints slow? | `krishiv_stream_checkpoint_duration_max_ms`, `krishiv_stream_checkpoint_alignment_max_ms` | `checkpoint_duration_ms`, `checkpoint_alignment_ms` |
| Is a sink or operator slow? | `krishiv_stream_backpressure_max_percent` | `backpressure_ratio` |
| How much state is held? | `krishiv_stream_state_size_bytes` | `state_size_bytes` |
| Are late events being lost? | `krishiv_stream_late_rows_dropped` | `late_rows_dropped` |

`krishiv_stream_checkpoint_age_max_ms` and its alert start counting at a stream's first completed checkpoint. A stream whose
checkpoints have failed since it started is not in them; find it with
`SELECT stream_id, name FROM system.streams WHERE state = 'running' AND last_checkpoint_at IS NULL`.

Freshness is the age now of the newest input in the last committed epoch. It grows while a stream commits nothing,
whether the stream is stuck or its source sends nothing.

How far a backfill has got is per stream only: `backfill_ratio` goes from 0 to 1 and is NULL for a stream with no
backfill.

A `max` gauge is taken over running streams and has no sample until one of them has measured the value. Stopped and
failed streams do not hold a lag up.

## Find the stream behind an alert

```sql
SELECT stream_id, name, state, freshness_ms, watermark_lag_ms, source_lag, backfill_ratio
FROM system.streams
WHERE state IN ('starting', 'running')
ORDER BY freshness_ms DESC NULLS LAST;
```

## State that will not scale

`state_hint` names the stateful operators of a stream whose state is likely to become a problem, one line each, and is
NULL when there is none:

- a key holds a list of 10,000 entries or more and no watermark or TTL removes them;
- every event reads the whole state of its key, and a key holds 64 KiB or more;
- state is 100 times the size of the operator's result or more, and a key holds 64 KiB or more.

In each case the usual fix is to keep less: map state, an aggregate or a sketch instead of the input rows.

## Scrape the server

Turn the endpoint on with `krishiv.metrics.enabled`. With authentication configured, Prometheus sends the token of a
principal that has the viewer role; see [securing a single-node server](../deploy/single-node-server-security.md).

## Embed one stream's page

A console of your own can show one stream's page in a frame. Its server, with its own credential, asks Krishiv for a
signed link:

```text
GET /api/internal/streams/{id or name}/embed-link?ttl=300
{"url": "/streams/<id>?embed=1&exp=...&sig=...", "expires_at": 1798000000, "stream": "<id>"}
```

Load `url`, on the Krishiv server's address, in the frame. `krishiv.ui.allowedOrigins` must name your console's origin.
The link is read-only, opens this stream and nothing else, and lasts at most `krishiv.ui.embed.linkTtl`.

The view does not renew itself: when the link ends, it keeps the last values greyed and says so. To renew it, ask for a
new link **with the `stream` id of the first answer, not with the name**. A name can belong to another stream by then,
and a link asked by name would open that one. A stream restarted under a new id needs a new link by its new id.

## Dashboard and alerts

Two files in the repository read these gauges:

- [`grafana-dashboard.json`](https://github.com/KrishivAI/krishiv-engine/blob/main/examples/monitoring/streaming/grafana-dashboard.json):
  import it in Grafana and pick your Prometheus data source and job.
- [`alerts.yml`](https://github.com/KrishivAI/krishiv-engine/blob/main/examples/monitoring/streaming/alerts.yml): a
  Prometheus rule file for failed streams, stalled checkpoints, stale results, watermark lag, late rows, growing source
  lag, backpressure and slow barrier alignment. Set the thresholds from what your pipelines promise.

Every metric with its unit and labels is in [metrics v1](../reference/metrics-v1.md).

---
description: "The console's pages for streaming queries, materialized views and pipelines: what each column means, who may open them, and what to do when a value looks wrong."
---

# Streams, views and pipelines in the console

> **Experimental.** The released `krishiv server` is built without streaming, so its Streams page is empty. A build
> with `--features streaming` fills only the state, error, last progress and epoch latency of a stream so far. A build
> without the `delta` feature lists no materialized views. The pipeline page needs server endpoints that are not in
> this build; until they are, it shows an error.

The console of a server has read-only pages for the work that keeps running:

| Page | Address | Shows |
|---|---|---|
| Streams | `/streams` | every streaming query, running ones first |
| One stream | `/streams/<id>` | its values now and over the last 10 minutes |
| Materialized views | `/mvs` | every materialized view, failed ones first |
| One view | `/mvs/<catalog.schema.name>` | its refreshes, sources and readers |
| One pipeline | `/pipelines/<name>` | its members and runs; opened from a stream or a view |

They are pages of `krishiv server` only. With authentication configured you need the operator or the administrator
role; a viewer is refused. The streams are those of every principal. The materialized views are the ones you own, or
all of them if you hold `MANAGE` on the cluster. Nothing on the pages starts, stops or refreshes anything.
[Deploy](../deploy/index.md#the-web-console) says how to open the console.

## Streams

The list refreshes every 2 seconds and holds at most 1,000 streams.

| Column | Meaning | Look closer when |
|---|---|---|
| Stream | name or id, who started it, its delivery guarantee | |
| State | the state, how far a backfill is, and the error of a failed stream | it says failed |
| Lag | what the source holds that the stream has not read | it keeps growing |
| Watermark lag | how far event time is behind the clock | it grows while rows arrive |
| Freshness | how old the results are | it passes what you promise your readers |
| Throughput | input rows per second, and how long an epoch takes | rows fall to 0 while the lag grows |
| Checkpoint | when the last one completed, how long it took, its size and alignment | the time stops moving |
| Backpressure | how much of the time an operator waits for the next one: green under 20%, amber under 50%, red from 50% | it is red for minutes |
| State size | the state the stream keeps, with a hint when it is likely to become a problem | it grows without end |
| Late rows | rows dropped because they came after the watermark | it is not 0 |

An empty cell means that the stream has not reported the value. It does not mean 0.

## One stream

The page refreshes every 5 seconds. The small charts start when you open the page and keep the last 10 minutes; a gap
is a time in which the value was not reported. For a longer history, scrape the gauges in
[Monitor streaming queries](streaming-monitoring.md).

The address carries the stream's id. You may also type a name; if one stream's name is another one's id, the id wins,
and if several streams share a name, the page opens a running one first, then the newest.

"Out of date, trying again" means the last request failed. The values are the last ones the page received.

To show this page inside a console of your own, see
[Embed one stream's page](streaming-monitoring.md#embed-one-streams-page). The embedded view leaves out the owner, the
pipeline, the advice about state and the text of an error; it keeps the error class.

## Materialized views

| Column | Meaning |
|---|---|
| Name | the view, its pipeline, and whether the next refresh is incremental or full |
| State | `fresh`, `stale`, `refreshing` or `failed` |
| Freshness lag | how far the view is behind its sources |
| Last refresh | when, of which kind and why; "never" before the first one |
| Sources | the tables and views it reads |

A view's own page adds its size, its lineage one step each way, and its last 100 refreshes with the rows each one
inserted and deleted. **Why** gives the reason a refresh was full instead of incremental.
[Incremental materialized views](incremental-views.md) describes the refresh modes.

## Pipelines

There is no list of pipelines: open one from the pipeline link of a stream or a view. The page shows the state, the
owner, the deployed version, the members and the last 100 runs.

- **"The owner has changed. The pipeline stays stopped until … resumes it."** The new owner has to resume the
  pipeline. The console cannot.
- **Not refreshed for more than 100 deployment versions** counts members that many deployments have passed over.
  Check whether the pipeline still needs them.

## When a page is empty or refused

| You see | Reason |
|---|---|
| "No streaming query has been started." | No stream has run since the server started |
| "No materialized view has been created." | There is none in the catalogs of the server, or none that you may see |
| Permission denied | Your token has the viewer role |
| "This link is not valid" (embedded view) | The link was changed, or it is for another stream or server |
| "This link has expired" (embedded view) | Ask for a new link with the stream's id; the values shown are the last ones |

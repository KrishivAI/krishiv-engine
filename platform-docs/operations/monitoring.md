---
description: "Health checks, a Prometheus scrape and the first alerts to set for platformd, with the metric behind each one; follow one request to the log and to its query."
---

# Monitoring

`platformd` serves its health and its metrics at `127.0.0.1:8471`, on the host only. They need no sign-in, so do not
offer this port to other machines.

| Path | Answers |
|---|---|
| `/livez` | `200` while the process runs |
| `/readyz` | `200` while it serves and its database can be read and fits this release |
| `/metrics` | The metrics, in the Prometheus text format |

Use `/readyz` for an uptime check. `~/krishiv/krishiv status --json` runs the same check from a shell and gives the
reason when it fails; [Troubleshooting](troubleshooting.md) explains the reasons.

## Collect the metrics

Run Prometheus, or an agent that forwards to it, on the same host:

```yaml
scrape_configs:
  - job_name: krishiv
    static_configs:
      - targets: ["127.0.0.1:8471"]
```

An agent in a container needs the host's network to reach this address.

## First alerts

The thresholds are starting points, not measured limits. Adjust them to your install.

```yaml
groups:
  - name: krishiv
    rules:
      - alert: KrishivDown
        expr: up{job="krishiv"} == 0
        for: 5m
      - alert: KrishivServerErrors
        expr: sum(rate(krishiv_platform_http_requests_total{code=~"5.."}[5m])) > 0.1
        for: 10m
      - alert: KrishivCertificatesNotRenewed
        expr: krishiv_platform_install_authority_issuers_not_after_seconds - time() < 14 * 86400
        for: 1h
      - alert: KrishivStartsWaiting
        expr: max(krishiv_platform_admission_starts_queued) > 0
        for: 15m
      - alert: KrishivJobsLate
        expr: max(krishiv_platform_jobs_trigger_lag_seconds) > 300
        for: 10m
      - alert: KrishivJobsFailing
        expr: sum(increase(krishiv_platform_jobs_runs_total{state=~"failed|timed_out"}[1h])) > 5
```

| Alert | What it means | What to do |
|---|---|---|
| `KrishivDown` | Nothing answers at the address | Run `krishiv status --json` on the host |
| `KrishivServerErrors` | Requests fail on the server's side | Read `platformd`'s log; the `route` label says where |
| `KrishivCertificatesNotRenewed` | The platform's own certificates should have been renewed 16 days ago. Once they end, no compute starts | See `result` on `krishiv_platform_install_authority_renewal_failures_total` |
| `KrishivStartsWaiting` | Computes wait for a free place to start | Stop computes that nobody uses, or change the [limits](../reference/install.md#computes) |
| `KrishivJobsLate` | Scheduled runs start late | Look at `krishiv_platform_jobs_waiting_runs` by `reason` |
| `KrishivJobsFailing` | Many runs failed in the last hour | Open the runs in the console |

## Worth a graph

| Question | Metric, after `krishiv_platform_` |
|---|---|
| How fast does the API answer? | `http_request_duration_seconds` |
| How long do computes wait to start, and are starts refused? | `admission_wait_seconds`, `admission_refused_total` |
| How soon do job runs start? | `jobs_dispatch_latency_seconds` |
| Do writers get in each other's way? | `iceberg_commit_conflicts_total`; writers retry, so a few are normal |

[Platform metrics](../reference/platform-metrics.md) lists every metric with its labels.

The `admission_starts_queued`, `admission_start_slots`, `jobs_waiting_runs` and `jobs_trigger_lag_seconds` values are
for the whole install. If more than one `platformd` reports them, take the highest and do not add them up.

## What is not covered

- **The engine and the host.** These metrics are about the platform. Watch the host's memory and disk with your own
  tools; computes can use more memory than the machine has.
- **PostgreSQL and the object store**, beyond the database check in `/readyz`.
- **Requests refused for a wrong forwarded address** behind a reverse proxy: no metric counts them.

## Logs

`platformd` writes one JSON object per line, at level INFO, to the container's output. The level cannot be changed.

```sh
docker compose -p krishiv logs --since 1h platformd
```

Search for `readyz_failed` when `/readyz` does not answer `200`, and for `metrics_read_failed` when metrics that come
from the database are missing.

## Traces

Every request to `platformd` starts a trace of its own. The trace's id is the request's support id, which each answer
carries in its `X-Request-Id` header and which the console shows with an error. One id therefore finds:

| Where | Field | What it says |
|---|---|---|
| The log of `platformd` (JSON lines) | `trace_id` | Why a request was refused or failed, with its route and status |
| `system.queries` on the compute | `trace_id` | The query that the request started |
| `system.ai.agent_activity` | `support_id` | The tool call of an agent |

To find the query of a request, run this on the compute that ran it:

```sql
SELECT * FROM system.queries WHERE trace_id = '<X-Request-Id of the request>'
```

You see your own statements only, as everywhere in `system.queries`.

- **It works for every way in**: the SQL editor, the statement API and an agent's tool all send the trace of the
  request that submitted the statement. Later requests for the same statement, such as reading its state or its result,
  have ids of their own.
- **Work that no request started** has no trace of a request.
- **Your own ids are kept, not continued.** When a client sends `traceparent` or `X-Request-Id`, `platformd` writes
  them to its log as `client_trace_id`, `client_span_id` and `client_request_id`, and starts its own trace beside them.
  An id that is not well formed is dropped.

`platformd` does not send traces to a collector.

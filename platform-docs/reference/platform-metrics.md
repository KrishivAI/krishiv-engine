---
description: "The metrics platformd serves for Prometheus: names, types, labels and meaning."
---

# Platform metrics

`platformd` serves these metrics in Prometheus text at `GET /metrics` on its ops listener; `krishiv-router` has no ops listener and serves none.
A request whose client goes away before the answer is not counted, nor one the forwarded-address rule refuses.

| Metric | Kind | Labels | What it measures |
|---|---|---|---|
| `krishiv_platform_http_requests_total` | counter | route, method, code | Requests answered. `route` is the route's template (under a protocol root such as `/iceberg`, the protocol router's template), `unmatched` when the request reached no route (an unknown path, or an answer given before routing); `code` is the error code answered, `ok` when the answer is no error. A protocol's own error answer (the Iceberg REST catalog's) keeps its body, and `code` is the platform code of its status, not the code in that body. |
| `krishiv_platform_http_request_duration_seconds` | histogram | route, method, code | Seconds from a request's arrival to its answer. Labels as for the requests counted. |

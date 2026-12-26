---
description: "Receive a workspace's events over HTTPS: the request, the signature check, retries and the delivery list."
---

# Webhooks

> **Draft.** The `platformd` server does not send webhooks yet. It has no store for signing secrets, so a request to
> create a webhook answers `503`, and it does not run the sender. This page describes how webhooks are built to work
> once both are in place.

A webhook tells your service that something happened in a workspace. You give it an `https` address and a list of
event types, and the server sends one `POST` for each event of those types.

## Create a webhook

The routes are under `/api/v1/w/{ws}/webhooks`. Each one needs `manage` on the workspace. See the
[API reference](../reference/api/index.md) for authentication, errors, paging and `If-Match`.

| Request | What it does |
|---|---|
| `GET /api/v1/w/{ws}/webhooks` | Lists the workspace's webhooks by name. |
| `POST /api/v1/w/{ws}/webhooks` | Creates a webhook. |
| `GET /api/v1/w/{ws}/webhooks/{webhook}` | Reads one. |
| `PATCH /api/v1/w/{ws}/webhooks/{webhook}` | Changes its name, address, event types, state or owner. |
| `DELETE /api/v1/w/{ws}/webhooks/{webhook}` | Deletes it. |
| `GET /api/v1/w/{ws}/webhooks/{webhook}/deliveries` | Lists what was sent. |

```json
{
  "name": "job-alerts",
  "url": "https://example.com/hooks/krishiv",
  "events": ["run.state", "budget.threshold_crossed"]
}
```

- `name` is 1 to 63 letters, digits, `-` and `_`, beginning with a letter.
- `url` is at most 2048 characters, uses `https` and has no user name or password in it. The server refuses an address
  that its outbound network policy does not allow. `http` works only for a host that the policy names.
- `events` holds 1 to 100 event types. A type is matched exactly. There are no wildcards, and a type that no part of the
  server produces is accepted and never arrives.

The answer to the create request holds `signing_secret`, which starts with `whsec_`. **It is shown only this once.**
Store it where your receiver can read it.

A new webhook is sent only the events that happen after it is created.

A change or a delete needs `If-Match` with the webhook's version, which is also in the `ETag` of an answer.

## Events

| Type | Sent when |
|---|---|
| `run.state` | A job run changes state. |
| `run.missed_fires` | A scheduled job missed fire times. |
| `task_attempt.state` | An attempt of a task changes state. |
| `job.paused` | The server paused a job. |
| `query.state` | The outcome of a query is recorded. |
| `kernel.state` | A notebook kernel changes state. |
| `file.written` | A file is written to a volume. |
| `table.committed` | A commit changes a table. |
| `catalog.created`, `schema.created`, `object.created` | A catalog, a schema, or a table or other object is created. |
| `object.altered`, `object.renamed` | An object is changed or renamed. |
| `object.dropped`, `object.undropped`, `object.purged` | An object is dropped, restored or purged. |
| `branch.created`, `branch.discarded` | A table branch is created or discarded. |
| `grant.changed`, `grant.revoked` | Permissions on an object change, or a grant is removed. |
| `role.changed` | A workspace role assignment changes. |
| `policy.created`, `policy.deleted` | A data policy is created or deleted. |
| `tag.assignment_changed`, `tag.deleted` | A tag is put on or taken off an object, or deleted. |
| `membership.ended` | A member leaves the workspace. |
| `workspace_setting.set` | A workspace setting is set. |
| `proposal.created`, `proposal.approved`, `proposal.rejected`, `proposal.withdrawn`, `proposal.expired` | A proposed change is made or decided, or runs out of time. |
| `proposal.applied`, `proposal.failed` | An approved change is applied, or fails. |
| `budget.threshold_crossed`, `budget.forecast`, `budget.anomaly`, `budget.incomplete` | A budget check raises an alert. |

A webhook belongs to one workspace and gets only that workspace's events. Events of the organization itself, such as a
workspace being renamed or a user being deactivated, are not sent.

## The request

Each delivery is a `POST` with a JSON body:

```json
{
  "id": "…",
  "type": "run.state",
  "time": "2026-12-24T10:15:00Z",
  "org_id": "…",
  "workspace_id": "…",
  "subject": {"type": "…", "id": "…"},
  "seq": 3,
  "actor": {},
  "data": {},
  "schema": 1
}
```

`time` is in RFC 3339 form, in UTC, and may include fractions of a second. `data` and `actor` depend on the event
type. Each attempt to deliver one event sends the same body.

| Header | Value |
|---|---|
| `content-type` | `application/json` |
| `Krishiv-Event-Id` | The event's id, the same as `id` in the body. |
| `Krishiv-Timestamp` | The time of this attempt, in Unix seconds. |
| `Krishiv-Signature` | `v1=` and a hexadecimal HMAC, explained below. |

Your receiver must answer with a `2xx` status within 10 seconds. Anything else counts as a failure, including a
redirect, which the server does not follow. Answer first and do slow work afterwards.

## Check the signature

The signature is HMAC-SHA256, in lower-case hexadecimal, of the timestamp, a full stop and the raw body. The key is the
whole secret as text, including `whsec_`. The header can hold several values separated by commas, one for each secret in
use, so accept the request if any of them matches.

```python
import hashlib
import hmac
import time


def verify(secret: str, timestamp: str, signature: str, body: bytes) -> bool:
    try:
        age = time.time() - int(timestamp)
    except ValueError:
        return False
    if abs(age) > 300:
        return False
    signed = timestamp.encode() + b"." + body
    expected = "v1=" + hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    return any(hmac.compare_digest(expected.encode(), part.strip().encode()) for part in signature.split(","))
```

Check the bytes as they arrived, before you parse the JSON. The five-minute limit on the timestamp is our advice for
rejecting replayed requests; change it to suit your service.

## Order, repeats and retries

A webhook gets one event at a time, in the order the events were recorded. While one event is being retried, the later
ones wait.

The same event can arrive more than once. Use `Krishiv-Event-Id` to ignore repeats.

After a failure, the server waits 10 seconds, then 30 seconds, 1 minute, 5 minutes, 15 minutes, 30 minutes and 1 hour.
Every wait after that is 1 hour. Retries go on for 24 hours from the first failure since the last success, with a last
attempt at the end of that time. Then the webhook's state becomes `failing`.

An event is kept for at most 24 hours after it is recorded. One that has not been delivered by then is dropped, even
while the webhook is active.

## States

| State | Meaning |
|---|---|
| `active` | Events are being sent. |
| `paused` | Nothing is sent. You paused it, or its owner left or was deactivated (`state_reason` is `owner_gone`). |
| `failing` | The retries ran out (`state_reason` is `retries_exhausted`). |

To start a paused or failing webhook again, fix the cause and set `state` to `active`. It continues from where it
stopped, but the server does not hold events for a stopped webhook, so events more than an hour old may be gone.

The owner is the person or service account that created the webhook. Events are sent only while the owner is an
administrator of the workspace or of the organization. Events due while the owner is not an
administrator are skipped, not held. You can
give the webhook to another active member with `owner`.

## Deliveries

`GET …/{webhook}/deliveries` lists attempts, newest first, for the last 7 days. Each entry has:

| Field | Meaning |
|---|---|
| `event_id` | The event that was sent. |
| `attempt` | 1 for the first attempt. |
| `status` | The HTTP status your receiver answered, or `null` if there was no answer. |
| `duration_ms` | How long the attempt took. |
| `at` | When it was made. |

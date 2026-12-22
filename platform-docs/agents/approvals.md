---
description: "Proposals in the Krishiv Platform: an agent never changes anything itself; it files a proposal that a person approves, rejects or lets expire."
---

# Approvals

> **Not in 0.1.** Release 0.1 has no agents and no MCP endpoint. This page describes what is planned; details may
> change.

An agent does not change things. A tool of class `write`, such as `propose_change`, files a proposal, and a person
decides on it.

## What can be proposed

| Kind | A proposal of this kind is |
|---|---|
| `api` | One call to a platform API route that accepts proposals. |
| `diff` | A change to one file of a volume, against the version the agent read. |

Proposals of other kinds come later; one filed now is refused with `KRISHIV_PROPOSAL_KIND_NOT_AVAILABLE`.

The same proposal filed again within 10 minutes returns the one already open.

## Who approves

A person, never an agent. For an agent principal, any person who holds the rights the change needs may approve.
The agent's owner is told at once; the other people who could approve are told after an hour if the owner has
not decided. A person who does not hold those rights does not see the proposal at all.

An approved change runs as the person who approved it, bound by their rights, and records the agent as the one
that asked.

## States

```text
open ── approved ── applying ── applied
  │                         └── failed
  ├── rejected
  ├── withdrawn   (by the agent that filed it)
  └── expired     (after 24 hours, the workspace's approval_expiry_seconds)
```

Only an open proposal can be approved; a second approver gets `KRISHIV_PROPOSAL_NOT_APPROVABLE` with its current
state. An expired proposal cannot be applied (`KRISHIV_PROPOSAL_EXPIRED`). A `diff` whose file changed since the
agent read it is refused with `KRISHIV_PROPOSAL_STALE`.

## Deciding

```sh
krishiv approvals list
krishiv approvals show <id>
krishiv approvals accept <id>
krishiv approvals reject <id>
```

| Routes | What they do |
|---|---|
| `GET /api/v1/w/{ws}/proposals` | The proposals you may see. |
| `POST /api/v1/w/{ws}/proposals/{p}:accept`, `:reject` | Decide. `:accept` takes an `Idempotency-Key`; a change that takes longer than 10 seconds answers `202` with an operation. |
| `POST /api/v1/w/{ws}/proposals/{p}:withdraw` | The agent takes its proposal back. |

Each step is an audit record (`proposal.create`, `proposal.accept`, `proposal.apply` and so on), and the tool call
that filed it is a row of [`system.ai.agent_activity`](../reference/system/agent-activity.md) with its
`proposal_id`.

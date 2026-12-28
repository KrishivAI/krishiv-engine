---
description: "Proposals in the Krishiv Data Platform: an agent never changes anything itself; it files a proposal that a person approves, rejects or lets expire."
---

# Approvals

> **Draft.** Only part of this page is served. An agent can propose an update or a delete of a workspace context
> item, and a person decides in the console, see [Approvals](../console/approvals-and-flags.md#approvals), or through
> the routes below. Still *(design)*: `diff` proposals and the refusal of one whose file changed, telling the owner and
> other approvers, the expiry of an approved proposal, and the `krishiv approvals` commands.

An agent does not change things. A tool of class `write`, such as `propose_change`, files a proposal, and a person
decides on it.

## What can be proposed

| Kind | A proposal of this kind is |
|---|---|
| `api` | One call to a platform API route that accepts proposals. |
| `diff` *(design)* | A change to one file of a volume, against the version the agent read. |

Only `api` proposals can be filed today.

The same proposal filed again within 10 minutes returns the one already open.

## Who approves

A person, never an agent. To approve or reject, a person needs `MANAGE` on the workspace. The changes that can be
proposed today need no other right. Apart from the agent that filed it, only people who could decide on a proposal see
it.

The agent's owner will be told at once, and the other people who could approve after an hour if the owner has not
decided *(design)*.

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

An approved proposal that nothing could start within an hour will also expire *(design)*. Today an approved change is
made at once.

Only an open proposal can be approved; a second approver gets `KRISHIV_PROPOSAL_NOT_APPROVABLE` with its current
state. The same goes for one that has expired. A `diff` whose file changed since the agent read it will be refused
*(design)*.

## Deciding

Read the operation and its arguments, not only the summary: the agent wrote the summary, and the platform derived the
operation, the object and the right it needs.

Decide in the console ([Approvals](../console/approvals-and-flags.md#approvals)) or through the routes below. The
`krishiv approvals` commands *(design)*:

```sh
krishiv approvals list
krishiv approvals show <id>
krishiv approvals accept <id>
krishiv approvals reject <id>
```

| Routes | What they do |
|---|---|
| `GET /api/v1/w/{ws}/proposals` | The proposals you may see. |
| `GET /api/v1/w/{ws}/proposals/{p}` | One proposal with what it would do, in full. |
| `POST /api/v1/w/{ws}/proposals/{p}:accept`, `:reject` | Decide. `:accept` makes the change before it answers, and answers with the proposal: `applied`, or `failed` with the reason. |
| `POST /api/v1/w/{ws}/proposals/{p}:withdraw` | The agent takes its proposal back. |

Each step is an audit record: `mcp_proposal.file` when the agent files it, then `proposal.accept`, `proposal.apply`,
`proposal.reject`, `proposal.withdraw` or `proposal.expire`. Where tool calls are recorded, the call that filed it is a row of
[`system.ai.agent_activity`](../reference/system/agent-activity.md) with its `proposal_id`; the table cannot be queried
yet.

---
description: "Agents in the Krishiv Platform: an agent is a principal with an owner, its own credentials and grants, and a suspend switch."
---

# Agents

> **Not in 0.1.** Release 0.1 has no agents and no MCP endpoint. This page describes what is planned; details may
> change.

An agent is a program, such as a coding assistant or an analyst bot, that works with Krishiv through the
[platform MCP](connect-an-agent.md). Krishiv treats it as a principal of its own, with kind `agent`, next to
people, teams and service principals ([Signing in and principals](../reference/identity/index.md)). What it
can do comes from its own grants, and every call it makes is recorded in
[`system.ai.agent_activity`](../reference/system/agent-activity.md).

A person who connects an assistant such as Claude Code to the platform MCP signs in as themselves; that
assistant is not an agent principal and runs with the person's rights. An agent principal is for a program that
runs with no person signed in.

## What an agent has

| Field | What it is |
|---|---|
| `name` | Unique in the organization. It cannot change while the agent exists. |
| `owner` | A person or a team. Required. The owner answers for the agent and owns what it creates. |
| `purpose` | Required: what the agent is for. |
| `software` | What the agent says it runs. Stated by its creator, never trusted. |
| `state` | `active`, `suspended` or `removed`. |

Only organization admins create agents. An agent is admitted to a workspace as a person is, and gets the
`viewer` role there by default. An agent:

- cannot sign in to the console and has no `users.<name>` schema;
- cannot hold the admin or operator role or be a member of a team;
- does not own what it creates: its owner does;
- cannot create agents, credentials or tokens;
- is not a seat.

## Credentials and tokens

An agent signs in with a client id and a secret. The secret is shown once and stored hashed. An agent has at most
two live credentials, so a secret can be rotated with no gap; each has an end date, 90 days by default (an
organization setting).

The agent exchanges its credential for tokens of at most 15 minutes. A token is good for one surface of one
workspace, named by its audience: `krishiv:ws:<id>:compute`, `krishiv:ws:<id>:gateway`, `krishiv:ws:<id>:mcp` or
`krishiv:ws:<id>:api`. The agent asks for each one separately. The platform MCP accepts only a token whose
audience is exactly `krishiv:ws:<id>:mcp` for its workspace.

## What an agent can never be granted

These are refused when the grant is made and again when it is used, with `KRISHIV_AGENT_GRANT_NOT_ALLOWED`:

- `MANAGE` on anything;
- `READ` of a secret's value (using a secret through a connection stays allowed);
- the operator or admin role, or membership of a team;
- deletes: `DROP`, `TRUNCATE`, `DELETE`, purge, early snapshot expiry.

Until the engine tells agents apart from other principals, an agent holds no `WRITE` grant at all. It changes
things by filing a [proposal](approvals.md) that a person approves or, later, by starting a job run it may run
([Tools](tools.md)).

## Suspending an agent

Suspending an agent is its kill switch. Its tokens stop working, its open sessions end within 30 seconds, and a
call it makes is refused with `KRISHIV_AGENT_SUSPENDED`. Resuming it gives it back what it had.

An agent is suspended on its own when its owner is suspended, or when its owning team has no members left. When
its owner leaves, an admin transfers the agent to someone else or removes it.

Two wider switches exist too: a workspace setting turns the platform MCP off for every caller (`mcp_enabled`),
and another limits what its data tools return ([Tools](tools.md#data-tools-setting)).

Removing an agent suspends it and revokes its credentials first. Its name can be used again at once; a new agent
with that name gets a new id.

## Routes

| Routes | What they do |
|---|---|
| `GET`, `POST /api/v1/org/agents` | List and create agents (organization admins). |
| `GET`, `PATCH`, `DELETE /api/v1/org/agents/{a}` | Read, change and remove an agent. |
| `POST /api/v1/org/agents/{a}:suspend`, `:resume`, `:transfer` | Suspend, resume, or give it a new owner. |
| `GET`, `POST /api/v1/org/agents/{a}/credentials`, `DELETE .../credentials/{id}` | List, make and revoke credentials. |
| `GET`, `POST /api/v1/w/{ws}/agents`, `DELETE /api/v1/w/{ws}/agents/{a}` | Admit an agent to a workspace and take it out. |
| `GET /api/v1/w/{ws}/agents/{a}/sessions` | The agent's open MCP sessions. |

The [limits](limits.md) and the workspace's agent settings have routes of their own. Every change above is an
audit record, such as `agent.create`, `agent.suspend` or `agent_credential.create`.

The `krishiv` CLI will have `krishiv agent create`, `list`, `show`, `credential new`, `admit`, `limits set`,
`suspend` and `resume`.

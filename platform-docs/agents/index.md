---
description: "Agents in the Krishiv Data Platform: an agent is a principal with an owner, its own credentials and grants, and a suspend switch."
---

# Agents

> **Draft.** An organization admin can make, change, suspend, transfer and delete agents, give them credentials and
> admit them to workspaces. The platform MCP is served, for a [person who signs in](connect-an-agent.md#signing-in)
> and for an [agent with a credential](connect-an-agent.md#an-agent-signs-in). Holding an agent to its limits follows.
> Parts marked *(design)* are not served yet.

An agent is a program, such as a coding assistant or an analyst bot, that works with Krishiv through the
[platform MCP](connect-an-agent.md). Krishiv treats it as a principal of its own, with kind `agent`, next to
people, teams and service principals ([Signing in and principals](../reference/identity/index.md)). What it
can do comes from its own grants. Its tool calls are recorded, where the install records them, as rows of
[`system.ai.agent_activity`](../reference/system/agent-activity.md), which cannot be queried yet.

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
`viewer` role there. An agent:

- cannot sign in to the console and has no `users.<name>` schema;
- cannot hold the admin or operator role or be a member of a team;
- does not own what it creates: its owner does;
- cannot create agents, credentials or tokens;
- is not a seat.

## Credentials

An agent signs in with a client id and a secret. The secret is shown once and stored hashed. An agent has at most
two live credentials, so a secret can be rotated with no gap; each has an end date, 90 days by default (an
organization setting). Transferring the agent to another owner ends every credential and token it has: make a new
credential for the new owner.

## Tokens

The agent exchanges its credential for [a token of the platform MCP](connect-an-agent.md#an-agent-signs-in). The token
lasts at most 15 minutes, never longer than the credential, and there is no refresh token: the agent signs in again.
The platform MCP accepts only a token whose audience is exactly `krishiv:ws:<id>:mcp` for its workspace.

Deleting a credential ends the tokens it bought. Suspending or deleting the agent ends all of them.

*(design)* A workspace's other surfaces have audiences of their own: `krishiv:ws:<id>` (its computes),
`krishiv:ws:<id>:gateway` and `krishiv:ws:<id>:api`. The agent asks for each one separately.

## What an agent can never be granted

These are refused when the grant is made, with `KRISHIV_AGENT_GRANT_NOT_ALLOWED`:

- `MANAGE` or `WRITE` on anything;
- `READ` of a secret's value (using a secret through a connection stays allowed);
- a workspace role; the `viewer` role it has from being admitted is the only one.

If the store ever holds one, it gives the agent nothing. A team does not take an agent as a member. Deletes (`DROP`,
`TRUNCATE`, `DELETE`, purge, early snapshot expiry) are out of reach because they need `WRITE` or `MANAGE`.

An agent's grants can have an end ([a grant with an end](../reference/identity/access.md#a-grant-with-an-end)), so
a right for one task goes away on its own.

An agent changes
things by filing a [proposal](approvals.md) that a person approves or, later, by starting a job run it may run
([Tools](tools.md)).

## Suspending an agent

Suspending an agent is its kill switch. Its owner, anyone in the team that owns it and an organization admin can
suspend it, with a reason if they like. The platform ends its tokens at once, and it gets no new ones; it keeps its
credentials, its grants and its workspaces. Resuming it gives it back what it had, except the tokens: it signs in
again. Until an old token would have expired, at most 15 minutes after it was issued, a compute accepts it again once
the agent is resumed. So if its credentials or tokens may have been stolen, do not resume it: delete it, or
transfer it, which revokes its credentials. A call a suspended agent makes is refused with `401`, and its open
sessions end within 30 seconds, with the statements they run.

What an organization admin suspended, only an organization admin resumes. An admin can take over an owner's suspension
by suspending the agent again.

An agent is also suspended on its own when nobody answers for it any more: when its owner is deactivated, or when the
team that owns it has no active person left. The audit record of that change names the agents it suspended. Such an
agent cannot be resumed as it is, and the answer is `KRISHIV_AGENT_NO_OWNER`: an organization admin transfers it to
someone else first, or the team gets a member again. Reactivating the owner does not resume it by itself.

Two wider switches exist too: a workspace setting turns the platform MCP off for every caller (`mcp_enabled`),
and another limits what its data tools return ([Tools](tools.md#data-tools-setting)).

Removing an agent suspends it, revokes its credentials and takes it out of every workspace. Its name can be used
again at once; a new agent with that name gets a new id.

## Routes

| Routes | What they do |
|---|---|
| `GET`, `POST /api/v1/org/agents` | List the agents you answer for (an admin: all) and, as an organization admin, create one. |
| `GET`, `PATCH`, `DELETE /api/v1/org/agents/{a}` | Read, change and remove an agent. |
| `POST /api/v1/org/agents/{a}:transfer` | Give it a new owner and end its credentials and tokens (organization admins). |
| `POST /api/v1/org/agents/{a}:suspend`, `:resume` | Suspend or resume it. |
| `GET`, `POST /api/v1/org/agents/{a}/credentials`, `DELETE .../credentials/{id}` | List, make and revoke credentials. |
| `GET`, `POST /api/v1/w/{ws}/agents`, `DELETE /api/v1/w/{ws}/agents/{a}` | Admit an agent to a workspace and take it out. |
| `GET`, `PUT /api/v1/w/{ws}/agents/{a}/limits` | Read and set an agent's [limits](limits.md#routes) in a workspace. |
| `GET`, `PUT /api/v1/w/{ws}/settings/agents` | Read and set the workspace's default limits and MCP settings. |
| `GET /api/v1/w/{ws}/agents/{a}/sessions` *(design)* | The agent's open MCP sessions. |

A person or a team member who does not answer for an agent gets `404` for it. A third live credential is refused with
`KRISHIV_AGENT_CREDENTIAL_LIMIT`, a name in use with `KRISHIV_AGENT_NAME_TAKEN`. A team that owns an agent cannot be
deleted: transfer its agents first. Do that before you delete an agent of the team as well, because the record of a
deleted agent keeps its owner.

Every change above is an audit record, such as `agent.create`, `agent.suspend`, `agent_credential.create` or
`agent_membership.create`.

The `krishiv` CLI will have `krishiv agent create`, `list`, `show`, `credential new`, `admit`, `limits set`,
`suspend` and `resume` *(design)*. In the console, agents are under the organization's **Agents** page.

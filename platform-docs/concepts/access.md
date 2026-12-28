---
description: "Who can hold access in the Krishiv Data Platform, what a grant and a role give, and how each request is decided."
---

# Access

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/auth-dark.svg">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/auth-light.svg" alt="A person signs in and gets a session. A service principal uses a service token. An agent uses its credential. Each request goes to platformd, which finds out who calls, applies the token's limits and decides from roles, grants and ownership. The answer is allowed, 403 or 404, and actions are written to the audit log.">
</picture>

## Who holds access

Access belongs to a **principal**:

| Principal | What it is | How it calls |
|---|---|---|
| Person | A human, added by an administrator | Signs in to the console; uses tokens from scripts, the CLI and drivers |
| Service principal | A program, such as a scheduler or a pipeline | With a service token |
| Team | People and service principals who share access | Never by itself: its members have what it holds |
| Agent | A program that works for a person or a team, its owner | With a credential of its own |

An agent signs in to the [platform MCP](../agents/connect-an-agent.md) with its credential. A person's MCP client
works as the person who signed in to it.

## Grants

A **grant** gives one principal one verb on one object, such as `READ` on a table. The verbs are `USE`, `READ`,
`WRITE`, `RUN`, `CREATE`, `MANAGE` and `RUN CODE`.

Objects form a tree. Data goes workspace, catalog, schema, table; computes and jobs sit directly in the workspace. A
grant holds for its object and for what is below it, so `READ` on a schema covers every table in it. Three things do
not flow down: `CREATE`, `RUN CODE`, and `USE` on the workspace.

Access is only ever added. There are no rules that deny it, so to take access away you remove the grant, the role or the
membership that gives it.

Whoever makes an object owns it, and an owner has `MANAGE` on it.

> **Draft.** For now the API takes grants on a workspace, a governed tag and a job; the console makes them on a
> workspace only. Grants on catalogs, schemas, tables and computes are decided as this page says, but the routes that make
> them are not served yet.

## Roles

A **role** is a ready-made set of rights in one workspace:

| Role | What it gives |
|---|---|
| `viewer` | See the workspace and its catalogs, except foreign ones, and run queries on its computes |
| `operator` | The same, and make catalogs, computes and jobs, and run jobs |
| `admin` | `MANAGE` on the workspace, and so on everything in it |

A role does not hand out data by itself: a viewer or an operator still needs `USE` on a schema and `READ` on its tables.
A member without a role can enter the workspace and sees only what was granted to them. A team can be the member, or
hold the role: it then counts for everyone in the team.

> **Draft.** Only an `admin` can make saved queries, dashboards and alerts for now. An operator gets `403`, and a grant
> does not change that yet. A branch of a whole workspace needs `CREATE BRANCH` on the workspace, which can be granted.

The **organization administrator** is a role of the organization. It manages people, teams and workspaces and gives no
right to read data.

An agent never holds `MANAGE`, the operator or admin role, or the rights of a team.

## How a request is decided

The console, the API and MCP clients all go through the same steps:

1. **Who calls?** The session or the token names the principal. Without a valid one the answer is `401`.
2. **What may this token do?** A token has a scope and can be limited to some workspaces. It can only narrow what its
   holder has, never add to it.
3. **Is the principal active?** One that is deactivated or suspended is refused before any grant is read.
4. **Can they see the object?** They need some verb on it, and `USE` on everything above it. If not, the object does not
   exist for them: `404`, the same answer as for a name that was never used.
5. **Do they have the verb?** Their own grants and roles count, those of their teams, and ownership. If one of them
   gives it, the request goes on. If none does, the answer is `403`.

Changes, sign-ins and refusals are written to the audit log, with who, what and when.

> **Draft.** On computes and the workspace's own pages, only membership and roles count so far, a principal's own
> and those of its teams. A grant on the workspace has no effect there yet.

## Find out why

Ask `access:explain`, or open **Explain** on the console's **Access** page, with a verb and an object. The answer shows
the chain that allows it, or names the first link that is missing: often `USE` on the schema or catalog above a table.

## Next

- [Access model](../reference/identity/access.md): every verb, grants with an end, and what a statement may do.
- [Signing in and principals](../reference/identity/index.md): the setup link, passkeys and single sign-on.
- [Tokens and drivers](../reference/identity/tokens.md): which token for what, and how each one ends.
- [Agents](../agents/index.md)

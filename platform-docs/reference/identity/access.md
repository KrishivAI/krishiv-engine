---
description: "The Krishiv Data Platform's access model: verbs, grants, workspace and organization roles, what you can see, and how to find out why you cannot do something."
---

# Access model

This page is the reference. [Access](../../concepts/access.md) explains how a request is decided.

> **Draft.** The grant routes, `shared` and `access:explain` know the workspace itself only: any other object is `404`
> there. Grants on catalogs, schemas, tables and computes are part of the decision already, but nothing serves a way
> to make them yet.

## Verbs and grants

A grant gives a principal one verb on one object. Objects form a tree: the workspace, and its catalogs,
computes, jobs and the rest below it. A grant flows down the tree to everything under its object. There are
no deny rules.

| Verb | Meaning | On data (SQL) | On resources |
|---|---|---|---|
| `USE` | See and enter | catalog, schema | workspace, compute, connection |
| `READ` | Read | table, view, volume (`SELECT`, `READ FILES`); catalog, schema: everything in it that can be read, also what is added later, and the use of its secrets | job and pipeline definitions and runs; a secret (use it, never see the value) |
| `WRITE` | Change content | table, volume (`MODIFY`, `WRITE FILES`) | job, pipeline (edit) |
| `RUN` | Execute | function (`EXECUTE`) | job, pipeline, compute (run queries on it), app |
| `CREATE <kind>` | Create children | catalog, schema | workspace: `CREATE CATALOG`, `CREATE COMPUTE`, `CREATE JOB`, `CREATE CONNECTION`, `CREATE APP`, `CREATE PROJECT` |
| `MANAGE` | Grant, configure, delete | every object | every object |
| `RUN CODE` | Use the code sandbox (agents only) | none | the workspace only |

`MANAGE` covers every other verb with two exceptions: it does not give `WRITE` in a foreign catalog, and it does
not give `RUN CODE`.

| Routes | What they do |
|---|---|
| `GET`, `POST`, `DELETE /api/v1/w/{ws}/grants` | A workspace's grants. |
| `GET`, `POST`, `DELETE /api/v1/org/grants` | Grants at the organization level. |
| `GET /api/v1/w/{ws}/shared` | What is shared with you. |
| `GET`, `POST /api/v1/w/{ws}/access-requests` | [Requests for access](#ask-for-access). |

At the organization level, `MANAGE` is granted on a team or on a service principal, and `USE` on a service principal.
`USE` means that you may have work run as that service principal; `MANAGE` on it includes this. No role includes it:
an organization admin who wants to use a service principal grants themselves `USE`, which leaves an audit record.
An agent is never granted either verb.

When you grant something that gives nothing, the answer warns you. `parent_not_visible` means that the grantee
lacks `USE` on a parent. `already_inherited` means that the grantee already has the verb from higher up.

In SQL on a compute, `GRANT` and `REVOKE` are refused in this release ([what a statement may
do](#what-a-statement-may-do)).

### A grant with an end

`POST …/grants` takes an optional `expires_at`, an RFC 3339 time with an offset that is in the future. It applies to
every verb in the request. In the console, choose the end when you give access.

To change the end, grant the same verb again with another `expires_at`. If the grant was removed in the meantime, the
same call makes it again; the console looks first and tells you. What an object inherits from its parent ends when the
parent's grant ends.

| `expires_at` in the request | New grant | Grant that exists |
|---|---|---|
| absent | no end | keeps its end, or its lack of one |
| `null` | no end | loses its end |
| a time | ends then | ends then, earlier or later than before |

There is no longest time. Some things have no end: a `MANAGE` grant (`KRISHIV_GRANT_EXPIRY_ON_MANAGE`), a grant at
the organization level, a role, and a removal. A grant without an end and one with an end can give the same right, for
example through a team and directly; the right then stays.

From the time you set, new requests are refused and the grant is no longer listed. The rest follows later:

| What | When it stops |
|---|---|
| Decisions on API routes and the Iceberg catalog | at `expires_at` |
| A new statement on a compute that read the same table just before | up to about 30 seconds later: the compute keeps what it knows about a table for that long |
| A compute that checked `RUN` for you just before | up to 30 seconds later |
| Whatever reacts to a removed grant, and the `grant.expire` audit record | about a minute later |
| A storage key that was already handed out | at its own end, at most 15 minutes later |
| A statement that is running | when it finishes |
| A notebook or Python session, when the grant gave the right to run it | when its sandbox is stopped, about a minute later |
| A streaming query that is running | not by itself: stop it yourself |

A grant that you remove stops in the same way: a new statement on a compute may still read the table for up to about
30 seconds.

What the grantee made in the meantime stays theirs. An edit that sends the `ETag` it read before the end can get one
`412` after it: read the grants again.

### Tags and their policies

A tag (`/api/v1/w/{ws}/tags`) goes on catalogs, schemas, tables and other objects, or on a column. A grant of `READ`
on the tag reads every object that carries it; on a tag that only a column carries it gives nothing. A tag also holds
policies, at `/api/v1/w/{ws}/tags/{tag}/policies`:

| Kind | Applies to | The expression |
|---|---|---|
| `mask` | every column that carries the tag | the value shown in place of the column's, which it calls `col` |
| `row_filter` | every table that carries the tag, its own or from its schema or catalog | whether a row is shown |

A policy with a `value` applies only where the tag has that value. The teams in `except_teams` are left out; nobody else
is, owners and admins included. Row filters on one table are joined with `OR`, and two masks on one column refuse the
read. Seeing a tag's policies takes `USE` on the tag, making or deleting one `MANAGE`. A tag holds up to 100.

No engine applies policies yet. Until one does, a table that a policy applies to is refused with `403`
`KRISHIV_POLICY_REQUIRES_ENGINE`, for reads and commits through the catalog and for its statistics. A storage key that
was already handed out works to its own end, at most 15 minutes later.

## Roles

A role is a named set of grants. A role has no end: it holds until someone changes or removes it. A team's role in a
workspace is the role of everyone in the team, for as long as they are in it; they do not have to be members of the
workspace themselves. A team that is a member and has no role lets its people enter the workspace and nothing more:
`USE` on the workspace. Wherever membership is asked for (a person that something runs as, sign-in over MCP, the owner
of a webhook), being in a member team is enough. Only the person who takes over a deactivated person's objects has to be
a member themselves. A role given to a person directly also counts only while that person is a member themselves. A
deactivated team gives nothing, and an agent gets nothing through a team.

| Role | Where | What it is |
|---|---|---|
| `viewer`, `operator`, `admin` | One workspace | Set at `/api/v1/w/{ws}/role-bindings/{principal}`. The admin of a workspace does not need to be an organization admin. An agent's role is not set there: it is a `viewer` of each workspace it is admitted to, until it is removed. |
| `org_admin` | The organization | Set at `/api/v1/org/role-bindings/{principal}`. Manages people, teams and workspaces. It gives no right to data. An active person needs a credential that `sign_in.methods` accepts first; without one the call is `409 KRISHIV_ADMINS_WOULD_LOSE_ACCESS`. |

What the roles of a workspace give:

| Role | Gives |
|---|---|
| `viewer` | `USE` on the workspace and its catalogs, except foreign ones, and `RUN` on the computes |
| `operator` | The same, `RUN` on jobs, and `CREATE CATALOG`, `CREATE COMPUTE` and `CREATE JOB` |
| `admin` | `MANAGE` on the workspace, and so every verb except `RUN CODE`, and `WRITE` in a foreign catalog |

> **Draft.** Making a saved query, a dashboard or an alert takes the role `admin` for now, and a grant does not change
> that yet. A branch of the whole workspace needs `CREATE BRANCH` on the workspace, which can be granted: send
> `"verbs": ["CREATE"]` and `"kind": "branch"`, with `object` and `grantee` as for any grant.

## Members of a workspace

People, teams and service principals join a workspace as members. Its admins list them at
`GET /api/v1/w/{ws}/members` (filter with `q`, the start of a name or address, and `kind`), add one with `POST` and
its id, and remove one with `DELETE /api/v1/w/{ws}/members/{principal}`.

Removing a member also removes the grants, the roles and the preferences they hold in that workspace, at once. Adding
them again does not bring those back. What they hold in other workspaces, or through a team that is still a member,
stays.

Any member can look up who to share with, at `GET /api/v1/w/{ws}/principals?q=`. It answers the id, the kind and the
name of at most 20 active members whose name or address starts with `q`, and the address of a person; `kind` narrows
it to people, teams or service principals. People who joined through a team are found too. An admin of the workspace
adds `scope=organization` to search everyone in the organization; any other member gets `403` with the class
`KRISHIV_ADMIN_ONLY`. A principal can search 120 times in a minute, then gets `429`;
`Retry-After` says how long to wait. Spaces at the ends of `q` are ignored, and it is at most 320 characters.

## What you can see

If you cannot see an object, it does not exist for you. You see an object when you hold a verb on it and
`USE` on every object above it. Otherwise the API answers `404`, as it does for an object that does not
exist. A grant on a child does not make its parent visible.

## What you can do in a workspace

`GET /api/v1/w/{ws}/me/capabilities` answers what you may do in a workspace. The console builds its menu from it.

```json
{
  "verbs": { "compute": ["CREATE"], "dashboard": ["CREATE"], "alert": [], "budget": [] },
  "pages": ["home", "catalog", "sql", "computes", "queries", "usage"],
  "closed": [
    { "page": "access", "reason": "role" },
    { "page": "jobs", "reason": "phase" }
  ]
}
```

- `verbs` names the kinds of object that can be created directly in the workspace, each with `CREATE` when you may create
  one and an empty list when you may not. A kind that this release cannot create is not listed.
- `pages` names the console pages that are open to you.
- `closed` names every other page with a reason: `role` (your roles, or the scope of your token, do not cover it) or
  `phase` (this release does not have it yet). Later releases may add reasons.

Each call makes the decision again, with the same rule as the routes themselves. A page is open, and a kind has
`CREATE`, only when the route behind it would admit you. An open page can still show less to you than to an admin: for example, `queries` shows
your own queries and those on computes that you manage.

An organization admin who is not a member of the workspace gets the pages that manage it (`access`, `settings`). Anyone
else who is not a member gets `404`. A token that is limited to other workspaces gets `403`.

## What a statement may do

A statement on a compute (from the console or `/statements`) reads and writes tables by name, never a file path. Who may
write:

| Caller | Its statements |
|---|---|
| Workspace `operator` or `admin`, person or service principal | read, and write what the caller's grants allow |
| Everybody else: `viewer`, a member without a role, an organization admin without one, an agent | read only |
| A token with the scope `read` or `run`, whoever holds it | read only |
| A request to `/statements` with `"read_only": true`, whoever sends it | read only |

- **A session that only reads** refuses writing, creating and dropping objects, `GRANT` and `REVOKE` with the class
  `KRISHIV_STATEMENT_READ_ONLY`. An operator gets one too on a compute whose engine takes no writes: one before 0.4.0, or
  one started before the platform was upgraded. Restart such a compute.
- **Either session** refuses a file path (`` SELECT * FROM parquet.`/…` ``), `SET` and temporary views. Where writing is
  allowed the class is `KRISHIV_STATEMENT_NOT_ALLOWED`, and client code (a Python function) is refused with it. Each
  statement runs in a session of its own, so a setting or a temporary view would not last to the next statement.
- Leave out the request's `catalog` and `schema`: engine 0.3.2 refuses a statement that has one with
  `KRISHIV_STATEMENT_READ_ONLY`. Name each table in full (`catalog.schema.table`).
- The compute's `system.queries` and `system.sessions` show you your own statements only.
- The compute's engine must confirm the limits of each statement's session. On one that does not, the statement is
  refused with `KRISHIV_COMPUTE_ENGINE_NOT_READ_ONLY`, before its text is sent. Whoever runs the installation
  upgrades the engine.

## "Why can't I?"

`POST /api/v1/w/{ws}/access:explain` with `verb`, `object` and, optionally, `principal` answers `allowed` and the
chain of grants: for each link, the object, the verb, who holds it, what it came through and, when it has one, its end. When access is
denied, the answer names the missing link, for example the `USE` on a parent.

Asking about yourself needs only `USE` on the workspace and is not recorded. Asking about someone else needs
`MANAGE` and is recorded in the audit log.

## Ask for access

When you may see an object but not do what you asked for, a refusal can say whom to ask. The `403` then carries
`details.access_request`: the `object` to ask for, its `name` and its `owner` (`id` and `name`). An object you may not
see stays a `404` with no details, so a refusal never tells you that a hidden object exists.

In this release only refusals on a volume's files carry these details. The routes below do not depend on them: you can
ask for any table, streaming table, view, materialized view, metric view or volume you can see, and for a tag. Alerts,
apps, deployments, jobs and pipelines are in the table for when grants on them are served; until then a request for one
is `404`.

| Object | Verbs you can ask for |
|---|---|
| table, streaming table, volume, alert | `READ`, `WRITE` |
| view, metric view, deployment | `READ` |
| materialized view, app | `READ`, `RUN` |
| job, pipeline | `READ`, `RUN`, `WRITE` |
| tag | `USE`, `READ`, `WRITE` |

The object's owner, or the members of the team that owns it, get a [notice](tokens.md#notices) of a new request, and
you get one of the decision.

Nobody can ask for `MANAGE`, or for any verb on another kind of object. Grant those directly.

| Route | What it does |
|---|---|
| `POST /api/v1/w/{ws}/access-requests` | Asks for `verbs` on `object`, with an optional `message` of at most 500 characters. Only a person can ask. |
| `GET /api/v1/w/{ws}/access-requests` | Your own requests, and the open ones of others on objects you hold `MANAGE` on. Newest first. |
| `POST /api/v1/w/{ws}/access-requests/{request}:approve` | Grants `verbs`, which may be fewer or others than were asked for, and closes the request. |
| `POST /api/v1/w/{ws}/access-requests/{request}:decline` | Closes the request and grants nothing. |

- You have one open request for each object. Asking again replaces its verbs and its message.
- You can have 100 open requests in a workspace. One more is `quota_exceeded`.
- Approving and declining need `MANAGE` on the object, and nobody decides their own request.
- An approval is a grant like any other: it takes effect as a grant does, and it is removed as one. If the person has
  left the workspace, the approval is `409` and grants nothing.
- A request that was decided is `409` for the next person who tries.
- The audit log records who asked, approved and declined. It does not record the message.

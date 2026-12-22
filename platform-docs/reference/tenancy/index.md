---
description: "Organizations and workspaces in the Krishiv Platform: what each owns, the naming rules, and deleting and restoring a workspace."
---

# Organizations and workspaces

In 0.1 the console has no page to create a workspace: use the API routes below.

## What each level owns

| Level | What it is | Owns | How many |
|---|---|---|---|
| Install | One `platformd` and its Postgres database | Signing keys, the setup link, install settings, the list of organizations | One |
| Organization | The customer: the unit of identity, billing and the hard wall | People, teams, service principals, sign-in providers, workspaces, usage | Exactly one in the open edition, made by the [setup link](../identity/index.md#the-first-sign-in-the-setup-link) |
| Workspace | Where work happens: the tree of the [access model](../identity/access.md) | Catalogs, connections, storage, computes, jobs, pipelines, deployments, grants, members | One or more |

Organizations are walled off from each other in Postgres (row-level policies), in storage (prefixes and the keys
handed out), and on compute machines. No grant crosses organizations. Workspaces of one organization are
separated in Postgres and by grants, but they can share machines.

A request belongs to exactly one organization, taken from its session or token, never from the path. It belongs
to at most one workspace, taken from `{ws}` in `/api/v1/w/{ws}/...`.

| Routes | What they do |
|---|---|
| `GET`, `PATCH /api/v1/org` | Read and rename the organization. |
| `GET`, `POST /api/v1/org/workspaces` | List and create workspaces (organization admins). |
| `GET`, `PATCH`, `DELETE /api/v1/org/workspaces/{ws}` | Read, rename and delete a workspace. |
| `POST /api/v1/org/workspaces/{ws}:restore`, `:retry` | Restore a deleted workspace; retry creating the first workspace, `default`. |
| `GET`, `PUT /api/v1/w/{ws}/settings/{key}` | A workspace's settings. |

## Naming rules

These rules apply to the names of workspaces, computes, jobs, pipelines, connections, teams, service principals
and webhooks. Catalogs, schemas and tables follow the SQL rules instead.

1. 1 to 63 characters: ASCII letters, digits, `-` and `_`. The first character is a letter.
2. A name may not look like an id: letters, then `_`, then exactly 26 characters of the id alphabet, whatever
   the letters are.
3. Names are not case-sensitive: `Sales` and `sales` are the same name.
4. A name is unique among the live objects of its scope: the workspace for objects in a workspace, the
   organization for workspaces, teams and service principals. A deleted object's name is free at once.
5. Renaming changes the name, never the id. A path takes either the id or the name.
6. These names are reserved: `system`, `admin`, `users`, `default`, `krishiv`, `workspace` and `me`.
   `default` is only the first workspace's name.

A name that breaks a rule is refused with `400`. A reserved name gets the error class `KRISHIV_NAME_RESERVED`.

## Creating, deleting and restoring a workspace

**Create.** `POST /api/v1/org/workspaces` answers `202` with an [operation](../api/index.md). The workspace is
`creating` until it is ready, and then `active`. A workspace that is still being created refuses other requests
with `409 not_ready`. If creation still fails after 10 minutes, the operation fails, the workspace is
removed and the name is free again: create it again. The first workspace, `default`, is the exception: it is not
removed, but stays `creating` with the error until the setting at fault is corrected, and `POST .../{ws}:retry`
runs its steps again.

**Delete.** `DELETE /api/v1/org/workspaces/{ws}` answers `204`. The workspace disappears from every read at once.
Its computes drain and its schedules stop. Only an organization admin can still see it, by its id, with its
`deleted_at` and `purge_at` times.

**Restore.** `POST /api/v1/org/workspaces/{ws}:restore` brings it back until the grace period ends: 7 days.
The name was free while the workspace was deleted. If another workspace took it, restore answers
`409 conflict`. Send the request again with a `name` that passes the naming rules.

**Purge.** When the grace period ends, the workspace's files, rows and the workspace itself are removed. A legal
hold on the organization holds the purge. Audit and usage records are kept for their own retention period.

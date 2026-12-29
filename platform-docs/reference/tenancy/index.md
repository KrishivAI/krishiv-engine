---
description: "Organizations and workspaces in the Krishiv Data Platform: what each owns, the naming rules, and deleting and restoring a workspace."
---

# Organizations and workspaces

> **Draft.** On `main` the organization and workspace tables are merged, with the wall between organizations in
> Postgres and the unique index on live workspace names. So are the routes and their shapes, the workspace
> handlers and the naming rules below. Values marked *(design)* are not fixed yet.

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

## Personal storage quota

A workspace can limit how much each person and service principal stores in their personal schemas. The quota is
`personal_storage`, in bytes, counted over all of the holder's personal schemas in the workspace.

A holder's limit is the first of these that is set:

1. the holder's own limit;
2. the workspace's default, the holder `default`;
3. the workspace setting `schema.personal_quota_bytes` (100 GB unless changed).

A limit of `null` means no limit. A table commit or file change that adds bytes and would take the holder over
the limit is refused with `403 quota_exceeded`. Lowering a limit below what is used deletes nothing, and changes
that add no bytes still go through.

| Route | |
|---|---|
| `GET /api/v1/w/{ws}/quotas` | The default and your own quota. An organization admin or the workspace's admin sees every holder's. |
| `PUT /api/v1/w/{ws}/quotas/personal_storage/{holder}` | Sets a limit: `{"limit": 5000000000}` or `{"limit": null}`. `{holder}` is a `usr_` or `sp_` id, or `default`. Organization or workspace admin. Audited as `quota.set`. |

Each quota shows its `limit`, what is used (`in_use`) and a `state`: `ok`, `warned` from 80% of the limit, or
`exceeded` at the limit. No notice is sent when the state changes. The default has no use and no state.

The `ETag` is the quota's version, `"0"` for a holder with no limit of its own. Send it as
[`If-Match`](../api/index.md#versions-etag-and-if-match) so that two admins do not overwrite each other.

## Naming rules

These rules apply to the names of workspaces, computes, jobs, pipelines, connections, teams, service principals
and webhooks. Catalogs, schemas and tables follow the SQL rules instead. The names of people and of access
tokens are free text of 1 to 255 characters. The organization's name is free text too: 1 to 255 characters at
setup, and at most 100 when it is renamed with `PATCH /api/v1/org`.

1. 1 to 63 characters: ASCII letters, digits, `-` and `_`. The first character is a letter. A compute's name is
   narrower: lowercase letters, digits and inner hyphens only.
2. A name may not look like an id: letters, then `_`, then exactly 26 characters of the id alphabet, whatever
   the letters are.
3. Names are not case-sensitive: `Sales` and `sales` are the same name.
4. A name is unique among the live objects of its scope: the workspace for objects in a workspace, the
   organization for workspaces, teams and service principals. A deleted object's name is free at once.
5. Renaming changes the name, never the id. A path takes either the id or the name. A renamed workspace's old
   name is held for it for 90 days: no other workspace of the organization can take it, and the workspace itself
   can take it back.
6. These names are reserved: `system`, `admin`, `users`, `default` and `krishiv`. Setup makes the first workspace
   and the first compute with the name `default`. A workspace's default catalog takes its name, so a workspace
   may not take a name the catalog reserves either: `workspace` and `me`.

A name that breaks a rule is refused with `400`. A reserved name gets the error class `KRISHIV_NAME_RESERVED`,
and so does a workspace name that is held for a renamed workspace. A service principal name that another one has is
refused with `409` and the class `KRISHIV_SERVICE_PRINCIPAL_NAME_TAKEN`.

Names made before these rules stay as they are and keep working. The rules apply when a name is next changed.

## Creating, deleting and restoring a workspace

Only an install with the enterprise features holds more than one workspace. Without them, a create or a restore
that would make a second one answers `409 conflict`, and another name does not help. Workspaces that already exist
stay readable.

**Create.** `POST /api/v1/org/workspaces` answers `202` with an [operation](../api/index.md). The workspace is
`creating` until it is ready, and then `active`. A workspace that is still being created refuses other requests
with `409 not_ready`. If creation still fails after 10 minutes *(design)*, the operation fails, the workspace is
removed and the name is free again: create it again. The first workspace, `default`, is the exception: it is not
removed, but stays `creating` with the error until the setting at fault is corrected, and `POST .../{ws}:retry`
runs its steps again.

**Delete.** `DELETE /api/v1/org/workspaces/{ws}` answers `204`. The workspace disappears from every read at once.
Its computes drain and its schedules stop. Only an organization admin can still see it, by its id or in the
list `GET /api/v1/org/workspaces?state=deleting`, with its `deleted_at` and `purge_at` times. Anyone else gets an
empty list there.

**Restore.** `POST /api/v1/org/workspaces/{ws}:restore` brings it back until the grace period ends: 7 days
*(design)*. The name was free while the workspace was deleted. If another workspace took it, restore answers
`409 conflict`. Send the request again with a `name` that passes the naming rules.

**Purge.** When the grace period ends the workspace can no longer be restored, and the platform removes most of
its rows. The job runs every hour.

- A legal hold keeps the whole workspace until it is lifted. A compute or sandbox that still runs keeps it until
  that stops, and then until its hours of usage are final, which takes up to two days.
- The removal of the files of a deleted workspace is not built yet. Tables, volumes and other objects with files
  are kept, together with their schemas and catalogs. So are the records of saved notebook outputs.
- Audit and usage records are kept, and so is the workspace's own entry, which only an organization admin can
  see. In the open edition audit records are kept for 90 days by default.
